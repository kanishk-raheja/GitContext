"""Local filesystem artifact store implementation."""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

from gitcontext.pipeline.artifacts.errors import (
    ArtifactAlreadyExistsError,
    ArtifactNotFoundError,
    ArtifactStorageError,
)
from gitcontext.pipeline.artifacts.store import ArtifactStore


class LocalFileSystemArtifactStore(ArtifactStore):
    """Artifact store using the local filesystem.

    Artifacts are stored as regular files under a configured root directory.
    Storage references are relative paths from the root, using a deterministic
    layout based on artifact ID to avoid collisions and enable easy cleanup.

    Features:
    - Binary-safe storage and retrieval
    - Atomic file creation (write to temp, then rename)
    - Path traversal prevention (storage_ref must stay within root)
    - Symlink-aware path validation
    - Temporary file cleanup on failures
    - SHA-256 checksum computation on write
    """

    def __init__(self, root: str | Path) -> None:
        """Initialize the filesystem store.

        Args:
            root: Root directory for artifact storage. Must exist or be
                creatable. Will be resolved to an absolute path.
        """
        self._root = Path(root).resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def root(self) -> Path:
        """The resolved root directory."""
        return self._root

    def _resolve_path(self, storage_ref: str) -> Path:
        """Resolve a storage reference to an absolute path within the root.

        Validates that the path stays within the root directory and contains
        no symlinks. Symlink checks are performed on the *original* path
        components before any resolution, so internal symlinks pointing
        anywhere (inside or outside the root) are detected.

        Args:
            storage_ref: Relative path from root (as returned by write).

        Returns:
            Absolute Path within the root.

        Raises:
            ArtifactNotFoundError: If the path escapes the root or contains a symlink.
            ArtifactStorageError: If path resolution fails.
        """
        # Normalize the storage reference
        try:
            rel_path = Path(storage_ref)
        except Exception as e:
            raise ArtifactStorageError("resolve", storage_ref, e) from e

        # Check each component of the relative path for symlinks *before* resolving.
        # This catches internal symlinks that point inside the root, which would
        # otherwise be resolved away by .resolve().
        try:
            relative_parts = rel_path.parts
            for i in range(len(relative_parts)):
                check_path = self._root.joinpath(*relative_parts[:i + 1])
                if check_path.is_symlink():
                    raise ArtifactNotFoundError(
                        "symlink_detected", storage_ref=storage_ref
                    )
        except Exception as e:
            # Any failure in symlink detection is treated as a validation failure
            # BaseException (KeyboardInterrupt, SystemExit) is NOT caught - it propagates
            raise ArtifactNotFoundError(
                "symlink_check_failed", storage_ref=storage_ref
            ) from e

        # Resolve to absolute path (now safe - no symlinks in path)
        abs_path = (self._root / rel_path).resolve()

        # Ensure it's within root (path traversal prevention)
        try:
            abs_path.relative_to(self._root)
        except ValueError:
            raise ArtifactNotFoundError(
                "path_traversal_attempt", storage_ref=storage_ref
            )

        return abs_path

    def _compute_checksum(self, data: bytes) -> str:
        """Compute SHA-256 checksum of data."""
        return hashlib.sha256(data).hexdigest()

    def _storage_ref_for(self, artifact_id: str) -> str:
        """Generate a deterministic storage reference for an artifact ID.

        Uses a two-level directory structure based on the first 4 chars of
        the artifact ID to avoid too many files in one directory.
        """
        # Use first 4 chars for directory, rest for filename
        if len(artifact_id) >= 4:
            prefix = artifact_id[:4]
            suffix = artifact_id[4:]
        else:
            prefix = artifact_id.ljust(4, "_")
            suffix = ""
        return f"{prefix}/{suffix or artifact_id}.bin"

    def _sanitize_for_filename(self, artifact_id: str) -> str:
        """Sanitize artifact ID for use in filenames (temp file prefix)."""
        # Replace path separators and other problematic chars
        return artifact_id.replace("/", "_").replace("\\", "_").replace(":", "_")

    def write(
        self,
        artifact_id: str,
        data: bytes,
        *,
        metadata: dict[str, str] | None = None,
    ) -> str:
        storage_ref = self._storage_ref_for(artifact_id)
        abs_path = self._root / storage_ref

        # Check for existing artifact (collision detection)
        if abs_path.exists():
            raise ArtifactAlreadyExistsError(artifact_id, storage_ref)

        # Ensure parent directory exists
        abs_path.parent.mkdir(parents=True, exist_ok=True)

        # Atomic write: write to temp file in same directory, then rename
        temp_path = None
        safe_prefix = self._sanitize_for_filename(artifact_id)
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                dir=abs_path.parent,
                delete=False,
                prefix=f".{safe_prefix}_",
                suffix=".tmp",
            ) as tf:
                temp_path = Path(tf.name)
                tf.write(data)
                tf.flush()
                os.fsync(tf.fileno())

            # Verify checksum before finalizing
            computed_checksum = self._compute_checksum(data)
            # We could verify by reading back, but the write+flush+fsync is sufficient
            # for local filesystem. The checksum is stored for later verification.

            # Atomic rename
            os.replace(temp_path, abs_path)
            temp_path = None  # Prevent cleanup in finally

        except BaseException as e:
            # Clean up temp file on any failure
            if temp_path and temp_path.exists():
                try:
                    temp_path.unlink()
                except BaseException:
                    pass  # Best effort cleanup
            raise ArtifactStorageError("write", str(abs_path), e) from e

        # Always store metadata sidecar with checksum and size
        meta = metadata or {}
        try:
            self._write_metadata(abs_path, meta, computed_checksum, len(data))
        except BaseException:
            # If metadata sidecar fails, clean up the artifact bytes to avoid
            # leaving an artifact without integrity metadata.
            try:
                abs_path.unlink()
            except BaseException:
                pass  # Best effort cleanup
            raise

        return storage_ref

    def _write_metadata(
        self,
        abs_path: Path,
        metadata: dict[str, str],
        checksum: str,
        size: int,
    ) -> None:
        """Write metadata as a sidecar JSON file.

        Raises:
            ArtifactStorageError: If the metadata cannot be written atomically.
        """
        import json

        meta_path = abs_path.with_suffix(abs_path.suffix + ".meta")
        meta_data = {
            "checksum_sha256": checksum,
            "size_bytes": size,
            **metadata,
        }
        temp_meta = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                dir=meta_path.parent,
                delete=False,
                prefix=f".{abs_path.stem}_",
                suffix=".meta.tmp",
            ) as tf:
                temp_meta = Path(tf.name)
                json.dump(meta_data, tf, sort_keys=True)
                tf.flush()
                os.fsync(tf.fileno())
            os.replace(temp_meta, meta_path)
            temp_meta = None
        except BaseException as e:
            if temp_meta and temp_meta.exists():
                try:
                    temp_meta.unlink()
                except BaseException:
                    pass
            raise ArtifactStorageError("write_metadata", str(meta_path), e) from e

    def _read_metadata(self, abs_path: Path) -> dict[str, str | int]:
        """Read metadata from sidecar file."""
        import json

        meta_path = abs_path.with_suffix(abs_path.suffix + ".meta")
        if not meta_path.exists():
            return {}
        try:
            with meta_path.open("r") as f:
                data = json.load(f)
            # Ensure size_bytes and checksum are present
            result: dict[str, str | int] = {}
            for k, v in data.items():
                if isinstance(v, (str, int)):
                    result[k] = v
            return result
        except BaseException:
            return {}

    def read(self, storage_ref: str) -> bytes:
        abs_path = self._resolve_path(storage_ref)
        if not abs_path.exists():
            raise ArtifactNotFoundError("unknown", storage_ref=storage_ref)
        try:
            with abs_path.open("rb") as f:
                return f.read()
        except BaseException as e:
            raise ArtifactStorageError("read", storage_ref, e) from e

    @contextmanager
    def open(self, storage_ref: str) -> BinaryIO:
        abs_path = self._resolve_path(storage_ref)
        if not abs_path.exists():
            raise ArtifactNotFoundError("unknown", storage_ref=storage_ref)
        # Let the file's context manager handle closing, even on exception
        with abs_path.open("rb") as f:
            yield f

    def exists(self, storage_ref: str) -> bool:
        try:
            abs_path = self._resolve_path(storage_ref)
            return abs_path.exists()
        except ArtifactNotFoundError:
            return False
        except BaseException as e:
            raise ArtifactStorageError("exists", storage_ref, e) from e

    def delete(self, storage_ref: str) -> None:
        abs_path = self._resolve_path(storage_ref)
        if not abs_path.exists():
            raise ArtifactNotFoundError("unknown", storage_ref=storage_ref)
        try:
            abs_path.unlink()
            # Also delete metadata sidecar if it exists
            meta_path = abs_path.with_suffix(abs_path.suffix + ".meta")
            if meta_path.exists():
                meta_path.unlink()
            # Clean up empty parent directories
            self._cleanup_empty_dirs(abs_path.parent)
        except BaseException as e:
            raise ArtifactStorageError("delete", storage_ref, e) from e

    def _cleanup_empty_dirs(self, path: Path) -> None:
        """Remove empty parent directories up to root."""
        current = path
        while current != self._root:
            try:
                if not any(current.iterdir()):
                    current.rmdir()
                    current = current.parent
                else:
                    break
            except BaseException:
                break

    def get_storage_info(self, storage_ref: str) -> dict[str, str | int]:
        abs_path = self._resolve_path(storage_ref)
        if not abs_path.exists():
            raise ArtifactNotFoundError("unknown", storage_ref=storage_ref)
        try:
            stat = abs_path.stat()
            info: dict[str, str | int] = {
                "size_bytes": stat.st_size,
            }
            # Add metadata from sidecar
            meta = self._read_metadata(abs_path)
            info.update(meta)
            return info
        except BaseException as e:
            raise ArtifactStorageError("get_storage_info", storage_ref, e) from e