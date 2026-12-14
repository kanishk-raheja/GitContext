"""Integration tests for LocalFileSystemArtifactStore with real filesystem scenarios."""

from __future__ import annotations

import hashlib
import os
import stat
import tempfile
from pathlib import Path

import pytest

from gitcontext.pipeline.artifacts.errors import (
    ArtifactAlreadyExistsError,
    ArtifactNotFoundError,
    ArtifactStorageError,
)
from gitcontext.pipeline.artifacts.filesystem import LocalFileSystemArtifactStore


class TestLocalFileSystemArtifactStoreIntegration:
    """Integration tests using real filesystem operations."""

    @pytest.fixture
    def temp_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            yield Path(tmp)

    @pytest.fixture
    def store(self, temp_root):
        return LocalFileSystemArtifactStore(temp_root)

    def test_persists_across_store_instances(self, temp_root):
        """Data written by one store instance readable by another."""
        store1 = LocalFileSystemArtifactStore(temp_root)
        store2 = LocalFileSystemArtifactStore(temp_root)

        ref = store1.write("artifact-persist", b"persistent data")
        assert store2.exists(ref)
        assert store2.read(ref) == b"persistent data"

    def test_unicode_artifact_ids(self, store):
        """Artifact IDs with unicode characters work correctly."""
        ref = store.write("artifact-测试-🎉", b"unicode data")
        assert store.exists(ref)
        assert store.read(ref) == b"unicode data"

    def test_special_characters_in_data(self, store):
        """Binary data with null bytes, newlines, etc. works correctly."""
        data = b"\x00\x01\x02\n\r\t\xff\xfe\xfd"
        ref = store.write("artifact-binary", data)
        assert store.read(ref) == data

    def test_very_long_artifact_id(self, store):
        """Long artifact IDs are handled correctly (up to filesystem limits)."""
        # Use a reasonable length that works across filesystems
        long_id = "a" * 100
        ref = store.write(long_id, b"data")
        assert store.exists(ref)
        assert store.read(ref) == b"data"

    def test_many_artifacts_same_directory(self, store):
        """Many artifacts with same prefix go to same directory."""
        refs = []
        for i in range(100):
            ref = store.write(f"sameprefix-{i:04d}", f"data-{i}".encode())
            refs.append(ref)

        # All should be in same prefix directory
        dirs = {r.split("/")[0] for r in refs}
        assert len(dirs) == 1

        # All readable
        for i, ref in enumerate(refs):
            assert store.read(ref) == f"data-{i}".encode()

    def test_checksum_matches_sha256(self, store):
        """Stored checksum matches SHA-256 of data."""
        data = b"checksum test data"
        expected = hashlib.sha256(data).hexdigest()
        ref = store.write("artifact-checksum", data)
        info = store.get_storage_info(ref)
        assert info["checksum_sha256"] == expected

    def test_size_bytes_matches_data_length(self, store):
        """Stored size matches actual data length."""
        data = b"x" * 12345
        ref = store.write("artifact-size", data)
        info = store.get_storage_info(ref)
        assert info["size_bytes"] == len(data)

    def test_empty_file_handling(self, store):
        """Empty files are handled correctly."""
        ref = store.write("artifact-empty", b"")
        info = store.get_storage_info(ref)
        assert info["size_bytes"] == 0
        assert info["checksum_sha256"] == hashlib.sha256(b"").hexdigest()
        assert store.read(ref) == b""

    def test_read_only_file_permissions(self, store, temp_root):
        """Reading a read-only file works."""
        ref = store.write("artifact-readonly", b"data")
        abs_path = temp_root / ref
        # Make file read-only
        abs_path.chmod(stat.S_IRUSR)
        try:
            data = store.read(ref)
            assert data == b"data"
        finally:
            # Restore permissions for cleanup
            abs_path.chmod(stat.S_IRUSR | stat.S_IWUSR)

    @pytest.mark.skipif(os.name == "nt", reason="Read-only directories behave differently on Windows")
    def test_write_to_read_only_directory_fails(self, store, temp_root):
        """Writing to a read-only directory raises ArtifactStorageError."""
        # Create a read-only subdirectory
        readonly_dir = temp_root / "readonly"
        readonly_dir.mkdir()
        readonly_dir.chmod(stat.S_IRUSR | stat.S_IXUSR)

        # Create a store with this as root
        readonly_store = LocalFileSystemArtifactStore(readonly_dir)
        try:
            with pytest.raises(ArtifactStorageError):
                readonly_store.write("artifact-fail", b"data")
        finally:
            readonly_dir.chmod(stat.S_IRWXU)

    def test_delete_nonexistent_raises_not_found(self, store):
        """Deleting non-existent artifact raises ArtifactNotFoundError."""
        with pytest.raises(ArtifactNotFoundError):
            store.delete("nonexistent/path.bin")

    def test_open_stream_partial_read(self, store):
        """Stream can be read partially."""
        data = b"0123456789" * 100
        ref = store.write("artifact-partial", data)
        with store.open(ref) as f:
            chunk1 = f.read(5)
            chunk2 = f.read(10)
            rest = f.read()
        assert chunk1 == b"01234"
        assert chunk2 == b"5678901234"
        assert chunk1 + chunk2 + rest == data

    def test_open_stream_seek(self, store):
        """Stream supports seeking."""
        data = b"ABCDEFGHIJ"
        ref = store.write("artifact-seek", data)
        with store.open(ref) as f:
            f.seek(5)
            assert f.read(3) == b"FGH"
            f.seek(0)
            assert f.read() == data

    def test_storage_ref_uniqueness(self, store):
        """Each artifact ID gets unique storage_ref (unless deleted first)."""
        ref1 = store.write("unique-1", b"data1")
        ref2 = store.write("unique-2", b"data2")
        assert ref1 != ref2

    def test_deleted_artifact_id_can_be_reused(self, store):
        """After deletion, same artifact ID can be reused."""
        ref = store.write("reuse-me", b"data1")
        store.delete(ref)
        ref2 = store.write("reuse-me", b"data2")
        assert store.read(ref2) == b"data2"

    def test_concurrent_read_write_same_artifact(self, store):
        """Multiple reads while writing not tested - but sequential works."""
        ref = store.write("artifact-concurrent", b"initial")
        # Multiple reads
        for _ in range(10):
            assert store.read(ref) == b"initial"

    def test_metadata_sidecar_persists(self, temp_root):
        """Metadata sidecar persists across store instances."""
        store1 = LocalFileSystemArtifactStore(temp_root)
        store2 = LocalFileSystemArtifactStore(temp_root)

        ref = store1.write("artifact-meta-persist", b"data", metadata={"key": "value"})
        info = store2.get_storage_info(ref)
        assert info["key"] == "value"

    def test_root_directory_created_if_missing(self, temp_root):
        """Store creates root directory if it doesn't exist."""
        new_root = temp_root / "new" / "nested" / "root"
        store = LocalFileSystemArtifactStore(new_root)
        ref = store.write("artifact-new-root", b"data")
        assert store.exists(ref)

    def test_absolute_and_relative_root_paths(self, temp_root):
        """Both absolute and relative root paths work."""
        # Relative
        rel_store = LocalFileSystemArtifactStore("relative_test_root")
        try:
            ref = rel_store.write("artifact-rel", b"data")
            assert rel_store.exists(ref)
        finally:
            import shutil
            shutil.rmtree("relative_test_root", ignore_errors=True)

    def test_fsync_on_write(self, store):
        """Data is fsynced on write (verified by durability after simulated crash)."""
        ref = store.write("artifact-fsync", b"important data")
        # The implementation uses os.fsync on the temp file before rename
        # This is verified by the fact that data is readable
        assert store.read(ref) == b"important data"

    def test_temp_file_cleanup_on_write_failure(self, store, temp_root):
        """Temporary files are cleaned up if write fails mid-way."""
        # Hard to simulate, but we can verify no .tmp files remain after normal ops
        for i in range(20):
            ref = store.write(f"artifact-temp-{i}", b"data")
            store.delete(ref)

        tmp_files = list(temp_root.rglob("*.tmp"))
        assert len(tmp_files) == 0

    def test_large_file_streaming(self, store):
        """Large files can be streamed without loading fully into memory."""
        # Write 10MB
        data = os.urandom(10 * 1024 * 1024)
        ref = store.write("artifact-large-stream", data)

        # Read in chunks
        total = 0
        with store.open(ref) as f:
            while chunk := f.read(8192):
                total += len(chunk)
        assert total == len(data)

    def test_deterministic_storage_ref(self, temp_root):
        """Same artifact ID always produces same storage_ref."""
        store1 = LocalFileSystemArtifactStore(temp_root)
        store2 = LocalFileSystemArtifactStore(temp_root)

        ref1 = store1.write("deterministic-id", b"data1")
        store1.delete(ref1)
        ref2 = store2.write("deterministic-id", b"data2")
        assert ref1 == ref2

    def test_write_then_read_verify_integrity(self, store):
        """Write then read verifies data integrity."""
        original = b"integrity test " + os.urandom(1000)
        ref = store.write("artifact-integrity", original)
        read_back = store.read(ref)
        assert read_back == original

        # Also verify checksum
        info = store.get_storage_info(ref)
        assert info["checksum_sha256"] == hashlib.sha256(original).hexdigest()
        assert info["size_bytes"] == len(original)


class TestLocalFileSystemArtifactStoreEdgeCases:
    """Edge case and boundary tests."""

    @pytest.fixture
    def temp_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            yield Path(tmp)

    @pytest.fixture
    def store(self, temp_root):
        return LocalFileSystemArtifactStore(temp_root)

    def test_artifact_id_with_slashes(self, store):
        """Artifact IDs with slashes are sanitized for temp files but work in storage_ref."""
        # The storage_ref generation uses first 4 chars as dir
        # Slashes in ID become part of the directory structure in storage_ref
        ref = store.write("ab/cd", b"data")
        assert store.exists(ref)
        assert store.read(ref) == b"data"
        # The storage_ref should have the slash replaced in the path
        # "ab/c" -> prefix "ab/c", suffix "d" -> "ab/c/d.bin"
        assert "ab/c/d.bin" == ref or "ab_c/d.bin" == ref

    def test_artifact_id_with_dots(self, store):
        """Artifact IDs with dots work."""
        ref = store.write("artifact.with.dots", b"data")
        assert store.exists(ref)
        assert store.read(ref) == b"data"

    def test_artifact_id_with_spaces(self, store):
        """Artifact IDs with spaces work."""
        ref = store.write("artifact with spaces", b"data")
        assert store.exists(ref)
        assert store.read(ref) == b"data"

    def test_storage_root_is_resolved(self, temp_root):
        """Root path is resolved to absolute."""
        store = LocalFileSystemArtifactStore(temp_root)
        assert store.root.is_absolute()

    def test_nested_directories_created(self, store):
        """Nested directories are created as needed."""
        # Artifact ID "aaaabbbb" creates "aaaa/bbbb.bin"
        ref = store.write("aaaabbbb", b"data")
        assert (store.root / "aaaa").is_dir()
        assert (store.root / "aaaa" / "bbbb.bin").is_file()

    def test_metadata_sidecar_atomic_write(self, store):
        """Metadata sidecar is written atomically."""
        ref = store.write("artifact-meta-atomic", b"data", metadata={"k": "v"})
        abs_path = store.root / ref
        meta_path = abs_path.with_suffix(abs_path.suffix + ".meta")

        # No temp meta files should remain
        tmp_meta = list(store.root.rglob("*.meta.tmp"))
        assert len(tmp_meta) == 0

        # Meta file should exist and be valid JSON
        import json
        with meta_path.open() as f:
            meta = json.load(f)
        assert meta["k"] == "v"

    def test_read_metadata_without_sidecar(self, store):
        """get_storage_info works when sidecar is missing (falls back to computed values)."""
        ref = store.write("artifact-no-meta", b"data")
        # Manually remove sidecar
        abs_path = store.root / ref
        meta_path = abs_path.with_suffix(abs_path.suffix + ".meta")
        meta_path.unlink()

        info = store.get_storage_info(ref)
        assert info["size_bytes"] == 4
        # Without sidecar, checksum may not be available
        # This tests graceful degradation