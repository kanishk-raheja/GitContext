"""ArtifactManager: coordinates ArtifactStore with metadata persistence."""

from __future__ import annotations

import hashlib
from contextlib import contextmanager
from typing import BinaryIO

from gitcontext.pipeline.artifacts.errors import (
    ArtifactAlreadyExistsError,
    ArtifactCleanupError,
    ArtifactIntegrityError,
    ArtifactNotFoundError,
    ArtifactPersistenceOutcomeUnknownError,
    ArtifactStorageError,
)
from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.artifacts.store import ArtifactStore
from gitcontext.pipeline.persistence import PipelineRepository
from gitcontext.pipeline.persistence.errors import (
    DuplicateRecordError,
    PersistenceError,
    RecordNotFoundError,
)


class _VerifyingStreamWrapper:
    """Wraps a binary stream to verify integrity on complete consumption.

    The wrapper does NOT own the stream's lifecycle. It only verifies integrity
    on context exit. The outer context manager (_VerifyingStreamContext) owns
    the stream_cm and calls its __exit__ exactly once.
    """

    def __init__(
        self,
        stream: BinaryIO,
        *,
        hasher: hashlib._Hash | None,
        expected_size: int | None,
        expected_checksum: str | None,
        artifact_id: str,
    ) -> None:
        self._stream = stream
        self._hasher = hasher
        self._expected_size = expected_size
        self._expected_checksum = expected_checksum
        self._artifact_id = artifact_id
        self._bytes_read = 0
        self._verified = False
        self._eof_reached = False

    def read(self, size: int = -1) -> bytes:
        data = self._stream.read(size)
        if data:
            self._bytes_read += len(data)
            if self._hasher:
                self._hasher.update(data)
            # If we know expected size and have read that much, mark EOF
            if self._expected_size is not None and self._bytes_read >= self._expected_size:
                self._eof_reached = True
        else:
            # Empty read indicates EOF
            self._eof_reached = True
        return data

    def readinto(self, b: bytearray) -> int:
        n = self._stream.readinto(b)
        if n > 0:
            self._bytes_read += n
            if self._hasher:
                self._hasher.update(b[:n])
            if self._expected_size is not None and self._bytes_read >= self._expected_size:
                self._eof_reached = True
        else:
            self._eof_reached = True
        return n

    def __iter__(self):
        return iter(self._stream)

    def __next__(self):
        return next(self._stream)

    def seek(self, offset: int, whence: int = 0) -> int:
        # Seeking invalidates streaming verification
        if self._hasher or self._expected_size is not None:
            # Reset verification state - caller must re-verify manually if needed
            self._hasher = None
            self._expected_size = None
        return self._stream.seek(offset, whence)

    def tell(self) -> int:
        return self._stream.tell()

    def seekable(self) -> bool:
        return self._stream.seekable()

    def readable(self) -> bool:
        return self._stream.readable()

    def _verify_on_close(self) -> None:
        if self._verified:
            return
        # Only verify if EOF was reached (stream fully consumed) or if we read
        # the expected number of bytes (when expected_size is known).
        # For streams without known size, require explicit EOF detection.
        fully_consumed = self._eof_reached
        if not fully_consumed and self._expected_size is not None:
            # If we know the expected size and read that much, consider it consumed
            fully_consumed = self._bytes_read >= self._expected_size
        if not fully_consumed:
            return
        if self._hasher is not None or self._expected_size is not None:
            self._verified = True
            if self._expected_size is not None and self._bytes_read != self._expected_size:
                raise ArtifactIntegrityError(
                    self._artifact_id,
                    expected_size=self._expected_size,
                    actual_size=self._bytes_read,
                )
            if self._hasher is not None and self._expected_checksum is not None:
                actual_checksum = self._hasher.hexdigest()
                if actual_checksum != self._expected_checksum:
                    raise ArtifactIntegrityError(
                        self._artifact_id,
                        expected_checksum=self._expected_checksum,
                        actual_checksum=actual_checksum,
                    )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        # Only verify on normal exit. Do NOT close the stream - the outer
        # context manager owns the stream_cm lifecycle.
        if exc_type is None:
            self._verify_on_close()
        # Return False to propagate any exception (including verification errors)
        return False

    def __getattr__(self, name: str):
        # Delegate any other attributes to the underlying stream
        return getattr(self._stream, name)


class ArtifactManager:
    """Coordinates artifact byte storage with metadata persistence.

    The manager handles:
    - Saving artifacts (bytes + metadata) atomically
    - Retrieving artifacts with integrity verification
    - Listing and existence checks
    - Compensation when metadata persistence fails
    """

    def __init__(
        self,
        repository: PipelineRepository,
        store: ArtifactStore,
    ) -> None:
        """Create an ArtifactManager.

        Args:
            repository: PipelineRepository for metadata persistence.
            store: ArtifactStore for byte storage.
        """
        self._repository = repository
        self._store = store

    def save_artifact(
        self,
        artifact_id: str,
        execution_id: str,
        artifact_type: str,
        producing_stage: str,
        attempt_id: str,
        data: bytes,
        *,
        metadata: dict[str, str] | None = None,
        created_at: str | None = None,
    ) -> ArtifactMetadata:
        """Save artifact bytes and persist metadata.

        This operation:
        1. Computes checksum and size from the actual bytes
        2. Stores bytes in the ArtifactStore
        3. Persists metadata in the repository
        4. If metadata persistence fails, attempts compensation

        Args:
            artifact_id: Unique identifier for the artifact.
            execution_id: Pipeline execution ID.
            artifact_type: Type of artifact (e.g., "file", "test_report").
            producing_stage: Stage name that produced this artifact.
            attempt_id: Stage attempt ID that produced this artifact.
            data: The artifact bytes.
            metadata: Optional additional metadata.
            created_at: Optional ISO-8601 timestamp (defaults to now).

        Returns:
            The persisted ArtifactMetadata with checksum and size populated.

        Raises:
            ArtifactAlreadyExistsError: If artifact_id already exists in store
                or repository.
            ArtifactStorageError: If byte storage fails.
            ArtifactPersistenceOutcomeUnknownError: If metadata persistence
                fails with ambiguous outcome.
            PersistenceError: If metadata persistence fails and bytes are
                successfully compensated (deleted).
        """
        from datetime import datetime, timezone

        # Compute checksum and size from actual bytes
        checksum = hashlib.sha256(data).hexdigest()
        size = len(data)

        # Prepare metadata
        meta = metadata or {}
        created = datetime.fromisoformat(created_at) if created_at else datetime.now(timezone.utc)

        # Step 1: Store bytes
        try:
            storage_ref = self._store.write(artifact_id, data, metadata=meta)
        except ArtifactAlreadyExistsError:
            # Check if metadata also exists
            try:
                existing = self._repository.get_artifact_metadata(artifact_id)
                raise ArtifactAlreadyExistsError(artifact_id, existing.storage_ref)
            except RecordNotFoundError:
                # Orphaned bytes in store - treat as conflict
                raise

        # Create metadata record with actual storage_ref
        artifact_metadata = ArtifactMetadata(
            artifact_id=artifact_id,
            execution_id=execution_id,
            artifact_type=artifact_type,
            storage_ref=storage_ref,
            producing_stage=producing_stage,
            attempt_id=attempt_id,
            created_at=created,
            metadata=meta,
            size_bytes=size,
            checksum_sha256=checksum,
        )

        # Step 2: Persist metadata with compensation on failure
        try:
            self._repository.save_artifact_metadata(artifact_metadata)
        except BaseException as e:
            # Metadata persistence failed - attempt compensation
            self._compensate_failed_persistence(
                artifact_id=artifact_id,
                storage_ref=storage_ref,
                original_exception=e,
            )
            raise

        return artifact_metadata

    def _compensate_failed_persistence(
        self,
        artifact_id: str,
        storage_ref: str,
        original_exception: BaseException,
    ) -> None:
        """Compensate for failed metadata persistence.

        Strategy:
        1. Query repository by artifact_id
        2. If exact intended record exists -> preserve bytes, raise outcome unknown
        3. If record confirmed absent -> delete bytes, re-raise original
        4. If lookup fails/ambiguous/conflict -> preserve bytes, raise outcome unknown

        Never deletes bytes when metadata may have committed.
        """
        # Perform lookup first, outside the exception handler for our own errors
        existing: ArtifactMetadata | None = None
        lookup_failed = False
        lookup_error: BaseException | None = None

        try:
            existing = self._repository.get_artifact_metadata(artifact_id)
        except RecordNotFoundError:
            existing = None
        except BaseException as e:
            lookup_failed = True
            lookup_error = e

        if existing is not None:
            # Record exists - check if it matches our intended metadata
            if existing.storage_ref == storage_ref:
                # Exact match - metadata likely committed
                raise ArtifactPersistenceOutcomeUnknownError(
                    artifact_id=artifact_id,
                    storage_ref=storage_ref,
                    original_exception=original_exception,
                    lookup_result="found",
                ) from original_exception
            else:
                # Conflicting record - different storage_ref
                raise ArtifactPersistenceOutcomeUnknownError(
                    artifact_id=artifact_id,
                    storage_ref=storage_ref,
                    original_exception=original_exception,
                    lookup_result="conflict",
                ) from original_exception

        if lookup_failed:
            # Lookup itself failed - ambiguous outcome
            raise ArtifactPersistenceOutcomeUnknownError(
                artifact_id=artifact_id,
                storage_ref=storage_ref,
                original_exception=original_exception,
                lookup_result="error",
            ) from original_exception

        # Confirmed absent - safe to delete bytes
        try:
            self._store.delete(storage_ref)
        except BaseException as cleanup_error:
            # Cleanup failed - wrap as ArtifactCleanupError but preserve original
            raise ArtifactCleanupError(
                artifact_id=artifact_id,
                storage_ref=storage_ref,
                operation="delete",
                cause=cleanup_error,
            ) from original_exception
        # Re-raise original persistence exception
        raise original_exception

    def get_artifact(
        self,
        artifact_id: str,
        *,
        verify_checksum: bool = True,
        verify_size: bool = True,
    ) -> tuple[ArtifactMetadata, bytes]:
        """Retrieve artifact metadata and bytes with integrity verification.

        Args:
            artifact_id: Unique identifier for the artifact.
            verify_checksum: Whether to verify SHA-256 checksum.
            verify_size: Whether to verify byte size.

        Returns:
            Tuple of (ArtifactMetadata, artifact_bytes).

        Raises:
            ArtifactNotFoundError: If metadata or bytes not found.
            ArtifactIntegrityError: If checksum or size verification fails.
            ArtifactStorageError: If byte retrieval fails.
        """
        # Get metadata
        try:
            metadata = self._repository.get_artifact_metadata(artifact_id)
        except RecordNotFoundError as e:
            raise ArtifactNotFoundError(artifact_id) from e

        # Get bytes from store
        try:
            data = self._store.read(metadata.storage_ref)
        except ArtifactNotFoundError as e:
            raise ArtifactNotFoundError(artifact_id, storage_ref=metadata.storage_ref) from e

        # Verify integrity
        if verify_size and metadata.size_bytes is not None:
            actual_size = len(data)
            if actual_size != metadata.size_bytes:
                raise ArtifactIntegrityError(
                    artifact_id,
                    expected_size=metadata.size_bytes,
                    actual_size=actual_size,
                )

        if verify_checksum and metadata.checksum_sha256:
            actual_checksum = hashlib.sha256(data).hexdigest()
            if actual_checksum != metadata.checksum_sha256:
                raise ArtifactIntegrityError(
                    artifact_id,
                    expected_checksum=metadata.checksum_sha256,
                    actual_checksum=actual_checksum,
                )

        return metadata, data

    def _make_verifying_stream(
        self,
        artifact_id: str,
        stream_cm,
        metadata: ArtifactMetadata,
        *,
        verify_checksum: bool,
        verify_size: bool,
    ):
        """Wrap a stream context manager to verify integrity on complete consumption."""
        hasher = hashlib.sha256() if verify_checksum and metadata.checksum_sha256 else None
        expected_size = metadata.size_bytes if verify_size and metadata.size_bytes is not None else None
        expected_checksum = metadata.checksum_sha256 if verify_checksum else None

        class _VerifyingStreamContext:
            def __init__(self):
                self._stream = None
                self._wrapper = None

            def __enter__(self):
                self._stream = stream_cm.__enter__()
                self._wrapper = _VerifyingStreamWrapper(
                    self._stream,
                    hasher=hasher,
                    expected_size=expected_size,
                    expected_checksum=expected_checksum,
                    artifact_id=artifact_id,
                )
                return self._wrapper

            def __exit__(self, exc_type, exc_val, exc_tb):
                # Run verification on normal exit (exc_type is None).
                # The wrapper does NOT close the stream.
                primary_exc: BaseException | None = None
                try:
                    if exc_type is None:
                        self._wrapper._verify_on_close()
                except BaseException as e:
                    primary_exc = e

                # User exception (exc_type is not None) is also a primary exception
                # that takes precedence over cleanup failures.
                if exc_type is not None:
                    primary_exc = exc_val

                # Always call stream_cm.__exit__ exactly once for cleanup.
                # Capture any cleanup exception.
                cleanup_exc: BaseException | None = None
                try:
                    stream_cm.__exit__(exc_type, exc_val, exc_tb)
                except BaseException as e:
                    cleanup_exc = e

                # Exception precedence:
                # 1. Primary exception (verification or user) takes precedence.
                # 2. Cleanup exception only propagates if no primary exception.
                # 3. BaseException (KeyboardInterrupt, SystemExit) always propagates.
                if primary_exc is not None:
                    # If cleanup also failed, suppress it - primary wins.
                    # Re-raise the primary exception.
                    raise primary_exc
                if cleanup_exc is not None:
                    raise cleanup_exc
                return False

        return _VerifyingStreamContext()

    def open_artifact(
        self,
        artifact_id: str,
        *,
        verify_checksum: bool = True,
        verify_size: bool = True,
    ) -> tuple[ArtifactMetadata, BinaryIO]:
        """Open artifact as a stream with integrity verification on complete consumption.

        The returned stream verifies SHA-256 checksum and/or size when the stream
        is fully consumed (exhausted) or when the context manager exits normally.
        If verification fails, an ArtifactIntegrityError is raised.

        Args:
            artifact_id: Unique identifier for the artifact.
            verify_checksum: Whether to verify SHA-256 checksum on complete read.
            verify_size: Whether to verify byte size on complete read.

        Returns:
            Tuple of (ArtifactMetadata, context_manager_for_verifying_binary_stream).

        Raises:
            ArtifactNotFoundError: If metadata or bytes not found.
            ArtifactStorageError: If byte stream cannot be opened.
            ArtifactIntegrityError: If verification fails on complete consumption.
        """
        metadata = self._repository.get_artifact_metadata(artifact_id)
        stream_cm = self._store.open(metadata.storage_ref)

        return metadata, self._make_verifying_stream(
            artifact_id,
            stream_cm,
            metadata,
            verify_checksum=verify_checksum,
            verify_size=verify_size,
        )

    def get_artifact_metadata(self, artifact_id: str) -> ArtifactMetadata:
        """Retrieve artifact metadata only.

        Args:
            artifact_id: Unique identifier for the artifact.

        Returns:
            ArtifactMetadata.

        Raises:
            ArtifactNotFoundError: If metadata not found.
        """
        try:
            return self._repository.get_artifact_metadata(artifact_id)
        except RecordNotFoundError as e:
            raise ArtifactNotFoundError(artifact_id) from e

    def list_artifacts(
        self,
        execution_id: str,
        *,
        producing_stage: str | None = None,
        artifact_type: str | None = None,
    ) -> list[ArtifactMetadata]:
        """List artifacts for an execution.

        Args:
            execution_id: Pipeline execution ID.
            producing_stage: Optional filter by producing stage.
            artifact_type: Optional filter by artifact type.

        Returns:
            List of ArtifactMetadata.
        """
        return self._repository.list_artifacts(
            execution_id,
            producing_stage=producing_stage,
            artifact_type=artifact_type,
        )

    def artifact_exists(self, artifact_id: str) -> bool:
        """Check if artifact metadata exists.

        Args:
            artifact_id: Unique identifier for the artifact.

        Returns:
            True if metadata exists, False otherwise.
        """
        try:
            self._repository.get_artifact_metadata(artifact_id)
            return True
        except RecordNotFoundError:
            return False

    def artifact_bytes_exist(self, artifact_id: str) -> bool:
        """Check if artifact bytes exist in the store.

        Args:
            artifact_id: Unique identifier for the artifact.

        Returns:
            True if bytes exist, False otherwise.
        """
        try:
            metadata = self._repository.get_artifact_metadata(artifact_id)
            return self._store.exists(metadata.storage_ref)
        except RecordNotFoundError:
            return False