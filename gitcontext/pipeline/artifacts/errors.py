"""Artifact storage exceptions. All derive from PipelineError."""

from __future__ import annotations

from gitcontext.pipeline.core.errors import PipelineError


class ArtifactError(PipelineError):
    """Base class for artifact storage errors."""


class ArtifactIntegrityError(ArtifactError):
    """Checksum or size verification failed on retrieval."""

    def __init__(
        self,
        artifact_id: str,
        *,
        expected_size: int | None = None,
        actual_size: int | None = None,
        expected_checksum: str | None = None,
        actual_checksum: str | None = None,
    ) -> None:
        self.artifact_id = artifact_id
        self.expected_size = expected_size
        self.actual_size = actual_size
        self.expected_checksum = expected_checksum
        self.actual_checksum = actual_checksum
        parts = [f"Artifact integrity check failed for {artifact_id!r}"]
        if expected_size is not None and actual_size is not None:
            parts.append(f"size mismatch: expected {expected_size}, got {actual_size}")
        if expected_checksum is not None and actual_checksum is not None:
            parts.append(f"checksum mismatch: expected {expected_checksum}, got {actual_checksum}")
        super().__init__("; ".join(parts))


class ArtifactNotFoundError(ArtifactError):
    """Artifact bytes or metadata not found."""

    def __init__(self, artifact_id: str, *, storage_ref: str | None = None) -> None:
        self.artifact_id = artifact_id
        self.storage_ref = storage_ref
        msg = f"Artifact not found: {artifact_id!r}"
        if storage_ref:
            msg += f" (storage_ref={storage_ref!r})"
        super().__init__(msg)


class ArtifactAlreadyExistsError(ArtifactError):
    """Artifact with the same ID already exists in the store."""

    def __init__(self, artifact_id: str, storage_ref: str) -> None:
        self.artifact_id = artifact_id
        self.storage_ref = storage_ref
        super().__init__(
            f"Artifact {artifact_id!r} already exists at {storage_ref!r}"
        )


class ArtifactStorageError(ArtifactError):
    """Underlying storage operation failed."""

    def __init__(self, operation: str, path: str, cause: BaseException) -> None:
        self.operation = operation
        self.path = path
        self.cause = cause
        super().__init__(
            f"Storage {operation} failed for {path!r}: {cause}"
        )


class ArtifactPersistenceOutcomeUnknownError(ArtifactError):
    """Metadata persistence failed with an ambiguous outcome.

    The artifact bytes may have been stored, but it is unknown whether the
    metadata record was committed. The bytes are preserved and the original
    persistence exception is available as __cause__.
    """

    def __init__(
        self,
        artifact_id: str,
        storage_ref: str,
        original_exception: BaseException,
        lookup_result: str,
    ) -> None:
        self.artifact_id = artifact_id
        self.storage_ref = storage_ref
        self.original_exception = original_exception
        self.lookup_result = lookup_result  # "found", "absent", "conflict", "error"
        super().__init__(
            f"Metadata persistence outcome unknown for artifact {artifact_id!r} "
            f"at {storage_ref!r}; lookup result: {lookup_result}. "
            f"Original error: {original_exception}"
        )


class ArtifactCleanupError(ArtifactError):
    """Cleanup of stored bytes failed (e.g., during compensation)."""

    def __init__(
        self,
        artifact_id: str,
        storage_ref: str,
        operation: str,
        cause: BaseException,
    ) -> None:
        self.artifact_id = artifact_id
        self.storage_ref = storage_ref
        self.operation = operation
        self.cause = cause
        super().__init__(
            f"Cleanup {operation} failed for artifact {artifact_id!r} "
            f"at {storage_ref!r}: {cause}"
        )