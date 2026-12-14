"""ArtifactStore abstraction for artifact byte storage."""

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from typing import BinaryIO


class ArtifactStore(ABC):
    """Abstract interface for artifact byte storage.

    Implementations provide durable storage for artifact bytes, addressed by
    a storage reference returned at write time. The interface is independent
    of any particular backend (filesystem, object store, database blob, etc.).
    """

    @abstractmethod
    def write(
        self,
        artifact_id: str,
        data: bytes,
        *,
        metadata: dict[str, str] | None = None,
    ) -> str:
        """Store artifact bytes and return a storage reference.

        The storage reference is an opaque string that can later be passed to
        ``read``, ``exists``, or ``delete``. It must uniquely identify the
        stored bytes within this store instance.

        Args:
            artifact_id: Unique identifier for the artifact (used for
                debugging and collision detection).
            data: The artifact bytes to store.
            metadata: Optional string-to-string metadata to associate with
                the stored artifact (e.g., content-type, original filename).

        Returns:
            A storage reference string.

        Raises:
            ArtifactAlreadyExistsError: If an artifact with the same ID
                already exists in this store.
            ArtifactStorageError: If the storage operation fails.
        """
        ...

    @abstractmethod
    def read(self, storage_ref: str) -> bytes:
        """Retrieve artifact bytes by storage reference.

        Args:
            storage_ref: The storage reference returned by ``write``.

        Returns:
            The stored bytes.

        Raises:
            ArtifactNotFoundError: If no artifact exists at the reference.
            ArtifactStorageError: If the read operation fails.
        """
        ...

    @abstractmethod
    def open(self, storage_ref: str) -> AbstractContextManager[BinaryIO]:
        """Open artifact bytes as a binary stream for streaming reads.

        Args:
            storage_ref: The storage reference returned by ``write``.

        Returns:
            A context manager yielding a binary file-like object.

        Raises:
            ArtifactNotFoundError: If no artifact exists at the reference.
            ArtifactStorageError: If the open operation fails.
        """
        ...

    @abstractmethod
    def exists(self, storage_ref: str) -> bool:
        """Check whether artifact bytes exist at the given reference.

        Args:
            storage_ref: The storage reference returned by ``write``.

        Returns:
            True if the artifact exists, False otherwise.

        Raises:
            ArtifactStorageError: If the existence check fails.
        """
        ...

    @abstractmethod
    def delete(self, storage_ref: str) -> None:
        """Delete artifact bytes at the given reference.

        This is used for internal compensation when metadata persistence
        fails and the outcome is confirmed absent. It is not a general-purpose
        garbage collection API.

        Args:
            storage_ref: The storage reference returned by ``write``.

        Raises:
            ArtifactNotFoundError: If no artifact exists at the reference.
            ArtifactStorageError: If the delete operation fails.
        """
        ...

    @abstractmethod
    def get_storage_info(self, storage_ref: str) -> dict[str, str | int]:
        """Get storage metadata for an artifact without reading its bytes.

        Args:
            storage_ref: The storage reference returned by ``write``.

        Returns:
            A dictionary with at least ``size_bytes`` (int). May include
            backend-specific keys like ``checksum_sha256``, ``modified_at``,
            ``content_type``, etc.

        Raises:
            ArtifactNotFoundError: If no artifact exists at the reference.
            ArtifactStorageError: If the operation fails.
        """
        ...