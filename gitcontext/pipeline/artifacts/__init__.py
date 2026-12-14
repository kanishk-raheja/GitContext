"""Artifact models, storage, and management."""

from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.artifacts.store import ArtifactStore
from gitcontext.pipeline.artifacts.filesystem import LocalFileSystemArtifactStore
from gitcontext.pipeline.artifacts.manager import ArtifactManager
from gitcontext.pipeline.artifacts.errors import (
    ArtifactError,
    ArtifactIntegrityError,
    ArtifactNotFoundError,
    ArtifactAlreadyExistsError,
    ArtifactStorageError,
    ArtifactPersistenceOutcomeUnknownError,
    ArtifactCleanupError,
)

__all__ = [
    "ArtifactMetadata",
    "ArtifactStore",
    "LocalFileSystemArtifactStore",
    "ArtifactManager",
    "ArtifactError",
    "ArtifactIntegrityError",
    "ArtifactNotFoundError",
    "ArtifactAlreadyExistsError",
    "ArtifactStorageError",
    "ArtifactPersistenceOutcomeUnknownError",
    "ArtifactCleanupError",
]