"""SQLite persistence for the Pipeline Core (Phase 2).

Typical use::

    from gitcontext.pipeline.persistence import SqlitePipelineRepository

    with SqlitePipelineRepository.open("gitcontext.db") as repo:
        repo.create_pipeline_execution(execution)
"""

from gitcontext.pipeline.persistence.database import (
    ENV_DB_PATH,
    LATEST_SCHEMA_VERSION,
    Database,
    Migration,
)
from gitcontext.pipeline.persistence.errors import (
    DatabaseClosedError,
    DatabaseConnectionError,
    DuplicateRecordError,
    IdempotencyConflictError,
    ImmutableFieldError,
    IntegrityViolationError,
    MigrationError,
    PersistenceError,
    RecordNotFoundError,
    SchemaVersionError,
    SerializationError,
    TransactionError,
)
from gitcontext.pipeline.persistence.repository import PipelineRepository
from gitcontext.pipeline.persistence.sqlite_repository import SqlitePipelineRepository

__all__ = [
    "ENV_DB_PATH", "LATEST_SCHEMA_VERSION", "Database", "Migration",
    "PipelineRepository", "SqlitePipelineRepository",
    "PersistenceError", "DatabaseConnectionError", "DatabaseClosedError", "TransactionError",
    "SchemaVersionError", "MigrationError", "RecordNotFoundError", "DuplicateRecordError",
    "IdempotencyConflictError", "IntegrityViolationError", "ImmutableFieldError",
    "SerializationError",
]
