"""Persistence-layer exceptions. All derive from PipelineError."""

from __future__ import annotations

from gitcontext.pipeline.core.errors import PipelineError


class PersistenceError(PipelineError):
    """Base class for persistence failures."""


class DatabaseConnectionError(PersistenceError):
    """The database could not be opened or configured."""


class DatabaseClosedError(PersistenceError):
    """An operation was attempted on a closed (or never opened) database."""


class TransactionError(PersistenceError):
    """A transaction could not be started or committed."""


class SchemaVersionError(PersistenceError):
    """The database schema version is unknown, newer than this code, or unversioned."""


class MigrationError(PersistenceError):
    """A schema migration failed. The failed migration is rolled back."""


class RecordNotFoundError(PersistenceError):
    """A record that must exist was not found (get/update of a missing record)."""

    def __init__(self, entity: str, record_id: str) -> None:
        self.entity = entity
        self.record_id = record_id
        super().__init__(f"{entity} not found: {record_id!r}")


class DuplicateRecordError(PersistenceError):
    """A record with the same unique identity already exists."""


class IdempotencyConflictError(DuplicateRecordError):
    """A pipeline execution with the same (pipeline_id, idempotency_key) already exists."""

    def __init__(self, pipeline_id: str, idempotency_key: str, existing_execution_id: str) -> None:
        self.pipeline_id = pipeline_id
        self.idempotency_key = idempotency_key
        self.existing_execution_id = existing_execution_id
        super().__init__(
            f"Idempotency key {idempotency_key!r} was already used for pipeline "
            f"{pipeline_id!r} by execution {existing_execution_id!r}"
        )


class IntegrityViolationError(PersistenceError):
    """A foreign-key, CHECK, NOT NULL or consistency rule was violated."""


class ImmutableFieldError(PersistenceError):
    """An update tried to change fields that are fixed after creation."""

    def __init__(self, entity: str, record_id: str, fields: list[str]) -> None:
        self.entity = entity
        self.record_id = record_id
        self.fields = tuple(fields)
        super().__init__(
            f"Cannot change immutable field(s) {', '.join(fields)} of {entity} {record_id!r}"
        )


class SerializationError(PersistenceError):
    """Data could not be serialized, or stored data is malformed."""
