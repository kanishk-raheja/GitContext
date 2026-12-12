"""SQLite implementation of PipelineRepository."""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.core.definitions import PipelineDefinition
from gitcontext.pipeline.execution.models import (
    PipelineExecution,
    StageAttempt,
    StageExecution,
)
from gitcontext.pipeline.observability.models import ExecutionEvent
from gitcontext.pipeline.persistence.database import LATEST_SCHEMA_VERSION, Database
from gitcontext.pipeline.persistence.errors import (
    DuplicateRecordError,
    IdempotencyConflictError,
    ImmutableFieldError,
    IntegrityViolationError,
    PersistenceError,
    RecordNotFoundError,
    SchemaVersionError,
)
from gitcontext.pipeline.persistence.repository import PipelineRepository
from gitcontext.pipeline.persistence.serialization import (
    artifact_to_row,
    definition_from_text,
    definition_to_text,
    enum_to_text,
    event_to_row,
    pipeline_execution_to_row,
    row_to_artifact,
    row_to_event,
    row_to_pipeline_execution,
    row_to_stage_attempt,
    row_to_stage_execution,
    stage_attempt_to_row,
    stage_execution_to_row,
)
from gitcontext.pipeline.state.states import PipelineState

_UNIQUE_CODES = frozenset({"SQLITE_CONSTRAINT_UNIQUE", "SQLITE_CONSTRAINT_PRIMARYKEY"})

# Columns that may change after creation. Everything else is fixed identity.
_PIPELINE_MUTABLE = (
    "state", "current_stage", "retry_count", "last_error", "status_reason",
    "updated_at", "started_at", "completed_at",
)
_PIPELINE_IMMUTABLE = (
    "pipeline_id", "pipeline_type", "repository_id", "idempotency_key", "created_at",
)
_STAGE_MUTABLE = (
    "state", "attempt_count", "current_attempt_id", "last_error", "status_reason",
    "input_artifact_ids", "output_artifact_ids", "updated_at", "started_at", "completed_at",
)
_STAGE_IMMUTABLE = ("execution_id", "stage_name", "created_at")
_ATTEMPT_MUTABLE = ("status", "completed_at", "error", "output_artifact_ids")
_ATTEMPT_IMMUTABLE = (
    "stage_execution_id", "execution_id", "attempt_number", "started_at", "input_artifact_ids",
)


def _translate(exc: sqlite3.Error) -> PersistenceError:
    """Map a low-level sqlite3 error to a documented persistence error."""
    code = getattr(exc, "sqlite_errorname", "") or ""
    if code in _UNIQUE_CODES:
        return DuplicateRecordError(str(exc))
    if code.startswith("SQLITE_CONSTRAINT"):
        return IntegrityViolationError(str(exc))
    return PersistenceError(f"Database operation failed: {exc}")


def _insert(conn: sqlite3.Connection, table: str, row: dict[str, Any]) -> None:
    # Table and column names come from this module's constants, never from callers.
    columns = ", ".join(row)
    placeholders = ", ".join(f":{name}" for name in row)
    conn.execute(f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", row)


def _update(
    conn: sqlite3.Connection, table: str, key_column: str, key: str,
    row: dict[str, Any], mutable: Sequence[str],
) -> None:
    assignments = ", ".join(f"{name} = :{name}" for name in mutable)
    params = {name: row[name] for name in mutable}
    params["_key"] = key
    conn.execute(f"UPDATE {table} SET {assignments} WHERE {key_column} = :_key", params)


def _check_immutable(
    entity: str, record_id: str, stored: Any, new_row: dict[str, Any], fields: Sequence[str]
) -> None:
    changed = [name for name in fields if stored[name] != new_row[name]]
    if changed:
        raise ImmutableFieldError(entity, record_id, changed)


class SqlitePipelineRepository(PipelineRepository):
    """Repository over an initialized ``Database``.

    Use ``SqlitePipelineRepository.open(path)`` to create, initialize and own a
    database, or pass an existing initialized ``Database`` (which the caller closes).
    """

    def __init__(self, database: Database, *, _owns_database: bool = False) -> None:
        version = database.schema_version()
        if version != LATEST_SCHEMA_VERSION:
            raise SchemaVersionError(
                f"Database schema version is {version}, expected {LATEST_SCHEMA_VERSION}; "
                "call Database.initialize() first"
            )
        self._db = database
        self._owns_database = _owns_database

    @classmethod
    def open(cls, path: str | os.PathLike[str]) -> SqlitePipelineRepository:
        """Open (and if needed create) the database at ``path`` and return a repository
        that closes it on ``close()``. Use ``":memory:"`` for an in-memory database."""
        database = Database(path).connect()
        try:
            database.initialize()
            return cls(database, _owns_database=True)
        except BaseException:
            database.close()
            raise

    def close(self) -> None:
        """Close the database if this repository opened it."""
        if self._owns_database:
            self._db.close()

    def __enter__(self) -> SqlitePipelineRepository:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # ------------------------------------------------------------------ helpers
    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        try:
            with self._db.transaction() as conn:
                yield conn
        except sqlite3.Error as exc:
            raise _translate(exc) from exc

    def _fetch_one(self, sql: str, params: Sequence[Any] = ()) -> Any:
        try:
            return self._db.connection.execute(sql, params).fetchone()
        except sqlite3.Error as exc:
            raise _translate(exc) from exc

    def _fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[Any]:
        try:
            return self._db.connection.execute(sql, params).fetchall()
        except sqlite3.Error as exc:
            raise _translate(exc) from exc

    @staticmethod
    def _require_event_for_execution(event: ExecutionEvent, execution_id: str) -> None:
        if event.execution_id != execution_id:
            raise IntegrityViolationError(
                f"Event {event.event_id!r} belongs to execution {event.execution_id!r}, "
                f"not {execution_id!r}"
            )

    @staticmethod
    def _insert_event(conn: sqlite3.Connection, event: ExecutionEvent) -> None:
        try:
            _insert(conn, "execution_events", event_to_row(event))
        except sqlite3.IntegrityError as exc:
            if getattr(exc, "sqlite_errorname", "") in _UNIQUE_CODES:
                raise DuplicateRecordError(f"Event {event.event_id!r} already exists") from exc
            raise

    # ------------------------------------------------------------- transactions
    @contextmanager
    def transaction(self) -> Iterator[None]:
        with self._write():
            yield

    # ------------------------------------------------------ pipeline executions
    def create_pipeline_execution(
        self, execution: PipelineExecution, *, definition: PipelineDefinition | None = None
    ) -> None:
        row = self._pipeline_row(execution, definition)
        with self._write() as conn:
            self._insert_pipeline(conn, execution, row)

    def get_or_create_pipeline_execution(
        self, execution: PipelineExecution, *, definition: PipelineDefinition | None = None
    ) -> tuple[PipelineExecution, bool]:
        row = self._pipeline_row(execution, definition)
        with self._write() as conn:
            if execution.idempotency_key is not None:
                existing = self._find_by_key(conn, execution.pipeline_id, execution.idempotency_key)
                if existing is not None:
                    return existing, False
            self._insert_pipeline(conn, execution, row)
        return execution, True

    @staticmethod
    def _pipeline_row(
        execution: PipelineExecution, definition: PipelineDefinition | None
    ) -> dict[str, Any]:
        row = pipeline_execution_to_row(execution)
        row["definition_snapshot"] = None
        if definition is not None:
            if (
                definition.pipeline_id != execution.pipeline_id
                or definition.pipeline_type != execution.pipeline_type
            ):
                raise IntegrityViolationError(
                    "Definition does not match the execution's pipeline_id / pipeline_type"
                )
            row["definition_snapshot"] = definition_to_text(definition)
        return row

    @staticmethod
    def _find_by_key(
        conn: sqlite3.Connection, pipeline_id: str, key: str
    ) -> PipelineExecution | None:
        found = conn.execute(
            "SELECT * FROM pipeline_executions WHERE pipeline_id = ? AND idempotency_key = ?",
            (pipeline_id, key),
        ).fetchone()
        return None if found is None else row_to_pipeline_execution(found)

    def _insert_pipeline(
        self, conn: sqlite3.Connection, execution: PipelineExecution, row: dict[str, Any]
    ) -> None:
        try:
            _insert(conn, "pipeline_executions", row)
        except sqlite3.IntegrityError as exc:
            if getattr(exc, "sqlite_errorname", "") in _UNIQUE_CODES:
                if execution.idempotency_key is not None:
                    existing = self._find_by_key(
                        conn, execution.pipeline_id, execution.idempotency_key
                    )
                    if existing is not None and existing.execution_id != execution.execution_id:
                        raise IdempotencyConflictError(
                            execution.pipeline_id, execution.idempotency_key, existing.execution_id
                        ) from exc
                raise DuplicateRecordError(
                    f"Pipeline execution {execution.execution_id!r} already exists"
                ) from exc
            raise

    def get_pipeline_execution(self, execution_id: str) -> PipelineExecution:
        row = self._fetch_one(
            "SELECT * FROM pipeline_executions WHERE execution_id = ?", (execution_id,)
        )
        if row is None:
            raise RecordNotFoundError("pipeline execution", execution_id)
        return row_to_pipeline_execution(row)

    def find_pipeline_execution_by_idempotency_key(
        self, pipeline_id: str, idempotency_key: str
    ) -> PipelineExecution | None:
        row = self._fetch_one(
            "SELECT * FROM pipeline_executions WHERE pipeline_id = ? AND idempotency_key = ?",
            (pipeline_id, idempotency_key),
        )
        return None if row is None else row_to_pipeline_execution(row)

    def list_pipeline_executions(
        self, *, pipeline_id: str | None = None, state: PipelineState | None = None
    ) -> list[PipelineExecution]:
        clauses: list[str] = []
        params: list[Any] = []
        if pipeline_id is not None:
            clauses.append("pipeline_id = ?")
            params.append(pipeline_id)
        if state is not None:
            clauses.append("state = ?")
            params.append(enum_to_text(state, PipelineState, field="state"))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self._fetch_all(
            f"SELECT * FROM pipeline_executions {where} ORDER BY created_at, rowid", params
        )
        return [row_to_pipeline_execution(r) for r in rows]

    def get_definition_snapshot(self, execution_id: str) -> PipelineDefinition | None:
        row = self._fetch_one(
            "SELECT definition_snapshot FROM pipeline_executions WHERE execution_id = ?",
            (execution_id,),
        )
        if row is None:
            raise RecordNotFoundError("pipeline execution", execution_id)
        return None if row[0] is None else definition_from_text(row[0])

    def update_pipeline_execution(
        self, execution: PipelineExecution, *, event: ExecutionEvent | None = None
    ) -> None:
        new_row = pipeline_execution_to_row(execution)
        if event is not None:
            self._require_event_for_execution(event, execution.execution_id)
        with self._write() as conn:
            stored = conn.execute(
                f"SELECT {', '.join(_PIPELINE_IMMUTABLE)} FROM pipeline_executions "
                "WHERE execution_id = ?",
                (execution.execution_id,),
            ).fetchone()
            if stored is None:
                raise RecordNotFoundError("pipeline execution", execution.execution_id)
            _check_immutable(
                "pipeline execution", execution.execution_id, stored, new_row, _PIPELINE_IMMUTABLE
            )
            _update(
                conn, "pipeline_executions", "execution_id", execution.execution_id,
                new_row, _PIPELINE_MUTABLE,
            )
            if event is not None:
                self._insert_event(conn, event)

    # --------------------------------------------------------- stage executions
    def create_stage_execution(self, stage: StageExecution) -> None:
        self.create_stage_executions([stage])

    def create_stage_executions(self, stages: Sequence[StageExecution]) -> None:
        rows = [stage_execution_to_row(stage) for stage in stages]
        with self._write() as conn:
            for row in rows:
                _insert(conn, "stage_executions", row)

    def get_stage_execution(self, stage_execution_id: str) -> StageExecution:
        row = self._fetch_one(
            "SELECT * FROM stage_executions WHERE stage_execution_id = ?", (stage_execution_id,)
        )
        if row is None:
            raise RecordNotFoundError("stage execution", stage_execution_id)
        return row_to_stage_execution(row)

    def list_stage_executions(self, execution_id: str) -> list[StageExecution]:
        rows = self._fetch_all(
            "SELECT * FROM stage_executions WHERE execution_id = ? ORDER BY rowid", (execution_id,)
        )
        return [row_to_stage_execution(r) for r in rows]

    def _update_stage(self, conn: sqlite3.Connection, stage: StageExecution) -> None:
        new_row = stage_execution_to_row(stage)
        stored = conn.execute(
            f"SELECT {', '.join(_STAGE_IMMUTABLE)} FROM stage_executions "
            "WHERE stage_execution_id = ?",
            (stage.stage_execution_id,),
        ).fetchone()
        if stored is None:
            raise RecordNotFoundError("stage execution", stage.stage_execution_id)
        _check_immutable(
            "stage execution", stage.stage_execution_id, stored, new_row, _STAGE_IMMUTABLE
        )
        _update(
            conn, "stage_executions", "stage_execution_id", stage.stage_execution_id,
            new_row, _STAGE_MUTABLE,
        )

    def update_stage_execution(
        self, stage: StageExecution, *, event: ExecutionEvent | None = None
    ) -> None:
        if event is not None:
            self._require_event_for_execution(event, stage.execution_id)
            if event.stage_execution_id != stage.stage_execution_id:
                raise IntegrityViolationError(
                    f"Event {event.event_id!r} does not reference stage "
                    f"{stage.stage_execution_id!r}"
                )
        with self._write() as conn:
            self._update_stage(conn, stage)
            if event is not None:
                self._insert_event(conn, event)

    # ------------------------------------------------------------ stage attempts
    def create_stage_attempt(
        self,
        attempt: StageAttempt,
        *,
        stage: StageExecution | None = None,
        event: ExecutionEvent | None = None,
    ) -> None:
        row = stage_attempt_to_row(attempt)
        self._require_companions(attempt, stage, event)
        with self._write() as conn:
            _insert(conn, "stage_attempts", row)  # first, so stage may reference it
            if stage is not None:
                self._update_stage(conn, stage)
            if event is not None:
                self._insert_event(conn, event)

    def get_stage_attempt(self, attempt_id: str) -> StageAttempt:
        row = self._fetch_one("SELECT * FROM stage_attempts WHERE attempt_id = ?", (attempt_id,))
        if row is None:
            raise RecordNotFoundError("stage attempt", attempt_id)
        return row_to_stage_attempt(row)

    def list_stage_attempts(self, stage_execution_id: str) -> list[StageAttempt]:
        rows = self._fetch_all(
            "SELECT * FROM stage_attempts WHERE stage_execution_id = ? ORDER BY attempt_number",
            (stage_execution_id,),
        )
        return [row_to_stage_attempt(r) for r in rows]

    def update_stage_attempt(
        self,
        attempt: StageAttempt,
        *,
        stage: StageExecution | None = None,
        event: ExecutionEvent | None = None,
    ) -> None:
        new_row = stage_attempt_to_row(attempt)
        self._require_companions(attempt, stage, event)
        with self._write() as conn:
            stored = conn.execute(
                f"SELECT {', '.join(_ATTEMPT_IMMUTABLE)} FROM stage_attempts WHERE attempt_id = ?",
                (attempt.attempt_id,),
            ).fetchone()
            if stored is None:
                raise RecordNotFoundError("stage attempt", attempt.attempt_id)
            _check_immutable("stage attempt", attempt.attempt_id, stored, new_row, _ATTEMPT_IMMUTABLE)
            _update(conn, "stage_attempts", "attempt_id", attempt.attempt_id, new_row, _ATTEMPT_MUTABLE)
            if stage is not None:
                self._update_stage(conn, stage)
            if event is not None:
                self._insert_event(conn, event)

    def _require_companions(
        self, attempt: StageAttempt, stage: StageExecution | None, event: ExecutionEvent | None
    ) -> None:
        if stage is not None and (
            stage.stage_execution_id != attempt.stage_execution_id
            or stage.execution_id != attempt.execution_id
        ):
            raise IntegrityViolationError(
                f"Stage {stage.stage_execution_id!r} is not the parent of attempt "
                f"{attempt.attempt_id!r}"
            )
        if event is not None:
            # The companion event must describe this very attempt's stage and execution,
            # and, if it names an attempt, this attempt. Checked before any write.
            self._require_event_for_execution(event, attempt.execution_id)
            if event.stage_execution_id != attempt.stage_execution_id:
                raise IntegrityViolationError(
                    f"Event {event.event_id!r} references stage {event.stage_execution_id!r}, "
                    f"not stage {attempt.stage_execution_id!r} of attempt {attempt.attempt_id!r}"
                )
            if event.attempt_id is not None and event.attempt_id != attempt.attempt_id:
                raise IntegrityViolationError(
                    f"Event {event.event_id!r} references attempt {event.attempt_id!r}, "
                    f"not attempt {attempt.attempt_id!r}"
                )

    # ---------------------------------------------------------------- artifacts
    def save_artifact_metadata(self, artifact: ArtifactMetadata) -> None:
        row = artifact_to_row(artifact)
        with self._write() as conn:
            producer = conn.execute(
                "SELECT s.stage_name FROM stage_attempts a "
                "JOIN stage_executions s ON s.stage_execution_id = a.stage_execution_id "
                "WHERE a.attempt_id = ?",
                (artifact.attempt_id,),
            ).fetchone()
            if producer is not None and producer[0] != artifact.producing_stage:
                raise IntegrityViolationError(
                    f"Attempt {artifact.attempt_id!r} belongs to stage {producer[0]!r}, not "
                    f"{artifact.producing_stage!r}"
                )
            try:
                _insert(conn, "artifact_metadata", row)
            except sqlite3.IntegrityError as exc:
                if getattr(exc, "sqlite_errorname", "") in _UNIQUE_CODES:
                    raise DuplicateRecordError(
                        f"Artifact {artifact.artifact_id!r} already exists"
                    ) from exc
                raise

    def get_artifact_metadata(self, artifact_id: str) -> ArtifactMetadata:
        row = self._fetch_one("SELECT * FROM artifact_metadata WHERE artifact_id = ?", (artifact_id,))
        if row is None:
            raise RecordNotFoundError("artifact metadata", artifact_id)
        return row_to_artifact(row)

    def list_artifacts(
        self,
        execution_id: str,
        *,
        producing_stage: str | None = None,
        artifact_type: str | None = None,
    ) -> list[ArtifactMetadata]:
        clauses = ["execution_id = ?"]
        params: list[Any] = [execution_id]
        if producing_stage is not None:
            clauses.append("producing_stage = ?")
            params.append(producing_stage)
        if artifact_type is not None:
            clauses.append("artifact_type = ?")
            params.append(artifact_type)
        rows = self._fetch_all(
            f"SELECT * FROM artifact_metadata WHERE {' AND '.join(clauses)} "
            "ORDER BY created_at, rowid",
            params,
        )
        return [row_to_artifact(r) for r in rows]

    # ------------------------------------------------------------------- events
    def record_event(self, event: ExecutionEvent) -> None:
        with self._write() as conn:
            self._insert_event(conn, event)

    def list_events(
        self,
        execution_id: str,
        *,
        stage_execution_id: str | None = None,
        attempt_id: str | None = None,
    ) -> list[ExecutionEvent]:
        clauses = ["execution_id = ?"]
        params: list[Any] = [execution_id]
        if stage_execution_id is not None:
            clauses.append("stage_execution_id = ?")
            params.append(stage_execution_id)
        if attempt_id is not None:
            clauses.append("attempt_id = ?")
            params.append(attempt_id)
        rows = self._fetch_all(
            f"SELECT * FROM execution_events WHERE {' AND '.join(clauses)} "
            "ORDER BY occurred_at, sequence",
            params,
        )
        return [row_to_event(r) for r in rows]
