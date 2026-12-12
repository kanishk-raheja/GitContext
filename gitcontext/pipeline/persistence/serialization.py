"""Model <-> database row mapping and value (de)serialization.

Rules:
    * Enums are stored as their string ``value`` and validated on load.
    * Datetimes must be timezone-aware. They are stored as UTC ISO-8601 text with
      microseconds, a fixed-width format that also sorts chronologically as text.
      Loaded values are timezone-aware UTC datetimes (equal to the originals).
    * Structured data is JSON only (no pickle). Only JSON-compatible values are
      accepted: None, bool, int, finite float, str, list/tuple, and str-keyed mappings.
      Tuples come back as lists.
    * Stored data is validated on load. Anything malformed raises SerializationError.

This module knows about rows (mappings of column name to value) but not about SQL.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from enum import Enum
from typing import Any, TypeVar

from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.core.definitions import PipelineDefinition, PipelineType, StageDefinition
from gitcontext.pipeline.core.errors import InvalidDefinitionError
from gitcontext.pipeline.execution.models import (
    ErrorInfo,
    PipelineExecution,
    StageAttempt,
    StageExecution,
)
from gitcontext.pipeline.observability.models import ExecutionEvent
from gitcontext.pipeline.persistence.errors import SerializationError
from gitcontext.pipeline.state.states import PipelineState, StageState

E = TypeVar("E", bound=Enum)

_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00$")
_ERROR_KEYS = frozenset({"error_type", "message", "retryable", "details"})


# --------------------------------------------------------------------- datetimes
def datetime_to_text(value: datetime, *, field: str = "datetime") -> str:
    if not isinstance(value, datetime):
        raise SerializationError(f"{field}: expected datetime, got {type(value).__name__}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise SerializationError(f"{field}: naive datetimes are not accepted, use a timezone-aware value")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def datetime_from_text(text: Any, *, field: str = "datetime") -> datetime:
    if not isinstance(text, str) or not _TIMESTAMP_RE.match(text):
        raise SerializationError(f"{field}: malformed stored timestamp {text!r}")
    try:
        return datetime.fromisoformat(text)
    except ValueError as exc:
        raise SerializationError(f"{field}: malformed stored timestamp {text!r}") from exc


def _opt_dt_to_text(value: datetime | None, field: str) -> str | None:
    return None if value is None else datetime_to_text(value, field=field)


def _opt_dt_from_text(text: Any, field: str) -> datetime | None:
    return None if text is None else datetime_from_text(text, field=field)


# ------------------------------------------------------------------------- enums
def enum_to_text(value: Enum, enum_cls: type[E], *, field: str) -> str:
    if not isinstance(value, enum_cls):
        raise SerializationError(f"{field}: expected {enum_cls.__name__}, got {value!r}")
    return str(value.value)


def enum_from_text(enum_cls: type[E], text: Any, *, field: str) -> E:
    if not isinstance(text, str):
        raise SerializationError(f"{field}: malformed stored {enum_cls.__name__} {text!r}")
    try:
        return enum_cls(text)
    except ValueError as exc:
        raise SerializationError(f"{field}: unknown {enum_cls.__name__} value {text!r}") from exc


# -------------------------------------------------------------------------- JSON
def _to_plain(value: Any, path: str) -> Any:
    if value is None or isinstance(value, (bool, str, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SerializationError(f"{path}: non-finite float is not allowed in JSON data")
        return value
    if isinstance(value, (list, tuple)):
        return [_to_plain(item, f"{path}[{i}]") for i, item in enumerate(value)]
    if isinstance(value, Mapping):
        plain: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise SerializationError(f"{path}: mapping keys must be strings, got {key!r}")
            plain[key] = _to_plain(item, f"{path}.{key}")
        return plain
    raise SerializationError(f"{path}: value of type {type(value).__name__} is not JSON-serializable")


def dumps_json(value: Any, *, field: str) -> str:
    return json.dumps(
        _to_plain(value, field), sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    )


def _reject_constant(name: str) -> Any:
    raise ValueError(f"invalid JSON constant {name}")


def loads_json(text: Any, *, field: str, expect: type) -> Any:
    if not isinstance(text, str):
        raise SerializationError(f"{field}: stored JSON must be text, got {type(text).__name__}")
    try:
        value = json.loads(text, parse_constant=_reject_constant)
    except ValueError as exc:
        raise SerializationError(f"{field}: stored JSON is malformed ({exc})") from exc
    if not isinstance(value, expect):
        raise SerializationError(
            f"{field}: stored JSON must be a {expect.__name__}, got {type(value).__name__}"
        )
    return value


# --------------------------------------------------------------------- ErrorInfo
def error_to_text(error: ErrorInfo | None, *, field: str = "error") -> str | None:
    if error is None:
        return None
    return dumps_json(
        {
            "error_type": error.error_type,
            "message": error.message,
            "retryable": error.retryable,
            "details": error.details,
        },
        field=field,
    )


def error_from_text(text: Any, *, field: str = "error") -> ErrorInfo | None:
    if text is None:
        return None
    data = loads_json(text, field=field, expect=dict)
    if set(data) != _ERROR_KEYS:
        raise SerializationError(f"{field}: stored error has unexpected keys {sorted(data)}")
    if not isinstance(data["error_type"], str) or not isinstance(data["message"], str):
        raise SerializationError(f"{field}: error_type and message must be strings")
    if not isinstance(data["retryable"], bool):
        raise SerializationError(f"{field}: retryable must be a boolean")
    if data["details"] is not None and not isinstance(data["details"], str):
        raise SerializationError(f"{field}: details must be a string or null")
    return ErrorInfo(
        error_type=data["error_type"], message=data["message"],
        retryable=data["retryable"], details=data["details"],
    )


# ------------------------------------------------------------ id lists / metadata
def ids_to_text(ids: Sequence[str], *, field: str) -> str:
    for item in ids:
        if not isinstance(item, str) or not item:
            raise SerializationError(f"{field}: artifact ids must be non-empty strings, got {item!r}")
    return dumps_json(list(ids), field=field)


def ids_from_text(text: Any, *, field: str) -> tuple[str, ...]:
    data = loads_json(text, field=field, expect=list)
    for item in data:
        if not isinstance(item, str) or not item:
            raise SerializationError(f"{field}: stored artifact ids must be non-empty strings")
    return tuple(data)


def metadata_to_text(metadata: Mapping[str, Any], *, field: str) -> str:
    if not isinstance(metadata, Mapping):
        raise SerializationError(f"{field}: expected a mapping, got {type(metadata).__name__}")
    return dumps_json(metadata, field=field)


def metadata_from_text(text: Any, *, field: str) -> dict[str, Any]:
    return loads_json(text, field=field, expect=dict)


def _int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise SerializationError(f"{field}: stored value must be an integer, got {value!r}")
    return value


def _opt_str(value: Any, field: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise SerializationError(f"{field}: stored value must be text or null, got {value!r}")
    return value


# ----------------------------------------------------------- definition snapshot
def definition_to_text(definition: PipelineDefinition) -> str:
    return dumps_json(
        {
            "pipeline_id": definition.pipeline_id,
            "pipeline_type": enum_to_text(definition.pipeline_type, PipelineType, field="pipeline_type"),
            "version": definition.version,
            "description": definition.description,
            "stages": [
                {"name": s.name, "description": s.description, "idempotent": s.idempotent}
                for s in definition.stages
            ],
        },
        field="definition_snapshot",
    )


def definition_from_text(text: Any) -> PipelineDefinition:
    data = loads_json(text, field="definition_snapshot", expect=dict)
    try:
        stages = tuple(
            StageDefinition(name=s["name"], description=s["description"], idempotent=s["idempotent"])
            for s in data["stages"]
        )
        return PipelineDefinition(
            pipeline_id=data["pipeline_id"],
            pipeline_type=enum_from_text(PipelineType, data["pipeline_type"], field="pipeline_type"),
            stages=stages,
            version=data["version"],
            description=data["description"],
        )
    except (KeyError, TypeError, InvalidDefinitionError) as exc:
        raise SerializationError(f"definition_snapshot: malformed stored definition ({exc!r})") from exc


# ----------------------------------------------------------------- row guard util
@contextmanager
def _guard(entity: str, record_id: Any) -> Iterator[None]:
    """Convert any failure while hydrating a row into a SerializationError."""
    try:
        yield
    except SerializationError as exc:
        raise SerializationError(f"Malformed stored {entity} {record_id!r}: {exc}") from exc
    except (ValueError, TypeError, KeyError, IndexError) as exc:
        raise SerializationError(f"Malformed stored {entity} {record_id!r}: {exc!r}") from exc


# --------------------------------------------------------------- pipeline execution
def pipeline_execution_to_row(e: PipelineExecution) -> dict[str, Any]:
    return {
        "execution_id": e.execution_id,
        "pipeline_id": e.pipeline_id,
        "pipeline_type": enum_to_text(e.pipeline_type, PipelineType, field="pipeline_type"),
        "state": enum_to_text(e.state, PipelineState, field="state"),
        "repository_id": e.repository_id,
        "idempotency_key": e.idempotency_key,
        "current_stage": e.current_stage,
        "retry_count": e.retry_count,
        "last_error": error_to_text(e.last_error, field="last_error"),
        "status_reason": e.status_reason,
        "created_at": datetime_to_text(e.created_at, field="created_at"),
        "updated_at": datetime_to_text(e.updated_at, field="updated_at"),
        "started_at": _opt_dt_to_text(e.started_at, "started_at"),
        "completed_at": _opt_dt_to_text(e.completed_at, "completed_at"),
    }


def row_to_pipeline_execution(row: Any) -> PipelineExecution:
    with _guard("pipeline execution", row["execution_id"]):
        return PipelineExecution(
            execution_id=row["execution_id"],
            pipeline_id=row["pipeline_id"],
            pipeline_type=enum_from_text(PipelineType, row["pipeline_type"], field="pipeline_type"),
            state=enum_from_text(PipelineState, row["state"], field="state"),
            created_at=datetime_from_text(row["created_at"], field="created_at"),
            updated_at=datetime_from_text(row["updated_at"], field="updated_at"),
            repository_id=_opt_str(row["repository_id"], "repository_id"),
            idempotency_key=_opt_str(row["idempotency_key"], "idempotency_key"),
            current_stage=_opt_str(row["current_stage"], "current_stage"),
            started_at=_opt_dt_from_text(row["started_at"], "started_at"),
            completed_at=_opt_dt_from_text(row["completed_at"], "completed_at"),
            retry_count=_int(row["retry_count"], "retry_count"),
            last_error=error_from_text(row["last_error"], field="last_error"),
            status_reason=_opt_str(row["status_reason"], "status_reason"),
        )


# ----------------------------------------------------------------- stage execution
def stage_execution_to_row(s: StageExecution) -> dict[str, Any]:
    return {
        "stage_execution_id": s.stage_execution_id,
        "execution_id": s.execution_id,
        "stage_name": s.stage_name,
        "state": enum_to_text(s.state, StageState, field="state"),
        "attempt_count": s.attempt_count,
        "current_attempt_id": s.current_attempt_id,
        "last_error": error_to_text(s.last_error, field="last_error"),
        "status_reason": s.status_reason,
        "input_artifact_ids": ids_to_text(s.input_artifact_ids, field="input_artifact_ids"),
        "output_artifact_ids": ids_to_text(s.output_artifact_ids, field="output_artifact_ids"),
        "created_at": datetime_to_text(s.created_at, field="created_at"),
        "updated_at": datetime_to_text(s.updated_at, field="updated_at"),
        "started_at": _opt_dt_to_text(s.started_at, "started_at"),
        "completed_at": _opt_dt_to_text(s.completed_at, "completed_at"),
    }


def row_to_stage_execution(row: Any) -> StageExecution:
    with _guard("stage execution", row["stage_execution_id"]):
        return StageExecution(
            stage_execution_id=row["stage_execution_id"],
            execution_id=row["execution_id"],
            stage_name=row["stage_name"],
            state=enum_from_text(StageState, row["state"], field="state"),
            created_at=datetime_from_text(row["created_at"], field="created_at"),
            updated_at=datetime_from_text(row["updated_at"], field="updated_at"),
            attempt_count=_int(row["attempt_count"], "attempt_count"),
            current_attempt_id=_opt_str(row["current_attempt_id"], "current_attempt_id"),
            started_at=_opt_dt_from_text(row["started_at"], "started_at"),
            completed_at=_opt_dt_from_text(row["completed_at"], "completed_at"),
            last_error=error_from_text(row["last_error"], field="last_error"),
            status_reason=_opt_str(row["status_reason"], "status_reason"),
            input_artifact_ids=ids_from_text(row["input_artifact_ids"], field="input_artifact_ids"),
            output_artifact_ids=ids_from_text(row["output_artifact_ids"], field="output_artifact_ids"),
        )


# ------------------------------------------------------------------- stage attempt
def stage_attempt_to_row(a: StageAttempt) -> dict[str, Any]:
    return {
        "attempt_id": a.attempt_id,
        "stage_execution_id": a.stage_execution_id,
        "execution_id": a.execution_id,
        "attempt_number": a.attempt_number,
        "status": enum_to_text(a.status, StageState, field="status"),
        "started_at": datetime_to_text(a.started_at, field="started_at"),
        "completed_at": _opt_dt_to_text(a.completed_at, "completed_at"),
        "error": error_to_text(a.error, field="error"),
        "input_artifact_ids": ids_to_text(a.input_artifact_ids, field="input_artifact_ids"),
        "output_artifact_ids": ids_to_text(a.output_artifact_ids, field="output_artifact_ids"),
    }


def row_to_stage_attempt(row: Any) -> StageAttempt:
    with _guard("stage attempt", row["attempt_id"]):
        return StageAttempt(
            attempt_id=row["attempt_id"],
            stage_execution_id=row["stage_execution_id"],
            execution_id=row["execution_id"],
            attempt_number=_int(row["attempt_number"], "attempt_number"),
            status=enum_from_text(StageState, row["status"], field="status"),
            started_at=datetime_from_text(row["started_at"], field="started_at"),
            completed_at=_opt_dt_from_text(row["completed_at"], "completed_at"),
            error=error_from_text(row["error"], field="error"),
            input_artifact_ids=ids_from_text(row["input_artifact_ids"], field="input_artifact_ids"),
            output_artifact_ids=ids_from_text(row["output_artifact_ids"], field="output_artifact_ids"),
        )


# ----------------------------------------------------------------------- artifacts
def artifact_to_row(a: ArtifactMetadata) -> dict[str, Any]:
    return {
        "artifact_id": a.artifact_id,
        "execution_id": a.execution_id,
        "producing_stage": a.producing_stage,
        "attempt_id": a.attempt_id,
        "artifact_type": a.artifact_type,
        "storage_ref": a.storage_ref,
        "size_bytes": a.size_bytes,
        "checksum_sha256": a.checksum_sha256,
        "metadata": metadata_to_text(a.metadata, field="metadata"),
        "created_at": datetime_to_text(a.created_at, field="created_at"),
    }


def row_to_artifact(row: Any) -> ArtifactMetadata:
    with _guard("artifact metadata", row["artifact_id"]):
        size = row["size_bytes"]
        return ArtifactMetadata(
            artifact_id=row["artifact_id"],
            execution_id=row["execution_id"],
            artifact_type=row["artifact_type"],
            storage_ref=row["storage_ref"],
            producing_stage=row["producing_stage"],
            attempt_id=row["attempt_id"],
            created_at=datetime_from_text(row["created_at"], field="created_at"),
            metadata=metadata_from_text(row["metadata"], field="metadata"),
            size_bytes=None if size is None else _int(size, "size_bytes"),
            checksum_sha256=_opt_str(row["checksum_sha256"], "checksum_sha256"),
        )


# ------------------------------------------------------------------------- events
def event_to_row(ev: ExecutionEvent) -> dict[str, Any]:
    return {
        "event_id": ev.event_id,
        "execution_id": ev.execution_id,
        "stage_execution_id": ev.stage_execution_id,
        "attempt_id": ev.attempt_id,
        "event_type": ev.event_type,
        "previous_state": ev.previous_state,
        "new_state": ev.new_state,
        "occurred_at": datetime_to_text(ev.occurred_at, field="occurred_at"),
        "data": metadata_to_text(ev.data, field="data"),
    }


def row_to_event(row: Any) -> ExecutionEvent:
    with _guard("execution event", row["event_id"]):
        return ExecutionEvent(
            event_id=row["event_id"],
            execution_id=row["execution_id"],
            event_type=row["event_type"],
            occurred_at=datetime_from_text(row["occurred_at"], field="occurred_at"),
            stage_execution_id=_opt_str(row["stage_execution_id"], "stage_execution_id"),
            attempt_id=_opt_str(row["attempt_id"], "attempt_id"),
            previous_state=_opt_str(row["previous_state"], "previous_state"),
            new_state=_opt_str(row["new_state"], "new_state"),
            data=metadata_from_text(row["data"], field="data"),
        )
