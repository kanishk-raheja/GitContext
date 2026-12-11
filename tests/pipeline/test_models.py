"""Tests for definitions, execution records, error info and artifact metadata."""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone

import pytest

from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.core.definitions import PipelineDefinition, PipelineType, StageDefinition
from gitcontext.pipeline.core.errors import InvalidDefinitionError
from gitcontext.pipeline.execution.models import ErrorInfo, PipelineExecution, StageAttempt, StageExecution
from gitcontext.pipeline.state.states import PipelineState, StageState

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TestDefinitions:
    def test_stage_idempotency_defaults_to_false(self):
        # Idempotency must be declared explicitly; the safe assumption is False.
        assert StageDefinition("parse").idempotent is False

    def test_explicit_idempotent_true_is_accepted(self):
        assert StageDefinition("parse", idempotent=True).idempotent is True

    def test_explicit_idempotent_false_is_accepted(self):
        assert StageDefinition("push", idempotent=False).idempotent is False

    @pytest.mark.parametrize("bad", [1, 0, "true", "False", None, 1.0, [], object()])
    def test_non_boolean_idempotent_rejected(self, bad):
        with pytest.raises(InvalidDefinitionError, match="idempotent must be a bool"):
            StageDefinition("parse", idempotent=bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", ["", " ", "1abc", "has space", "bad/name"])
    def test_invalid_stage_names_rejected(self, bad):
        with pytest.raises(InvalidDefinitionError):
            StageDefinition(bad)

    def test_duplicate_stage_names_rejected(self):
        with pytest.raises(InvalidDefinitionError, match="Duplicate"):
            PipelineDefinition(
                "p", PipelineType.INBOUND, (StageDefinition("a"), StageDefinition("a"))
            )

    def test_invalid_pipeline_id_and_version_rejected(self):
        with pytest.raises(InvalidDefinitionError):
            PipelineDefinition("bad id", PipelineType.INBOUND)
        with pytest.raises(InvalidDefinitionError):
            PipelineDefinition("p", PipelineType.INBOUND, version=0)

    def test_stages_normalised_to_tuple_and_order_preserved(self):
        d = PipelineDefinition(
            "p", PipelineType.OUTBOUND, [StageDefinition("b"), StageDefinition("a")]
        )
        assert isinstance(d.stages, tuple)
        assert d.stage_names == ("b", "a")

    def test_placeholder_definition_with_no_stages_is_allowed(self):
        assert PipelineDefinition("sync", PipelineType.SYNCHRONIZATION).stages == ()

    def test_definitions_are_immutable(self):
        with pytest.raises(dataclasses.FrozenInstanceError):
            StageDefinition("a").name = "b"  # type: ignore[misc]

    def test_all_pipeline_types_exist(self):
        assert {t.value for t in PipelineType} == {"inbound", "outbound", "synchronization"}


class TestErrorInfo:
    def test_from_exception_captures_type_message_and_traceback(self):
        try:
            raise TimeoutError("slow")
        except TimeoutError as exc:
            info = ErrorInfo.from_exception(exc, retryable=True)
        assert info.error_type == "TimeoutError"
        assert info.message == "slow"
        assert info.retryable is True
        assert info.details and "Traceback" in info.details

    def test_custom_exception_type_is_module_qualified(self):
        class Boom(Exception):
            pass

        info = ErrorInfo.from_exception(Boom("x"), retryable=False)
        assert info.error_type.endswith("Boom")
        assert "." in info.error_type


class TestExecutionRecords:
    def test_negative_counts_rejected(self):
        with pytest.raises(ValueError):
            PipelineExecution("e", "p", PipelineType.INBOUND, PipelineState.PENDING, NOW, NOW, retry_count=-1)
        with pytest.raises(ValueError):
            StageExecution("s", "e", "a", StageState.PENDING, NOW, NOW, attempt_count=-1)

    def test_required_ids(self):
        with pytest.raises(ValueError):
            PipelineExecution("", "p", PipelineType.INBOUND, PipelineState.PENDING, NOW, NOW)
        with pytest.raises(ValueError):
            StageExecution("s", "e", "", StageState.PENDING, NOW, NOW)

    def test_artifact_id_lists_normalised_to_tuples(self):
        s = StageExecution(
            "s", "e", "a", StageState.PENDING, NOW, NOW,
            input_artifact_ids=["x"], output_artifact_ids=["y"],
        )
        assert s.input_artifact_ids == ("x",) and s.output_artifact_ids == ("y",)


class TestStageAttempt:
    def _make(self, **overrides):
        base = dict(
            attempt_id="att-1", stage_execution_id="se-1", execution_id="e-1",
            attempt_number=1, status=StageState.RUNNING, started_at=NOW,
        )
        base.update(overrides)
        return StageAttempt(**base)

    def test_minimal_attempt_has_sensible_defaults(self):
        a = self._make()
        assert a.completed_at is None and a.error is None
        assert a.input_artifact_ids == () and a.output_artifact_ids == ()

    def test_full_attempt(self):
        err = ErrorInfo("TimeoutError", "slow", retryable=True)
        a = self._make(
            status=StageState.FAILED, completed_at=NOW + timedelta(seconds=5), error=err,
            input_artifact_ids=("in-1",), output_artifact_ids=("out-1", "out-2"),
        )
        assert a.error == err and a.status is StageState.FAILED
        assert a.output_artifact_ids == ("out-1", "out-2")

    @pytest.mark.parametrize("field", ["attempt_id", "stage_execution_id", "execution_id"])
    @pytest.mark.parametrize("bad", ["", "   "])
    def test_required_ids_cannot_be_empty(self, field, bad):
        with pytest.raises(ValueError, match=field):
            self._make(**{field: bad})

    @pytest.mark.parametrize("bad", [0, -1, True, 1.5, "1", None])
    def test_attempt_number_must_be_positive_integer(self, bad):
        with pytest.raises(ValueError, match="attempt_number"):
            self._make(attempt_number=bad)

    def test_completed_at_cannot_precede_started_at(self):
        with pytest.raises(ValueError, match="cannot precede"):
            self._make(completed_at=NOW - timedelta(seconds=1))

    def test_completed_at_equal_to_started_at_is_allowed(self):
        assert self._make(completed_at=NOW).completed_at == NOW

    def test_mixed_naive_and_aware_timestamps_rejected(self):
        with pytest.raises(ValueError, match="timezone-aware"):
            self._make(completed_at=datetime(2026, 1, 2))

    def test_status_must_be_a_stage_state(self):
        with pytest.raises(ValueError, match="status"):
            self._make(status="RUNNING")

    def test_artifact_ids_are_normalised_to_immutable_tuples(self):
        a = self._make(input_artifact_ids=["i1"], output_artifact_ids=["o1"])
        assert isinstance(a.input_artifact_ids, tuple) and a.input_artifact_ids == ("i1",)
        assert isinstance(a.output_artifact_ids, tuple) and a.output_artifact_ids == ("o1",)

    def test_attempt_is_immutable(self):
        a = self._make()
        with pytest.raises(dataclasses.FrozenInstanceError):
            a.status = StageState.COMPLETED  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            a.attempt_number = 2  # type: ignore[misc]

    def test_attempts_of_one_stage_are_independent_records(self):
        first = self._make(attempt_id="att-1", attempt_number=1, status=StageState.FAILED,
                           completed_at=NOW + timedelta(seconds=1),
                           error=ErrorInfo("TimeoutError", "slow", retryable=True))
        second = self._make(attempt_id="att-2", attempt_number=2)
        assert first.stage_execution_id == second.stage_execution_id
        assert first.attempt_id != second.attempt_id
        assert first.error is not None and second.error is None  # separate lifecycles

    def test_exported_from_execution_package(self):
        import gitcontext.pipeline.execution as execution

        assert execution.StageAttempt is StageAttempt
        assert {"ErrorInfo", "PipelineExecution", "StageAttempt", "StageExecution"} <= set(execution.__all__)
        assert execution.StageExecution is StageExecution


class TestArtifactMetadata:
    def _make(self, **overrides):
        base = dict(
            artifact_id="a1", execution_id="e1", artifact_type="test_report",
            storage_ref="fs://e1/a1", producing_stage="run_tests", attempt_id="att1",
            created_at=NOW,
        )
        base.update(overrides)
        return ArtifactMetadata(**base)

    def test_holds_all_required_fields(self):
        a = self._make(metadata={"k": "v"}, size_bytes=10, checksum_sha256="ab" * 32)
        assert (a.artifact_id, a.execution_id, a.producing_stage) == ("a1", "e1", "run_tests")
        assert a.metadata == {"k": "v"}

    def test_required_fields_enforced(self):
        for field in ("artifact_id", "execution_id", "artifact_type", "storage_ref",
                      "producing_stage", "attempt_id"):
            with pytest.raises(ValueError):
                self._make(**{field: ""})

    def test_negative_size_rejected(self):
        with pytest.raises(ValueError):
            self._make(size_bytes=-1)

    def test_immutable(self):
        with pytest.raises(dataclasses.FrozenInstanceError):
            self._make().artifact_id = "x"  # type: ignore[misc]
