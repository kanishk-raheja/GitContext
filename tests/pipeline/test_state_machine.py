"""State machine tests (required test #7: invalid state transitions) plus guards."""

from __future__ import annotations

import dataclasses
import itertools

import pytest

from gitcontext.pipeline.core.errors import InvalidStateTransition, MissingTransitionContext
from gitcontext.pipeline.state.states import PipelineState as P
from gitcontext.pipeline.state.states import StageState as S

# Expected table, written out independently of the implementation on purpose.
EXPECTED = {
    "PENDING": {"RUNNING", "CANCELLED"},
    "RUNNING": {"COMPLETED", "FAILED", "RETRYING", "PAUSED", "CANCELLED"},
    "RETRYING": {"RUNNING", "FAILED", "PAUSED", "CANCELLED"},
    "PAUSED": {"RUNNING", "CANCELLED"},
    "FAILED": {"RETRYING"},
    "COMPLETED": set(),
    "CANCELLED": set(),
}

PAIRS = list(itertools.product([s.value for s in P], repeat=2))


@pytest.fixture
def pipeline(manager, definition):
    return manager.new_pipeline_execution(definition)


@pytest.fixture
def stage(manager, definition, pipeline):
    return manager.new_stage_executions(definition, pipeline.execution_id)[0]


def _ctx(current, target, retryable_error):
    """Context satisfying every guard, so only the table decides the outcome.

    FAILED -> RETRYING is validated against the recorded error only and rejects a
    caller-supplied one, so no error is passed for that pair.
    """
    ctx = dict(reason="because")
    if not (current == "FAILED" and target == "RETRYING"):
        ctx["error"] = retryable_error
    return ctx


class TestTransitionTable:
    def test_enums_have_the_required_states(self):
        required = {"PENDING", "RUNNING", "COMPLETED", "FAILED", "RETRYING", "CANCELLED", "PAUSED"}
        assert {s.value for s in P} == required
        assert {s.value for s in S} == required

    @pytest.mark.parametrize("current,target", PAIRS)
    def test_pipeline_every_pair(self, manager, pipeline, retryable_error, current, target):
        execution = dataclasses.replace(
            pipeline, state=P(current),
            last_error=retryable_error if current == "FAILED" else None,
        )
        if target in EXPECTED[current]:
            result = manager.transition_pipeline(execution, P(target), **_ctx(current, target, retryable_error))
            assert result.state is P(target)
            assert manager.can_transition_pipeline(execution, P(target), **_ctx(current, target, retryable_error))
        else:
            with pytest.raises(InvalidStateTransition) as info:
                manager.transition_pipeline(execution, P(target), **_ctx(current, target, retryable_error))
            assert info.value.current is P(current) and info.value.target is P(target)
            assert not manager.can_transition_pipeline(execution, P(target), **_ctx(current, target, retryable_error))

    @pytest.mark.parametrize("current,target", PAIRS)
    def test_stage_every_pair(self, manager, stage, retryable_error, current, target):
        record = dataclasses.replace(
            stage, state=S(current),
            last_error=retryable_error if current == "FAILED" else None,
        )
        if target in EXPECTED[current]:
            assert manager.transition_stage(record, S(target), **_ctx(current, target, retryable_error)).state is S(target)
        else:
            with pytest.raises(InvalidStateTransition):
                manager.transition_stage(record, S(target), **_ctx(current, target, retryable_error))

    @pytest.mark.parametrize("final", ["COMPLETED", "CANCELLED"])
    def test_final_states_have_no_way_out(self, manager, pipeline, retryable_error, final):
        execution = dataclasses.replace(pipeline, state=P(final))
        assert manager.allowed_pipeline_targets(P(final)) == frozenset()
        for target in P:
            assert not manager.can_transition_pipeline(
                execution, target, **_ctx(final, target.value, retryable_error)
            )

    def test_terminal_helpers(self, manager):
        assert manager.is_pipeline_terminal(P.FAILED)
        assert manager.is_pipeline_terminal(P.COMPLETED)
        assert manager.is_pipeline_terminal(P.CANCELLED)
        assert not manager.is_pipeline_terminal(P.PAUSED)
        assert not manager.is_pipeline_terminal(P.RUNNING)
        assert manager.is_stage_terminal(S.FAILED)
        assert not manager.is_stage_terminal(S.PAUSED)

    def test_failed_and_paused_are_distinct(self, manager):
        assert P.FAILED != P.PAUSED
        # Only PAUSED can resume directly; FAILED can only go through RETRYING.
        assert P.RUNNING in manager.allowed_pipeline_targets(P.PAUSED)
        assert P.RUNNING not in manager.allowed_pipeline_targets(P.FAILED)
        assert P.PAUSED not in manager.allowed_pipeline_targets(P.FAILED)
        assert P.FAILED not in manager.allowed_pipeline_targets(P.PAUSED)

    def test_cannot_skip_running(self, manager, pipeline):
        with pytest.raises(InvalidStateTransition):
            manager.transition_pipeline(pipeline, P.COMPLETED)

    def test_error_message_names_both_states(self, manager, pipeline):
        with pytest.raises(InvalidStateTransition, match=r"PENDING -> COMPLETED"):
            manager.transition_pipeline(pipeline, P.COMPLETED)


class TestGuards:
    def _running(self, manager, pipeline):
        return manager.transition_pipeline(pipeline, P.RUNNING)

    def test_failed_requires_error(self, manager, pipeline):
        with pytest.raises(MissingTransitionContext):
            manager.transition_pipeline(self._running(manager, pipeline), P.FAILED)

    def test_failed_records_error(self, manager, pipeline, fatal_error):
        failed = manager.transition_pipeline(self._running(manager, pipeline), P.FAILED, error=fatal_error)
        assert failed.last_error == fatal_error and failed.completed_at is not None

    def test_paused_requires_reason(self, manager, pipeline):
        running = self._running(manager, pipeline)
        for bad in (None, "", "   "):
            with pytest.raises(MissingTransitionContext):
                manager.transition_pipeline(running, P.PAUSED, reason=bad)

    def test_paused_records_reason_and_clears_on_resume(self, manager, pipeline):
        paused = manager.transition_pipeline(self._running(manager, pipeline), P.PAUSED, reason="uncertain side effect")
        assert paused.status_reason == "uncertain side effect"
        assert manager.transition_pipeline(paused, P.RUNNING).status_reason is None

    def test_retrying_requires_error(self, manager, pipeline):
        with pytest.raises(MissingTransitionContext):
            manager.transition_pipeline(self._running(manager, pipeline), P.RETRYING)

    def test_retrying_rejects_non_retryable_error(self, manager, pipeline, fatal_error):
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_pipeline(self._running(manager, pipeline), P.RETRYING, error=fatal_error)

    def test_failed_to_retrying_allowed_when_error_retryable(self, manager, pipeline, retryable_error):
        failed = manager.transition_pipeline(self._running(manager, pipeline), P.FAILED, error=retryable_error)
        retrying = manager.transition_pipeline(failed, P.RETRYING)
        assert retrying.state is P.RETRYING and retrying.completed_at is None

    def test_failed_to_retrying_rejected_when_error_not_retryable(self, manager, pipeline, fatal_error):
        failed = manager.transition_pipeline(self._running(manager, pipeline), P.FAILED, error=fatal_error)
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_pipeline(failed, P.RETRYING)
        assert not manager.can_transition_pipeline(failed, P.RETRYING)

    def test_failed_to_retrying_without_recorded_error_rejected(self, manager, pipeline):
        orphan = dataclasses.replace(pipeline, state=P.FAILED, last_error=None)
        with pytest.raises(MissingTransitionContext):
            manager.transition_pipeline(orphan, P.RETRYING)

    def test_failed_stage_same_guards(self, manager, stage, fatal_error, retryable_error):
        running = manager.transition_stage(stage, S.RUNNING)
        with pytest.raises(MissingTransitionContext):
            manager.transition_stage(running, S.FAILED)
        with pytest.raises(InvalidStateTransition):
            manager.transition_stage(running, S.RETRYING, error=fatal_error)
        assert manager.transition_stage(running, S.RETRYING, error=retryable_error).state is S.RETRYING


class TestTransitionEffects:
    def test_transitions_do_not_mutate_input(self, manager, pipeline):
        before = dataclasses.replace(pipeline)
        manager.transition_pipeline(pipeline, P.RUNNING)
        assert pipeline == before

    def test_started_at_set_once_and_survives_retry(self, manager, pipeline, retryable_error):
        running = manager.transition_pipeline(pipeline, P.RUNNING)
        first_start = running.started_at
        assert first_start is not None
        retrying = manager.transition_pipeline(running, P.RETRYING, error=retryable_error)
        again = manager.transition_pipeline(retrying, P.RUNNING)
        assert again.started_at == first_start

    def test_updated_at_advances(self, manager, pipeline):
        assert manager.transition_pipeline(pipeline, P.RUNNING).updated_at > pipeline.updated_at

    def test_completed_at_set_on_every_terminal_state(self, manager, pipeline, fatal_error):
        running = manager.transition_pipeline(pipeline, P.RUNNING)
        assert manager.transition_pipeline(running, P.COMPLETED).completed_at is not None
        assert manager.transition_pipeline(running, P.CANCELLED).completed_at is not None
        assert manager.transition_pipeline(running, P.FAILED, error=fatal_error).completed_at is not None
        assert running.completed_at is None

    def test_retry_count_increments_only_when_entering_retrying(self, manager, pipeline, retryable_error):
        e = manager.transition_pipeline(pipeline, P.RUNNING)
        assert e.retry_count == 0
        e = manager.transition_pipeline(e, P.RETRYING, error=retryable_error)
        assert e.retry_count == 1
        e = manager.transition_pipeline(e, P.RUNNING)
        e = manager.transition_pipeline(e, P.RETRYING, error=retryable_error)
        assert e.retry_count == 2
        e = manager.transition_pipeline(e, P.RUNNING)
        assert e.retry_count == 2

    def test_last_error_is_never_discarded_by_later_transitions(self, manager, pipeline, retryable_error):
        e = manager.transition_pipeline(pipeline, P.RUNNING)
        e = manager.transition_pipeline(e, P.RETRYING, error=retryable_error)
        e = manager.transition_pipeline(e, P.RUNNING)
        e = manager.transition_pipeline(e, P.COMPLETED)
        assert e.last_error == retryable_error

    def test_full_happy_path(self, manager, pipeline):
        e = manager.transition_pipeline(pipeline, P.RUNNING)
        e = manager.transition_pipeline(e, P.COMPLETED)
        assert e.state is P.COMPLETED and e.started_at < e.completed_at


class TestStageAttempts:
    def test_creation_follows_definition_order(self, manager, definition, pipeline):
        stages = manager.new_stage_executions(definition, pipeline.execution_id)
        assert [s.stage_name for s in stages] == ["first", "second", "third"]
        assert all(s.state is S.PENDING and s.attempt_count == 0 for s in stages)
        assert all(s.execution_id == pipeline.execution_id for s in stages)
        assert len({s.stage_execution_id for s in stages}) == 3

    def test_new_pipeline_execution_is_pending_with_identity(self, manager, definition):
        e = manager.new_pipeline_execution(definition, repository_id="repo-1", idempotency_key="k1")
        assert e.state is P.PENDING and e.pipeline_id == "demo"
        assert (e.repository_id, e.idempotency_key) == ("repo-1", "k1")
        assert e.execution_id and e.started_at is None and e.completed_at is None

    def test_each_run_gets_a_fresh_attempt_id(self, manager, stage, retryable_error):
        s = manager.transition_stage(stage, S.RUNNING)
        assert s.attempt_count == 1 and s.current_attempt_id
        first_attempt = s.current_attempt_id
        s = manager.transition_stage(s, S.RETRYING, error=retryable_error)
        assert s.current_attempt_id == first_attempt  # unchanged until it runs again
        s = manager.transition_stage(s, S.RUNNING)
        assert s.attempt_count == 2 and s.current_attempt_id != first_attempt

    def test_resume_from_paused_starts_a_new_attempt(self, manager, stage):
        s = manager.transition_stage(stage, S.RUNNING)
        old = s.current_attempt_id
        s = manager.transition_stage(s, S.PAUSED, reason="interrupted non-idempotent stage")
        s = manager.transition_stage(s, S.RUNNING)
        assert s.attempt_count == 2 and s.current_attempt_id != old

    def test_stage_started_at_is_first_start(self, manager, stage, retryable_error):
        s = manager.transition_stage(stage, S.RUNNING)
        first = s.started_at
        s = manager.transition_stage(s, S.RETRYING, error=retryable_error)
        s = manager.transition_stage(s, S.RUNNING)
        assert s.started_at == first

    def test_failed_stage_reopened_for_retry_clears_completed_at(self, manager, stage, retryable_error):
        s = manager.transition_stage(stage, S.RUNNING)
        s = manager.transition_stage(s, S.FAILED, error=retryable_error)
        assert s.completed_at is not None
        s = manager.transition_stage(s, S.RETRYING)
        assert s.completed_at is None and s.last_error == retryable_error

    def test_pending_stage_can_be_cancelled_without_attempt(self, manager, stage):
        s = manager.transition_stage(stage, S.CANCELLED)
        assert s.attempt_count == 0 and s.current_attempt_id is None


# ---------------------------------------------------------------------------
# Regression: retry-validation bypass.
#
# FAILED -> RETRYING must be validated exclusively against the *recorded*
# last_error. A caller must not be able to replace a recorded non-retryable
# error with a retryable one to get past validation.
# ---------------------------------------------------------------------------
class TestRetryValidationRegression:
    # ---- pipeline level
    @pytest.fixture
    def failed_fatal(self, manager, pipeline, fatal_error):
        running = manager.transition_pipeline(pipeline, P.RUNNING)
        return manager.transition_pipeline(running, P.FAILED, error=fatal_error)

    @pytest.fixture
    def failed_retryable(self, manager, pipeline, retryable_error):
        running = manager.transition_pipeline(pipeline, P.RUNNING)
        return manager.transition_pipeline(running, P.FAILED, error=retryable_error)

    def test_pipeline_recorded_non_retryable_error_rejects_retry(self, manager, failed_fatal):
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_pipeline(failed_fatal, P.RETRYING)
        assert not manager.can_transition_pipeline(failed_fatal, P.RETRYING)

    def test_pipeline_replacement_retryable_error_cannot_bypass_recorded_non_retryable(
        self, manager, failed_fatal, retryable_error, fatal_error
    ):
        with pytest.raises(InvalidStateTransition):
            manager.transition_pipeline(failed_fatal, P.RETRYING, error=retryable_error)
        assert not manager.can_transition_pipeline(failed_fatal, P.RETRYING, error=retryable_error)
        # Nothing was changed or overwritten by the rejected attempt.
        assert failed_fatal.state is P.FAILED
        assert failed_fatal.last_error == fatal_error
        assert failed_fatal.retry_count == 0

    def test_pipeline_replacement_error_also_rejected_when_recorded_is_retryable(
        self, manager, failed_retryable, fatal_error, retryable_error
    ):
        # A supplied error is never accepted for FAILED -> RETRYING, not even to
        # "downgrade" it: the recorded error is the sole source of truth.
        with pytest.raises(InvalidStateTransition):
            manager.transition_pipeline(failed_retryable, P.RETRYING, error=fatal_error)
        with pytest.raises(InvalidStateTransition):
            manager.transition_pipeline(failed_retryable, P.RETRYING, error=retryable_error)

    def test_pipeline_recorded_retryable_error_allows_retry(
        self, manager, failed_retryable, retryable_error
    ):
        retrying = manager.transition_pipeline(failed_retryable, P.RETRYING)
        assert retrying.state is P.RETRYING
        assert retrying.retry_count == 1
        assert retrying.completed_at is None
        assert retrying.last_error == retryable_error  # recorded error preserved

    def test_pipeline_missing_recorded_error_rejects_retry(self, manager, pipeline):
        orphan = dataclasses.replace(pipeline, state=P.FAILED, last_error=None)
        with pytest.raises(MissingTransitionContext):
            manager.transition_pipeline(orphan, P.RETRYING)
        assert not manager.can_transition_pipeline(orphan, P.RETRYING)

    def test_pipeline_missing_recorded_error_cannot_be_bypassed_by_supplying_one(
        self, manager, pipeline, retryable_error
    ):
        orphan = dataclasses.replace(pipeline, state=P.FAILED, last_error=None)
        with pytest.raises(InvalidStateTransition):
            manager.transition_pipeline(orphan, P.RETRYING, error=retryable_error)

    def test_pipeline_running_to_retrying_validates_supplied_error(
        self, manager, pipeline, retryable_error, fatal_error
    ):
        running = manager.transition_pipeline(pipeline, P.RUNNING)
        assert manager.transition_pipeline(running, P.RETRYING, error=retryable_error).state is P.RETRYING
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_pipeline(running, P.RETRYING, error=fatal_error)
        with pytest.raises(MissingTransitionContext):
            manager.transition_pipeline(running, P.RETRYING)

    def test_pipeline_running_to_retrying_ignores_stale_recorded_error(
        self, manager, pipeline, retryable_error, fatal_error
    ):
        # A previously recorded non-retryable error must not influence a fresh
        # RUNNING -> RETRYING: that transition is judged on the supplied error.
        running = dataclasses.replace(
            manager.transition_pipeline(pipeline, P.RUNNING), last_error=fatal_error
        )
        assert manager.transition_pipeline(running, P.RETRYING, error=retryable_error).state is P.RETRYING

    # ---- stage level
    @pytest.fixture
    def stage_failed_fatal(self, manager, stage, fatal_error):
        running = manager.transition_stage(stage, S.RUNNING)
        return manager.transition_stage(running, S.FAILED, error=fatal_error)

    @pytest.fixture
    def stage_failed_retryable(self, manager, stage, retryable_error):
        running = manager.transition_stage(stage, S.RUNNING)
        return manager.transition_stage(running, S.FAILED, error=retryable_error)

    def test_stage_recorded_non_retryable_error_rejects_retry(self, manager, stage_failed_fatal):
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_stage(stage_failed_fatal, S.RETRYING)
        assert not manager.can_transition_stage(stage_failed_fatal, S.RETRYING)

    def test_stage_replacement_retryable_error_cannot_bypass_recorded_non_retryable(
        self, manager, stage_failed_fatal, retryable_error, fatal_error
    ):
        with pytest.raises(InvalidStateTransition):
            manager.transition_stage(stage_failed_fatal, S.RETRYING, error=retryable_error)
        assert not manager.can_transition_stage(stage_failed_fatal, S.RETRYING, error=retryable_error)
        assert stage_failed_fatal.state is S.FAILED
        assert stage_failed_fatal.last_error == fatal_error

    def test_stage_replacement_error_also_rejected_when_recorded_is_retryable(
        self, manager, stage_failed_retryable, fatal_error, retryable_error
    ):
        with pytest.raises(InvalidStateTransition):
            manager.transition_stage(stage_failed_retryable, S.RETRYING, error=fatal_error)
        with pytest.raises(InvalidStateTransition):
            manager.transition_stage(stage_failed_retryable, S.RETRYING, error=retryable_error)

    def test_stage_recorded_retryable_error_allows_retry(
        self, manager, stage_failed_retryable, retryable_error
    ):
        retrying = manager.transition_stage(stage_failed_retryable, S.RETRYING)
        assert retrying.state is S.RETRYING
        assert retrying.completed_at is None
        assert retrying.last_error == retryable_error
        # Entering RUNNING afterwards starts a fresh attempt.
        again = manager.transition_stage(retrying, S.RUNNING)
        assert again.attempt_count == stage_failed_retryable.attempt_count + 1

    def test_stage_missing_recorded_error_rejects_retry(self, manager, stage):
        orphan = dataclasses.replace(stage, state=S.FAILED, last_error=None)
        with pytest.raises(MissingTransitionContext):
            manager.transition_stage(orphan, S.RETRYING)
        assert not manager.can_transition_stage(orphan, S.RETRYING)

    def test_stage_missing_recorded_error_cannot_be_bypassed_by_supplying_one(
        self, manager, stage, retryable_error
    ):
        orphan = dataclasses.replace(stage, state=S.FAILED, last_error=None)
        with pytest.raises(InvalidStateTransition):
            manager.transition_stage(orphan, S.RETRYING, error=retryable_error)

    def test_stage_running_to_retrying_validates_supplied_error(
        self, manager, stage, retryable_error, fatal_error
    ):
        running = manager.transition_stage(stage, S.RUNNING)
        assert manager.transition_stage(running, S.RETRYING, error=retryable_error).state is S.RETRYING
        with pytest.raises(InvalidStateTransition, match="not retryable"):
            manager.transition_stage(running, S.RETRYING, error=fatal_error)
        with pytest.raises(MissingTransitionContext):
            manager.transition_stage(running, S.RETRYING)
