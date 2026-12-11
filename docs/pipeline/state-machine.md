# State machine

Pipeline-level and stage-level states are tracked separately (`PipelineState`,
`StageState`) but currently share the same seven members. All transitions are
validated in one place: `StateManager`, driven by the tables in
`state/transitions.py`.

## States

| State | Meaning |
|-------|---------|
| PENDING | Created, not started |
| RUNNING | Actively executing |
| COMPLETED | Finished successfully (final) |
| FAILED | The work failed. Error information is always recorded |
| RETRYING | A retryable failure occurred; waiting to run again |
| CANCELLED | Stopped by request (final) |
| PAUSED | Intentional interruption, or an uncertain outcome needing intervention |

**FAILED vs PAUSED.** FAILED means the work failed and we know it. PAUSED means we
should not proceed automatically, for example a non-idempotent stage was interrupted
and its side effects are uncertain. They have different exits: PAUSED resumes via
RUNNING; FAILED can only be reopened via RETRYING.

## Allowed transitions (same table for both levels)

| From | To |
|------|----|
| PENDING | RUNNING, CANCELLED |
| RUNNING | COMPLETED, FAILED, RETRYING, PAUSED, CANCELLED |
| RETRYING | RUNNING, FAILED, PAUSED, CANCELLED |
| PAUSED | RUNNING, CANCELLED |
| FAILED | RETRYING (only if the recorded error is retryable) |
| COMPLETED | none |
| CANCELLED | none |

"Terminal" (`is_*_terminal`) means COMPLETED, FAILED or CANCELLED: no progress without
outside action. Only COMPLETED and CANCELLED are truly final.

## Guards

Applied on top of the table:

- `-> FAILED` requires `error`. Missing it raises `MissingTransitionContext`.
- `-> PAUSED` requires a non-empty `reason`. Missing it raises `MissingTransitionContext`.
- `-> RETRYING` requires a retryable error, validated against exactly one source
  depending on where the transition starts (see below).
- Any transition missing from the table raises `InvalidStateTransition`.

### Retry validation

| Transition | Validated against | Rules |
|------------|-------------------|-------|
| `RUNNING -> RETRYING` | the supplied `error` (the failure that triggered the retry) | missing error: `MissingTransitionContext`; `retryable=False`: `InvalidStateTransition` |
| `FAILED -> RETRYING` | the recorded `last_error` **exclusively** | no recorded error: `MissingTransitionContext`; recorded `retryable=False`: `InvalidStateTransition`; any caller-supplied `error`: `InvalidStateTransition` |

**Why a caller-supplied error is rejected for `FAILED -> RETRYING`.** An earlier version
preferred a caller-supplied error over the recorded one, so a caller could replace a recorded
non-retryable error with a retryable one and bypass validation. The recorded error is now the
only source of truth. A supplied error is rejected outright rather than silently ignored (or
silently overwriting the recorded error), so the mistake is visible. A rejected transition
changes nothing: the original record keeps its state and `last_error`.

The same rules apply to pipeline-level and stage-level transitions, and to
`can_transition_pipeline` / `can_transition_stage` (which return `False` instead of raising).

## Effects of a transition

- `updated_at` is always refreshed; `status_reason` is set to the given reason (or cleared).
- `started_at` is set the first time the record enters RUNNING and never changes after.
- `completed_at` is set when entering COMPLETED, FAILED or CANCELLED, and cleared when a
  FAILED record is reopened.
- `last_error` is replaced when an error is supplied and is never cleared. It always shows
  the most recent failure, even on a later COMPLETED record.
- Pipeline `retry_count` increments each time the pipeline enters RETRYING.
- Stage entering RUNNING starts a new attempt: `attempt_count += 1` and a new
  `current_attempt_id`. This applies after PENDING, RETRYING and PAUSED alike.

## Using it

```python
from gitcontext.pipeline.state.state_manager import StateManager
from gitcontext.pipeline.state.states import PipelineState

sm = StateManager()
execution = sm.new_pipeline_execution(definition, idempotency_key="abc")
execution = sm.transition_pipeline(execution, PipelineState.RUNNING)
sm.can_transition_pipeline(execution, PipelineState.COMPLETED)  # True
```

`StateManager` takes injectable `clock` and `id_factory` for deterministic tests.
It does no I/O. Persistence and transactions arrive in Step 2.

## StageExecution vs StageAttempt

| | `StageExecution` | `StageAttempt` |
|---|---|---|
| Represents | aggregate / current state of one stage in one pipeline execution | one individual attempt to execute that stage |
| Cardinality | one per stage per execution | many per stage (attempt 1, 2, 3, ...) |
| Identity | `stage_execution_id` | `attempt_id` (plus `stage_execution_id`, `execution_id`, `attempt_number`) |
| Lifecycle | `StageState` driven by `StateManager.transition_stage` | its own `status` (`StageState`), start/completion timestamps, error, input/output artifact IDs |
| Error | `last_error`: the most recent failure | `error`: the failure of that specific attempt |

Entering RUNNING on a `StageExecution` increments `attempt_count` and assigns a new
`current_attempt_id`; that ID is what a `StageAttempt` record would carry.

**Current status (honest scope).** `StageAttempt` is an immutable, validated model only.
Nothing creates, transitions or stores attempt records yet. Phase 2 will persist each
`StageAttempt` as an independent database record; until then attempt history is not durably
recorded and `attempt_count` / `current_attempt_id` are the only trace.

`StageAttempt` validation: required IDs are non-empty; `attempt_number` is a positive integer;
`completed_at` cannot precede `started_at` (and both must be timezone-aware or both naive);
artifact ID collections are normalised to tuples.
