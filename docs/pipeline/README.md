# GitContext Pipeline Core

Durable, resumable, observable pipeline execution. This is the foundation for the
inbound (GitHub -> GitContext), outbound (GitContext -> GitHub) and synchronization
pipelines. No GitHub, AI, parsing or frontend functionality lives here.

## Phase 1 implementation status

| Step | Scope | Status |
|------|-------|--------|
| 1 | Models and state machine | Implemented, corrected after review. 197 tests passing |
| 2 | SQLite persistence | Not started (awaiting approval) |
| 3 | Artifact store and manager | Not started |
| 4 | Stage interface | Not started |
| 5 | Pipeline registry | Not started |
| 6 | Orchestrator | Not started |
| 7 | Crash recovery | Not started |
| 8 | Observability | Not started |
| 9 | Future pipeline placeholders | Not started |

Only Step 1 exists. Nothing is persisted yet: all records are in-memory models.
In particular, `StageAttempt` is a model only; no attempt history is stored durably.

## Project structure

```
GitContext/
  gitcontext/
    __init__.py
    pipeline/
      __init__.py
      core/           definitions.py (PipelineType, StageDefinition, PipelineDefinition), errors.py
      state/          states.py, transitions.py, state_manager.py
      execution/      models.py (PipelineExecution, StageExecution, StageAttempt, ErrorInfo)
                      __init__.py exports all four
      artifacts/      models.py (ArtifactMetadata)
      persistence/    (Step 2, empty package)
      observability/  (Step 8, empty package)
      definitions/    (Step 9, empty package)
  tests/pipeline/     conftest.py, test_models.py, test_state_machine.py
  docs/pipeline/      README.md, state-machine.md
  pyproject.toml
  .gitignore
```

## Design decisions and corrections

- **Idempotency is opt-in.** `StageDefinition.idempotent` defaults to `False` and must be a
  real `bool`. A stage author must explicitly declare `True` after verifying that a repeated
  run is safe. Non-idempotent stages are never auto-retried after an uncertain outcome.
- **Retry validation cannot be bypassed.** `FAILED -> RETRYING` is validated only against the
  recorded `last_error`. A caller-supplied error is rejected, so a recorded non-retryable error
  cannot be masked by a retryable one. Details in `state-machine.md`.
- **`StageExecution` vs `StageAttempt`.** `StageExecution` is the aggregate, current state of a
  stage within an execution (one record per stage). `StageAttempt` is one individual attempt,
  with its own ID and lifecycle; a stage may have many. Phase 2 will persist each
  `StageAttempt` as an independent database record. Until then, `StageExecution.attempt_count`
  and `current_attempt_id` are the only trace of attempts.
- `PipelineDefinition.stages` may be empty so future pipelines can be registered as
  placeholders. The registry (Step 5) will decide whether a definition is executable.
- `StageDefinition.idempotent` is the declarative flag. In Step 4 the `Stage` interface will
  expose the same declaration and the registry will keep both consistent.
- Records are immutable dataclasses. State changes return new records, which keeps
  transactional persistence in Step 2 simple.
- Plain standard library only. No third-party runtime dependencies.

## Known limitations

- No persistence, no orchestrator, no recovery yet (Steps 2 to 9).
- `StateManager` does not yet create or transition `StageAttempt` records. Wiring attempts into
  execution is planned together with persistence and the orchestrator.
- `ArtifactMetadata.metadata` is a mapping inside a frozen dataclass; callers must treat it as
  read-only.

## Running the tests

```
pip install pytest        # or: pip install -e ".[dev]"
python -m pytest -q
```
