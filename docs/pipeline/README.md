# GitContext Pipeline Core

Durable, resumable, observable pipeline execution. This is the foundation for the
inbound (GitHub -> GitContext), outbound (GitContext -> GitHub) and synchronization
pipelines. No GitHub, AI, parsing or frontend functionality lives here.

## Implementation status

| Phase | Scope | Status |
|-------|-------|--------|
| 1 | Models and state machine (`StateManager`, retry validation, `StageAttempt`) | Complete and approved. Frozen. 197 tests |
| 2 | SQLite persistence (database, schema, repository, serialization, versioning, idempotency) | Implemented. 169 tests. 366 in total |
| 3 | Artifact storage (bytes, filesystem backend, manager, compensation) | Complete. 88 tests. 454 in total |
| later | Stage interface, registry, orchestrator, retry scheduling, crash recovery, structured logging, future pipeline definitions | Not started |

What exists: immutable models, a validated state machine, a durable SQLite store for
executions, stages, attempts, artifact metadata and events, and a local filesystem artifact
store with an `ArtifactManager` coordinating byte storage with metadata persistence.
What does not exist: anything that runs a pipeline. Nothing orchestrates stages or retries yet.

## Documents

- `state-machine.md`: states, transitions, guards, retry validation, `StageExecution` vs `StageAttempt`
- `persistence.md`: database architecture, schema, repository interface, transactions,
  idempotency, schema versioning, configuration, usage, limitations
- `artifact-storage.md`: ArtifactStore abstraction, LocalFileSystemArtifactStore, ArtifactManager,
  integrity verification, persistence reconciliation, exception safety, limitations

## Project structure

```
GitContext/
  gitcontext/
    __init__.py
    pipeline/
      __init__.py
      core/           definitions.py, errors.py
      state/          states.py, transitions.py, state_manager.py
      execution/      models.py (PipelineExecution, StageExecution, StageAttempt, ErrorInfo)
      artifacts/      models.py (ArtifactMetadata), errors.py, store.py, filesystem.py, manager.py
      persistence/    database.py, schema.sql, repository.py, sqlite_repository.py,
                      serialization.py, errors.py
      observability/  models.py (ExecutionEvent)
      definitions/    (empty, future pipeline definitions)
  tests/pipeline/     conftest.py, test_models.py, test_state_machine.py, test_persistence.py,
                      test_artifact_store.py, test_artifact_filesystem.py, test_artifact_manager.py
  docs/pipeline/      README.md, state-machine.md, persistence.md, artifact-storage.md
  README.md
  pyproject.toml
  .gitignore
```

## Design decisions

- **Phase 1 is frozen.** Phase 2 did not change any Phase 1 model, enum, transition or test. Two
  backward-compatible additions were needed (details in `persistence.md`): the `ExecutionEvent`
  model, and an optional definition snapshot stored beside an execution.
- **Idempotency is opt-in for stages.** `StageDefinition.idempotent` defaults to `False`.
- **Retry validation cannot be bypassed.** `FAILED -> RETRYING` is validated only against the
  recorded `last_error`.
- **`StageExecution` vs `StageAttempt`.** The aggregate state of a stage versus one individual
  attempt. Since Phase 2 each `StageAttempt` is persisted as an independent row.
- **The repository does not validate transitions.** `StateManager` validates, then the application
  layer persists. Transition rules exist in one place only.
- **Request idempotency is database-enforced** with `UNIQUE (pipeline_id, idempotency_key)`. It is
  a different concept from stage idempotency.
- Plain standard library only. No third-party runtime dependencies.

## Known limitations

See `persistence.md` for the persistence limitations. In short: no orchestrator, no recovery, no
artifact byte storage, last-write-wins updates, and `StateManager` still does not create
`StageAttempt` records itself (the application layer persists them with
`create_stage_attempt(attempt, stage=...)`).

## Running the tests

```
pip install pytest        # or: pip install -e ".[dev]"
python -m pytest -q
```
