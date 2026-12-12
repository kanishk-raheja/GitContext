# Persistence (Phase 2)

SQLite persistence for the Pipeline Core. After this phase a program can save pipeline
execution data, exit, start again and read back exactly the same records. Persistence
only: there is no orchestrator, retry scheduler, recovery, artifact byte storage, GitHub
integration or AI here.

## Architecture

```
application layer (future orchestrator)
   |  validates transitions with StateManager, then persists the result
   v
PipelineRepository            repository.py        interface, no SQLite types
   ^
SqlitePipelineRepository      sqlite_repository.py SQL, error translation, atomic compound writes
   |        uses
   +--> serialization.py      model <-> row mapping, JSON/enum/datetime handling, validation
   +--> Database              database.py          connection, transactions, schema versioning
                              schema.sql           version 1 schema
```

- Standard-library `sqlite3` only. No ORM, no new dependencies.
- The repository interface mentions only project models, so another backend can replace
  SQLite later without touching callers.
- **StateManager boundary.** The repository persists the records it is given and does not
  contain or import transition rules. Validate with `StateManager` first, then persist the
  returned record. A test pins this boundary.

## Mapping from Phase 1 models

| Model | Table | Notes |
|-------|-------|-------|
| `PipelineExecution` | `pipeline_executions` | `last_error` as JSON text; plus optional `definition_snapshot` |
| `StageExecution` | `stage_executions` | aggregate state; artifact id tuples as JSON arrays |
| `StageAttempt` | `stage_attempts` | one row per attempt, independent of its stage aggregate |
| `ArtifactMetadata` | `artifact_metadata` | metadata only; `metadata` mapping as JSON |
| `ExecutionEvent` (new) | `execution_events` | see below |

Phase 1 models were not changed. Two additions were needed and are backward compatible:

1. **`ExecutionEvent`** (`observability/models.py`, new file). No event model existed but an
   `execution_events` table was required. Fields: `event_id`, `execution_id`, `event_type`,
   `occurred_at`, optional `stage_execution_id`, `attempt_id`, `previous_state`, `new_state`,
   and a JSON-compatible `data` mapping (duration, retry count, error details, ...).
   `observability/__init__.py` now exports it.
2. **`definition_snapshot` column** on `pipeline_executions`. The execution model only holds
   `pipeline_id` and `pipeline_type`; an optional JSON snapshot of the `PipelineDefinition` can
   be stored at creation (`definition=` argument) so the stage list and idempotency flags used
   by a run stay known even if the definition later changes. It is not part of
   `PipelineExecution`.

Artifacts have no separate "name" field: the model has none and was not extended.
`storage_ref` is the locator and a name can be carried in `metadata`.

## Schema

```
pipeline_executions (execution_id PK)
   UNIQUE (pipeline_id, idempotency_key)
   |
   +-< stage_executions (stage_execution_id PK, execution_id FK)
   |      UNIQUE (execution_id, stage_name)
   |      UNIQUE (stage_execution_id, execution_id)
   |      FK (current_attempt_id, stage_execution_id) -> stage_attempts
   |       |
   |       +-< stage_attempts (attempt_id PK)
   |       |      FK (stage_execution_id, execution_id) -> stage_executions
   |       |      UNIQUE (stage_execution_id, attempt_number)
   |       |
   |       +-< artifact_metadata (artifact_id PK)
   |              FK (execution_id, producing_stage) -> stage_executions (execution_id, stage_name)
   |              FK (attempt_id, execution_id)      -> stage_attempts
   |
   +-< execution_events (sequence PK AUTOINCREMENT, event_id UNIQUE)
          FK (stage_execution_id, execution_id) -> stage_executions   (skipped when NULL)
          FK (attempt_id, stage_execution_id)   -> stage_attempts     (skipped when NULL)

schema_migrations (version PK)
```

Key points:

- **Composite foreign keys keep related records inside one execution.** An attempt cannot
  point at a stage of a different execution, an event cannot reference another execution's
  stage, and an artifact's producing attempt must belong to the same execution.
- The repository additionally checks that an artifact's `attempt_id` belongs to its
  `producing_stage` (a consistency rule a foreign key cannot express).
- `stage_executions.current_attempt_id` must reference a persisted attempt of that same stage.
  Persist the attempt first or together with the stage via `create_stage_attempt(attempt, stage=...)`.
- Foreign keys are `ON DELETE RESTRICT`: history is never deleted implicitly. The repository
  offers no delete operations.
- CHECK constraints limit state and pipeline-type columns to the enum values and keep counts
  non-negative. They validate value domains only. Transition rules stay in `StateManager`.
- `execution_events.sequence` is an internal monotonically increasing key used as the
  tie-breaker for ordering.
- Indexes cover foreign keys, state lookups, per-execution event order and artifact lookups.
- Artifact id lists (`input_artifact_ids`, `output_artifact_ids`) on stages and attempts are
  JSON arrays and are not foreign keys (artifacts may be referenced by id before or after
  their metadata row). `artifact_metadata` is the source of truth for artifacts.
- Timestamps are ISO-8601 UTC text with fixed microsecond precision, for example
  `2026-01-01T00:00:01.000000+00:00`. The fixed format sorts chronologically as plain text.
  Timezone-aware datetimes are normalised to UTC. Naive datetimes are rejected.
- Structured data is JSON text with sorted keys. Only JSON-compatible values are accepted
  (`None`, `bool`, `int`, finite `float`, `str`, lists/tuples, `str`-keyed mappings). Tuples are
  returned as lists. Nothing is pickled.
- No artifact bytes are stored in SQLite.

## Serialization and malformed data

`serialization.py` converts models to row dicts and back. On load it validates enum values,
timestamp format, JSON shape (for example an error object must have exactly the expected keys)
and then the model's own validation. Any problem raises `SerializationError` naming the entity,
id and field. Invalid data on write (non-JSON metadata, naive datetime, wrong enum) also raises
`SerializationError` and stores nothing.

## Repository interface

`PipelineRepository` (`repository.py`), implemented by `SqlitePipelineRepository`.

| Area | Operations |
|------|-----------|
| Transactions | `transaction()` |
| Pipeline executions | `create_pipeline_execution`, `get_or_create_pipeline_execution`, `get_pipeline_execution`, `find_pipeline_execution_by_idempotency_key`, `list_pipeline_executions(pipeline_id=, state=)`, `get_definition_snapshot`, `update_pipeline_execution(execution, event=)` |
| Stage executions | `create_stage_execution`, `create_stage_executions`, `get_stage_execution`, `list_stage_executions`, `update_stage_execution(stage, event=)` |
| Stage attempts | `create_stage_attempt(attempt, stage=, event=)`, `get_stage_attempt`, `list_stage_attempts`, `update_stage_attempt(attempt, stage=, event=)` |
| Artifact metadata | `save_artifact_metadata`, `get_artifact_metadata`, `list_artifacts(execution_id, producing_stage=, artifact_type=)` |
| Events | `record_event`, `list_events(execution_id, stage_execution_id=, attempt_id=)` |

**Missing records.** `get_*` and `update_*` raise `RecordNotFoundError`. `find_*` returns
`None`. `list_*` returns an empty list, also when the parent does not exist.

**Duplicates.** Creating an existing identity raises `DuplicateRecordError`.

**Updates write only mutable fields.** After creation these are fixed and an attempt to change
them raises `ImmutableFieldError`:

- pipeline execution: `pipeline_id`, `pipeline_type`, `repository_id`, `idempotency_key`, `created_at`
- stage execution: `execution_id`, `stage_name`, `created_at`
- stage attempt: `stage_execution_id`, `execution_id`, `attempt_number`, `started_at`, `input_artifact_ids`

Other fields are overwritten with the supplied record's values (last write wins), and no other
rows are touched. Artifact metadata and events are append-only.

**Errors.** SQLite errors are translated, never swallowed: unique violations become
`DuplicateRecordError`, foreign-key/CHECK/NOT NULL violations become `IntegrityViolationError`,
anything else becomes `PersistenceError`. All derive from `PipelineError`.

## Transactions

- `Database.transaction()` runs a block atomically: `BEGIN IMMEDIATE`, then `COMMIT` on success
  or `ROLLBACK` on any exception. The connection runs in autocommit mode, so every boundary is
  explicit.
- Transactions **nest** using SAVEPOINTs. An inner failure rolls back only the inner block. An
  exception leaving the outer block rolls back everything.
- Every repository write method is its own transaction, and joins an enclosing one when present.
- **Atomic compound operations** (all-or-nothing):
  - `update_stage_execution(stage, event=event)`: stage update plus its event.
  - `update_pipeline_execution(execution, event=event)`: execution update plus its event.
  - `create_stage_attempt(attempt, stage=stage, event=event)`: the attempt is inserted first, then
    the stage aggregate (which may now reference it) is updated, then the event is recorded.
  - `update_stage_attempt(attempt, stage=stage, event=event)`.
  - `create_stage_executions([...])`: all stages or none.
- Companion records are checked for consistency before anything is written, and a violation raises
  `IntegrityViolationError`. An event must belong to the same execution. For stage updates it must
  reference that stage. For `create_stage_attempt` / `update_stage_attempt` it must reference the
  attempt's stage (a stage-less event is rejected) and, if it names an attempt, that same attempt.
- `with repo.transaction(): ...` composes any operations atomically.
- A failed transaction leaves no partial history. Tests cover rollback of stages, attempts,
  events and nested scopes.

## Idempotency

Two different things are called idempotent in GitContext. **This section is about requests**:
"do not create a second pipeline execution for the same logical request". It is unrelated to
`StageDefinition.idempotent`, which says whether a *stage* may be safely re-run.

- **Key and scope.** `idempotency_key` is optional. It is unique per pipeline: the database
  enforces `UNIQUE (pipeline_id, idempotency_key)`. The same key may be used by different
  pipelines. `repository_id` is **not** part of the scope, so callers that serve several
  repositories should include the repository in the key.
- **Executions without a key** (`None`) are never deduplicated. An empty string is invalid.
- **Strict creation.** `create_pipeline_execution` with a used key raises
  `IdempotencyConflictError`, which carries `existing_execution_id`. Nothing is created.
- **Get-or-create.** `get_or_create_pipeline_execution` returns `(execution, created)`. If the
  key is used it returns the stored execution with `created=False`; the argument is discarded and
  is not compared with the stored record (the stored execution may have progressed). The check
  and insert happen in one transaction.
- **Enforcement** is by the database constraint, so it also holds across connections and
  processes and across close and reopen. Reusing a key never silently creates another execution.
- A repeated `execution_id` (not key) raises `DuplicateRecordError`.

## Schema versioning

- Versions are recorded in `schema_migrations(version, description, applied_at)`. The current
  version is the highest recorded one; an empty database is version 0.
- `Database.initialize()` creates a fresh schema or applies only the migrations newer than the
  current version, each in its own transaction together with its version record. A failed
  migration is rolled back completely and raises `MigrationError`.
- Migrations are `Migration(version, description, sql)` objects, numbered 1..N without gaps.
  The built-in list is `default_migrations()` (currently version 1, loaded from `schema.sql`).
  To add a change, append `Migration(2, ...)` and raise `LATEST_SCHEMA_VERSION`.
- **Existing data is never destroyed.** A non-empty database without `schema_migrations` is
  refused untouched (`SchemaVersionError`). A database newer than the code is refused untouched.
  The repository refuses to start on any version other than the one it was written for.
- Forward-only: there are no downgrades.

## Configuring the database path

There is deliberately no default path (a default would hide data loss or use a machine-specific
location). Provide it explicitly:

```python
Database("data/gitcontext.db")                      # any str or PathLike
Database.in_memory()                                # or ":memory:", for tests
Database.from_environment()                         # reads GITCONTEXT_DB_PATH, errors if unset
Database.from_environment("MY_VAR")                 # custom variable name
```

The directory must already exist; a missing directory raises `DatabaseConnectionError`. File
databases use WAL journaling and `synchronous=FULL`, so SQLite may create `-wal` and `-shm` files
next to the database while it is open. Foreign keys are enabled and verified on every connection.

## Using the repository

```python
from gitcontext.pipeline.persistence import SqlitePipelineRepository
from gitcontext.pipeline.state.state_manager import StateManager
from gitcontext.pipeline.state.states import PipelineState

sm = StateManager()
with SqlitePipelineRepository.open("gitcontext.db") as repo:      # creates/initializes if needed
    execution, created = repo.get_or_create_pipeline_execution(
        sm.new_pipeline_execution(definition, idempotency_key="repo-42@abc123"),
        definition=definition,
    )
    if created:
        repo.create_stage_executions(sm.new_stage_executions(definition, execution.execution_id))

    running = sm.transition_pipeline(execution, PipelineState.RUNNING)   # validate first
    repo.update_pipeline_execution(running, event=my_event)               # then persist atomically
```

To manage the connection yourself: `db = Database(path).connect(); db.initialize();
repo = SqlitePipelineRepository(db); ...; db.close()`. A repository created with `open()` closes
its database on `close()`; one built from an existing `Database` does not.

## Current limitations

- One connection per `Database`, intended for the thread that opened it. Several connections or
  processes can share a file (WAL, 5 second busy timeout) and the idempotency constraint holds
  across them, but heavy concurrent writing is not tested or tuned.
- Updates are last-write-wins. There is no optimistic locking or row version.
- The repository does not check that `StageExecution.attempt_count` matches the stored attempts,
  or that a stage's state agrees with its latest attempt. That coordination belongs to the
  application layer that will be built on top.
- Artifact id lists on stages and attempts are not foreign keys.
- No crash-recovery support yet: there is no heartbeat column. It can be added by a migration
  when recovery is built.
- No delete, archive or retention operations; no pagination or free-form queries.
- `definition_snapshot` is optional and there is no definition registry or versioned lookup.
- Metadata and event data are JSON-compatible values only; tuples come back as lists.
- WAL mode expects a local file system. Network file systems are not supported.
- Forward-only, SQL-script migrations.
