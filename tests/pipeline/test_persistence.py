"""Phase 2 tests: SQLite persistence.

Uses the real StateManager to produce records, so persisted data matches what the
application layer will actually save. Conftest fixtures (manager, definition, clock,
retryable_error, fatal_error) are reused unchanged.
"""

from __future__ import annotations

import dataclasses
import itertools
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import gitcontext.pipeline.persistence.sqlite_repository as sqlite_repository_module
from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.core.definitions import PipelineDefinition, PipelineType, StageDefinition
from gitcontext.pipeline.execution.models import ErrorInfo, StageAttempt
from gitcontext.pipeline.observability.models import ExecutionEvent
from gitcontext.pipeline.persistence import (
    Database,
    DatabaseClosedError,
    DatabaseConnectionError,
    DuplicateRecordError,
    IdempotencyConflictError,
    ImmutableFieldError,
    IntegrityViolationError,
    Migration,
    MigrationError,
    PipelineRepository,
    RecordNotFoundError,
    SchemaVersionError,
    SerializationError,
    SqlitePipelineRepository,
)
from gitcontext.pipeline.persistence import serialization as ser
from gitcontext.pipeline.persistence.database import (
    default_migrations,
    split_statements,
)
from gitcontext.pipeline.state.states import PipelineState as P
from gitcontext.pipeline.state.states import StageState as S

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def at(seconds: float) -> datetime:
    return NOW + timedelta(seconds=seconds)


# ------------------------------------------------------------------ fixtures/helpers
@pytest.fixture
def repo():
    with SqlitePipelineRepository.open(":memory:") as repository:
        yield repository


@pytest.fixture
def make_event(clock):
    counter = itertools.count(1)

    def _make(execution_id: str, **kwargs) -> ExecutionEvent:
        kwargs.setdefault("event_type", "state_changed")
        kwargs.setdefault("occurred_at", clock())
        return ExecutionEvent(event_id=f"ev-{next(counter):04d}", execution_id=execution_id, **kwargs)

    return _make


@pytest.fixture
def seeded(repo, manager, definition):
    """A persisted pipeline execution (with definition snapshot) and its 3 stages."""
    execution = manager.new_pipeline_execution(
        definition, repository_id="repo-1", idempotency_key="key-1"
    )
    repo.create_pipeline_execution(execution, definition=definition)
    stages = manager.new_stage_executions(definition, execution.execution_id)
    repo.create_stage_executions(stages)
    return SimpleNamespace(execution=execution, stages=stages)


def start_attempt(repo, manager, stage):
    """Start a new attempt the way the application layer will: transition + persist."""
    running = manager.transition_stage(stage, S.RUNNING)
    attempt = StageAttempt(
        attempt_id=running.current_attempt_id,
        stage_execution_id=running.stage_execution_id,
        execution_id=running.execution_id,
        attempt_number=running.attempt_count,
        status=S.RUNNING,
        started_at=running.started_at,
    )
    repo.create_stage_attempt(attempt, stage=running)
    return running, attempt


def fail(attempt: StageAttempt, error: ErrorInfo) -> StageAttempt:
    return dataclasses.replace(
        attempt, status=S.FAILED, completed_at=attempt.started_at + timedelta(seconds=1), error=error
    )


def make_artifact(execution_id, stage, attempt_id, artifact_id="art-1", **overrides) -> ArtifactMetadata:
    values = dict(
        artifact_id=artifact_id, execution_id=execution_id, artifact_type="test_report",
        storage_ref=f"fs://{execution_id}/{artifact_id}", producing_stage=stage,
        attempt_id=attempt_id, created_at=at(100), metadata={"format": "junit", "tests": 12},
        size_bytes=2048, checksum_sha256="ab" * 32,
    )
    values.update(overrides)
    return ArtifactMetadata(**values)


def raw(repo, sql, params=()):
    """Run SQL directly on the repository's connection (for corruption/inspection)."""
    return repo._db.connection.execute(sql, params).fetchall()


def count(repo, table):
    return raw(repo, f"SELECT COUNT(*) FROM {table}")[0][0]


# =========================================================================== DATABASE
class TestDatabase:
    def test_initialize_creates_schema_and_records_version(self):
        with Database.in_memory() as db:
            assert db.schema_version() == 0
            assert db.initialize() == 1
            tables = {r[0] for r in db.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            assert {"schema_migrations", "pipeline_executions", "stage_executions",
                    "stage_attempts", "artifact_metadata", "execution_events"} <= tables
            assert db.schema_version() == 1
            rows = db.connection.execute("SELECT version, description FROM schema_migrations").fetchall()
            assert [tuple(r) for r in rows] == [(1, "initial schema")]

    def test_initialize_is_idempotent_and_never_drops_data(self, tmp_path, manager, definition):
        path = tmp_path / "gc.db"
        execution = manager.new_pipeline_execution(definition)
        with SqlitePipelineRepository.open(path) as repository:
            repository.create_pipeline_execution(execution)
        with Database(path) as db:
            assert db.initialize() == 1
            assert db.initialize() == 1
            assert db.connection.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0] == 1
            assert db.connection.execute("SELECT COUNT(*) FROM pipeline_executions").fetchone()[0] == 1

    def test_in_memory_databases_are_isolated(self, manager, definition):
        with SqlitePipelineRepository.open(":memory:") as a, SqlitePipelineRepository.open(":memory:") as b:
            execution = manager.new_pipeline_execution(definition)
            a.create_pipeline_execution(execution)
            assert b.list_pipeline_executions() == []

    def test_file_database_is_created_at_configured_path(self, tmp_path):
        path = tmp_path / "nested.db"
        with SqlitePipelineRepository.open(path):
            assert path.exists()
        with SqlitePipelineRepository.open(str(path)):  # str paths work too
            pass

    @pytest.mark.parametrize("target", [":memory:", "file"])
    def test_foreign_keys_enabled_on_every_connection(self, tmp_path, target):
        path = ":memory:" if target == ":memory:" else tmp_path / "fk.db"
        for _ in range(2):  # a fresh connection each time
            with Database(path) as db:
                assert db.connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
                db.initialize()

    def test_foreign_key_violation_is_rejected(self, repo, manager, definition):
        orphan = manager.new_stage_executions(definition, "no-such-execution")[0]
        with pytest.raises(IntegrityViolationError):
            repo.create_stage_execution(orphan)
        assert count(repo, "stage_executions") == 0

    def test_close_is_idempotent_and_blocks_further_use(self, manager, definition):
        repository = SqlitePipelineRepository.open(":memory:")
        repository.close()
        repository.close()
        with pytest.raises(DatabaseClosedError):
            repository.get_pipeline_execution("x")
        with pytest.raises(DatabaseClosedError):
            repository.create_pipeline_execution(manager.new_pipeline_execution(definition))

    def test_context_manager_closes_connection_even_on_error(self):
        db = Database.in_memory()
        with pytest.raises(RuntimeError):
            with db:
                assert db.is_open
                raise RuntimeError("boom")
        assert not db.is_open
        with pytest.raises(DatabaseClosedError):
            _ = db.connection

    def test_close_rolls_back_an_open_transaction(self, tmp_path):
        path = tmp_path / "gc.db"
        db = Database(path).connect()
        db.initialize()
        db.connection.execute("BEGIN")
        db.connection.execute(
            "INSERT INTO schema_migrations (version, description, applied_at) VALUES (99, 'x', 'y')"
        )
        db.close()
        with Database(path) as again:
            assert again.schema_version() == 1

    def test_missing_parent_directory_is_a_clear_error(self, tmp_path):
        with pytest.raises(DatabaseConnectionError, match="does not exist"):
            Database(tmp_path / "missing" / "gc.db").connect()

    def test_non_database_file_is_rejected(self, tmp_path):
        path = tmp_path / "junk.db"
        path.write_bytes(b"this is definitely not an sqlite database file" * 50)
        with pytest.raises(DatabaseConnectionError):
            Database(path).connect()

    def test_from_environment(self, tmp_path):
        db = Database.from_environment(environ={"GITCONTEXT_DB_PATH": str(tmp_path / "e.db")})
        assert db.path.endswith("e.db")
        with pytest.raises(DatabaseConnectionError, match="not set"):
            Database.from_environment(environ={})
        assert Database.from_environment("CUSTOM", environ={"CUSTOM": ":memory:"}).is_memory

    # ---- schema versioning
    def test_database_newer_than_code_is_refused_untouched(self):
        with Database.in_memory() as db:
            db.initialize()
            db.connection.execute(
                "INSERT INTO schema_migrations (version, description, applied_at) VALUES (5, 'future', 'x')"
            )
            with pytest.raises(SchemaVersionError, match="newer"):
                db.initialize()
            with pytest.raises(SchemaVersionError):
                SqlitePipelineRepository(db)

    def test_unrelated_database_is_never_modified(self, tmp_path):
        path = tmp_path / "other.db"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE precious (x)")
        conn.execute("INSERT INTO precious VALUES (42)")
        conn.commit()
        conn.close()
        with Database(path) as db:
            with pytest.raises(SchemaVersionError, match="not a GitContext database"):
                db.initialize()
        check = sqlite3.connect(path)
        assert check.execute("SELECT x FROM precious").fetchall() == [(42,)]
        assert [r[0] for r in check.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")] == ["precious"]
        check.close()

    def test_repository_requires_an_initialized_database(self):
        with Database.in_memory() as db:
            with pytest.raises(SchemaVersionError, match="initialize"):
                SqlitePipelineRepository(db)

    def test_future_migration_is_applied_and_preserves_data(self, tmp_path, manager, definition):
        path = tmp_path / "gc.db"
        execution = manager.new_pipeline_execution(definition)
        with SqlitePipelineRepository.open(path) as repository:
            repository.create_pipeline_execution(execution)
        v2 = Migration(2, "add note column", "ALTER TABLE pipeline_executions ADD COLUMN note TEXT;")
        with Database(path) as db:
            assert db.initialize(default_migrations() + (v2,)) == 2
            assert db.schema_version() == 2
            columns = [r[1] for r in db.connection.execute("PRAGMA table_info(pipeline_executions)")]
            assert "note" in columns
            assert db.connection.execute(
                "SELECT execution_id FROM pipeline_executions").fetchone()[0] == execution.execution_id

    def test_failed_migration_rolls_back_completely(self):
        bad = Migration(2, "broken", "CREATE TABLE half_done (x);\nTHIS IS NOT SQL;")
        with Database.in_memory() as db:
            db.initialize()
            with pytest.raises(MigrationError):
                db.initialize(default_migrations() + (bad,))
            assert db.schema_version() == 1
            tables = {r[0] for r in db.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            assert "half_done" not in tables

    def test_migrations_must_be_numbered_without_gaps(self):
        with Database.in_memory() as db:
            with pytest.raises(ValueError, match="gaps"):
                db.initialize([Migration(2, "skips one", "CREATE TABLE t (x);")])

    def test_split_statements_drops_comments_and_detects_truncation(self):
        sql = "-- comment\nCREATE TABLE a (x);\n\n-- more\nCREATE TABLE b (\n  y -- inline\n);\n"
        parts = split_statements(sql)
        assert len(parts) == 2 and parts[0].startswith("CREATE TABLE a")
        with pytest.raises(ValueError, match="incomplete"):
            split_statements("CREATE TABLE c (x)")


# ===================================================================== SERIALIZATION
class TestSerialization:
    @pytest.mark.parametrize("member", list(P))
    def test_pipeline_state_round_trip(self, member):
        assert ser.enum_from_text(P, ser.enum_to_text(member, P, field="s"), field="s") is member

    @pytest.mark.parametrize("member", list(S))
    def test_stage_state_round_trip(self, member):
        assert ser.enum_from_text(S, ser.enum_to_text(member, S, field="s"), field="s") is member

    @pytest.mark.parametrize("member", list(PipelineType))
    def test_pipeline_type_round_trip(self, member):
        text = ser.enum_to_text(member, PipelineType, field="t")
        assert text == member.value
        assert ser.enum_from_text(PipelineType, text, field="t") is member

    def test_enum_rejects_unknown_wrong_type_and_non_text(self):
        with pytest.raises(SerializationError, match="unknown"):
            ser.enum_from_text(P, "BOGUS", field="state")
        with pytest.raises(SerializationError):
            ser.enum_from_text(P, 3, field="state")
        with pytest.raises(SerializationError):
            ser.enum_to_text(S.RUNNING, P, field="state")  # wrong enum class

    def test_datetime_round_trip_preserves_microseconds(self):
        value = datetime(2026, 3, 4, 5, 6, 7, 123456, tzinfo=timezone.utc)
        text = ser.datetime_to_text(value, field="t")
        assert text == "2026-03-04T05:06:07.123456+00:00"
        assert ser.datetime_from_text(text, field="t") == value

    def test_non_utc_aware_datetime_is_normalised_to_utc(self):
        plus_five = timezone(timedelta(hours=5, minutes=30))
        value = datetime(2026, 1, 1, 12, 0, 0, tzinfo=plus_five)
        text = ser.datetime_to_text(value, field="t")
        assert text.endswith("+00:00") and text.startswith("2026-01-01T06:30:00")
        assert ser.datetime_from_text(text, field="t") == value

    def test_text_form_sorts_chronologically(self):
        values = [at(0), at(0.000001), at(1), at(86400)]
        texts = [ser.datetime_to_text(v, field="t") for v in values]
        assert texts == sorted(texts)

    def test_naive_datetime_rejected(self):
        with pytest.raises(SerializationError, match="naive"):
            ser.datetime_to_text(datetime(2026, 1, 1), field="t")

    @pytest.mark.parametrize("bad", [None, 5, "", "yesterday", "2026-01-01", "2026-01-01T00:00:00",
                                     "2026-01-01T00:00:00+00:00", "2026-13-01T00:00:00.000000+00:00"])
    def test_malformed_timestamp_rejected(self, bad):
        with pytest.raises(SerializationError):
            ser.datetime_from_text(bad, field="t")

    def test_error_info_round_trip(self):
        full = ErrorInfo("pkg.Boom", 'bad "quote" ünïcode', retryable=True, details="Traceback...\nline2")
        bare = ErrorInfo("ValueError", "x", retryable=False)
        for error in (full, bare):
            assert ser.error_from_text(ser.error_to_text(error)) == error
        assert ser.error_to_text(None) is None and ser.error_from_text(None) is None

    @pytest.mark.parametrize("bad", [
        "not json", "[]", '"str"', "{}", '{"error_type":"x"}',
        '{"error_type":"x","message":"m","retryable":"yes","details":null}',
        '{"error_type":1,"message":"m","retryable":true,"details":null}',
        '{"error_type":"x","message":"m","retryable":true,"details":5}',
        '{"error_type":"x","message":"m","retryable":true,"details":null,"extra":1}',
    ])
    def test_malformed_stored_error_rejected(self, bad):
        with pytest.raises(SerializationError):
            ser.error_from_text(bad)

    def test_metadata_round_trip_including_nesting_and_unicode(self):
        metadata = {"a": 1, "b": [1, 2.5, None, True], "c": {"d": "ü"}, "e": ("t", "u")}
        stored = ser.metadata_to_text(metadata, field="m")
        loaded = ser.metadata_from_text(stored, field="m")
        assert loaded == {"a": 1, "b": [1, 2.5, None, True], "c": {"d": "ü"}, "e": ["t", "u"]}
        assert ser.metadata_to_text(loaded, field="m") == stored  # stable text form

    @pytest.mark.parametrize("bad", [
        {1: "int key"}, {"x": object()}, {"x": {1, 2}}, {"x": math.nan}, {"x": math.inf},
        {"x": b"bytes"}, {"x": datetime(2026, 1, 1)},
    ])
    def test_metadata_rejects_non_json_values(self, bad):
        with pytest.raises(SerializationError):
            ser.metadata_to_text(bad, field="m")

    @pytest.mark.parametrize("bad", ["", "nope", "[1]", '"s"', "NaN", '{"x": NaN}', "null", None])
    def test_malformed_stored_metadata_rejected(self, bad):
        with pytest.raises(SerializationError):
            ser.metadata_from_text(bad, field="m")

    def test_artifact_id_lists(self):
        assert ser.ids_from_text(ser.ids_to_text(("a", "b"), field="i"), field="i") == ("a", "b")
        assert ser.ids_from_text("[]", field="i") == ()
        with pytest.raises(SerializationError):
            ser.ids_to_text(("a", ""), field="i")
        for bad in ("{}", '[1]', '[""]', "oops"):
            with pytest.raises(SerializationError):
                ser.ids_from_text(bad, field="i")

    def test_definition_snapshot_round_trip_and_malformed(self, definition):
        assert ser.definition_from_text(ser.definition_to_text(definition)) == definition
        for bad in ("[]", "{}", '{"pipeline_id":"p"}', "garbage"):
            with pytest.raises(SerializationError):
                ser.definition_from_text(bad)


# ============================================================== PIPELINE EXECUTIONS
class TestPipelineExecutions:
    def test_create_and_retrieve_round_trips_every_field(self, repo, manager, definition, retryable_error):
        execution = manager.new_pipeline_execution(definition, repository_id="r", idempotency_key="k")
        running = manager.transition_pipeline(execution, P.RUNNING)
        retrying = manager.transition_pipeline(running, P.RETRYING, error=retryable_error)
        retrying = dataclasses.replace(retrying, current_stage="second")
        repo.create_pipeline_execution(retrying)
        assert repo.get_pipeline_execution(retrying.execution_id) == retrying

    def test_optional_fields_round_trip_as_none(self, repo, manager, definition):
        execution = manager.new_pipeline_execution(definition)
        repo.create_pipeline_execution(execution)
        loaded = repo.get_pipeline_execution(execution.execution_id)
        assert loaded == execution
        assert loaded.repository_id is None and loaded.idempotency_key is None
        assert loaded.started_at is None and loaded.last_error is None

    def test_update_and_retrieve(self, repo, seeded, manager, fatal_error):
        running = manager.transition_pipeline(seeded.execution, P.RUNNING)
        repo.update_pipeline_execution(running)
        assert repo.get_pipeline_execution(running.execution_id) == running
        failed = manager.transition_pipeline(running, P.FAILED, error=fatal_error)
        repo.update_pipeline_execution(failed)
        stored = repo.get_pipeline_execution(running.execution_id)
        assert stored == failed and stored.last_error == fatal_error and stored.completed_at is not None

    def test_update_does_not_touch_unrelated_fields_or_records(self, repo, seeded, manager, definition):
        other = manager.new_pipeline_execution(definition, idempotency_key="other")
        repo.create_pipeline_execution(other)
        before_stages = repo.list_stage_executions(seeded.execution.execution_id)
        snapshot_before = raw(repo, "SELECT definition_snapshot FROM pipeline_executions "
                                    "WHERE execution_id = ?", (seeded.execution.execution_id,))
        running = manager.transition_pipeline(seeded.execution, P.RUNNING)
        repo.update_pipeline_execution(running)
        stored = repo.get_pipeline_execution(running.execution_id)
        assert (stored.repository_id, stored.idempotency_key, stored.created_at) == \
               ("repo-1", "key-1", seeded.execution.created_at)
        assert repo.get_pipeline_execution(other.execution_id) == other
        assert repo.list_stage_executions(running.execution_id) == before_stages
        assert raw(repo, "SELECT definition_snapshot FROM pipeline_executions WHERE execution_id = ?",
                   (running.execution_id,)) == snapshot_before

    @pytest.mark.parametrize("change", [
        dict(pipeline_id="different"), dict(idempotency_key="different"),
        dict(repository_id="different"), dict(created_at=at(999)),
        dict(pipeline_type=PipelineType.OUTBOUND),
    ])
    def test_identity_fields_cannot_be_changed_by_update(self, repo, seeded, change):
        with pytest.raises(ImmutableFieldError) as info:
            repo.update_pipeline_execution(dataclasses.replace(seeded.execution, **change))
        assert info.value.fields == (next(iter(change)),)
        assert repo.get_pipeline_execution(seeded.execution.execution_id) == seeded.execution

    def test_missing_records(self, repo, manager, definition):
        with pytest.raises(RecordNotFoundError) as info:
            repo.get_pipeline_execution("nope")
        assert info.value.entity == "pipeline execution" and info.value.record_id == "nope"
        with pytest.raises(RecordNotFoundError):
            repo.update_pipeline_execution(manager.new_pipeline_execution(definition))
        with pytest.raises(RecordNotFoundError):
            repo.get_definition_snapshot("nope")
        assert repo.find_pipeline_execution_by_idempotency_key("demo", "nope") is None
        assert repo.list_pipeline_executions(pipeline_id="nope") == []

    def test_duplicate_execution_id_rejected(self, repo, seeded, definition, manager):
        clone = dataclasses.replace(seeded.execution, idempotency_key="another-key")
        with pytest.raises(DuplicateRecordError) as info:
            repo.create_pipeline_execution(clone)
        assert not isinstance(info.value, IdempotencyConflictError)
        assert count(repo, "pipeline_executions") == 1

    def test_list_filters_and_order(self, repo, manager, definition):
        first = manager.new_pipeline_execution(definition)
        second = manager.new_pipeline_execution(definition)
        third = manager.new_pipeline_execution(
            PipelineDefinition("other", PipelineType.OUTBOUND))
        for e in (first, second, third):
            repo.create_pipeline_execution(e)
        repo.update_pipeline_execution(manager.transition_pipeline(second, P.RUNNING))
        assert [e.execution_id for e in repo.list_pipeline_executions()] == \
               [first.execution_id, second.execution_id, third.execution_id]
        assert [e.execution_id for e in repo.list_pipeline_executions(pipeline_id="demo")] == \
               [first.execution_id, second.execution_id]
        assert [e.execution_id for e in repo.list_pipeline_executions(state=P.RUNNING)] == \
               [second.execution_id]

    def test_definition_snapshot_round_trip(self, repo, seeded, definition, manager):
        assert repo.get_definition_snapshot(seeded.execution.execution_id) == definition
        plain = manager.new_pipeline_execution(definition)
        repo.create_pipeline_execution(plain)
        assert repo.get_definition_snapshot(plain.execution_id) is None

    def test_mismatched_definition_is_rejected(self, repo, manager, definition):
        execution = manager.new_pipeline_execution(definition)
        wrong = PipelineDefinition("different", PipelineType.INBOUND)
        with pytest.raises(IntegrityViolationError):
            repo.create_pipeline_execution(execution, definition=wrong)
        assert count(repo, "pipeline_executions") == 0

    def test_naive_datetime_is_rejected_and_nothing_stored(self, repo, manager, definition):
        execution = dataclasses.replace(
            manager.new_pipeline_execution(definition), created_at=datetime(2026, 1, 1)
        )
        with pytest.raises(SerializationError, match="naive"):
            repo.create_pipeline_execution(execution)
        assert count(repo, "pipeline_executions") == 0

    def test_repository_is_a_pipeline_repository(self, repo):
        assert isinstance(repo, PipelineRepository)
        with pytest.raises(TypeError):
            PipelineRepository()  # abstract


# ================================================================ STAGE EXECUTIONS
class TestStageExecutions:
    def test_create_and_retrieve(self, repo, seeded):
        for stage in seeded.stages:
            assert repo.get_stage_execution(stage.stage_execution_id) == stage

    def test_parent_child_relationship_and_order(self, repo, seeded, manager, definition):
        other = manager.new_pipeline_execution(definition, idempotency_key="other")
        repo.create_pipeline_execution(other)
        other_stages = manager.new_stage_executions(definition, other.execution_id)
        repo.create_stage_executions(other_stages)
        mine = repo.list_stage_executions(seeded.execution.execution_id)
        assert [s.stage_name for s in mine] == ["first", "second", "third"]
        assert all(s.execution_id == seeded.execution.execution_id for s in mine)
        assert [s.stage_name for s in repo.list_stage_executions(other.execution_id)] == \
               ["first", "second", "third"]
        assert repo.list_stage_executions("unknown") == []

    def test_update_state(self, repo, seeded, manager, fatal_error):
        first = seeded.stages[0]
        running = manager.transition_stage(first, S.RUNNING)
        # current_attempt_id must reference a persisted attempt, so persist it atomically.
        attempt = StageAttempt(running.current_attempt_id, running.stage_execution_id,
                               running.execution_id, running.attempt_count, S.RUNNING, running.started_at)
        repo.create_stage_attempt(attempt, stage=running)
        failed = manager.transition_stage(running, S.FAILED, error=fatal_error)
        repo.update_stage_execution(failed)
        stored = repo.get_stage_execution(first.stage_execution_id)
        assert stored == failed and stored.state is S.FAILED and stored.last_error == fatal_error
        assert repo.get_stage_execution(seeded.stages[1].stage_execution_id) == seeded.stages[1]

    def test_artifact_id_lists_round_trip(self, repo, seeded):
        stage = dataclasses.replace(
            seeded.stages[0], input_artifact_ids=("in-1", "in-2"), output_artifact_ids=("out-1",)
        )
        repo.update_stage_execution(stage)
        stored = repo.get_stage_execution(stage.stage_execution_id)
        assert stored.input_artifact_ids == ("in-1", "in-2") and stored.output_artifact_ids == ("out-1",)

    def test_stage_name_unique_within_execution(self, repo, seeded, manager, definition):
        duplicate = dataclasses.replace(seeded.stages[0], stage_execution_id="another-id")
        with pytest.raises(DuplicateRecordError):
            repo.create_stage_execution(duplicate)

    def test_batch_create_is_atomic(self, repo, manager, definition):
        execution = manager.new_pipeline_execution(definition)
        repo.create_pipeline_execution(execution)
        good, _, _ = manager.new_stage_executions(definition, execution.execution_id)
        clash = dataclasses.replace(good, stage_execution_id="clash")  # same stage_name
        with pytest.raises(DuplicateRecordError):
            repo.create_stage_executions([good, clash])
        assert repo.list_stage_executions(execution.execution_id) == []

    @pytest.mark.parametrize("change", [
        dict(stage_name="renamed"), dict(created_at=at(999)), dict(execution_id="other-exec"),
    ])
    def test_identity_fields_cannot_be_changed(self, repo, seeded, change):
        with pytest.raises(ImmutableFieldError):
            repo.update_stage_execution(dataclasses.replace(seeded.stages[0], **change))

    def test_update_missing_stage(self, repo, seeded, manager, definition):
        ghost = manager.new_stage_executions(definition, seeded.execution.execution_id)[0]
        with pytest.raises(RecordNotFoundError):
            repo.update_stage_execution(ghost)
        with pytest.raises(RecordNotFoundError):
            repo.get_stage_execution("nope")

    def test_current_attempt_must_reference_a_persisted_attempt_of_that_stage(self, repo, seeded, manager):
        running = manager.transition_stage(seeded.stages[0], S.RUNNING)  # attempt NOT persisted
        with pytest.raises(IntegrityViolationError):
            repo.update_stage_execution(running)
        assert repo.get_stage_execution(running.stage_execution_id) == seeded.stages[0]


# ================================================================= STAGE ATTEMPTS
class TestStageAttempts:
    def test_multiple_attempts_have_independent_history(self, repo, seeded, manager, retryable_error, fatal_error):
        stage = seeded.stages[0]
        running, first = start_attempt(repo, manager, stage)
        failed_first = fail(first, retryable_error)
        failed_stage = manager.transition_stage(running, S.RETRYING, error=retryable_error)
        repo.update_stage_attempt(failed_first, stage=failed_stage)

        running2, second = start_attempt(repo, manager, failed_stage)
        failed_second = fail(second, fatal_error)
        repo.update_stage_attempt(failed_second)

        attempts = repo.list_stage_attempts(stage.stage_execution_id)
        assert [a.attempt_number for a in attempts] == [1, 2]
        assert attempts == [failed_first, failed_second]
        assert attempts[0].attempt_id != attempts[1].attempt_id
        assert attempts[0].error == retryable_error and attempts[1].error == fatal_error
        aggregate = repo.get_stage_execution(stage.stage_execution_id)
        assert aggregate.attempt_count == 2 and aggregate.current_attempt_id == second.attempt_id

    def test_get_attempt_round_trip_with_error_and_artifacts(self, repo, seeded, manager, retryable_error):
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        done = dataclasses.replace(
            fail(attempt, retryable_error), output_artifact_ids=("o1", "o2"),
        )
        repo.update_stage_attempt(done)
        stored = repo.get_stage_attempt(attempt.attempt_id)
        assert stored == done and stored.error == retryable_error
        assert stored.error.details is None and stored.output_artifact_ids == ("o1", "o2")

    def test_attempt_update_leaves_siblings_untouched(self, repo, seeded, manager, retryable_error):
        _, attempt_a = start_attempt(repo, manager, seeded.stages[0])
        _, attempt_b = start_attempt(repo, manager, seeded.stages[1])
        repo.update_stage_attempt(fail(attempt_a, retryable_error))
        assert repo.get_stage_attempt(attempt_b.attempt_id) == attempt_b

    def test_attempt_number_unique_per_stage(self, repo, seeded, manager):
        _, attempt = start_attempt(repo, manager, seeded.stages[0])
        clash = dataclasses.replace(attempt, attempt_id="different-id")
        with pytest.raises(DuplicateRecordError):
            repo.create_stage_attempt(clash)

    def test_duplicate_attempt_id_rejected(self, repo, seeded, manager):
        _, attempt = start_attempt(repo, manager, seeded.stages[0])
        with pytest.raises(DuplicateRecordError):
            repo.create_stage_attempt(dataclasses.replace(attempt, attempt_number=2))

    def test_attempt_must_agree_with_its_stage_and_execution(self, repo, seeded, manager, definition):
        stage = seeded.stages[0]
        other = manager.new_pipeline_execution(definition, idempotency_key="other")
        repo.create_pipeline_execution(other)
        repo.create_stage_executions(manager.new_stage_executions(definition, other.execution_id))
        mismatched = StageAttempt("a-x", stage.stage_execution_id, other.execution_id, 1, S.RUNNING, at(1))
        with pytest.raises(IntegrityViolationError):
            repo.create_stage_attempt(mismatched)
        orphan = StageAttempt("a-y", "no-stage", seeded.execution.execution_id, 1, S.RUNNING, at(1))
        with pytest.raises(IntegrityViolationError):
            repo.create_stage_attempt(orphan)

    @pytest.mark.parametrize("change", [
        dict(attempt_number=9), dict(started_at=at(999)), dict(input_artifact_ids=("x",)),
    ])
    def test_attempt_identity_cannot_be_changed(self, repo, seeded, manager, change):
        _, attempt = start_attempt(repo, manager, seeded.stages[0])
        with pytest.raises(ImmutableFieldError):
            repo.update_stage_attempt(dataclasses.replace(attempt, **change))

    def test_missing_attempt(self, repo, seeded):
        with pytest.raises(RecordNotFoundError):
            repo.get_stage_attempt("nope")
        ghost = StageAttempt("ghost", seeded.stages[0].stage_execution_id,
                             seeded.execution.execution_id, 1, S.RUNNING, at(1))
        with pytest.raises(RecordNotFoundError):
            repo.update_stage_attempt(ghost)
        assert repo.list_stage_attempts("nope") == []

    def test_companion_stage_must_be_the_attempts_parent(self, repo, seeded, manager):
        running = manager.transition_stage(seeded.stages[0], S.RUNNING)
        attempt = StageAttempt(running.current_attempt_id, running.stage_execution_id,
                               running.execution_id, 1, S.RUNNING, running.started_at)
        wrong_stage = seeded.stages[1]
        with pytest.raises(IntegrityViolationError):
            repo.create_stage_attempt(attempt, stage=wrong_stage)
        assert count(repo, "stage_attempts") == 0


# ================================================================ ARTIFACT METADATA
class TestArtifactMetadata:
    @pytest.fixture
    def running(self, repo, seeded, manager):
        return start_attempt(repo, manager, seeded.stages[0])

    def test_save_and_retrieve_round_trip(self, repo, seeded, running):
        _, attempt = running
        artifact = make_artifact(seeded.execution.execution_id, "first", attempt.attempt_id)
        repo.save_artifact_metadata(artifact)
        stored = repo.get_artifact_metadata("art-1")
        assert stored == artifact
        assert stored.metadata == {"format": "junit", "tests": 12}
        assert (stored.size_bytes, stored.checksum_sha256) == (2048, "ab" * 32)

    def test_optional_size_and_checksum_none(self, repo, seeded, running):
        artifact = make_artifact(seeded.execution.execution_id, "first", running[1].attempt_id,
                                 size_bytes=None, checksum_sha256=None, metadata={})
        repo.save_artifact_metadata(artifact)
        assert repo.get_artifact_metadata("art-1") == artifact

    def test_associations_and_listing_filters(self, repo, seeded, running, manager):
        _, attempt1 = running
        _, attempt2 = start_attempt(repo, manager, seeded.stages[1])
        eid = seeded.execution.execution_id
        repo.save_artifact_metadata(make_artifact(eid, "first", attempt1.attempt_id, "a1", created_at=at(1)))
        repo.save_artifact_metadata(make_artifact(eid, "first", attempt1.attempt_id, "a2",
                                                  artifact_type="file", created_at=at(2)))
        repo.save_artifact_metadata(make_artifact(eid, "second", attempt2.attempt_id, "a3", created_at=at(3)))
        assert [a.artifact_id for a in repo.list_artifacts(eid)] == ["a1", "a2", "a3"]
        assert [a.artifact_id for a in repo.list_artifacts(eid, producing_stage="first")] == ["a1", "a2"]
        assert [a.artifact_id for a in repo.list_artifacts(eid, artifact_type="file")] == ["a2"]
        assert repo.list_artifacts("unknown") == []

    def test_producing_stage_must_exist_in_the_execution(self, repo, seeded, running):
        artifact = make_artifact(seeded.execution.execution_id, "no_such_stage", running[1].attempt_id)
        with pytest.raises(IntegrityViolationError):
            repo.save_artifact_metadata(artifact)

    def test_producing_attempt_must_exist(self, repo, seeded):
        artifact = make_artifact(seeded.execution.execution_id, "first", "ghost-attempt")
        with pytest.raises(IntegrityViolationError):
            repo.save_artifact_metadata(artifact)

    def test_attempt_must_belong_to_the_producing_stage(self, repo, seeded, running):
        artifact = make_artifact(seeded.execution.execution_id, "second", running[1].attempt_id)
        with pytest.raises(IntegrityViolationError, match="belongs to stage"):
            repo.save_artifact_metadata(artifact)
        assert count(repo, "artifact_metadata") == 0

    def test_execution_must_match_the_attempts_execution(self, repo, seeded, running, manager, definition):
        other = manager.new_pipeline_execution(definition, idempotency_key="other")
        repo.create_pipeline_execution(other)
        repo.create_stage_executions(manager.new_stage_executions(definition, other.execution_id))
        artifact = make_artifact(other.execution_id, "first", running[1].attempt_id)
        with pytest.raises(IntegrityViolationError):
            repo.save_artifact_metadata(artifact)

    def test_duplicate_artifact_id_rejected(self, repo, seeded, running):
        artifact = make_artifact(seeded.execution.execution_id, "first", running[1].attempt_id)
        repo.save_artifact_metadata(artifact)
        with pytest.raises(DuplicateRecordError):
            repo.save_artifact_metadata(artifact)
        assert count(repo, "artifact_metadata") == 1

    def test_non_json_metadata_rejected_and_nothing_stored(self, repo, seeded, running):
        artifact = make_artifact(seeded.execution.execution_id, "first", running[1].attempt_id,
                                 metadata={"bad": object()})
        with pytest.raises(SerializationError):
            repo.save_artifact_metadata(artifact)
        assert count(repo, "artifact_metadata") == 0

    def test_missing_artifact(self, repo):
        with pytest.raises(RecordNotFoundError):
            repo.get_artifact_metadata("nope")

    def test_database_stores_metadata_only(self, repo, seeded, running):
        repo.save_artifact_metadata(make_artifact(seeded.execution.execution_id, "first", running[1].attempt_id))
        columns = {r[1] for r in raw(repo, "PRAGMA table_info(artifact_metadata)")}
        assert not {"content", "data", "bytes", "blob", "payload"} & columns


# ================================================================ EXECUTION EVENTS
class TestExecutionEvents:
    def test_record_and_retrieve_round_trip(self, repo, seeded, make_event):
        event = make_event(
            seeded.execution.execution_id, previous_state="PENDING", new_state="RUNNING",
            data={"duration_ms": 12, "retry_count": 0, "nested": {"k": [1, 2]}},
        )
        repo.record_event(event)
        [stored] = repo.list_events(seeded.execution.execution_id)
        assert stored == event and stored.data["nested"] == {"k": [1, 2]}

    def test_chronological_order_with_insertion_order_as_tiebreaker(self, repo, seeded, make_event):
        eid = seeded.execution.execution_id
        late = make_event(eid, occurred_at=at(50), event_type="late")
        early = make_event(eid, occurred_at=at(10), event_type="early")
        tie_a = make_event(eid, occurred_at=at(30), event_type="tie_a")
        tie_b = make_event(eid, occurred_at=at(30), event_type="tie_b")
        for event in (late, tie_a, early, tie_b):  # deliberately out of order
            repo.record_event(event)
        assert [e.event_type for e in repo.list_events(eid)] == ["early", "tie_a", "tie_b", "late"]

    def test_associations_and_filters(self, repo, seeded, manager, make_event):
        eid = seeded.execution.execution_id
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        sid = running.stage_execution_id
        repo.record_event(make_event(eid, event_type="pipeline_level"))
        repo.record_event(make_event(eid, stage_execution_id=sid, event_type="stage_level"))
        repo.record_event(make_event(eid, stage_execution_id=sid, attempt_id=attempt.attempt_id,
                                     event_type="attempt_level"))
        assert [e.event_type for e in repo.list_events(eid)] == \
               ["pipeline_level", "stage_level", "attempt_level"]
        assert [e.event_type for e in repo.list_events(eid, stage_execution_id=sid)] == \
               ["stage_level", "attempt_level"]
        assert [e.event_type for e in repo.list_events(eid, attempt_id=attempt.attempt_id)] == \
               ["attempt_level"]
        assert repo.list_events("unknown") == []

    def test_event_must_reference_existing_records(self, repo, seeded, make_event):
        eid = seeded.execution.execution_id
        with pytest.raises(IntegrityViolationError):
            repo.record_event(make_event("no-such-execution"))
        with pytest.raises(IntegrityViolationError):
            repo.record_event(make_event(eid, stage_execution_id="no-such-stage"))
        assert count(repo, "execution_events") == 0

    def test_event_stage_must_belong_to_event_execution(self, repo, seeded, manager, definition, make_event):
        other = manager.new_pipeline_execution(definition, idempotency_key="other")
        repo.create_pipeline_execution(other)
        with pytest.raises(IntegrityViolationError):
            repo.record_event(make_event(other.execution_id,
                                         stage_execution_id=seeded.stages[0].stage_execution_id))

    def test_event_attempt_must_belong_to_event_stage(self, repo, seeded, manager, make_event):
        eid = seeded.execution.execution_id
        _, attempt = start_attempt(repo, manager, seeded.stages[0])
        with pytest.raises(IntegrityViolationError):
            repo.record_event(make_event(eid, stage_execution_id=seeded.stages[1].stage_execution_id,
                                         attempt_id=attempt.attempt_id))

    def test_duplicate_event_id_rejected(self, repo, seeded, make_event):
        event = make_event(seeded.execution.execution_id)
        repo.record_event(event)
        with pytest.raises(DuplicateRecordError):
            repo.record_event(event)

    def test_non_json_event_data_rejected(self, repo, seeded, make_event):
        with pytest.raises(SerializationError):
            repo.record_event(make_event(seeded.execution.execution_id, data={"x": object()}))
        assert count(repo, "execution_events") == 0

    def test_event_model_validation(self):
        with pytest.raises(ValueError):
            ExecutionEvent("", "e", "t", NOW)
        with pytest.raises(ValueError, match="requires stage_execution_id"):
            ExecutionEvent("ev", "e", "t", NOW, attempt_id="a")
        with pytest.raises(ValueError, match="known state"):
            ExecutionEvent("ev", "e", "t", NOW, new_state="BOGUS")


# ==================================================================== TRANSACTIONS
class TestTransactions:
    def test_stage_update_and_event_commit_together(self, repo, seeded, manager, make_event, fatal_error):
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        failed = manager.transition_stage(running, S.FAILED, error=fatal_error)
        event = make_event(seeded.execution.execution_id, stage_execution_id=failed.stage_execution_id,
                           attempt_id=attempt.attempt_id, previous_state="RUNNING", new_state="FAILED")
        repo.update_stage_execution(failed, event=event)
        assert repo.get_stage_execution(failed.stage_execution_id) == failed
        assert repo.list_events(seeded.execution.execution_id) == [event]

    def test_failed_event_rolls_back_the_stage_update(self, repo, seeded, manager, make_event, fatal_error):
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        eid = seeded.execution.execution_id
        existing = make_event(eid)
        repo.record_event(existing)
        failed = manager.transition_stage(running, S.FAILED, error=fatal_error)
        clashing = dataclasses.replace(existing, stage_execution_id=failed.stage_execution_id)
        with pytest.raises(DuplicateRecordError):
            repo.update_stage_execution(failed, event=clashing)
        assert repo.get_stage_execution(failed.stage_execution_id) == running  # unchanged
        assert repo.list_events(eid) == [existing]

    def test_event_for_wrong_stage_is_rejected_before_any_write(self, repo, seeded, manager, make_event):
        running, _ = start_attempt(repo, manager, seeded.stages[0])
        wrong = make_event(seeded.execution.execution_id,
                           stage_execution_id=seeded.stages[1].stage_execution_id)
        done = dataclasses.replace(running, status_reason="x")
        with pytest.raises(IntegrityViolationError):
            repo.update_stage_execution(done, event=wrong)
        assert repo.get_stage_execution(running.stage_execution_id) == running
        wrong_exec = make_event("other-exec", stage_execution_id=running.stage_execution_id)
        with pytest.raises(IntegrityViolationError):
            repo.update_stage_execution(done, event=wrong_exec)

    def test_pipeline_update_and_event_are_atomic(self, repo, seeded, manager, make_event):
        eid = seeded.execution.execution_id
        running = manager.transition_pipeline(seeded.execution, P.RUNNING)
        repo.update_pipeline_execution(running, event=make_event(eid, new_state="RUNNING"))
        assert repo.get_pipeline_execution(eid) == running and len(repo.list_events(eid)) == 1
        completed = manager.transition_pipeline(running, P.COMPLETED)
        bad_event = make_event(eid, stage_execution_id="no-such-stage")
        with pytest.raises(IntegrityViolationError):
            repo.update_pipeline_execution(completed, event=bad_event)
        assert repo.get_pipeline_execution(eid) == running
        assert len(repo.list_events(eid)) == 1

    def test_attempt_and_stage_update_commit_together(self, repo, seeded, manager):
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        assert repo.get_stage_attempt(attempt.attempt_id) == attempt
        assert repo.get_stage_execution(running.stage_execution_id) == running

    def test_attempt_creation_rolls_back_if_stage_update_fails(self, repo, seeded, manager):
        stage = seeded.stages[0]
        running = manager.transition_stage(stage, S.RUNNING)
        attempt = StageAttempt(running.current_attempt_id, running.stage_execution_id,
                               running.execution_id, 1, S.RUNNING, running.started_at)
        broken_stage = dataclasses.replace(running, current_attempt_id="points-nowhere")
        with pytest.raises(IntegrityViolationError):
            repo.create_stage_attempt(attempt, stage=broken_stage)
        assert count(repo, "stage_attempts") == 0
        assert repo.get_stage_execution(stage.stage_execution_id) == stage

    def test_duplicate_attempt_number_rolls_back_companion_stage_and_event(
        self, repo, seeded, manager, make_event
    ):
        running, attempt = start_attempt(repo, manager, seeded.stages[0])
        retrying = manager.transition_stage(running, S.RETRYING,
                                            error=ErrorInfo("E", "m", retryable=True))
        repo.update_stage_execution(retrying)
        second = manager.transition_stage(retrying, S.RUNNING)
        clash = StageAttempt("new-attempt-id", second.stage_execution_id, second.execution_id,
                             1, S.RUNNING, second.started_at)  # attempt_number 1 already used
        # The companion event must reference the attempt's stage (see
        # TestAttemptCompanionEventAssociation), so this test's failure comes from the
        # duplicate attempt number only, and everything must still roll back.
        event = make_event(second.execution_id, stage_execution_id=second.stage_execution_id)
        with pytest.raises(DuplicateRecordError):
            repo.create_stage_attempt(clash, stage=second, event=event)
        assert repo.get_stage_execution(second.stage_execution_id) == retrying
        assert [a.attempt_id for a in repo.list_stage_attempts(second.stage_execution_id)] == \
               [attempt.attempt_id]
        assert repo.list_events(second.execution_id) == []

    def test_transaction_commits_multiple_operations(self, repo, manager, definition, make_event):
        execution = manager.new_pipeline_execution(definition)
        stages = manager.new_stage_executions(definition, execution.execution_id)
        with repo.transaction():
            repo.create_pipeline_execution(execution)
            repo.create_stage_executions(stages)
            repo.record_event(make_event(execution.execution_id))
        assert repo.get_pipeline_execution(execution.execution_id) == execution
        assert len(repo.list_stage_executions(execution.execution_id)) == 3
        assert len(repo.list_events(execution.execution_id)) == 1

    def test_transaction_rolls_back_everything_on_failure(self, repo, manager, definition, make_event):
        execution = manager.new_pipeline_execution(definition)
        stages = manager.new_stage_executions(definition, execution.execution_id)
        with pytest.raises(RuntimeError, match="intentional"):
            with repo.transaction():
                repo.create_pipeline_execution(execution)
                repo.create_stage_executions(stages)
                repo.record_event(make_event(execution.execution_id))
                repo.record_event(make_event(execution.execution_id))
                raise RuntimeError("intentional failure")
        for table in ("pipeline_executions", "stage_executions", "execution_events"):
            assert count(repo, table) == 0  # no partial history

    def test_failing_operation_inside_transaction_rolls_back_earlier_operations(
        self, repo, manager, definition
    ):
        execution = manager.new_pipeline_execution(definition)
        with pytest.raises(DuplicateRecordError):
            with repo.transaction():
                repo.create_pipeline_execution(execution)
                repo.create_pipeline_execution(execution)  # duplicate -> error
        assert count(repo, "pipeline_executions") == 0

    def test_nested_inner_failure_rolls_back_only_inner_work(self, repo, manager, definition, make_event):
        outer = manager.new_pipeline_execution(definition, idempotency_key="outer")
        inner = manager.new_pipeline_execution(definition, idempotency_key="inner")
        with repo.transaction():
            repo.create_pipeline_execution(outer)
            with pytest.raises(RuntimeError):
                with repo.transaction():
                    repo.create_pipeline_execution(inner)
                    raise RuntimeError("inner failure, handled")
            repo.record_event(make_event(outer.execution_id))
        assert [e.execution_id for e in repo.list_pipeline_executions()] == [outer.execution_id]
        assert len(repo.list_events(outer.execution_id)) == 1

    def test_database_is_usable_after_a_failed_transaction(self, repo, manager, definition):
        execution = manager.new_pipeline_execution(definition)
        with pytest.raises(RuntimeError):
            with repo.transaction():
                raise RuntimeError("x")
        repo.create_pipeline_execution(execution)  # new transaction starts cleanly
        assert repo._db._depth == 0
        assert not repo._db.connection.in_transaction

    def test_rolled_back_data_is_not_present_after_reopen(self, tmp_path, manager, definition):
        path = tmp_path / "gc.db"
        execution = manager.new_pipeline_execution(definition)
        with SqlitePipelineRepository.open(path) as repository:
            with pytest.raises(RuntimeError):
                with repository.transaction():
                    repository.create_pipeline_execution(execution)
                    raise RuntimeError("boom")
        with SqlitePipelineRepository.open(path) as repository:
            assert repository.list_pipeline_executions() == []


# ====================================================================== IDEMPOTENCY
class TestIdempotency:
    def test_same_key_is_rejected_with_the_existing_execution_id(self, repo, seeded, manager, definition):
        duplicate = manager.new_pipeline_execution(definition, idempotency_key="key-1")
        with pytest.raises(IdempotencyConflictError) as info:
            repo.create_pipeline_execution(duplicate)
        assert info.value.existing_execution_id == seeded.execution.execution_id
        assert (info.value.pipeline_id, info.value.idempotency_key) == ("demo", "key-1")
        assert count(repo, "pipeline_executions") == 1  # nothing silently created

    def test_get_or_create_returns_the_existing_execution(self, repo, seeded, manager, definition):
        duplicate = manager.new_pipeline_execution(definition, idempotency_key="key-1")
        result, created = repo.get_or_create_pipeline_execution(duplicate)
        assert created is False and result == seeded.execution
        assert count(repo, "pipeline_executions") == 1

    def test_get_or_create_returns_current_state_not_the_argument(self, repo, seeded, manager, definition):
        running = manager.transition_pipeline(seeded.execution, P.RUNNING)
        repo.update_pipeline_execution(running)
        duplicate = manager.new_pipeline_execution(definition, idempotency_key="key-1")
        result, created = repo.get_or_create_pipeline_execution(duplicate)
        assert not created and result.state is P.RUNNING

    def test_get_or_create_creates_when_new(self, repo, manager, definition):
        execution = manager.new_pipeline_execution(definition, idempotency_key="fresh")
        result, created = repo.get_or_create_pipeline_execution(execution, definition=definition)
        assert created is True and result == execution
        assert repo.get_pipeline_execution(execution.execution_id) == execution
        assert repo.get_definition_snapshot(execution.execution_id) == definition

    def test_different_keys_create_different_executions(self, repo, manager, definition):
        a = manager.new_pipeline_execution(definition, idempotency_key="a")
        b = manager.new_pipeline_execution(definition, idempotency_key="b")
        repo.create_pipeline_execution(a)
        repo.create_pipeline_execution(b)
        assert count(repo, "pipeline_executions") == 2

    def test_scope_is_pipeline_id_plus_key(self, repo, manager, definition):
        other_pipeline = PipelineDefinition("other", PipelineType.OUTBOUND)
        a = manager.new_pipeline_execution(definition, idempotency_key="shared")
        b = manager.new_pipeline_execution(other_pipeline, idempotency_key="shared")
        repo.create_pipeline_execution(a)
        repo.create_pipeline_execution(b)  # same key, different pipeline: allowed
        assert repo.find_pipeline_execution_by_idempotency_key("demo", "shared") == a
        assert repo.find_pipeline_execution_by_idempotency_key("other", "shared") == b
        # repository_id is NOT part of the scope
        c = manager.new_pipeline_execution(definition, repository_id="different-repo",
                                           idempotency_key="shared")
        with pytest.raises(IdempotencyConflictError):
            repo.create_pipeline_execution(c)

    def test_executions_without_a_key_are_never_deduplicated(self, repo, manager, definition):
        for _ in range(3):
            execution, created = repo.get_or_create_pipeline_execution(
                manager.new_pipeline_execution(definition))
            assert created
        assert count(repo, "pipeline_executions") == 3

    def test_empty_key_is_rejected(self, repo, manager, definition):
        execution = dataclasses.replace(manager.new_pipeline_execution(definition), idempotency_key="")
        with pytest.raises(IntegrityViolationError):
            repo.create_pipeline_execution(execution)

    def test_constraint_is_enforced_by_the_database_across_connections(self, tmp_path, manager, definition):
        path = tmp_path / "gc.db"
        first = manager.new_pipeline_execution(definition, idempotency_key="k")
        second = manager.new_pipeline_execution(definition, idempotency_key="k")
        with SqlitePipelineRepository.open(path) as a, SqlitePipelineRepository.open(path) as b:
            a.create_pipeline_execution(first)
            with pytest.raises(IdempotencyConflictError) as info:
                b.create_pipeline_execution(second)
            assert info.value.existing_execution_id == first.execution_id
            raw_duplicate = sqlite3.connect(path)
            with pytest.raises(sqlite3.IntegrityError):
                raw_duplicate.execute(
                    "INSERT INTO pipeline_executions (execution_id, pipeline_id, pipeline_type, state, "
                    "idempotency_key, created_at, updated_at) VALUES ('x','demo','inbound','PENDING',"
                    "'k','t','t')")
            raw_duplicate.close()

    def test_idempotency_survives_reopen(self, tmp_path, manager, definition):
        path = tmp_path / "gc.db"
        first = manager.new_pipeline_execution(definition, idempotency_key="k")
        with SqlitePipelineRepository.open(path) as repository:
            repository.create_pipeline_execution(first)
        with SqlitePipelineRepository.open(path) as repository:
            result, created = repository.get_or_create_pipeline_execution(
                manager.new_pipeline_execution(definition, idempotency_key="k"))
            assert not created and result == first


# ============================================================ PERSISTENCE AFTER REOPEN
class TestReopen:
    def test_full_execution_history_survives_close_and_reopen(
        self, tmp_path, manager, definition, make_event, retryable_error
    ):
        path = tmp_path / "gc.db"
        with SqlitePipelineRepository.open(path) as repo:
            execution = manager.new_pipeline_execution(
                definition, repository_id="repo-1", idempotency_key="reopen-key")
            repo.create_pipeline_execution(execution, definition=definition)
            stages = manager.new_stage_executions(definition, execution.execution_id)
            repo.create_stage_executions(stages)
            eid = execution.execution_id

            running_execution = manager.transition_pipeline(execution, P.RUNNING)
            repo.update_pipeline_execution(
                running_execution, event=make_event(eid, previous_state="PENDING", new_state="RUNNING"))

            running_stage, attempt1 = start_attempt(repo, manager, stages[0])
            failed_attempt1 = fail(attempt1, retryable_error)
            retrying_stage = manager.transition_stage(running_stage, S.RETRYING, error=retryable_error)
            repo.update_stage_attempt(
                failed_attempt1, stage=retrying_stage,
                event=make_event(eid, stage_execution_id=retrying_stage.stage_execution_id,
                                 attempt_id=attempt1.attempt_id, new_state="RETRYING"))

            running_again, attempt2 = start_attempt(repo, manager, retrying_stage)
            done_attempt2 = dataclasses.replace(
                attempt2, status=S.COMPLETED, completed_at=attempt2.started_at + timedelta(seconds=2),
                output_artifact_ids=("art-1",))
            artifact = make_artifact(eid, "first", attempt2.attempt_id)
            repo.save_artifact_metadata(artifact)
            completed_stage = dataclasses.replace(
                manager.transition_stage(running_again, S.COMPLETED), output_artifact_ids=("art-1",))
            repo.update_stage_attempt(done_attempt2, stage=completed_stage)
            expected_events = repo.list_events(eid)

        with SqlitePipelineRepository.open(path) as reopened:
            assert reopened.get_pipeline_execution(eid) == running_execution
            assert reopened.get_definition_snapshot(eid) == definition
            assert reopened.find_pipeline_execution_by_idempotency_key("demo", "reopen-key") == running_execution
            listed = reopened.list_stage_executions(eid)
            assert listed[0] == completed_stage and listed[1:] == list(stages[1:])
            assert reopened.list_stage_attempts(completed_stage.stage_execution_id) == \
                   [failed_attempt1, done_attempt2]
            assert reopened.get_stage_attempt(attempt1.attempt_id).error == retryable_error
            assert reopened.get_artifact_metadata("art-1") == artifact
            assert reopened.list_events(eid) == expected_events and len(expected_events) == 2
            # and it keeps working after reopening
            reopened.record_event(make_event(eid, event_type="after_reopen"))
            assert reopened.list_events(eid)[-1].event_type == "after_reopen"


# ===================================================== MALFORMED STORED DATA / BOUNDARY
class TestMalformedStoredData:
    def test_corrupt_stored_error_json(self, repo, seeded):
        raw(repo, "UPDATE pipeline_executions SET last_error = 'not json' WHERE execution_id = ?",
            (seeded.execution.execution_id,))
        with pytest.raises(SerializationError, match="Malformed stored pipeline execution"):
            repo.get_pipeline_execution(seeded.execution.execution_id)
        with pytest.raises(SerializationError):
            repo.list_pipeline_executions()

    def test_corrupt_stored_timestamp(self, repo, seeded):
        raw(repo, "UPDATE stage_executions SET created_at = 'yesterday' WHERE stage_execution_id = ?",
            (seeded.stages[0].stage_execution_id,))
        with pytest.raises(SerializationError, match="created_at"):
            repo.get_stage_execution(seeded.stages[0].stage_execution_id)

    def test_corrupt_enum_value_bypassing_check_constraint(self, repo, seeded):
        raw(repo, "PRAGMA ignore_check_constraints = ON")
        raw(repo, "UPDATE pipeline_executions SET state = 'BOGUS' WHERE execution_id = ?",
            (seeded.execution.execution_id,))
        raw(repo, "PRAGMA ignore_check_constraints = OFF")
        with pytest.raises(SerializationError, match="unknown PipelineState"):
            repo.get_pipeline_execution(seeded.execution.execution_id)

    def test_check_constraint_blocks_bogus_state_normally(self, repo, seeded):
        with pytest.raises(sqlite3.IntegrityError):
            raw(repo, "UPDATE pipeline_executions SET state = 'BOGUS'")

    def test_corrupt_artifact_metadata_json_and_attempt_fields(self, repo, seeded, manager):
        _, attempt = start_attempt(repo, manager, seeded.stages[0])
        repo.save_artifact_metadata(make_artifact(seeded.execution.execution_id, "first", attempt.attempt_id))
        raw(repo, "UPDATE artifact_metadata SET metadata = '[1,2]'")
        with pytest.raises(SerializationError, match="metadata"):
            repo.get_artifact_metadata("art-1")
        raw(repo, "PRAGMA ignore_check_constraints = ON")
        raw(repo, "UPDATE stage_attempts SET attempt_number = 0")
        raw(repo, "PRAGMA ignore_check_constraints = OFF")
        with pytest.raises(SerializationError, match="attempt_number"):
            repo.get_stage_attempt(attempt.attempt_id)

    def test_corrupt_event_data(self, repo, seeded, make_event):
        repo.record_event(make_event(seeded.execution.execution_id))
        raw(repo, "UPDATE execution_events SET data = '{broken'")
        with pytest.raises(SerializationError):
            repo.list_events(seeded.execution.execution_id)

    def test_corrupt_definition_snapshot(self, repo, seeded):
        raw(repo, "UPDATE pipeline_executions SET definition_snapshot = '{\"pipeline_id\": 1}'")
        with pytest.raises(SerializationError):
            repo.get_definition_snapshot(seeded.execution.execution_id)


class TestStateManagerBoundary:
    def test_repository_persists_what_it_is_given_and_does_not_validate_transitions(
        self, repo, seeded, manager
    ):
        # PENDING -> COMPLETED is illegal for the StateManager; the repository must not
        # duplicate those rules, validation is the application layer's responsibility.
        assert not manager.can_transition_pipeline(seeded.execution, P.COMPLETED)
        jumped = dataclasses.replace(seeded.execution, state=P.COMPLETED, completed_at=at(5))
        repo.update_pipeline_execution(jumped)
        assert repo.get_pipeline_execution(seeded.execution.execution_id).state is P.COMPLETED

    def test_persistence_package_does_not_import_transition_rules(self):
        assert not hasattr(sqlite_repository_module, "StateManager")
        assert not hasattr(sqlite_repository_module, "PIPELINE_TRANSITIONS")
        assert not hasattr(sqlite_repository_module, "STAGE_TRANSITIONS")


# ===================================================================================
# Regression: the companion event of create_stage_attempt / update_stage_attempt must
# belong to the same execution, the same stage AND (when it names one) the same attempt.
# Previously only the execution was checked, so an event for Stage B could be committed
# next to an attempt of Stage A.
# ===================================================================================
class TestAttemptCompanionEventAssociation:
    @pytest.fixture
    def world(self, repo, seeded, manager, make_event, retryable_error, definition):
        """Stage A has attempts a1 (failed) and a2 (running). Stage B has b1. A second
        execution exists too. Also prepares the not-yet-persisted a3 and a2's completion."""
        eid = seeded.execution.execution_id
        stage_a, stage_b = seeded.stages[0], seeded.stages[1]

        running_a1, a1 = start_attempt(repo, manager, stage_a)
        retrying_a = manager.transition_stage(running_a1, S.RETRYING, error=retryable_error)
        repo.update_stage_attempt(fail(a1, retryable_error), stage=retrying_a)
        running_a2, a2 = start_attempt(repo, manager, retrying_a)
        running_b, b1 = start_attempt(repo, manager, stage_b)

        other = manager.new_pipeline_execution(definition, idempotency_key="other-execution")
        repo.create_pipeline_execution(other)
        repo.create_stage_executions(manager.new_stage_executions(definition, other.execution_id))

        # operation "update": complete attempt a2 together with its stage
        completed_a2 = dataclasses.replace(
            a2, status=S.COMPLETED, completed_at=a2.started_at + timedelta(seconds=3))
        completed_stage_a = manager.transition_stage(running_a2, S.COMPLETED)
        # operation "create": a brand new attempt a3 for stage A
        retrying_a2 = manager.transition_stage(running_a2, S.RETRYING, error=retryable_error)
        running_a3 = manager.transition_stage(retrying_a2, S.RUNNING)
        a3 = StageAttempt(running_a3.current_attempt_id, running_a3.stage_execution_id,
                          running_a3.execution_id, running_a3.attempt_count, S.RUNNING,
                          running_a3.started_at)
        return SimpleNamespace(
            eid=eid, other=other, stage_a=stage_a, stage_b=stage_b, a1=a1, a2=a2, a3=a3, b1=b1,
            completed_a2=completed_a2, completed_stage_a=completed_stage_a, running_a3=running_a3,
            running_a2=running_a2, make_event=make_event,
        )

    @staticmethod
    def run(repo, world, op, event):
        if op == "create":
            repo.create_stage_attempt(world.a3, stage=world.running_a3, event=event)
        else:
            repo.update_stage_attempt(world.completed_a2, stage=world.completed_stage_a, event=event)

    @staticmethod
    def target_attempt_id(world, op):
        return world.a3.attempt_id if op == "create" else world.a2.attempt_id

    @staticmethod
    def other_attempt_of_same_stage(world, op):
        return world.a2.attempt_id if op == "create" else world.a1.attempt_id

    @staticmethod
    def snapshot(repo, world):
        """Everything the failed operation could have touched."""
        return {
            "stages": repo.list_stage_executions(world.eid),
            "attempts_a": repo.list_stage_attempts(world.stage_a.stage_execution_id),
            "attempts_b": repo.list_stage_attempts(world.stage_b.stage_execution_id),
            "events": repo.list_events(world.eid),
            "events_other": repo.list_events(world.other.execution_id),
            "counts": {t: count(repo, t) for t in
                       ("pipeline_executions", "stage_executions", "stage_attempts",
                        "execution_events", "artifact_metadata")},
        }

    # ---- 1. event belonging to a different stage
    @pytest.mark.parametrize("op", ["create", "update"])
    @pytest.mark.parametrize("with_stage_b_attempt", [False, True],
                             ids=["stage_only", "internally_consistent_stage_b_event"])
    def test_event_for_a_different_stage_is_rejected(self, repo, world, op, with_stage_b_attempt):
        event = world.make_event(
            world.eid, stage_execution_id=world.stage_b.stage_execution_id,
            attempt_id=world.b1.attempt_id if with_stage_b_attempt else None)
        with pytest.raises(IntegrityViolationError, match="stage"):
            self.run(repo, world, op, event)

    @pytest.mark.parametrize("op", ["create", "update"])
    def test_pipeline_level_event_without_a_stage_is_rejected(self, repo, world, op):
        with pytest.raises(IntegrityViolationError, match="stage"):
            self.run(repo, world, op, world.make_event(world.eid))

    # ---- 2. event belonging to a different attempt
    @pytest.mark.parametrize("op", ["create", "update"])
    def test_event_for_a_different_attempt_of_the_same_stage_is_rejected(self, repo, world, op):
        event = world.make_event(
            world.eid, stage_execution_id=world.stage_a.stage_execution_id,
            attempt_id=self.other_attempt_of_same_stage(world, op))
        with pytest.raises(IntegrityViolationError, match="attempt"):
            self.run(repo, world, op, event)

    @pytest.mark.parametrize("op", ["create", "update"])
    def test_event_naming_an_attempt_of_another_stage_is_rejected(self, repo, world, op):
        event = world.make_event(
            world.eid, stage_execution_id=world.stage_a.stage_execution_id,
            attempt_id=world.b1.attempt_id)
        with pytest.raises(IntegrityViolationError, match="attempt"):
            self.run(repo, world, op, event)

    # ---- 3. event belonging to a different execution
    @pytest.mark.parametrize("op", ["create", "update"])
    def test_event_for_a_different_execution_is_rejected(self, repo, world, op):
        event = world.make_event(
            world.other.execution_id, stage_execution_id=world.stage_a.stage_execution_id)
        with pytest.raises(IntegrityViolationError, match="execution"):
            self.run(repo, world, op, event)

    # ---- 4. valid matching event is accepted
    @pytest.mark.parametrize("op", ["create", "update"])
    @pytest.mark.parametrize("name_the_attempt", [False, True], ids=["stage_event", "attempt_event"])
    def test_valid_matching_event_is_accepted(self, repo, world, op, name_the_attempt):
        attempt_id = self.target_attempt_id(world, op)
        event = world.make_event(
            world.eid, stage_execution_id=world.stage_a.stage_execution_id,
            attempt_id=attempt_id if name_the_attempt else None,
            new_state="COMPLETED" if op == "update" else "RUNNING")
        self.run(repo, world, op, event)
        assert repo.list_events(world.eid)[-1] == event
        if op == "create":
            assert repo.get_stage_attempt(world.a3.attempt_id) == world.a3
            assert repo.get_stage_execution(world.stage_a.stage_execution_id) == world.running_a3
        else:
            assert repo.get_stage_attempt(world.a2.attempt_id) == world.completed_a2
            assert repo.get_stage_execution(world.stage_a.stage_execution_id) == world.completed_stage_a

    # ---- 5 and 6. rejection rolls back everything, nothing partial remains
    @pytest.mark.parametrize("op", ["create", "update"])
    @pytest.mark.parametrize("case", ["other_stage", "other_attempt", "other_execution"])
    def test_rejected_association_leaves_no_partial_state(self, repo, world, op, case):
        before = self.snapshot(repo, world)
        if case == "other_stage":
            event = world.make_event(world.eid, stage_execution_id=world.stage_b.stage_execution_id)
        elif case == "other_attempt":
            event = world.make_event(
                world.eid, stage_execution_id=world.stage_a.stage_execution_id,
                attempt_id=self.other_attempt_of_same_stage(world, op))
        else:
            event = world.make_event(
                world.other.execution_id, stage_execution_id=world.stage_a.stage_execution_id)
        with pytest.raises(IntegrityViolationError):
            self.run(repo, world, op, event)
        assert self.snapshot(repo, world) == before  # stage, attempts and events all unchanged
        if op == "create":
            with pytest.raises(RecordNotFoundError):
                repo.get_stage_attempt(world.a3.attempt_id)  # attempt was not created
        else:
            assert repo.get_stage_attempt(world.a2.attempt_id) == world.a2  # not updated
        assert raw(repo, "SELECT 1 FROM execution_events WHERE event_id = ?", (event.event_id,)) == []

    @pytest.mark.parametrize("op", ["create", "update"])
    def test_rejection_inside_an_outer_transaction_rolls_back_the_whole_transaction(
        self, repo, world, op
    ):
        before = self.snapshot(repo, world)
        earlier = world.make_event(world.eid, event_type="written_before_the_failure")
        bad = world.make_event(world.eid, stage_execution_id=world.stage_b.stage_execution_id)
        with pytest.raises(IntegrityViolationError):
            with repo.transaction():
                repo.record_event(earlier)               # succeeds inside the transaction
                self.run(repo, world, op, bad)           # rejected -> exception leaves the scope
        assert self.snapshot(repo, world) == before      # the earlier event is gone too
        assert earlier not in repo.list_events(world.eid)

    @pytest.mark.parametrize("op", ["create", "update"])
    def test_repository_is_fully_usable_after_a_rejection(self, repo, world, op):
        bad = world.make_event(world.eid, stage_execution_id=world.stage_b.stage_execution_id)
        with pytest.raises(IntegrityViolationError):
            self.run(repo, world, op, bad)
        good = world.make_event(world.eid, stage_execution_id=world.stage_a.stage_execution_id)
        self.run(repo, world, op, good)  # same operation now succeeds
        assert repo.list_events(world.eid)[-1] == good
