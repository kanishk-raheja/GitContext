"""SQLite connection management, transactions and schema versioning.

Design:
    * Standard-library ``sqlite3`` only. One connection per ``Database`` object.
    * The connection runs in autocommit mode (``isolation_level=None``) and this class
      issues BEGIN/COMMIT/ROLLBACK explicitly, so transaction boundaries are visible.
    * Foreign keys are enabled on every connection and verified.
    * File databases use WAL journaling and ``synchronous=FULL`` for durability.
    * Transactions nest: the outermost uses ``BEGIN IMMEDIATE``, inner ones use
      SAVEPOINTs, so a caller can compose several repository operations atomically.
    * A ``Database`` is intended for use from the thread that opened it.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from importlib import resources
from pathlib import Path

from gitcontext.pipeline.persistence.errors import (
    DatabaseClosedError,
    DatabaseConnectionError,
    MigrationError,
    SchemaVersionError,
    TransactionError,
)
from gitcontext.pipeline.persistence.serialization import datetime_to_text

ENV_DB_PATH = "GITCONTEXT_DB_PATH"
MEMORY = ":memory:"
LATEST_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class Migration:
    """One schema step. ``sql`` is a script of statements run in a single transaction."""

    version: int
    description: str
    sql: str


def load_schema_sql() -> str:
    return resources.files("gitcontext.pipeline.persistence").joinpath("schema.sql").read_text(
        encoding="utf-8"
    )


def default_migrations() -> tuple[Migration, ...]:
    """All migrations known to this version of the code, in order."""
    return (Migration(1, "initial schema", load_schema_sql()),)


def split_statements(sql: str) -> list[str]:
    """Split a SQL script into complete statements (comment-only lines are dropped)."""
    statements: list[str] = []
    buffer: list[str] = []
    for line in sql.splitlines():
        stripped = line.strip()
        if not buffer and (not stripped or stripped.startswith("--")):
            continue
        buffer.append(line)
        candidate = "\n".join(buffer)
        if sqlite3.complete_statement(candidate):
            statements.append(candidate.strip())
            buffer = []
    if "".join(buffer).strip():
        raise ValueError("SQL script ends with an incomplete statement")
    return statements


def _validate_migrations(migrations: Sequence[Migration]) -> None:
    if not migrations:
        raise ValueError("at least one migration is required")
    for expected, migration in enumerate(migrations, start=1):
        if migration.version != expected:
            raise ValueError(
                f"migrations must be numbered 1..N without gaps; expected {expected}, "
                f"got {migration.version}"
            )


class Database:
    """A configurable SQLite database. Use as a context manager or call close()."""

    def __init__(self, path: str | os.PathLike[str], *, timeout: float = 5.0) -> None:
        text = os.fspath(path)
        self._memory = text in (MEMORY, "")
        self._path = MEMORY if self._memory else text
        self._timeout = timeout
        self._conn: sqlite3.Connection | None = None
        self._depth = 0

    # ------------------------------------------------------------ construction
    @classmethod
    def in_memory(cls) -> Database:
        return cls(MEMORY)

    @classmethod
    def from_environment(
        cls, env_var: str = ENV_DB_PATH, *, environ: Mapping[str, str] | None = None
    ) -> Database:
        """Build a Database from an environment variable. There is no default path."""
        value = (os.environ if environ is None else environ).get(env_var)
        if not value:
            raise DatabaseConnectionError(
                f"Environment variable {env_var} is not set; provide a database path explicitly"
            )
        return cls(value)

    @property
    def path(self) -> str:
        return self._path

    @property
    def is_memory(self) -> bool:
        return self._memory

    # ---------------------------------------------------------------- lifecycle
    def connect(self) -> Database:
        """Open the connection (idempotent). Returns self."""
        if self._conn is not None:
            return self
        if not self._memory:
            parent = Path(self._path).expanduser().resolve().parent
            if not parent.is_dir():
                raise DatabaseConnectionError(f"Directory for database does not exist: {parent}")
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(
                self._path if self._memory else str(Path(self._path).expanduser()),
                timeout=self._timeout,
                isolation_level=None,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            if conn.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
                raise DatabaseConnectionError("SQLite could not enable foreign key enforcement")
            if not self._memory:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = FULL")
        except sqlite3.Error as exc:
            if conn is not None:
                conn.close()
            raise DatabaseConnectionError(f"Cannot open database {self._path!r}: {exc}") from exc
        except DatabaseConnectionError:
            if conn is not None:
                conn.close()
            raise
        self._conn = conn
        self._depth = 0
        return self

    def close(self) -> None:
        """Close the connection (idempotent). An open transaction is rolled back."""
        conn, self._conn = self._conn, None
        self._depth = 0
        if conn is None:
            return
        try:
            if conn.in_transaction:
                conn.rollback()
        finally:
            conn.close()

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    @property
    def connection(self) -> sqlite3.Connection:
        if self._conn is None:
            raise DatabaseClosedError("Database is closed; call connect() first")
        return self._conn

    def __enter__(self) -> Database:
        return self.connect()

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # ------------------------------------------------------------- transactions
    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run a block atomically: commit on success, roll back on any exception.

        Nested calls become SAVEPOINTs, so an inner failure rolls back only the inner
        block, while an exception that propagates out of the outer block rolls back
        everything.
        """
        conn = self.connection
        savepoint: str | None = None
        try:
            if self._depth == 0:
                conn.execute("BEGIN IMMEDIATE")
            else:
                savepoint = f"gc_sp_{self._depth}"
                conn.execute(f"SAVEPOINT {savepoint}")
        except sqlite3.Error as exc:
            raise TransactionError(f"Could not begin transaction: {exc}") from exc
        self._depth += 1
        try:
            yield conn
        except BaseException:
            self._depth -= 1
            self._rollback(conn, savepoint)
            raise
        self._depth -= 1
        try:
            if savepoint is None:
                conn.execute("COMMIT")
            else:
                conn.execute(f"RELEASE {savepoint}")
        except sqlite3.Error as exc:
            self._rollback(conn, savepoint)
            raise TransactionError(f"Could not commit transaction: {exc}") from exc

    @staticmethod
    def _rollback(conn: sqlite3.Connection, savepoint: str | None) -> None:
        try:
            if savepoint is None:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            else:
                conn.execute(f"ROLLBACK TO {savepoint}")
                conn.execute(f"RELEASE {savepoint}")
        except sqlite3.Error:
            # Nothing more can be done; the original exception is what the caller needs.
            pass

    # ------------------------------------------------------------------ schema
    def schema_version(self) -> int:
        """Current schema version: 0 for an empty database.

        Raises SchemaVersionError for a non-empty database that has no version
        table, so an unrelated database is never modified.
        """
        conn = self.connection
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            )
        }
        if not tables:
            return 0
        if "schema_migrations" not in tables:
            raise SchemaVersionError(
                "Database contains tables but no schema_migrations table; it is not a "
                "GitContext database (or is unversioned). Refusing to modify it."
            )
        version = conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone()[0]
        if version is None:
            raise SchemaVersionError("schema_migrations exists but records no version")
        return int(version)

    def initialize(self, migrations: Sequence[Migration] | None = None) -> int:
        """Create the schema or upgrade it to the latest version. Returns that version.

        Existing data is never dropped: only migrations newer than the current
        version are applied, each in its own transaction. A database whose version
        is newer than this code is refused rather than touched.
        """
        steps = tuple(default_migrations() if migrations is None else migrations)
        _validate_migrations(steps)
        latest = steps[-1].version
        current = self.schema_version()
        if current > latest:
            raise SchemaVersionError(
                f"Database schema version {current} is newer than the latest version "
                f"{latest} known to this code; refusing to open it"
            )
        for migration in steps:
            if migration.version > current:
                self._apply(migration)
        return latest

    def _apply(self, migration: Migration) -> None:
        try:
            with self.transaction() as conn:
                for statement in split_statements(migration.sql):
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO schema_migrations (version, description, applied_at) VALUES (?, ?, ?)",
                    (
                        migration.version,
                        migration.description,
                        datetime_to_text(datetime.now(timezone.utc), field="applied_at"),
                    ),
                )
        except (sqlite3.Error, ValueError) as exc:
            raise MigrationError(
                f"Migration {migration.version} ({migration.description}) failed and was "
                f"rolled back: {exc}"
            ) from exc
