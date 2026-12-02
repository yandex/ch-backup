"""Durable transitions of individual restored parts."""

import json
import os
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from enum import Enum
from fcntl import LOCK_EX, flock
from pathlib import Path
from typing import Iterator, NamedTuple
from uuid import uuid4

from ch_backup.backup.metadata import PartMetadata
from ch_backup.command_context import restore_workers
from ch_backup.exceptions import ClickhouseBackupError


class PartState(str, Enum):
    """Last confirmed step of a part."""

    NOT_DOWNLOADED = "not_downloaded"
    INVALID = "invalid"
    DOWNLOADED = "downloaded"
    ATTACHING = "attaching"
    RESTORED = "restored"


class Progress(NamedTuple):
    """The state and token a callback must present."""

    state: PartState
    attempt: str


class RestoreContext:
    """Store each transition and its diagnostic in the same durable transaction."""

    def __init__(self, config: dict):
        """Keep the configured journal path across upgrades."""
        self.path = Path(config["restore_context_path"])
        self.scope: str
        self.resuming: set[tuple[str, str]] = set()
        self.node: str
        self._db: sqlite3.Connection
        self._failed_parts: set[tuple[str, str, str]] = set()
        self._chown_failed = False

    @contextmanager
    def open(self) -> Iterator[None]:
        """Serialize restore processes even when cluster locking is disabled."""
        with open(str(self.path) + ".lock", "a+b") as lock:
            flock(lock, LOCK_EX)
            self._prepare_file()
            with closing(sqlite3.connect(self.path)) as self._db:
                self.resuming.clear()
                self._failed_parts.clear()
                self._chown_failed = False
                version = self._db.execute("PRAGMA user_version").fetchone()[0]
                if version != 1:
                    raise ClickhouseBackupError(
                        f"Unsupported restore journal version {version}"
                    )
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.execute("PRAGMA fullfsync=ON")
                if self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                    raise ClickhouseBackupError("Cannot enable WAL for restore journal")
                with restore_workers(self.path):
                    yield

    def _prepare_file(self) -> None:
        """Publish a complete database and retain the legacy JSON before replacing it."""
        legacy = None
        if self.path.exists():
            with self.path.open("rb") as stream:
                if stream.read(16) == b"SQLite format 3\x00":
                    return
                stream.seek(0)
                try:
                    legacy = json.load(stream)
                except (UnicodeError, json.JSONDecodeError) as error:
                    raise ClickhouseBackupError(
                        f"Invalid legacy restore journal: {self.path}"
                    ) from error
                if not isinstance(legacy, dict) or "databases" not in legacy:
                    raise ClickhouseBackupError(f"Invalid restore journal: {self.path}")
        with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False) as staging:
            stage = Path(staging.name)
        try:
            with closing(sqlite3.connect(stage)) as db:
                db.execute("PRAGMA fullfsync=ON")
                self._initialize(db, legacy)
            if legacy is not None:
                original = Path(str(self.path) + ".legacy.json")
                if not original.exists():
                    os.link(self.path, original)
                elif not original.samefile(self.path):
                    raise ClickhouseBackupError(
                        f"Legacy restore journal already exists: {original}"
                    )
            directory = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
                os.replace(stage, self.path)
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            stage.unlink(missing_ok=True)

    @staticmethod
    def _initialize(db_conn: sqlite3.Connection, legacy: dict | None) -> None:
        """Create the schema and import unbound legacy state in one transaction."""
        with db_conn:
            db_conn.execute("BEGIN IMMEDIATE")
            db_conn.execute(
                "CREATE TABLE targets (db TEXT, tbl TEXT, scope TEXT NOT NULL, "
                "generation TEXT NOT NULL, PRIMARY KEY(db,tbl)) WITHOUT ROWID"
            )
            db_conn.execute(
                "CREATE TABLE parts (db TEXT, tbl TEXT, name TEXT, checksum TEXT NOT NULL, "
                "state TEXT NOT NULL, attempt TEXT NOT NULL, error TEXT, "
                "PRIMARY KEY(db,tbl,name)) WITHOUT ROWID"
            )
            db_conn.execute(
                "CREATE TABLE path_errors (db TEXT, tbl TEXT, path TEXT, PRIMARY KEY(db,tbl,path)) WITHOUT ROWID"
            )
            if legacy is not None:
                errors = legacy.get("failed", {})
                for db, tables in legacy["databases"].items():
                    for tbl, parts in tables.items():
                        for name, state in parts.items():
                            db_conn.execute(
                                "INSERT INTO parts VALUES(?,?,?,'',?,'',NULL)",
                                (db, tbl, name, PartState(state)),
                            )
                for db, tables in errors.items():
                    for tbl, info in tables.items():
                        for name, error in info.get("failed_parts", {}).items():
                            db_conn.execute(
                                "INSERT INTO parts VALUES(?,?,?,'','invalid','',?) "
                                "ON CONFLICT(db,tbl,name) DO UPDATE SET error=excluded.error",
                                (db, tbl, name, error),
                            )
                        for path in info.get("failed_paths", []):
                            db_conn.execute(
                                "INSERT OR IGNORE INTO path_errors VALUES(?,?,?)",
                                (db, tbl, path),
                            )
            db_conn.execute("PRAGMA user_version=1")

    def target(self, db: str, tbl: str) -> tuple[str, str] | None:
        """Read the source and destination identity for this table."""
        return self._db.execute(
            "SELECT scope,generation FROM targets WHERE db=? AND tbl=?", (db, tbl)
        ).fetchone()

    def targets(self) -> Iterator[tuple[str, str, str]]:
        """List bound tables and their incarnations before destructive schema work."""
        yield from self._db.execute("SELECT db,tbl,generation FROM targets")

    def bind(self, db: str, tbl: str, scope: str, generation: str) -> None:
        """Bind a new table or refuse to use progress belonging to another restore."""
        with self._db:
            self._db.execute(
                "INSERT OR IGNORE INTO targets VALUES(?,?,?,?)",
                (db, tbl, scope, generation),
            )
            if self.target(db, tbl) != (scope, generation):
                raise ClickhouseBackupError(
                    f"Incompatible restore journal for {db}.{tbl}"
                )

    def records(self, db: str, tbl: str) -> Iterator[tuple]:
        """Read only the selected table during preflight."""
        yield from self._db.execute(
            "SELECT name,checksum,state,attempt FROM parts WHERE db=? AND tbl=?",
            (db, tbl),
        )

    def pending(self, db: str, tbl: str) -> Iterator[tuple[str, str, str]]:
        """Identify the issuing restore even when the server cannot be reached."""
        yield from self._db.execute(
            "SELECT name,attempt,scope FROM parts JOIN targets USING(db,tbl) "
            "WHERE db=? AND tbl=? AND state='attaching'",
            (db, tbl),
        )

    def progress(self, part: PartMetadata) -> Progress | None:
        """Read a part only if its checksum still matches."""
        row = self._db.execute(
            "SELECT state,attempt,checksum FROM parts WHERE db=? AND tbl=? AND name=?",
            (part.database, part.table, part.name),
        ).fetchone()
        if row is None:
            return None
        if not row[1] or row[2] != part.checksum:
            raise ClickhouseBackupError(
                f"Incompatible restore journal for {part.database}.{part.table} part {part.name}"
            )
        return Progress(PartState(row[0]), row[1])

    def transition(
        self,
        part: PartMetadata,
        previous: Progress | None,
        new: Progress,
        error: str | None = None,
    ) -> bool:
        """Commit a compare-and-swap. Only the winning callback schedules further work."""
        key = (part.database, part.table, part.name, part.checksum)
        with self._db:
            if previous is None:
                cursor = self._db.execute(
                    "INSERT OR IGNORE INTO parts VALUES(?,?,?,?,?,?,?)",
                    (*key, *new, error),
                )
            else:
                cursor = self._db.execute(
                    "UPDATE parts SET state=?,attempt=?,error=? "
                    "WHERE db=? AND tbl=? AND name=? AND checksum=? AND state=? AND attempt=?",
                    (*new, error, *key, *previous),
                )
            changed = cursor.rowcount == 1
        if changed:
            if new.state == PartState.INVALID:
                self._failed_parts.add((part.database, part.table, part.name))
            elif new.state == PartState.RESTORED:
                self._failed_parts.discard((part.database, part.table, part.name))
        return changed

    def note_attach_error(
        self, part: PartMetadata, pending: Progress, error: str
    ) -> None:
        """Keep the first diagnostic while the same ATTACH attempt is unresolved."""
        with self._db:
            self._db.execute(
                "UPDATE parts SET error=? WHERE db=? AND tbl=? AND name=? AND checksum=? "
                "AND state=? AND attempt=? AND error IS NULL",
                (error, part.database, part.table, part.name, part.checksum, *pending),
            )

    def start(
        self, part: PartMetadata, previous: Progress | None, state: PartState
    ) -> Progress:
        """Reserve a unique token before scheduling a download or sending ATTACH."""
        new = Progress(state, str(uuid4()))
        if not self.transition(part, previous, new):
            raise ClickhouseBackupError(
                f"Conflicting restore attempt for {part.database}.{part.table} part {part.name}"
            )
        return new

    def add_failed_chown(self, database: str, table: str, path: str) -> None:
        """Keep filesystem diagnostics across invocations."""
        with self._db:
            self._db.execute(
                "INSERT OR IGNORE INTO path_errors VALUES(?,?,?)",
                (database, table, path),
            )
        self._chown_failed = True

    def has_failed_parts(self) -> bool:
        """Report only failures observed in this invocation."""
        return self._chown_failed or bool(self._failed_parts)
