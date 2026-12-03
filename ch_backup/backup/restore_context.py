"""
Backup restoring context.
"""

import json
import os
import sqlite3
import tempfile
from contextlib import ExitStack, closing, contextmanager
from enum import Enum
from pathlib import Path
from typing import Iterator, NamedTuple
from uuid import uuid4

from ch_backup.backup.metadata import PartMetadata
from ch_backup.command_context import restore_file, restore_workers, wait_exclusive
from ch_backup.config import DEFAULT_RESTORE_CONTEXT_PATH
from ch_backup.exceptions import ClickhouseBackupError

LEGACY_RESTORE_PATH = Path("/tmp/ch_backup_restore_state.json")  # nosec


@contextmanager
def _publish(path: Path) -> Iterator[Path]:
    """Publish a complete file and sync its directory before restore proceeds."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as staging:
        stage = Path(staging.name)
    try:
        yield stage
        with stage.open("rb") as completed:
            os.fsync(completed.fileno())
        os.replace(stage, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        stage.unlink(missing_ok=True)


class PartState(str, Enum):
    """
    Represents status of the data part, during restore.
    """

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
        default = self.path == Path(DEFAULT_RESTORE_CONTEXT_PATH)
        if default:
            self.path.parent.mkdir(mode=0o700, exist_ok=True)
            directory = self.path.parent.lstat()
            if (
                not self.path.parent.is_dir()
                or self.path.parent.is_symlink()
                or directory.st_uid != os.geteuid()
                or directory.st_mode & 0o022
            ):
                raise PermissionError(f"Unsafe restore directory: {self.path.parent}")
            parent = os.open(self.path.parent.parent, os.O_RDONLY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        with ExitStack() as locks:

            def lock_journal(path: Path) -> None:
                """Serialize initialization and migration at this journal path."""
                path = Path(str(path) + ".lock")
                lock = locks.enter_context(restore_file(path, os.O_RDWR | os.O_CREAT))
                wait_exclusive(lock, path)

            lock_journal(self.path)
            source = self.path
            if (
                default
                and not os.path.lexists(self.path)
                and os.path.lexists(LEGACY_RESTORE_PATH)
            ):
                source = LEGACY_RESTORE_PATH
                lock_journal(source)
                locks.enter_context(restore_workers(source))
            self._prepare_file(source)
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

    def _prepare_file(self, source: Path) -> None:
        """Migrate the former default or an in-place JSON journal before using it."""
        legacy = None
        sqlite_source = False
        diagnostic = None
        if os.path.lexists(source):
            with restore_file(source, os.O_RDONLY) as stream:
                sqlite_source = stream.read(16) == b"SQLite format 3\x00"
                if sqlite_source and source == self.path:
                    return
                if sqlite_source:
                    archive = Path(str(source) + ".legacy.json")
                    if os.path.lexists(archive):
                        with restore_file(archive, os.O_RDONLY) as original:
                            diagnostic = original.read()
                else:
                    stream.seek(0)
                    diagnostic = stream.read()
                    try:
                        legacy = json.loads(diagnostic)
                    except (UnicodeError, json.JSONDecodeError) as error:
                        raise ClickhouseBackupError(
                            f"Invalid legacy restore journal: {source}"
                        ) from error
                    if not isinstance(legacy, dict) or "databases" not in legacy:
                        raise ClickhouseBackupError(
                            f"Invalid restore journal: {source}"
                        )
        with _publish(self.path) as stage:
            with closing(sqlite3.connect(stage)) as db:
                db.execute("PRAGMA fullfsync=ON")
                if sqlite_source:
                    with closing(
                        sqlite3.connect(
                            source.absolute().as_uri() + "?mode=ro", uri=True
                        )
                    ) as old:
                        old.backup(db)
                else:
                    self._initialize(db, legacy)
            if diagnostic is not None:
                archive = Path(str(self.path) + ".legacy.json")
                if os.path.lexists(archive):
                    with restore_file(archive, os.O_RDONLY) as original:
                        if original.read() != diagnostic:
                            raise ClickhouseBackupError(
                                f"Legacy restore journal already exists: {archive}"
                            )
                else:
                    with _publish(archive) as copy:
                        copy.write_bytes(diagnostic)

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
                # Legacy JSON has no ownership information. Keep diagnostics in
                # the original file and reserve its table names until resolved.
                tables = {
                    (db, tbl)
                    for section in ("databases", "failed")
                    for db, entries in legacy.get(section, {}).items()
                    for tbl in entries
                }
                db_conn.executemany(
                    "INSERT INTO targets VALUES(?,?,'','[null]')", tables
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
            part.logical_identity,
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
        key = (*part.logical_identity, part.checksum)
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
                self._failed_parts.add(part.logical_identity)
            elif new.state == PartState.RESTORED:
                self._failed_parts.discard(part.logical_identity)
        return changed

    def finish_attach(
        self,
        part: PartMetadata,
        pending: Progress,
        state: PartState,
        error: str | None = None,
    ) -> None:
        """Commit a confirmed outcome only for the ATTACH that was sent."""
        if not self.transition(part, pending, Progress(state, pending.attempt), error):
            raise ClickhouseBackupError(
                f"Conflicting ATTACH for {part.name}, query_id={pending.attempt}"
            )

    def note_attach_error(
        self, part: PartMetadata, pending: Progress, error: str
    ) -> None:
        """Keep the first diagnostic while the same ATTACH attempt is unresolved."""
        with self._db:
            self._db.execute(
                "UPDATE parts SET error=? WHERE db=? AND tbl=? AND name=? AND checksum=? "
                "AND state=? AND attempt=? AND error IS NULL",
                (error, *part.logical_identity, part.checksum, *pending),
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
        """
        Save information about failed detached dir chown in context
        """
        with self._db:
            self._db.execute(
                "INSERT OR IGNORE INTO path_errors VALUES(?,?,?)",
                (database, table, path),
            )
        self._chown_failed = True

    def has_failed_parts(self) -> bool:
        """
        Returns whether some parts failed during this restore invocation.
        """
        return self._chown_failed or bool(self._failed_parts)
