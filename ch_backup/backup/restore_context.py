"""
Backup restoring context.
"""

import json
import os
import sqlite3
import stat
import tempfile
from contextlib import ExitStack, closing, contextmanager
from enum import Enum
from pathlib import Path
from typing import Iterable, Iterator, NamedTuple
from uuid import uuid4

from ch_backup import logging
from ch_backup.backup.metadata import PartMetadata, TableMetadata
from ch_backup.clickhouse.models import Table
from ch_backup.command_context import restore_file, restore_workers, wait_exclusive
from ch_backup.config import DEFAULT_RESTORE_CONTEXT_PATH
from ch_backup.exceptions import ClickhouseBackupError

DOWNLOAD_BATCH_SIZE = 100
LEGACY_RESTORE_PATH = Path("/tmp/ch_backup_restore_state.json")  # nosec


def _sync_directory(path: Path) -> None:
    """Persist changes to directory entries."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _publish(path: Path) -> Iterator[Path]:
    """Publish a complete file and sync its directory before restore proceeds."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as staging:
        stage = Path(staging.name)
        try:
            yield stage
            os.fsync(staging.fileno())
            os.replace(stage, path)
            _sync_directory(path.parent)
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
        self.targets: dict[tuple[str, str], tuple[str, str]]
        self.resuming: set[tuple[str, str]] = set()
        self.node: str
        self._db: sqlite3.Connection
        self._download_changes: int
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
                not stat.S_ISDIR(directory.st_mode)
                or directory.st_uid != os.geteuid()
                or directory.st_mode & 0o022
            ):
                raise PermissionError(f"Unsafe restore directory: {self.path.parent}")
            _sync_directory(self.path.parent.parent)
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
            self._db = locks.enter_context(closing(sqlite3.connect(self.path)))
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
            self.targets = {
                (db, tbl): (scope, generation)
                for db, tbl, scope, generation in self._db.execute(
                    "SELECT db,tbl,scope,generation FROM targets"
                )
            }
            locks.enter_context(restore_workers(self.path))
            self._download_changes = 0
            with self._db:
                yield

    def _prepare_file(self, source: Path) -> None:
        """Migrate the former default or an in-place JSON journal before using it."""
        legacy: dict = {}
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
    def _initialize(db: sqlite3.Connection, legacy: dict) -> None:
        """Reserve legacy table names until their ownership can be established."""
        with db:
            db.executescript(
                """
                BEGIN IMMEDIATE;
                CREATE TABLE targets (db TEXT, tbl TEXT, scope TEXT NOT NULL, generation TEXT NOT NULL,
                    PRIMARY KEY(db,tbl)) WITHOUT ROWID;
                CREATE TABLE parts (db TEXT, tbl TEXT, name TEXT, checksum TEXT NOT NULL, state TEXT NOT NULL,
                    attempt TEXT NOT NULL, error TEXT, PRIMARY KEY(db,tbl,name)) WITHOUT ROWID;
                CREATE TABLE path_errors (db TEXT, tbl TEXT, path TEXT, PRIMARY KEY(db,tbl,path)) WITHOUT ROWID;
                PRAGMA user_version=1;
            """
            )
            tables = {
                (database, table)
                for section in ("databases", "failed")
                for database, entries in legacy.get(section, {}).items()
                for table in entries
            }
            db.executemany("INSERT INTO targets VALUES(?,?,'','[null]')", tables)

    def identity(self, table: Table) -> tuple[str, str]:
        """Include the metadata inode to distinguish recreated tables even with a reused UUID."""
        info = os.stat(table.metadata_path)
        return self.scope, json.dumps(
            (table.uuid, info.st_dev, info.st_ino, info.st_ctime_ns)
        )

    def bind(self, table: Table) -> None:
        """Bind the live table or reject progress from another restore."""
        key = (table.database, table.name)
        identity = self.identity(table)
        if key not in self.targets:
            with self._db:
                self._db.execute(
                    "INSERT INTO targets VALUES(?,?,?,?)", (*key, *identity)
                )
            self.targets[key] = identity
        elif self.targets[key] != identity:
            raise ClickhouseBackupError(
                f"Incompatible restore journal for {table.database}.{table.name}"
            )

    def progress(self, db: str, tbl: str) -> dict[tuple[str, str], Progress]:
        """Read the selected table's attempts in one indexed scan."""
        rows = self._db.execute(
            "SELECT name,checksum,state,attempt FROM parts WHERE db=? AND tbl=?",
            (db, tbl),
        )
        saved = {}
        for name, checksum, state, attempt in rows:
            if not attempt or not checksum:
                raise ClickhouseBackupError(
                    f"Incompatible restore journal for {db}.{tbl} part {name}"
                )
            saved[name, checksum] = Progress(PartState(state), attempt)
        return saved

    def report_pending(self, tables: Iterable[TableMetadata]) -> None:
        """Report the original attempts even when the restore endpoint is unreachable."""
        for table in tables:
            rows = self._db.execute(
                "SELECT name,attempt,scope FROM parts JOIN targets USING(db,tbl) "
                "WHERE db=? AND tbl=? AND state='attaching'",
                (table.database, table.name),
            )
            for name, attempt, scope in rows:
                backup, node, _ = json.loads(scope)
                logging.error(
                    "Pending ATTACH for backup {}, node {}, table {}.{}, part {}, query_id={}",
                    backup,
                    node,
                    table.database,
                    table.name,
                    name,
                    attempt,
                )

    def flush(self) -> None:
        """Commit remaining downloads before the first ATTACH for a table."""
        self._db.commit()
        self._download_changes = 0

    def _write(
        self,
        part: PartMetadata,
        previous: Progress | None,
        new: Progress,
        error: str | None = None,
        *,
        required: bool = False,
    ) -> bool:
        """Apply one compare-and-swap inside the current transaction."""
        key = (*part.logical_identity, part.checksum)
        if previous is None:
            cursor = self._db.execute(
                "INSERT OR IGNORE INTO parts VALUES(?,?,?,?,?,?,?)",
                (*key, *new, error),
            )
        else:
            cursor = self._db.execute(
                "UPDATE parts SET state=?,attempt=?,error=? "
                "WHERE db=? AND tbl=? AND name=? AND checksum=? AND state=? AND attempt=? "
                "AND (? OR error IS NULL)",
                (*new, error, *key, *previous, new != previous),
            )
        if cursor.rowcount:
            return True
        if required:
            row = self._db.execute(
                "SELECT state,attempt,error FROM parts WHERE db=? AND tbl=? AND name=? AND checksum=?",
                key,
            ).fetchone()
            if row != (*new, error):
                raise ClickhouseBackupError(
                    f"Conflicting restore attempt for {part.database}.{part.table} part {part.name}, attempt={new.attempt}"
                )
        return False

    def transition(
        self,
        part: PartMetadata,
        previous: Progress | None,
        new: Progress,
        error: str | None = None,
        *,
        required: bool = False,
    ) -> bool:
        """Batch replayable downloads. Commit errors and ATTACH transitions immediately."""
        try:
            if not self._write(part, previous, new, error, required=required):
                return False
            if error is None and new.state in (
                PartState.NOT_DOWNLOADED,
                PartState.DOWNLOADED,
            ):
                self._download_changes += 1
                if self._download_changes < DOWNLOAD_BATCH_SIZE:
                    return True
            self.flush()
        except sqlite3.Error:
            self._db.rollback()
            self._download_changes = 0
            raise
        if new.state == PartState.INVALID:
            self._failed_parts.add(part.logical_identity)
        elif new.state == PartState.RESTORED:
            self._failed_parts.discard(part.logical_identity)
        return True

    def advance(
        self,
        part: PartMetadata,
        previous: Progress | None,
        state: PartState,
        error: str | None = None,
    ) -> Progress:
        """Reserve a new attempt before dispatch. Confirm its outcome with the same token."""
        if previous is None or state in (PartState.NOT_DOWNLOADED, PartState.ATTACHING):
            attempt = str(uuid4())
        else:
            attempt = previous.attempt
        new = Progress(state, attempt)
        self.transition(part, previous, new, error, required=True)
        return new

    def begin_attach(
        self,
        part: PartMetadata,
        ready: Progress,
        confirmed: tuple[PartMetadata, Progress] | None,
    ) -> Progress:
        """Commit the previous success and the next query ID together before dispatch."""
        pending = Progress(PartState.ATTACHING, str(uuid4()))
        try:
            with self._db:
                if confirmed:
                    done, prior = confirmed
                    self._write(
                        done,
                        prior,
                        Progress(PartState.RESTORED, prior.attempt),
                        required=True,
                    )
                self._write(part, ready, pending, required=True)
        except (sqlite3.Error, ClickhouseBackupError):
            if confirmed:
                self.advance(*confirmed, PartState.RESTORED)
            raise
        if confirmed:
            self._failed_parts.discard(confirmed[0].logical_identity)
        return pending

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
