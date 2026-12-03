"""Check committed progress across crashes, stale callbacks and changes of ownership."""

# pylint: disable=protected-access

import os
import sqlite3
import subprocess
import sys
from contextlib import ExitStack, closing, nullcontext
from fcntl import LOCK_EX, LOCK_NB, flock
from multiprocessing import get_context
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from ch_backup.backup.metadata import PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState, Progress, RestoreContext
from ch_backup.backup.sources import BackupSources
from ch_backup.ch_backup import ClickhouseBackup
from ch_backup.clickhouse.control import ClickhouseCTL
from ch_backup.clickhouse.models import Database, Table
from ch_backup.clickhouse.storage_schema import StoragePolicy
from ch_backup.command_context import (
    restore_fds,
    restore_lease,
    restore_workers,
    run_with_command_context,
)
from ch_backup.config import DEFAULT_CONFIG, Config
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.logic.database import DatabaseBackup
from ch_backup.logic.restore_progress import prepare_progress
from ch_backup.logic.table import TableBackup


def _part(table="tbl", *, name="all_1_1_0"):
    """Return a part with the same name across different tables."""
    return PartMetadata("db", table, name, "checksum", 512, ["checksums.txt"], True)


def _row(path, name="tbl"):
    """Read what a separate process would see after a commit."""
    with closing(sqlite3.connect(path)) as db:
        return db.execute(
            "SELECT state,attempt,error FROM parts WHERE tbl=?", (name,)
        ).fetchone()


def _crash(path, after):
    """Exit from SQLite's COMMIT hook or immediately after the transition returned."""
    journal = RestoreContext({"restore_context_path": path})
    with journal.open():
        if not after:

            def interrupt(sql):
                """Stop before SQLite executes COMMIT."""
                if sql == "COMMIT":
                    os._exit(71)

            journal._db.set_trace_callback(interrupt)
        journal.transition(
            _part(),
            Progress(PartState.NOT_DOWNLOADED, "one"),
            Progress(PartState.INVALID, "one"),
            "invalid ciphertext",
        )
        os._exit(72)


@pytest.mark.parametrize("after", [False, True])
def test_crash_at_commit(tmp_path, after):
    """A second process sees the complete old or new transition."""
    path = tmp_path / "progress"
    with (journal := RestoreContext({"restore_context_path": path})).open():
        journal.transition(_part(), None, Progress(PartState.NOT_DOWNLOADED, "one"))
    process = get_context("spawn").Process(target=_crash, args=(path, after))
    process.start()
    process.join(15)
    assert process.exitcode == (72 if after else 71)
    assert _row(path) == (
        ("invalid", "one", "invalid ciphertext")
        if after
        else ("not_downloaded", "one", None)
    )


def _record_dispatch(path, part_name, query_id):
    """Apply a visible row only after a separate reader sees the authorized attempt."""
    with closing(sqlite3.connect(path)) as db:
        assert db.execute(
            "SELECT state, attempt FROM parts WHERE name=?", (part_name,)
        ).fetchone() == ("attaching", query_id)
        assert db.execute(
            "SELECT count(*) FROM parts WHERE state='attaching'"
        ).fetchone() == (1,)
    with path.with_suffix(".rows").open("a", encoding="utf-8") as rows:
        rows.write(f"{part_name} {query_id}\n")


def _crash_between_attaches(path, cut):
    """Crash just before the paired COMMIT, after it, or after the second dispatch."""
    journal = RestoreContext({"restore_context_path": path})
    with journal.open():
        first, second = _part(), _part(name="all_2_2_0")
        ready = Progress(PartState.DOWNLOADED, "copy")
        pending = journal.begin_attach(first, ready, None)
        _record_dispatch(path, first.name, pending.attempt)
        if cut == "before_commit":

            def stop(sql):
                """Interrupt the two writes before either becomes durable."""
                if sql == "COMMIT":
                    os._exit(74)

            journal._db.set_trace_callback(stop)
        pending = journal.begin_attach(second, ready, (first, pending))
        if cut == "after_dispatch":
            _record_dispatch(path, second.name, pending.attempt)
        os._exit(74)


@pytest.mark.parametrize("cut", ["before_commit", "before_dispatch", "after_dispatch"])
def test_crash_between_two_attaches(tmp_path, cut):
    """Recover the one dispatched request or stop at the one whose log is missing."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    names = [_part().name, "all_2_2_0"]
    meta.add_part(_part(name=names[1]))
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(context.ch_ctl.get_table.return_value)
        for part in meta.get_parts():
            meta.raw_metadata["parts"][part.name]["disk_name"] = "cloud"
            journal.transition(part, None, Progress(PartState.DOWNLOADED, "copy"))
    process = get_context("spawn").Process(
        target=_crash_between_attaches, args=(journal.path, cut)
    )
    process.start()
    process.join(15)
    assert process.exitcode == 74

    rows = journal.path.with_suffix(".rows")
    context.ch_ctl.attach_succeeded.side_effect = (
        lambda _table, name, attempt, _node: f"{name} {attempt}"
        in rows.read_text(encoding="utf-8").splitlines()
    )
    context.ch_ctl.attach_part.side_effect = (
        lambda _table, name, attempt: _record_dispatch(journal.path, name, attempt)
    )
    for _ in range(2):
        with journal.open():
            if cut == "before_dispatch":
                with pytest.raises(
                    ClickhouseBackupError, match="Unknown ATTACH outcome"
                ):
                    prepare_progress(context, [meta], ["db"], ())
            else:
                prepare_progress(context, [meta], ["db"], ())
                TableBackup._restore_data(context, [meta], Mock(), False, True)
    assert [
        row.split()[0] for row in rows.read_text(encoding="utf-8").splitlines()
    ] == (names[:1] if cut == "before_dispatch" else names)


@pytest.mark.parametrize("reject_next", [False, True])
def test_pair_commits_before_next_dispatch(tmp_path, reject_next):
    """Reuse one commit per boundary and keep an acknowledged result if the next intent fails."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    names = [_part().name, "all_2_2_0"]
    meta.add_part(_part(name=names[1]))
    for name in names:
        meta.raw_metadata["parts"][name]["disk_name"] = "cloud"
    context.ch_ctl.attach_part.side_effect = (
        lambda _table, name, attempt: _record_dispatch(journal.path, name, attempt)
    )
    disks = Mock()

    def cleanup(_table, _part):
        """A marker can be removed only after the result is visible to a new reader."""
        with closing(sqlite3.connect(journal.path)) as db:
            assert db.execute(
                "SELECT COUNT(*) FROM parts WHERE state='restored'"
            ).fetchone() == (2,)

    disks.remove_part_copy_marker.side_effect = cleanup
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(context.ch_ctl.get_table.return_value)
        for part in meta.get_parts():
            journal.advance(part, None, PartState.DOWNLOADED)
        journal.flush()
        if reject_next:
            journal._db.execute(
                """
                CREATE TRIGGER reject_next BEFORE UPDATE ON parts
                WHEN NEW.name='all_2_2_0' AND NEW.state='attaching'
                BEGIN SELECT RAISE(ABORT,'cannot start next'); END
            """
            )
        statements: list[str] = []
        journal._db.set_trace_callback(statements.append)
        if reject_next:
            with pytest.raises(sqlite3.IntegrityError, match="cannot start next"):
                TableBackup._restore_data(context, [meta], disks, False, True)
            assert _row(journal.path)[0] == "restored"
            assert context.ch_ctl.attach_part.call_count == 1
            journal._db.execute("DROP TRIGGER reject_next")
            disks.remove_part_copy_marker.side_effect = None
        else:
            TableBackup._restore_data(context, [meta], disks, False, True)
            assert statements.count("COMMIT") == 3
            assert disks.remove_part_copy_marker.call_count == 2
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        TableBackup._restore_data(context, [meta], disks, False, True)
    assert [
        row.split()[0]
        for row in journal.path.with_suffix(".rows")
        .read_text(encoding="utf-8")
        .splitlines()
    ] == names


def test_stale_and_duplicate_callbacks(tmp_path):
    """Late errors cannot undo a published download or confirmed attach."""
    journal = RestoreContext({"restore_context_path": tmp_path / "progress"})
    part = _part()
    with journal.open():
        first = journal.advance(part, None, PartState.NOT_DOWNLOADED)
        second = journal.advance(part, first, PartState.NOT_DOWNLOADED)
        ready = Progress(PartState.DOWNLOADED, second.attempt)
        assert journal.transition(part, second, ready)
        assert not journal.transition(part, second, ready)
        pending = journal.advance(part, ready, PartState.ATTACHING)
        assert journal.transition(
            part, pending, Progress(PartState.RESTORED, pending.attempt)
        )
        assert not journal.transition(
            part, first, Progress(PartState.INVALID, first.attempt), "late error"
        )
    assert _row(journal.path) == ("restored", pending.attempt, None)


def _context(tmp_path):
    """Use a real journal and metadata file with a read-only catalog fixture."""
    context = Mock()
    context.restore_context = RestoreContext(
        {"restore_context_path": tmp_path / "state"}
    )
    context.config_root = {
        "restore": DEFAULT_CONFIG["restore"],
        "multiprocessing": {"cloud_storage_restore_workers": 1},
        "storage": {
            "type": "s3",
            "credentials": {"endpoint_url": "https://s3", "bucket": "backups"},
        },
    }
    context.config = {"path_root": "root"}
    context.ch_ctl_conf = {"host": "target", "port": 8123}
    context.backup_meta = Mock(
        start_time_str="start", end_time_str="end", hostname="source"
    )
    context.backup_meta.name = "backup"
    context.backup_meta.cloud_storage.disks = ["cloud"]
    context.ch_ctl.restore_node.return_value = "node"
    context.ch_ctl.get_tables.return_value = []
    context.ch_ctl.get_detached_tables.return_value = []
    context.ch_ctl.get_databases.return_value = []
    context.ch_ctl.get_replicas.return_value = []
    metadata = tmp_path / "table.sql"
    metadata.write_text("CREATE TABLE db.tbl")
    context.ch_ctl.get_table.return_value = Table.make_dummy(
        "db", "tbl", "uuid", str(metadata)
    )
    context.ch_ctl.get_table.return_value.engine = "MergeTree"
    meta = TableMetadata("db", "tbl", "MergeTree", "uuid")
    meta.add_part(_part())
    return context, meta


def _seed(context, meta, state, attempt):
    """Record the selected backup part in a fresh journal session."""
    journal = context.restore_context
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(context.ch_ctl.get_table.return_value)
        journal.transition(meta.get_parts()[0], None, Progress(state, attempt))


@pytest.mark.parametrize(
    "change", ["backup", "repository", "server", "checksum", "recreated"]
)
def test_preflight_rejects_foreign_progress(tmp_path, change):
    """Refuse a matching name from a changed source, server or table incarnation."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    _seed(context, meta, PartState.RESTORED, "one")
    if change == "backup":
        context.backup_meta.name = "another"
    elif change == "repository":
        context.config_root["storage"]["credentials"]["bucket"] = "another"
    elif change == "server":
        context.ch_ctl.restore_node.return_value = "other"
    elif change == "checksum":
        meta.raw_metadata["parts"]["all_1_1_0"]["checksum"] = "other"
    else:
        replacement = tmp_path / "replacement"
        replacement.touch()
        os.replace(replacement, context.ch_ctl.get_table.return_value.metadata_path)
    with journal.open(), pytest.raises(ClickhouseBackupError, match="Incompatible"):
        prepare_progress(context, [meta], ["db"], ())
    assert _row(journal.path) == ("restored", "one", None)


@pytest.mark.parametrize("source", ["configured-json", "former-json", "former-sqlite"])
def test_legacy_import_and_partial_resume(tmp_path, monkeypatch, source):
    """Migration preserves legacy diagnostics, committed WAL frames and omitted tables."""
    journal = RestoreContext({"restore_context_path": tmp_path / "state"})
    old = journal.path
    if source.startswith("former"):
        old = tmp_path / "old.json"
        journal.path = tmp_path / "durable" / "restore.db"
        monkeypatch.setattr(
            "ch_backup.backup.restore_context.DEFAULT_RESTORE_CONTEXT_PATH",
            str(journal.path),
        )
        monkeypatch.setattr("ch_backup.backup.restore_context.LEGACY_RESTORE_PATH", old)
    raw = b'{"databases":{"db":{"tbl":{"all_1_1_0":"restored"}}},"failed":{"db":{"tbl":{"failed_paths":["/old"],"failed_parts":{"all_1_1_0":"old error"}}}}}'
    old.write_bytes(raw)
    with ExitStack() as stack:
        if source == "former-sqlite":
            with RestoreContext({"restore_context_path": old}).open():
                pass
            writer = stack.enter_context(closing(sqlite3.connect(old)))
            with writer:
                writer.execute(
                    "INSERT INTO targets VALUES('db','running','scope','[null]')"
                )
                writer.execute(
                    "INSERT INTO parts VALUES('db','running','all_1_1_0','checksum','attaching','lost','error')"
                )
            assert Path(str(old) + "-wal").stat().st_size > 0
        with journal.open():
            assert journal.targets["db", "tbl"] == ("", "[null]")
            assert _row(journal.path, "running") == (
                ("attaching", "lost", "error") if source == "former-sqlite" else None
            )
            assert journal.transition(
                _part("other"), None, Progress(PartState.RESTORED, "other")
            )
    assert _row(journal.path) is None
    assert _row(journal.path, "other") == ("restored", "other", None)
    assert Path(str(journal.path) + ".legacy.json").read_bytes() == raw
    if source == "former-json":
        assert old.read_bytes() == raw


def test_preflight_rejects_unbound_legacy_table(tmp_path):
    """Legacy RESTORED has no proof of the source backup or live table."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    journal.path.write_bytes(b'{"databases":{"db":{"tbl":{"all_1_1_0":"restored"}}}}')
    with (
        journal.open(),
        pytest.raises(ClickhouseBackupError, match="ownership of legacy"),
    ):
        prepare_progress(context, [meta], ["db"], ())
    assert _row(journal.path) is None


def test_attach_logging_preflight_skips_completed_and_schema_only(tmp_path):
    """Require a readable log only when the selection still needs a new ATTACH."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    with journal.open():
        context.ch_ctl.check_attach_log.side_effect = PermissionError("log forbidden")
        with pytest.raises(PermissionError, match="log forbidden"):
            prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        assert journal.targets.get(("db", "tbl")) is None
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(context.ch_ctl.get_table.return_value)
        journal.transition(_part(), None, Progress(PartState.ATTACHING, "original"))
        context.ch_ctl.attach_succeeded.return_value = True
        prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        context.ch_ctl.check_attach_log.assert_called_once_with("node")
        assert _row(journal.path) == ("restored", "original", None)


def _crash_downloads(path):
    """Stop after 102 download transitions and duplicate completion callbacks."""
    journal = RestoreContext({"restore_context_path": path})
    with journal.open():
        parts = [_part(name=f"all_{i}_{i}_0") for i in range(1, 52)]
        attempts = [
            journal.advance(part, None, PartState.NOT_DOWNLOADED) for part in parts
        ]
        for part, attempt in zip(parts, attempts):
            ready = Progress(PartState.DOWNLOADED, attempt.attempt)
            assert journal.transition(part, attempt, ready)
            assert not journal.transition(part, attempt, ready)
        os._exit(73)


def test_crash_loses_only_uncommitted_downloads(tmp_path):
    """The first 49 completions survive and the last two remain retryable."""
    path = tmp_path / "progress"
    process = get_context("spawn").Process(target=_crash_downloads, args=(path,))
    process.start()
    process.join(15)
    assert process.exitcode == 73
    with closing(sqlite3.connect(path)) as db:
        saved = dict(db.execute("SELECT name,state FROM parts"))
    assert saved == {
        f"all_{i}_{i}_0": "downloaded" if i <= 49 else "not_downloaded"
        for i in range(1, 52)
    }


@pytest.mark.parametrize(
    "failed_state,committed_state",
    [("downloaded", None), ("attaching", "downloaded"), ("restored", "attaching")],
)
def test_sqlite_error_stops_keep_going(tmp_path, failed_state, committed_state):
    """Do not send ATTACH before commit or clean the cloud marker after a failed commit."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    meta.raw_metadata["parts"]["all_1_1_0"]["disk_name"] = "cloud"
    disks = Mock()
    marker = tmp_path / "marker"
    active = tmp_path / "rows"
    marker.touch()

    def copied(_backup, selected, _workers, _keep_going, part_callback, **_kwargs):
        """Publish each completed cloud copy."""
        for _, item in selected:
            part_callback(item)

    def attach(*_args):
        """Apply a visible, deliberately non-idempotent effect."""
        with active.open("a") as stream:
            stream.write("expected row\n")

    disks.copy_parts.side_effect = copied
    disks.remove_part_copy_marker.side_effect = lambda *_args: marker.unlink()
    context.ch_ctl.attach_part.side_effect = attach
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"), journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal._db.executescript(
            f"""
            PRAGMA foreign_keys=ON;
            CREATE TABLE allowed (id INTEGER PRIMARY KEY);
            CREATE TABLE rejected (id INTEGER REFERENCES allowed(id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_commit AFTER UPDATE ON parts WHEN NEW.state='{failed_state}'
            BEGIN INSERT INTO rejected VALUES (1); END;
            """
        )
        TableBackup._restore_data(context, [meta], disks, False, True)
    assert marker.exists()
    assert active.exists() == (failed_state == "restored")
    row = _row(journal.path)
    assert (row[0] if row else None) == committed_state
    with closing(sqlite3.connect(journal.path)) as db:
        db.execute("DROP TRIGGER fail_commit")
    context.ch_ctl.attach_succeeded.return_value = True
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        TableBackup._restore_data(context, [meta], disks, False, True)
    assert active.read_text() == "expected row\n"
    assert not marker.exists()
    assert _row(journal.path)[0] == "restored"


def test_reject_drop_of_excluded_journaled_table(tmp_path):
    """Protect an omitted table when restoring its database would replace the engine."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    context.backup_meta.get_database.return_value.engine = "Atomic"
    _seed(context, meta, PartState.RESTORED, "saved")
    context.ch_ctl.get_databases.return_value = [
        SimpleNamespace(name="db", engine="Ordinary")
    ]
    unrelated = TableMetadata("db", "other", "MergeTree", None)
    with (
        journal.open(),
        pytest.raises(ClickhouseBackupError, match="Cannot drop database db"),
    ):
        prepare_progress(context, [unrelated], ["db"], (), partial=True)
    assert _row(journal.path) == ("restored", "saved", None)


def test_resume_preserves_converted_replicated_database(tmp_path):
    """Use the same engine check in preflight and in the subsequent DDL phase."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    source = Database("db", "Replicated", None, None, None)
    live = Database("db", "Atomic", None, None, None)
    context.config["force_non_replicated"] = True
    context.ch_ctl.get_databases.return_value = [live]
    context.backup_meta.get_database.return_value = source
    context.backup_layout.get_database_create_statements.return_value = []
    _seed(context, meta, PartState.RESTORED, "saved")
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        assert not DatabaseBackup.restore(context, {"db": source}, False, None)
    context.ch_ctl.drop_database_if_exists.assert_not_called()
    assert _row(journal.path) == ("restored", "saved", None)


@pytest.mark.parametrize("detached", [False, True])
def test_preflight_protects_renamed_table(tmp_path, detached):
    """The selected name can point at an omitted, previously restored UUID."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    _seed(context, meta, PartState.RESTORED, "saved")
    table = context.ch_ctl.get_table.return_value
    table.name = "renamed"
    catalog = (
        context.ch_ctl.get_detached_tables if detached else context.ch_ctl.get_tables
    )
    catalog.return_value = [table]
    selected = TableMetadata("db", "renamed", "MergeTree", "different-uuid")
    with journal.open():
        prepare_progress(
            context,
            [TableMetadata("db", "other", "MergeTree", None)],
            ["db"],
            (),
            partial=True,
        )
        with pytest.raises(ClickhouseBackupError, match=r"db\.renamed.*db\.tbl"):
            prepare_progress(context, [selected], ["db"], (), partial=True)
    assert _row(journal.path) == ("restored", "saved", None)


def test_worker_cannot_overwrite_staging_after_restart(tmp_path):
    """Retain the worker lock in an external writer and fence off expired queued jobs."""
    path = tmp_path / "state"
    staged = tmp_path / "staged"

    def launch():
        """Keep writing until the test releases the inherited worker lock."""
        return subprocess.Popen(
            [sys.executable, "-c", "import sys; sys.stdin.buffer.read(1)"],
            stdin=subprocess.PIPE,
            pass_fds=restore_fds.get(),
        )

    with restore_workers(path):
        expired = restore_lease.get()
        with run_with_command_context("restore", launch, expired) as child:
            try:
                with open(str(path) + ".workers", "rb") as gate:
                    with pytest.raises(BlockingIOError):
                        flock(gate, LOCK_EX | LOCK_NB)
            finally:
                child.communicate(input=b"x", timeout=15)
    with restore_workers(path):
        run_with_command_context(
            "restore", lambda: staged.write_bytes(b"new"), restore_lease.get()
        )
        with pytest.raises(RuntimeError, match="finished attempt"):
            run_with_command_context(
                "restore", lambda: staged.write_bytes(b"stale"), expired
            )
    assert staged.read_bytes() == b"new"


def _api(tmp_path, context, tables):
    """Use the public restore entry point with the test catalog and real journal."""
    config_file = tmp_path / "config"
    config_file.touch()
    backup = ClickhouseBackup(Config(str(config_file)))
    backup.__dict__["_context"] = context
    context.locker.return_value = nullcontext()
    context.backup_meta.copy_encryption = None
    context.backup_meta.cloud_storage.source = None
    context.backup_meta.get_tables.return_value = tables
    context.backup_meta.get_databases.return_value = ["db"]
    context.backup_meta.get_skipped_data_tables.return_value = ([], [])
    context.backup_layout.get_backup.return_value = context.backup_meta
    return backup


@pytest.mark.parametrize("skip_cloud", [False, True])
@pytest.mark.parametrize(
    "different", ["", "inner_uuid", "view_uuid", "literal", "select"]
)
def test_protect_materialized_view_inner_table(tmp_path, different, skip_cloud):
    """Pin the owner of an excluded inner table or stop before replacing it."""
    context, _ = _context(tmp_path)
    journal = context.restore_context
    context.config.update(force_non_replicated=False, override_replica_name=None)
    ddl = (
        "ATTACH MATERIALIZED VIEW db.view UUID 'uuid' TO INNER UUID 'inner-uuid' "
        "(`d` DateTime, `id` UInt64) ENGINE=MergeTree ORDER BY id "
        "TTL d + toIntervalDay(100) SETTINGS storage_policy = 's3', index_granularity = 8192 "
        "AS SELECT d, id FROM db.src WHERE tag = 'Foo  Bar'"
    )
    context.ch_config.config = {}
    context.ch_ctl.get_storage_policies.return_value = {
        "default": StoragePolicy("default", ("default",), ("default",), ("default",))
    }
    context.backup_meta.get_database.return_value.is_replicated_db_engine.return_value = (
        False
    )
    live_ddl = ddl.replace("ATTACH", "CREATE").replace("ENGINE=", "ENGINE = ")
    if skip_cloud:
        live_ddl = live_ddl.replace("'s3'", "'default'")
    meta = TableMetadata("db", "view", "MaterializedView", "uuid")

    def catalog(sql, settings=None):
        """system.tables hides both UUID clauses unless the caller requests them."""
        assert "create_table_query" in sql
        definition = live_ddl
        if not (settings or {}).get("show_table_uuid_in_table_create_query_if_not_nil"):
            definition = definition.replace(
                " UUID 'uuid' TO INNER UUID 'inner-uuid'", ""
            )
        return {
            "data": [
                dict(
                    database="db",
                    name="view",
                    engine="MaterializedView",
                    uuid="uuid",
                    create_table_query=definition,
                )
            ]
        }

    ctl = ClickhouseCTL.__new__(ClickhouseCTL)
    ctl._disks = {}
    ctl._ch_client = Mock()
    ctl._ch_client.query.side_effect = catalog
    context.ch_ctl.get_tables.side_effect = ctl.get_tables
    context.ch_ctl.get_detached_tables.return_value = []
    context.backup_meta.get_database.return_value.is_atomic.return_value = False
    saved_ddl = {
        "": ddl,
        "select": ddl.replace("db.src", "db.other"),
        "inner_uuid": ddl.replace("'inner-uuid'", "'other-inner'"),
        "view_uuid": ddl.replace("'uuid'", "'other-view'"),
        "literal": ddl.replace("'Foo  Bar'", "'foo bar'"),
    }[different]
    read_schema = Mock(return_value=[("view", saved_ddl)])
    context.backup_layout.get_table_create_statements = read_schema
    database = context.backup_meta.get_database.return_value
    database.name = "db"
    database.is_external_db_engine.return_value = False
    backup = _api(tmp_path, context, [meta])
    with journal.open():
        journal.scope = "saved"
        journal.bind(
            Table.make_dummy(
                "db", ".inner_id.uuid", "inner-uuid", str(tmp_path / "table.sql")
            )
        )
        journal.transition(
            _part(".inner_id.uuid"), None, Progress(PartState.RESTORED, "inner")
        )

    def begin_restore(prepared_restore, **_kwargs):
        """Releasing schema locks after CREATE must leave the journal open for data."""
        assert ("db", "view") in journal.resuming
        prepared_restore.schema_locks.close()
        assert journal.progress("db", ".inner_id.uuid")

    with patch.object(backup, "_restore", side_effect=begin_restore) as restore:
        if different:
            with pytest.raises(
                ClickhouseBackupError, match="Cannot replace materialized view"
            ):
                backup.restore(
                    BackupSources(data=False),
                    "backup",
                    ["db"],
                    [],
                    skip_cloud_storage=skip_cloud,
                )
            restore.assert_not_called()
        else:
            backup.restore(
                BackupSources(data=False),
                "backup",
                ["db"],
                [],
                skip_cloud_storage=skip_cloud,
            )
            restore.assert_called_once()
    read_schema.assert_called_once()
    context.ch_ctl.get_tables.assert_called_once_with(
        short_query=True, include_uuids=True
    )
    assert _row(journal.path, ".inner_id.uuid") == ("restored", "inner", None)


def test_public_restore_rejects_foreign_state_before_ddl(tmp_path):
    """The API must stop before schema or data work, including with keep-going."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    with journal.open():
        journal.scope = "foreign"
        journal.bind(context.ch_ctl.get_table.return_value)
        journal.transition(_part(), None, Progress(PartState.RESTORED, "old"))
    fresh = TableMetadata("db", "fresh", "MergeTree", None)
    fresh.add_part(_part("fresh"))
    backup = _api(tmp_path, context, [fresh, meta])
    protected = tmp_path / "table.sql"
    with patch.object(backup, "_restore", side_effect=protected.unlink):
        with pytest.raises(ClickhouseBackupError, match="Incompatible restore journal"):
            backup.restore(
                BackupSources(),
                "backup",
                ["db"],
                [],
                force_non_replicated=True,
                skip_cloud_storage=True,
                keep_going=True,
            )
    assert protected.read_text() == "CREATE TABLE db.tbl"
    assert _row(journal.path) == ("restored", "old", None)


@pytest.mark.parametrize("log_available", [True, False])
def test_lost_attach_response_is_never_replayed(tmp_path, log_available):
    """Two restarts of a downloaded cloud part must produce just one set of rows."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    meta.raw_metadata["parts"]["all_1_1_0"]["disk_name"] = "cloud"
    _seed(context, meta, PartState.DOWNLOADED, "download")
    rows = []
    attempts = []

    def apply(_table, _part, query_id):
        """Apply every submitted ATTACH before losing its response."""
        attempts.append(query_id)
        rows.extend([1, 2, 3])
        raise ConnectionError("lost response")

    context.ch_ctl.attach_part.side_effect = apply
    context.ch_ctl.attach_succeeded.side_effect = ConnectionError("log unavailable")
    with (
        journal.open(),
        pytest.raises(ClickhouseBackupError, match="Unknown ATTACH outcome"),
    ):
        TableBackup._restore_data(context, [meta], Mock(), False, True)
    assert _row(journal.path)[:2] == ("attaching", attempts[0])
    if log_available:
        context.ch_ctl.attach_succeeded.side_effect = None
        context.ch_ctl.attach_succeeded.return_value = True
    for _ in range(2):
        with journal.open():
            if log_available:
                prepare_progress(context, [meta], ["db"], ())
                TableBackup._restore_data(context, [meta], Mock(), False, True)
            else:
                with pytest.raises(
                    ClickhouseBackupError, match=f"query_id={attempts[0]}"
                ):
                    prepare_progress(context, [meta], ["db"], ())
    assert _row(journal.path)[:2] == (
        "restored" if log_available else "attaching",
        attempts[0],
    )
    context.ch_ctl.attach_succeeded.assert_called_with(
        context.ch_ctl.get_table.return_value, "all_1_1_0", attempts[0], "node"
    )
    assert len(attempts) == 1 and rows == [1, 2, 3]


def test_broken_legacy_file_is_preserved(tmp_path):
    """Opening interrupted JSON must leave its bytes available for inspection."""
    journal = RestoreContext({"restore_context_path": tmp_path / "legacy"})
    journal.path.write_bytes(b'{"databases":')
    with pytest.raises(ClickhouseBackupError, match="Invalid legacy restore journal"):
        with journal.open():
            pytest.fail("Opened an incomplete legacy file")
    assert journal.path.read_bytes() == b'{"databases":'


def test_unreachable_node_reports_original_attempt(tmp_path):
    """Retain the identity needed for recovery even when the endpoint is unreachable."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    _seed(context, meta, PartState.ATTACHING, "lost")
    context.backup_meta.name = "other-backup"
    context.ch_ctl.restore_node.side_effect = ConnectionError("endpoint unavailable")
    with journal.open(), patch("ch_backup.backup.restore_context.logging.error") as log:
        with pytest.raises(ConnectionError, match="endpoint unavailable"):
            prepare_progress(context, [meta], ["db"], ())
        assert log.call_args.args[1:] == (
            "backup",
            "node",
            "db",
            "tbl",
            "all_1_1_0",
            "lost",
        )
    assert _row(journal.path) == ("attaching", "lost", None)


@pytest.fixture(name="renamed_part_state")
def fixture_renamed_part_state(tmp_path):
    path = tmp_path / "restore.json"
    config = {"restore_context_path": str(path)}
    part = PartMetadata(
        "db",
        "table",
        "all_1_1_0_7",
        "c",
        1,
        [],
        True,
        link="owner",
        link_part_name="all_1_1_0",
    )
    return path, config, part


@pytest.mark.parametrize(
    "field,value,restored",
    [
        ("database", "other", False),
        ("table", "other", False),
        ("name", "all_1_1_0", False),
        ("name", "all_1_1_0_8", False),
        ("link", "another_owner", True),
        ("link_part_name", "another_part", True),
    ],
)
def test_restore_progress_follows_requested_address(
    renamed_part_state, field, value, restored
):
    """
    Save completion for all_1_1_0_7, then reload after changing one address field.
    A different database, table, or requested name cannot inherit completion.
    Changing only the owner or stored name preserves completion, because the
    requested part was already restored.
    """
    _, config, part = renamed_part_state
    context = RestoreContext(config)
    with context.open():
        ready = context.advance(part, None, PartState.DOWNLOADED)
        pending = context.advance(part, ready, PartState.ATTACHING)
        restored_progress = context.advance(part, pending, PartState.RESTORED)
        assert context.advance(part, pending, PartState.RESTORED) == restored_progress
    if field in ("link", "link_part_name"):
        setattr(part.raw_metadata, field, value)
    else:
        setattr(part, field, value)
    with context.open():
        saved = context.progress(part.database, part.table)
        assert ((part.name, part.checksum) in saved) is restored


def test_renamed_part_retains_attach_error_across_restart(renamed_part_state):
    """Retry a linked part under its requested name and clear its diagnostic on success."""
    path, config, part = renamed_part_state
    journal = RestoreContext(config)
    with journal.open():
        ready = journal.advance(part, None, PartState.DOWNLOADED)
        pending = journal.advance(part, ready, PartState.ATTACHING)
        journal.transition(part, pending, pending, "lost response")
    with journal.open():
        assert (
            journal.progress(part.database, part.table)[part.name, part.checksum]
            == pending
        )
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT name,state,error FROM parts").fetchall() == [
                ("all_1_1_0_7", "attaching", "lost response")
            ]
        assert journal.transition(
            part, pending, Progress(PartState.RESTORED, pending.attempt)
        )
    assert _row(path, "table") == ("restored", pending.attempt, None)
