"""Check committed progress across crashes, stale callbacks and changes of ownership."""

# pylint: disable=protected-access

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from contextlib import ExitStack, closing, nullcontext
from fcntl import LOCK_EX, LOCK_NB, flock
from hashlib import md5
from multiprocessing import get_context
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from ch_backup.backup.metadata import PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState, Progress, RestoreContext
from ch_backup.backup.sources import BackupSources
from ch_backup.ch_backup import ClickhouseBackup
from ch_backup.clickhouse.client import ClickhouseClient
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
from ch_backup.logic.restore_progress import prepare_progress, table_generation
from ch_backup.logic.table import TableBackup


def _part(table="tbl"):
    """Return a part with the same name across different tables."""
    return PartMetadata(
        "db", table, "all_1_1_0", "checksum", 512, ["checksums.txt"], True
    )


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

            journal._db.set_trace_callback(
                interrupt
            )  # pylint: disable=protected-access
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


def test_stale_and_duplicate_callbacks(tmp_path):
    """Late errors cannot undo a published download or confirmed attach."""
    journal = RestoreContext({"restore_context_path": tmp_path / "progress"})
    part = _part()
    with journal.open():
        first = journal.start(part, None, PartState.NOT_DOWNLOADED)
        second = journal.start(part, first, PartState.NOT_DOWNLOADED)
        ready = Progress(PartState.DOWNLOADED, second.attempt)
        assert journal.transition(part, second, ready)
        assert not journal.transition(part, second, ready)
        pending = journal.start(part, ready, PartState.ATTACHING)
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
    meta = TableMetadata("db", "tbl", "MergeTree", "uuid")
    meta.add_part(_part())
    return context, meta


@pytest.mark.parametrize(
    "change", ["backup", "repository", "server", "checksum", "recreated"]
)
def test_preflight_rejects_foreign_progress(tmp_path, change):
    """Refuse a matching name from a changed source, server or table incarnation."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(
            "db",
            "tbl",
            journal.scope,
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.RESTORED, "one"))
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


def test_legacy_import_and_partial_resume(tmp_path):
    """Preserve legacy bytes and diagnostics even when another table is restored."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    part = _part()
    raw = json.dumps(
        {
            "databases": {"db": {"tbl": {part.name: "restored"}}},
            "failed": {
                "db": {
                    "tbl": {
                        "failed_parts": {part.name: "old error"},
                        "failed_paths": ["/old"],
                    }
                }
            },
        }
    ).encode()
    journal.path.write_bytes(raw)
    with journal.open():
        prepare_progress(context, [], [], ())
        journal.transition(_part("other"), None, Progress(PartState.RESTORED, "other"))
    with (
        journal.open(),
        pytest.raises(ClickhouseBackupError, match="ownership of legacy"),
    ):
        prepare_progress(context, [meta], ["db"], ())
    assert _row(journal.path) is None
    assert _row(journal.path, "other") == ("restored", "other", None)
    assert Path(str(journal.path) + ".legacy.json").read_bytes() == raw


@pytest.mark.parametrize("sqlite_source", [False, True])
def test_migrate_former_default(tmp_path, monkeypatch, sqlite_source):
    """Preserve diagnostics or committed WAL entries when switching the default path."""
    old = tmp_path / "old.json"
    new = tmp_path / "durable" / "restore.db"
    monkeypatch.setattr(
        "ch_backup.backup.restore_context.DEFAULT_RESTORE_CONTEXT_PATH", str(new)
    )
    monkeypatch.setattr("ch_backup.backup.restore_context.LEGACY_RESTORE_PATH", old)
    raw = b'{"databases":{"db":{"tbl":{"all_1_1_0":"restored"}}}}'
    old.write_bytes(raw)
    journal = RestoreContext({"restore_context_path": new})
    with ExitStack() as stack:
        if sqlite_source:
            with RestoreContext({"restore_context_path": old}).open():
                pass
            writer = stack.enter_context(closing(sqlite3.connect(old)))
            with writer:
                writer.execute(
                    "INSERT INTO parts VALUES('db','tbl','all_1_1_0','checksum','attaching','lost','error')"
                )
            assert Path(str(old) + "-wal").stat().st_size > 0
        with journal.open():
            assert journal.target("db", "tbl") == ("", "[null]")
            assert _row(new) == (
                ("attaching", "lost", "error") if sqlite_source else None
            )
            assert journal.transition(
                _part("other"), None, Progress(PartState.RESTORED, "new")
            )
        if not sqlite_source:
            assert old.read_bytes() == raw
    with journal.open():
        assert _row(new, "other") == ("restored", "new", None)
    assert Path(str(new) + ".legacy.json").read_bytes() == raw


def test_attach_logging_preflight_skips_completed_and_schema_only(tmp_path):
    """Require a readable log only when the selection still needs a new ATTACH."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    with journal.open():
        context.ch_ctl.check_attach_log.side_effect = PermissionError("log forbidden")
        with pytest.raises(PermissionError, match="log forbidden"):
            prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        assert journal.target("db", "tbl") is None
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(
            "db",
            "tbl",
            journal.scope,
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.ATTACHING, "original"))
        context.ch_ctl.attach_outcome.return_value = "restored"
        prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        prepare_progress(context, [meta], ["db"], (), skipped_disks=())
        context.ch_ctl.check_attach_log.assert_called_once_with("node")
        assert _row(journal.path) == ("restored", "original", None)


@pytest.mark.parametrize("recorded", [True, False])
def test_probe_requires_its_completion_on_the_issuing_node(recorded):
    """A readable but stale query_log cannot pass the preflight probe."""
    ctl = object.__new__(ClickhouseCTL)
    ctl._ch_version = "24.8"
    ctl._timeout = 0
    ctl._ch_client = Mock()
    command = f"SELECT {ctl._restore_node_sql()} FORMAT TSVRaw"
    finish = {"node": "host/id", "type": "QueryFinish", "query": command}
    ctl._ch_client.query.side_effect = [
        "host/id",
        {"data": [finish] if recorded else []},
    ]
    if recorded:
        ctl.check_attach_log("host/id")
    else:
        with pytest.raises(ClickhouseBackupError, match="Cannot verify query logging"):
            ctl.check_attach_log("host/id")
    probe, lookup = ctl._ch_client.query.call_args_list
    assert probe.kwargs["settings"]["log_queries_probability"] == 1
    assert (
        lookup.kwargs["settings"]["param_attempt"]
        == probe.kwargs["settings"]["query_id"]
    )


@pytest.mark.parametrize("failed_state", ["attaching", "restored"])
def test_sqlite_error_stops_keep_going(tmp_path, failed_state):
    """Do not send ATTACH before commit or clean the cloud marker after a failed commit."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    table = context.ch_ctl.get_table.return_value
    table.engine = "MergeTree"
    meta.raw_metadata["parts"]["all_1_1_0"]["disk_name"] = "cloud"
    context.backup_meta.cloud_storage.disks = ["cloud"]
    context.config_root["multiprocessing"] = {"cloud_storage_restore_workers": 1}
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
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        with closing(sqlite3.connect(journal.path)) as db:
            db.execute(
                "CREATE TRIGGER fail_commit BEFORE UPDATE ON parts WHEN NEW.state = '"
                + failed_state
                + "' BEGIN SELECT RAISE(ABORT, 'injected journal failure'); END"
            )
        with pytest.raises(sqlite3.IntegrityError, match="injected journal failure"):
            TableBackup._restore_data(context, [meta], disks, False, True)
    assert marker.exists()
    assert active.exists() == (failed_state == "restored")
    assert _row(journal.path)[0] == ("attaching" if active.exists() else "downloaded")
    with closing(sqlite3.connect(journal.path)) as db:
        db.execute("DROP TRIGGER fail_commit")
    context.ch_ctl.attach_outcome.return_value = "restored"
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        TableBackup._restore_data(context, [meta], disks, False, True)
    assert active.read_text() == "expected row\n"
    assert not marker.exists()
    assert _row(journal.path)[0] == "restored"


@pytest.mark.parametrize(
    "event",
    [
        "ExceptionWhileProcessing",
        "ExceptionBeforeStart",
        "missing",
        "unavailable",
        "wrong query",
        "wrong table",
        "other node",
        "QueryStart",
    ],
)
def test_uncertain_outcome_preserves_attempt(tmp_path, event):
    """Contradictory, absent and inaccessible evidence must retain ATTACHING."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    ctl = object.__new__(ClickhouseCTL)
    ctl._ch_version = "19.1"
    ctl._timeout = 0
    ctl._ch_client = Mock()
    table = context.ch_ctl.get_table.return_value
    part = _part()
    command = f"ALTER TABLE {table.qualified_name} ATTACH PART '{part.name}'"
    rows = [{"type": event, "query": command, "node": "node"}]
    if event == "missing":
        rows = []
    if event == "wrong query":
        rows = [{"type": "QueryFinish", "query": "SELECT 1", "node": "node"}]
    if event == "wrong table":
        rows = [
            {
                "type": "QueryFinish",
                "query": command.replace("`tbl`", "other"),
                "node": "node",
            }
        ]
    if event == "other node":
        rows = [{"type": "QueryFinish", "query": command, "node": "other"}]
    ctl._ch_client.query.side_effect = [
        {"data": [{"node": "node", "queries": []}]},
        (
            PermissionError("query log forbidden")
            if event == "unavailable"
            else {"data": rows}
        ),
    ]
    context.ch_ctl.attach_outcome.side_effect = ctl.attach_outcome
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind("db", "tbl", journal.scope, table_generation(table))
        journal.transition(part, None, Progress(PartState.ATTACHING, "attempt"))
    with (
        journal.open(),
        pytest.raises(
            ClickhouseBackupError,
            match="backup backup, node node, table db.tbl, part all_1_1_0, query_id=attempt",
        ),
    ):
        prepare_progress(context, [meta], ["db"], ())
    state, attempt, error = _row(journal.path)
    assert (state, attempt) == ("attaching", "attempt")
    assert error
    context.ch_ctl.attach_part.assert_not_called()


@pytest.mark.parametrize(
    "database,table_name,logged_target",
    [
        ("db", "tbl", "`db`.`tbl`"),
        ("db", "tbl", "db.tbl"),
        ("db.with.dot", "table`name", r"`db.with.dot`.`table\`name`"),
    ],
)
def test_wait_for_running_attach_and_check_exact_query(
    database, table_name, logged_target
):
    """The running request must finish before its terminal event can be used."""
    ctl = object.__new__(ClickhouseCTL)
    ctl._timeout = 60
    ctl._ch_version = "24.8"
    ctl._ch_client = Mock()
    table = Table.make_dummy(database, table_name, "uuid")
    command = f"ALTER TABLE {logged_target} ATTACH PART 'all_1_1_0'"
    running = [{"node": "node", "queries": [command]}]
    terminal = [{"query": command, "node": "node", "type": "QueryFinish"}]
    ctl._ch_client.query.side_effect = [
        {"data": running},
        {"data": [{"node": "node", "queries": []}]},
        {"data": terminal},
    ]
    with patch("ch_backup.clickhouse.control.time.sleep") as poll:
        assert ctl.attach_outcome(table, "all_1_1_0", "attempt", "node") == "restored"
    poll.assert_called_once()
    queries = ctl._ch_client.query.call_args_list
    assert all(
        call.kwargs["settings"] == {"param_attempt": "attempt"} for call in queries
    )
    assert ["system.processes" in call.args[0] for call in queries] == [
        True,
        True,
        False,
    ]


def test_reject_drop_of_excluded_journaled_table(tmp_path):
    """Protect an omitted table when restoring its database would replace the engine."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    context.backup_meta.get_database.return_value.engine = "Atomic"
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(
            "db",
            "tbl",
            journal.scope,
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.RESTORED, "saved"))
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
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(
            "db",
            "tbl",
            journal.scope,
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.RESTORED, "saved"))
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
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        table = context.ch_ctl.get_table.return_value
        journal.bind("db", "tbl", journal.scope, table_generation(table))
        journal.transition(_part(), None, Progress(PartState.RESTORED, "saved"))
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


@pytest.mark.parametrize("skip_cloud", [False, True])
@pytest.mark.parametrize("different", [False, True])
def test_protect_materialized_view_inner_table(tmp_path, different, skip_cloud):
    """Pin the owner of an excluded inner table or stop before replacing it."""
    context, _ = _context(tmp_path)
    journal = context.restore_context
    context.config.update(force_non_replicated=False, override_replica_name=None)
    ddl = "CREATE MATERIALIZED VIEW db.view ENGINE=MergeTree ORDER BY n SETTINGS storage_policy = 's3' AS SELECT n FROM db.src"
    context.ch_config.config = {}
    context.ch_ctl.get_storage_policies.return_value = {
        "default": StoragePolicy("default", ("default",), ("default",), ("default",))
    }
    context.backup_meta.get_database.return_value.is_replicated_db_engine.return_value = (
        False
    )
    view = Table.make_dummy("db", "view", "uuid")
    view.engine = "MaterializedView"
    view.create_statement = ddl.replace("'s3'", "'default'") if skip_cloud else ddl
    meta = TableMetadata("db", "view", "MaterializedView", "uuid")
    context.ch_ctl.get_tables.return_value = [view]
    context.ch_ctl.get_detached_tables.return_value = []
    context.backup_meta.get_database.return_value.is_atomic.return_value = False
    read_schema = Mock(
        return_value=[("view", ddl.replace("db.src", "db.other") if different else ddl)]
    )
    context.backup_layout.get_table_create_statements = read_schema
    database = context.backup_meta.get_database.return_value
    database.name = "db"
    database.is_external_db_engine.return_value = False
    context.backup_meta.get_tables.return_value = [meta]
    with journal.open(), ExitStack() as locks:
        journal.bind("db", ".inner_id.uuid", "saved", json.dumps(["inner-uuid"]))
        journal.transition(
            _part(".inner_id.uuid"), None, Progress(PartState.RESTORED, "inner")
        )
        manager = TableBackup()
        views = prepare_progress(context, [meta], ["db"], ())
        prepared = manager.prepare_restore(
            context, {"db": database}, [meta], False, skip_cloud, False, locks
        )
        if different:
            with pytest.raises(
                ClickhouseBackupError, match="Cannot replace materialized view"
            ):
                manager.protect_resume_views(context, views, prepared)
        else:
            manager.protect_resume_views(context, views, prepared)
            assert ("db", "view") in journal.resuming
        read_schema.assert_called_once()
        context.ch_ctl.get_tables.assert_called_once_with(short_query=True)
    assert _row(journal.path, ".inner_id.uuid") == ("restored", "inner", None)


def test_public_restore_rejects_foreign_state_before_ddl(tmp_path):
    """The API must stop before schema or data work, including with keep-going."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    with journal.open():
        journal.bind(
            "db",
            "tbl",
            "foreign",
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.RESTORED, "old"))
    config_file = tmp_path / "config"
    config_file.touch()
    backup = ClickhouseBackup(Config(str(config_file)))
    backup.__dict__["_context"] = context
    context.locker.return_value = nullcontext()
    context.backup_meta.copy_encryption = None
    context.backup_meta.cloud_storage.source = None
    context.backup_meta.get_tables.return_value = [meta]
    context.backup_meta.get_databases.return_value = ["db"]
    context.backup_meta.get_skipped_data_tables.return_value = ([], [])
    context.backup_layout.get_backup.return_value = context.backup_meta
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


def _lose_attach_response(rows, applied, events, payload):
    """Build a transport that records visible writes and exposes a controlled query log."""

    def send(request, **options):
        """Apply a non-idempotent insert and disconnect before delivering the reply."""
        sql = request.body.decode()
        params = parse_qs(urlsplit(request.url).query)
        if (
            sql
            == "ALTER TABLE {db_name:Identifier}.{table_name:Identifier} ATTACH PART 'all_1_1_0'"
        ):
            assert params["param_db_name"] == ["db"]
            assert params["param_table_name"] == ["tbl"]
            assert options["allow_redirects"] is False
            assert params["wait_end_of_query"] == ["1"]
            applied.append(params["query_id"][0])
            with rows.open("ab") as stream:
                stream.write(payload.read_bytes() if payload else b"1\n2\n3\n")
            raise requests.ConnectionError("lost response")
        assert params["param_attempt"] == [applied[0]]
        data = [{"node": "node", "queries": []}]
        if "FROM system.query_log " in sql:
            if not events:
                raise requests.ConnectionError("log unavailable")
            data = events
        else:
            assert "system.processes" in sql
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"data": data}).encode()
        return response

    return send


def _local_retry_source(context, meta, root):
    """Provide a fresh backup and a previously published local copy for resume."""
    source = root / "backup"
    source.mkdir()
    (source / "checksums.txt").write_bytes(b"checksums")
    (source / "data.bin").write_bytes(b"1\n2\n3\n")
    part = meta.get_parts()[0]
    meta.raw_metadata["parts"][part.name].update(
        checksum=md5(b"checksums").hexdigest(),
        bytes=1024,
        files=["checksums.txt", "data.bin"],
    )
    detached = root / "detached" / part.name
    shutil.copytree(source, detached)
    (detached / "data.bin").write_bytes(b"4\n5\n6\n")
    context.ch_ctl.get_detached_part_path.return_value = str(detached)

    def download(_backup, downloaded_part, staging, callback, **_kwargs):
        """Copy the backup into the actual restore workspace on each request."""
        shutil.copytree(source, staging)
        callback(downloaded_part)

    context.backup_layout.download_data_part.side_effect = download
    return detached / "data.bin"


@pytest.mark.parametrize("log_available", [True, False])
@pytest.mark.parametrize("disk", ["default", "cloud"])
def test_lost_attach_response_is_never_replayed(tmp_path, log_available, disk):
    """An acknowledged side effect survives loss of the HTTP reply and two restarts."""
    context, meta = _context(tmp_path)
    journal = context.restore_context
    table = context.ch_ctl.get_table.return_value
    table.engine = "MergeTree"
    ctl = object.__new__(ClickhouseCTL)
    ctl._ch_version = "24.8"
    ctl._timeout = 0
    ctl._ch_client = ClickhouseClient(DEFAULT_CONFIG["clickhouse"])
    context.ch_ctl.attach_part.side_effect = ctl.attach_part
    context.ch_ctl.attach_outcome.side_effect = ctl.attach_outcome
    context.config_root["multiprocessing"] = {"cloud_storage_restore_workers": 1}
    context.backup_meta.cloud_storage.disks = ["cloud"]
    meta.raw_metadata["parts"]["all_1_1_0"]["disk_name"] = disk
    payload = (
        _local_retry_source(context, meta, tmp_path) if disk == "default" else None
    )
    applied: list[str] = []
    rows = tmp_path / "rows"
    disks = Mock()
    command = "ALTER TABLE db.tbl ATTACH PART 'all_1_1_0'"
    events: list[dict[str, str]] = []
    send = _lose_attach_response(rows, applied, events, payload)

    part = meta.get_parts()[0]
    with patch.object(ctl._ch_client._session, "send", send):
        with journal.open():
            prepare_progress(context, [meta], ["db"], ())
            journal.bind("db", "tbl", journal.scope, table_generation(table))
            journal.transition(part, None, Progress(PartState.DOWNLOADED, "download"))
            with pytest.raises(ClickhouseBackupError, match="Unknown ATTACH outcome"):
                TableBackup._restore_data(context, [meta], disks, False, True)
        assert _row(journal.path)[:2] == ("attaching", applied[0])
        if log_available:
            events.append({"query": command, "type": "QueryFinish", "node": "node"})
        for _ in range(2):
            with journal.open():
                if log_available:
                    prepare_progress(context, [meta], ["db"], ())
                    TableBackup._restore_data(context, [meta], disks, False, True)
                else:
                    with pytest.raises(
                        ClickhouseBackupError, match=f"query_id={applied[0]}"
                    ):
                        prepare_progress(context, [meta], ["db"], ())
    assert _row(journal.path)[:2] == (
        "restored" if log_available else "attaching",
        applied[0],
    )
    assert context.backup_layout.download_data_part.call_count == (1 if payload else 0)
    assert len(applied) == 1
    assert rows.read_text().splitlines() == ["1", "2", "3"]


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
    with journal.open():
        prepare_progress(context, [meta], ["db"], ())
        journal.bind(
            "db",
            "tbl",
            journal.scope,
            table_generation(context.ch_ctl.get_table.return_value),
        )
        journal.transition(_part(), None, Progress(PartState.ATTACHING, "lost"))
    context.backup_meta.name = "other-backup"
    context.ch_ctl.restore_node.side_effect = ConnectionError("endpoint unavailable")
    with journal.open(), patch("ch_backup.logic.restore_progress.logging.error") as log:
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
        ready = context.start(part, None, PartState.DOWNLOADED)
        pending = context.start(part, ready, PartState.ATTACHING)
        assert context.transition(
            part, pending, Progress(PartState.RESTORED, pending.attempt)
        )
    if field in ("link", "link_part_name"):
        setattr(part.raw_metadata, field, value)
    else:
        setattr(part, field, value)
    with context.open():
        assert (
            context.progress(part) == Progress(PartState.RESTORED, pending.attempt)
        ) is restored


def test_renamed_part_retains_attach_error_across_restart(renamed_part_state):
    """Retry a linked part under its requested name and clear its diagnostic on success."""
    path, config, part = renamed_part_state
    journal = RestoreContext(config)
    with journal.open():
        ready = journal.start(part, None, PartState.DOWNLOADED)
        pending = journal.start(part, ready, PartState.ATTACHING)
        journal.note_attach_error(part, pending, "lost response")
    with journal.open():
        assert journal.progress(part) == pending
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT name,state,error FROM parts").fetchall() == [
                ("all_1_1_0_7", "attaching", "lost response")
            ]
        assert journal.transition(
            part, pending, Progress(PartState.RESTORED, pending.attempt)
        )
    assert _row(path, "table") == ("restored", pending.attempt, None)
