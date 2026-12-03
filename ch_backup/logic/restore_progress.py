"""Match durable restore progress to backup parts and the live ClickHouse table."""

import json
import os
import sqlite3
from hashlib import sha256
from itertools import chain
from typing import Collection, Sequence

from ch_backup import logging
from ch_backup.backup.metadata import PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState, Progress
from ch_backup.backup_context import BackupContext
from ch_backup.clickhouse.models import Table
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.logic.database import can_reuse_database
from ch_backup.storage.object_copy import storage_id


def table_generation(table: Table) -> str:
    """Detect a recreated table, including Ordinary tables and reused Atomic UUIDs."""
    stat = os.stat(table.metadata_path)
    return json.dumps((table.uuid, stat.st_dev, stat.st_ino, stat.st_ctime_ns))


def prepare_progress(
    context: BackupContext,
    tables: Sequence[TableMetadata],
    databases: Sequence[str],
    cloud_source: tuple,
    *,
    partial: bool = False,
    skipped_disks: Collection[str] | None = None,
) -> dict[tuple[str, str], Table]:
    """Check the entire selection under the restore lock before any target mutations."""
    try:
        return _check_selection(
            context,
            tables,
            databases,
            cloud_source,
            partial=partial,
            skipped_disks=skipped_disks,
        )
    except sqlite3.Error:
        raise
    except Exception:
        journal = context.restore_context
        for table in tables:
            for name, attempt, scope in journal.pending(table.database, table.name):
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
        raise


def _check_selection(
    context: BackupContext,
    tables: Sequence[TableMetadata],
    databases: Sequence[str],
    cloud_source: tuple,
    *,
    partial: bool,
    skipped_disks: Collection[str] | None,
) -> dict[tuple[str, str], Table]:
    """Bind the selected backup and server before inspecting live table identities."""
    journal = context.restore_context
    backup = context.backup_meta
    journal.node = context.ch_ctl.restore_node()
    identity = (
        storage_id(context.config_root["storage"]),
        context.config["path_root"],
        backup.hostname,
        backup.start_time_str,
        backup.end_time_str,
        cloud_source,
        context.ch_ctl_conf["host"],
        context.ch_ctl_conf["port"],
    )
    journal.scope = json.dumps(
        (backup.name, journal.node, sha256(json.dumps(identity).encode()).hexdigest())
    )
    targets = {
        (db, tbl): json.loads(generation)[0]
        for db, tbl, generation in journal.targets()
    }
    owners = {uuid: name for name, uuid in targets.items() if uuid}
    protected_databases, views = _check_live_owners(context, tables, targets, owners)
    if protected_databases or partial:
        for database in context.ch_ctl.get_databases():
            if database.name in databases and (
                partial or database.name in protected_databases
            ):
                if not can_reuse_database(
                    backup.get_database(database.name),
                    database,
                    context.config.get("force_non_replicated", False),
                ):
                    raise ClickhouseBackupError(
                        f"Cannot drop database {database.name} during partial restore or resume"
                    )
    readonly = (
        {
            (r["database"], r["table"])
            for r in context.ch_ctl.get_replicas(readonly=True)
        }
        if targets
        else set()
    )
    needs_attach = False
    for meta in tables:
        key = (meta.database, meta.name)
        if meta.uuid in owners and owners[meta.uuid] != key:
            raise ClickhouseBackupError(
                f"Restore UUID conflicts with journaled table {owners[meta.uuid]}"
            )
        if _check_table(context, meta, key in readonly, skipped_disks):
            needs_attach = True
    if needs_attach:
        context.ch_ctl.check_attach_log(journal.node)
    return views


def _check_live_owners(context, tables, targets, owners):
    """Identify protected databases and materialized views from the same catalog read."""
    protected_databases = {db for db, _ in targets}
    views = {}
    if targets:
        selected = {(t.database, t.name): t for t in tables}
        by_uuid = {t.uuid: t for t in tables if t.uuid}
        for live in chain(
            context.ch_ctl.get_tables(short_query=True),
            context.ch_ctl.get_detached_tables(),
        ):
            key = (live.database, live.name)
            owner = owners.get(live.uuid)
            if owner is not None:
                protected_databases.add(live.database)
                if key in selected and key != owner:
                    raise ClickhouseBackupError(
                        f"Restore target {live.database}.{live.name} has the UUID of "
                        f"journaled table {owner[0]}.{owner[1]}"
                    )
            if (live.database, f".inner.{live.name}") in targets or (
                live.database,
                f".inner_id.{live.uuid}",
            ) in targets:
                view = selected.get(key) or by_uuid.get(live.uuid)
                if view is None:
                    continue
                if (
                    key != (view.database, view.name)
                    or not live.is_materialized_view()
                    or view.engine != "MaterializedView"
                ):
                    raise ClickhouseBackupError(
                        f"Restore conflicts with inner table of {live.database}.{live.name}"
                    )
                views[key] = live
    return protected_databases, views


def _check_table(
    context: BackupContext,
    meta: TableMetadata,
    readonly: bool,
    skipped_disks: Collection[str] | None,
) -> bool:
    """Check every saved part before the selected table can be touched."""
    journal = context.restore_context
    target = journal.target(meta.database, meta.name)
    records = list(journal.records(meta.database, meta.name))
    parts = {part.name: part for part in meta.get_parts()}
    for part in parts.values():
        if not part.checksum:
            raise ClickhouseBackupError(
                f"Missing backup checksum for {meta.database}.{meta.name} part {part.name}"
            )
    issued = {
        name
        for name, _, state, _ in records
        if state in (PartState.ATTACHING, PartState.RESTORED)
    }
    needs_attach = (
        skipped_disks is not None
        and not meta.data_skipped_reason
        and any(
            p.name not in issued and p.disk_name not in skipped_disks
            for p in parts.values()
        )
    )
    if not records and target is None:
        return bool(needs_attach)
    pending = [
        (name, token)
        for name, _, state, token in records
        if state == PartState.ATTACHING
    ]
    detail = f" part {pending[0][0]} query_id={pending[0][1]}" if pending else ""
    label = f"backup {context.backup_meta.name}, node {journal.node}, table {meta.database}.{meta.name}{detail}"
    if target is None or not target[0]:
        raise ClickhouseBackupError(
            f"Cannot establish ownership of legacy restore progress for {label}. See {journal.path}.legacy.json"
        )
    table = context.ch_ctl.get_table(meta.database, meta.name)
    if table is None or target != (journal.scope, table_generation(table)):
        raise ClickhouseBackupError(f"Incompatible restore journal for {label}")
    if readonly:
        raise ClickhouseBackupError(f"Cannot resume into readonly table for {label}")
    journal.resuming.add((meta.database, meta.name))
    for name, checksum, _, _ in records:
        if name not in parts or not checksum or parts[name].checksum != checksum:
            raise ClickhouseBackupError(f"Incompatible backup part {name} for {label}")
    for name, token in pending:
        reconcile_attach(
            context, table, parts[name], Progress(PartState.ATTACHING, token)
        )
    return bool(needs_attach)


def reconcile_attach(
    context: BackupContext,
    table: Table,
    part: PartMetadata,
    pending: Progress,
    error: str | None = None,
) -> None:
    """Commit RESTORED only when ClickHouse confirms this exact attempt succeeded."""
    journal = context.restore_context
    message = (
        f"Unknown ATTACH outcome for backup {context.backup_meta.name}, node {journal.node}, "
        f"table {table.database}.{table.name}, part {part.name}, query_id={pending.attempt}"
    )
    try:
        outcome = context.ch_ctl.attach_outcome(
            table, part.name, pending.attempt, journal.node
        )
        live = context.ch_ctl.get_table(table.database, table.name)
        if live is None or journal.target(table.database, table.name) != (
            journal.scope,
            table_generation(live),
        ):
            outcome = "unknown"
    except sqlite3.Error:
        raise
    except Exception as exc:
        journal.note_attach_error(part, pending, error or str(exc))
        raise ClickhouseBackupError(message) from exc
    if outcome != "restored":
        journal.note_attach_error(part, pending, error or message)
        raise ClickhouseBackupError(message)
    journal.finish_attach(part, pending, PartState.RESTORED)
