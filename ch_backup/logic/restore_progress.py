"""Match durable restore progress to backup parts and the live ClickHouse table."""

import json
import sqlite3
from hashlib import sha256
from itertools import chain
from typing import Collection, Sequence

from ch_backup.backup.metadata import PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState, Progress
from ch_backup.backup_context import BackupContext
from ch_backup.clickhouse.models import Table
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.logic.database import can_reuse_database
from ch_backup.storage.object_copy import storage_id


def _restore_scope(context: BackupContext, cloud_source: tuple, node: str) -> str:
    """Identify the source backup, repository and destination without storing credentials."""
    backup = context.backup_meta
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
    digest = sha256(json.dumps(identity).encode()).hexdigest()
    return json.dumps((backup.name, node, digest))


def prepare_progress(
    context: BackupContext,
    tables: Sequence[TableMetadata],
    databases: Sequence[str],
    cloud_source: tuple,
    *,
    partial: bool = False,
    skipped_disks: Collection[str] | None = None,
) -> dict[tuple[str, str], Table]:
    """Bind the selected backup and server before inspecting live table identities."""
    journal = context.restore_context
    try:
        journal.node = context.ch_ctl.restore_node()
        journal.scope = _restore_scope(context, cloud_source, journal.node)
        targets = journal.targets
        owners = {
            key_uuid: key
            for key, (_, generation) in targets.items()
            if (key_uuid := json.loads(generation)[0])
        }
        protected_databases, views = _check_live_owners(
            context, tables, targets, owners
        )
        guarded = (
            set(databases) if partial else protected_databases.intersection(databases)
        )
        if guarded:
            for live in context.ch_ctl.get_databases():
                if live.name in guarded and not can_reuse_database(
                    context.backup_meta.get_database(live.name),
                    live,
                    context.config.get("force_non_replicated", False),
                ):
                    raise ClickhouseBackupError(
                        f"Cannot drop database {live.name} during partial restore or resume"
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
    except sqlite3.Error:
        raise
    except Exception:
        journal.report_pending(tables)
        raise


def _check_live_owners(context, tables, targets, owners):
    """Identify protected databases and materialized views from the same catalog read."""
    protected_databases = {db for db, _ in targets}
    views = {}
    if targets:
        selected = {(t.database, t.name): t for t in tables}
        by_uuid = {t.uuid: t for t in tables if t.uuid}
        for live in chain(
            context.ch_ctl.get_tables(short_query=True, include_uuids=True),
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
    key = (meta.database, meta.name)
    target = journal.targets.get(key)
    saved = journal.progress(*key)
    parts = {(part.name, part.checksum): part for part in meta.get_parts()}
    for name, checksum in parts:
        if not checksum:
            raise ClickhouseBackupError(
                f"Missing backup checksum for {meta.database}.{meta.name} part {name}"
            )
    if saved or target is not None:
        label = f"backup {context.backup_meta.name}, node {journal.node}, table {meta.database}.{meta.name}"
        if target is None or not target[0]:
            raise ClickhouseBackupError(
                f"Cannot establish ownership of legacy restore progress for {label}. See {journal.path}.legacy.json"
            )
        table = context.ch_ctl.get_table(*key)
        if table is None or target != journal.identity(table):
            raise ClickhouseBackupError(f"Incompatible restore journal for {label}")
        if readonly:
            raise ClickhouseBackupError(
                f"Cannot resume into readonly table for {label}"
            )
        if foreign := saved.keys() - parts.keys():
            name, _ = next(iter(foreign))
            raise ClickhouseBackupError(f"Incompatible backup part {name} for {label}")
        journal.resuming.add(key)
        for identity, progress in saved.items():
            if progress.state == PartState.ATTACHING:
                reconcile_attach(context, table, parts[identity], progress)
            if progress.state in (PartState.ATTACHING, PartState.RESTORED):
                del parts[identity]
    return (
        skipped_disks is not None
        and not meta.data_skipped_reason
        and any(p.disk_name not in skipped_disks for p in parts.values())
    )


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
    failure = None
    try:
        confirmed = context.ch_ctl.attach_succeeded(
            table, part.name, pending.attempt, journal.node
        )
        if confirmed:
            live = context.ch_ctl.get_table(table.database, table.name)
            confirmed = live is not None and journal.targets.get(
                (table.database, table.name)
            ) == journal.identity(live)
    except Exception as exc:
        confirmed, failure = False, exc
    if not confirmed:
        journal.transition(
            part,
            pending,
            pending,
            error or (str(failure) if failure is not None else message),
        )
        raise ClickhouseBackupError(message) from failure
    journal.advance(part, pending, PartState.RESTORED)
