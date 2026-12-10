"""
Data part deduplication.
"""

from collections import defaultdict
from copy import copy
from datetime import timedelta
from functools import cache, lru_cache
from typing import Callable, Iterator, Sequence

from ch_backup import logging
from ch_backup.backup.copy_deduplication import local_files_published
from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import (
    BackupMetadata,
    BackupState,
    PartMetadata,
    split_part_name,
)
from ch_backup.backup_context import BackupContext
from ch_backup.clickhouse.models import Database, FrozenPart, Table
from ch_backup.config import as_datetime
from ch_backup.encryption import (
    build_data_encryption_identity,
    read_local_data_encryption,
)
from ch_backup.exceptions import StorageError, is_broken_executor
from ch_backup.storage.engine.s3 import S3RetryingError
from ch_backup.util import Slotted, sql_string_literal, utcnow


# pylint: disable=too-many-instance-attributes
class PartDedupInfo(Slotted):
    """
    Information about data part to use for deduplication / creation incremental backups.
    """

    __slots__ = (
        "database",
        "table",
        "name",
        "backup_name",
        "link_part_name",
        "checksum",
        "size",
        "files",
        "tarball",
        "disk_name",
        "verified",
        "encrypted",
    )

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def __init__(
        self,
        database: str,
        table: str,
        name: str,
        backup_name: str,
        checksum: str,
        size: int,
        files: Sequence[str],
        tarball: bool,
        disk_name: str,
        verified: bool,
        encrypted: bool,
        link_part_name: str | None = None,
    ) -> None:
        self.database = database
        self.table = table
        self.name = name
        self.backup_name = backup_name
        self.link_part_name = link_part_name
        self.checksum = checksum
        self.size = size
        self.files = files
        self.tarball = tarball
        self.disk_name = disk_name
        self.verified = verified
        self.encrypted = encrypted

    def to_sql(self):
        """
        Convert to string to use it in insert query
        """
        values = [
            sql_string_literal(self.database),
            sql_string_literal(self.table),
            sql_string_literal(self.name),
            sql_string_literal(self.backup_name),
            sql_string_literal(self.link_part_name or ""),
            sql_string_literal(self.checksum),
            str(self.size),
            "[" + ",".join(sql_string_literal(file) for file in self.files) + "]",
            str(int(self.tarball)),
            sql_string_literal(self.disk_name),
            str(int(self.verified)),
            str(int(self.encrypted)),
        ]
        return "(" + ",".join(values) + ")"


TableDedupReferences = set[str]

DatabaseDedupReferences = dict[str, TableDedupReferences]

DedupReferences = dict[str, DatabaseDedupReferences]

TableFiles = dict[str, dict[str, int]]
StoredFiles = dict[tuple[str, str, str], TableFiles]


def iter_part_references(references: DedupReferences) -> Iterator[tuple[str, str, str]]:
    """Yield the database, table and stored part name of each reference."""
    for database, tables in references.items():
        for table, names in tables.items():
            for name in names:
                yield database, table, name


def _create_empty_dedup_references() -> DedupReferences:
    """
    Create empty dedup references
    """
    return defaultdict(lambda: defaultdict(set))


def collect_dedup_info(
    context: BackupContext,
    databases: Sequence[Database],
    backups_with_light_meta: list[BackupMetadata],
) -> None:
    """
    Collect deduplication information for creating incremental backups.
    """
    # Do not populate DedupInfo if we are creating schema-only backup.
    if context.backup_meta.schema_only:
        return

    context.ch_ctl.create_deduplication_table()

    backup_age_limit = None
    if context.config.get("deduplicate_parts"):
        backup_age_limit = utcnow() - timedelta(
            **context.config["deduplication_age_limit"]
        )
        bound_source = "age_limit"
        start_time = as_datetime(context.config.get("deduplication_start_time"))
        if start_time is not None and start_time > backup_age_limit:
            backup_age_limit = start_time
            bound_source = "start_time"
        logging.info(
            "Deduplication window lower bound: {} (determined by {})",
            backup_age_limit.isoformat(),
            bound_source,
        )

    # Determine backups that can be used for deduplication.
    dedup_backups = []
    for backup in backups_with_light_meta:
        if not backup_age_limit or backup.start_time < backup_age_limit:
            break

        if backup.schema_only or not backup.state.is_known:
            continue

        if backup.copy_encryption is not None:
            encryption = context.config_root["encryption"]
            if not encryption.get("key") or (
                backup.copy_encryption.get("target")
                != build_data_encryption_identity(encryption)
            ):
                continue
        dedup_backups.append(backup)

    _populate_dedup_info(
        context,
        dedup_backups,
        databases,
    )


class _DatabaseToHandle:
    def __init__(self, name, replicated_tables=False, nonreplicated_tables=False):
        self.name = name
        self.replicated_tables_handled = replicated_tables
        self.nonreplicated_tables_handled = nonreplicated_tables

    @property
    def handled(self):
        """
        Return True if both replicated and non-replicated tables are handled.
        """
        return self.replicated_tables_handled and self.nonreplicated_tables_handled


def _local_read_key(context: BackupContext) -> dict | None:
    """A plaintext backup can still link to encrypted parts readable with its configured key."""
    if context.backup_meta.encrypted is not False:
        return context.backup_meta.local_data_encryption
    encryption = context.config_root["encryption"]
    if isinstance(key := encryption.get("key"), str) and key:
        return read_local_data_encryption(build_data_encryption_identity(encryption))
    return None


def _local_dedup_formats(
    owner: BackupMetadata, target_key: dict | None
) -> tuple[bool, ...]:
    """Return the reusable local part formats for this owner."""
    if (owner.copied_from or owner.copy_scopes) and not local_files_published(owner):
        return ()
    if (
        owner.local_data_encryption is not None
        and owner.local_data_encryption != target_key
    ):
        return (False,)
    return (False, True)


def _linked_owner_formats(
    layout: BackupLayout,
    read_full: Callable[[BackupMetadata], BackupMetadata],
    read_key: dict | None,
    owner: BackupMetadata | None,
) -> tuple[bool, ...] | None:
    """Return None for an unusable owner, or the local formats its parts can use."""
    if owner is None or layout.get_delete_pending(owner.name) is not None:
        return None
    try:
        full = read_full(owner)
    except (StorageError, S3RetryingError) as error:
        if is_broken_executor(error):
            raise
        logging.warning(
            "Cannot verify deduplication owner {} ({})",
            owner.name,
            type(error).__name__,
        )
        return None
    if not full.state.is_known:
        return None
    return _local_dedup_formats(full, read_key)


def _populate_dedup_info(
    context: BackupContext,
    dedup_backups_with_light_meta: list[BackupMetadata],
    databases: Sequence[Database],
) -> None:
    """Insert parts from readable backup owners into the deduplication table."""
    # pylint: disable=too-many-locals,too-many-branches
    layout = context.backup_layout
    # Used to check if part is already collected for deduplication
    dedup_info = _create_empty_dedup_references()
    dedup_batch_size = context.config["deduplication_batch_size"]
    verify_links = context.config["deduplication_verify_links"]

    databases_to_handle = {db.name: _DatabaseToHandle(db.name) for db in databases}
    candidates = {backup.name: backup for backup in dedup_backups_with_light_meta}
    read_key = _local_read_key(context) if candidates else None

    @lru_cache(maxsize=1)
    def read_full(light: BackupMetadata) -> BackupMetadata:
        """Share the last full manifest between owner checks and the ordered scan."""
        return layout.reload_backup(light, use_light_meta=False)

    @cache
    def linked_owner_formats(name: str) -> tuple[bool, ...] | None:
        """Validate each physical owner once per scan."""
        return _linked_owner_formats(layout, read_full, read_key, candidates.get(name))

    for light in candidates.values():
        backup = read_full(light)
        if not backup.state.is_known:
            continue
        local_formats = _local_dedup_formats(backup, read_key)
        # Process only replicated tables if backup is created on replica.
        only_replicated = context.backup_meta.hostname != backup.hostname

        databases_to_iterate = []
        for db_name in backup.get_databases():
            db = databases_to_handle.get(db_name)
            if not db:
                continue

            databases_to_iterate.append(copy(db))

            if backup.state == BackupState.CREATED:
                db.replicated_tables_handled = True
                if not only_replicated:
                    db.nonreplicated_tables_handled = True

                if db.handled:
                    del databases_to_handle[db_name]

        dedup_info_batch = []
        for db in databases_to_iterate:
            db_dedup_info = dedup_info[db.name]
            for table in backup.get_tables(db.name):
                replicated = Table.engine_is_replicated(table.engine)
                if replicated and db.replicated_tables_handled:
                    continue
                if not replicated and (
                    db.nonreplicated_tables_handled or only_replicated
                ):
                    continue

                table_dedup_info = db_dedup_info[table.name]
                for part in table.get_parts():
                    if part.name in table_dedup_info:
                        continue

                    # Data of such a part stays in the bucket of the source
                    # installation, there is nothing in the backup to link to.
                    if (
                        part.disk_name in backup.cloud_storage.disks
                        and not backup.cloud_storage.data_copied
                    ):
                        continue

                    owner_backup_name = part.resolve_stored_reference(backup.name).owner
                    owner_formats = (
                        linked_owner_formats(owner_backup_name)
                        if part.link
                        else local_formats
                    )
                    if owner_formats is None or (
                        part.disk_name not in backup.cloud_storage.disks
                        and part.encrypted not in owner_formats
                    ):
                        continue
                    part_dedup = PartDedupInfo(
                        database=db.name,
                        table=table.name,
                        name=part.name,
                        backup_name=owner_backup_name,
                        checksum=part.checksum,
                        size=part.size,
                        files=part.files,
                        tarball=part.tarball,
                        disk_name=part.disk_name,
                        verified=bool(part.link) and not verify_links,
                        encrypted=part.encrypted,
                        # Propagate link_part_name so that downstream deduplication
                        # knows the actual storage name in the source backup.
                        link_part_name=part.link_part_name,
                    )

                    table_dedup_info.add(part.name)
                    dedup_info_batch.append(part_dedup.to_sql())

                    if len(dedup_info_batch) >= dedup_batch_size:
                        context.ch_ctl.insert_deduplication_info(dedup_info_batch)
                        dedup_info_batch.clear()

        if dedup_info_batch:
            context.ch_ctl.insert_deduplication_info(dedup_info_batch)

        if not databases_to_handle:
            break


def _is_mutation_renamed(current_name: str, dedup_part_name: str) -> bool:
    """
    Returns True if two part names differ ONLY by their mutation suffix.

    ClickHouse part name format:
        {partition_id}_{min_block_num}_{max_block_num}_{level}[_{mutation}]

    Valid pairs (return True):
        all_1_1_0       <-> all_1_1_0_2    (mutation added)
        all_1_1_0_1     <-> all_1_1_0_2    (mutation version changed)
        20230601_1_1_0  <-> 20230601_1_1_0_5

    Invalid pairs (return False):
        all_1_1_0       <-> all_2_2_0      (different block numbers)
        all_1_1_0       <-> all_1_1_1      (different merge level)
        20230601_1_1_0  <-> 20230602_1_1_0 (different partitions)
    """
    current_segments = split_part_name(current_name)
    dedup_part_segments = split_part_name(dedup_part_name)

    return (
        current_segments.partition_id == dedup_part_segments.partition_id
        and current_segments.min_block_num == dedup_part_segments.min_block_num
        and current_segments.max_block_num == dedup_part_segments.max_block_num
        and current_segments.level == dedup_part_segments.level
    )


# pylint: disable=too-many-positional-arguments
def _part_data_exists(
    layout: BackupLayout,
    backup_name: str,
    part: PartMetadata,
    cloud_storage: bool,
    checked_tables: dict[tuple[str, str], bool],
    stored_files: StoredFiles,
) -> bool:
    """
    Check that data of a part is really present in the backup holding it.

    Data of a table is listed once per backup and kept in stored_files, so
    that parts of the next batches are checked without requests to storage.

    Data of a cloud storage part is not stored as a part tarball, so what is
    checked for it is the disk metadata of its table, which is the same for
    every part of that table.
    """
    if not cloud_storage:
        table_key = (backup_name, part.database, part.table)
        if table_key not in stored_files:
            stored_files[table_key] = layout.get_table_data_files(*table_key)
        return layout.check_data_part_files(
            part, stored_files[table_key].get(part.deduplicated_part_name, {})
        )

    key = (backup_name, part.disk_name)
    if key not in checked_tables:
        checked_tables[key] = layout.has_cloud_storage_metadata(
            backup_name, part.database, part.table, part.disk_name
        )
    return checked_tables[key]


def deduplicate_parts(
    context: BackupContext,
    database: str,
    table: str,
    frozen_parts: dict[str, FrozenPart],
    stored_files: StoredFiles,
    *,
    cloud_storage: bool = False,
) -> dict[str, PartMetadata]:
    """
    Deduplicate part if it's possible.

    stored_files keeps data of tables listed in source backups, it is shared
    by all batches of a table.
    """
    layout = context.backup_layout

    existing_parts = context.ch_ctl.get_deduplication_info(
        database, table, frozen_parts
    )
    deduplicated_parts: dict[str, PartMetadata] = {}
    checked_tables: dict[tuple[str, str], bool] = {}

    logging.debug(
        "Deduplication lookup for {}.{}: {} frozen parts, {} matches found. First match: {}",
        database,
        table,
        len(frozen_parts),
        len(existing_parts),
        existing_parts[0] if existing_parts else "none",
    )

    for existing_part in existing_parts:
        current_name = existing_part.get("current_name") or existing_part["name"]
        dedup_part_name = existing_part["name"]

        if current_name != dedup_part_name and not _is_mutation_renamed(
            current_name, dedup_part_name
        ):
            logging.debug(
                'Part "{}" and stored part "{}" have the same checksum but differ in name by more than just mutation suffix, skipping deduplication',
                current_name,
                dedup_part_name,
            )
            continue

        if stored_link_part_name := (existing_part.get("link_part_name") or None):
            # Chain: the stored part was itself deduplicated; the real file
            # lives under stored_link_part_name in the source backup.
            effective_link_part_name = stored_link_part_name
        elif current_name != dedup_part_name:
            # Direct mutation rename: file is stored under dedup_part_name.
            effective_link_part_name = dedup_part_name
        else:
            effective_link_part_name = None

        link = existing_part.get("backup_name") or None

        part = PartMetadata(
            database=database,
            table=table,
            name=current_name,
            checksum=existing_part["checksum"],
            size=int(existing_part["size"]),
            link=link,
            link_part_name=effective_link_part_name,
            files=existing_part["files"],
            tarball=existing_part["tarball"],
            disk_name=existing_part["disk_name"],
            encrypted=existing_part.get("encrypted", True),
        )

        if not existing_part["verified"]:
            if not _part_data_exists(
                layout,
                existing_part["backup_name"],
                part,
                cloud_storage,
                checked_tables,
                stored_files,
            ):
                logging.debug(
                    'Part "{}" found in backup "{}", but it\'s invalid, skipping',
                    part.name,
                    existing_part["backup_name"],
                )
                continue

        deduplicated_parts[part.name] = part

        logging.debug(
            'Part "{}" (linked to storage path "{}") found in backup "{}", reusing',
            part.name,
            part.link_part_name,
            existing_part["backup_name"],
        )

    return deduplicated_parts


def collect_dedup_references_for_batch_backup_deletion(
    layout: BackupLayout,
    retained_backups_light_meta: list[BackupMetadata],
    deleting_backup_names: set[str],
    referenced_by: dict[str, set[str]] | None = None,
    *,
    check_state: Callable[
        [BackupMetadata, BackupMetadata], None
    ] = BackupMetadata.check_state_for_delete,
) -> dict[str, DedupReferences]:
    """Collect protected parts and their retaining backups in one full scan."""
    dedup_references: dict[str, DedupReferences] = defaultdict(
        _create_empty_dedup_references
    )

    for light_metadata in retained_backups_light_meta:
        backup = layout.reload_backup(light_metadata, use_light_meta=False)
        check_state(light_metadata, backup)
        if backup.name in deleting_backup_names:
            raise StorageError("Deleting backup cannot be retained")
        referenced_parts: dict[str, int] = defaultdict(int)
        for table in backup.get_tables():
            for part in table.get_parts():
                if not part.link:
                    continue

                owner_backup_name = part.resolve_stored_reference(backup.name).owner
                if owner_backup_name not in deleting_backup_names:
                    continue

                _add_part_to_dedup_references(dedup_references[owner_backup_name], part)
                referenced_parts[owner_backup_name] += 1
                if referenced_by is not None:
                    referenced_by.setdefault(owner_backup_name, set()).add(backup.name)
        for owner_name, part_count in sorted(referenced_parts.items()):
            logging.info(
                "Retaining referenced parts: owner={}, dependent={}, parts={}",
                owner_name,
                backup.name,
                part_count,
            )

        del backup

    return dedup_references


def _add_part_to_dedup_references(
    dedup_references: DedupReferences, part: PartMetadata
) -> None:
    database_name, table_name, stored_part_name = part.stored_identity
    dedup_references[database_name][table_name].add(stored_part_name)
