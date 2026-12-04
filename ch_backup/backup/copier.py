"""
Copying of backups from one storage to another.
"""

# pylint: disable=too-many-lines

import hashlib
import json
import os
import sqlite3
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from itertools import groupby
from pathlib import PurePosixPath
from tarfile import BLOCKSIZE
from typing import Callable, Iterator, Literal, NamedTuple, Sequence

from botocore.exceptions import BotoCoreError, ClientError

from ch_backup import logging
from ch_backup.backup.checker_archive import cloud_part_member, cloud_table_paths
from ch_backup.backup.cloud_cleanup import CloudCleanupManifests
from ch_backup.backup.copy_context import (
    COPY_CONTEXT_DIR,
    CopyContext,
    FailedObjects,
    SourceOwner,
    source_dir,
)
from ch_backup.backup.copy_deduplication import (
    CopyDeduplication,
    StoredCopyPart,
    copy_deduplication_cutoff,
    local_files_published,
    same_local_owner,
)
from ch_backup.backup.copy_index import CopyEntries, EntryIndex
from ch_backup.backup.copy_report import BackupCopyResult, CopyReport
from ch_backup.backup.deduplication import StoredFiles, _part_data_exists
from ch_backup.backup.layout import (
    ACCESS_CONTROL_FNAME,
    BACKUP_LIGHT_META_FNAME,
    BACKUP_META_FNAME,
    BackupLayout,
    CloudArchiveTables,
    _db_metadata_path,
    _db_metadata_path_tar,
    _detached_part_path,
    _http_handlers_data_path,
    _named_collections_data_path,
    _table_metadata_path,
    _table_metadata_path_tar,
    _udf_data_path,
    _workload_entities_data_path,
    cloud_storage_metadata_archive_path,
    get_data_part_file_names,
    get_data_part_relative_dirs,
    read_metadata_in_batches,
)
from ch_backup.backup.metadata import (
    BackupMetadata,
    BackupState,
    CopyScope,
    CopyScopeStatus,
    DetachedPartMetadata,
    PartMetadata,
    StoredPart,
    TableMetadata,
    parse_copy_scopes,
    sanitize_backup_name,
)
from ch_backup.backup.metadata.cloud_storage_metadata import (
    CloudStorageBackup,
    CloudStorageMetadata,
    CloudStorageSource,
)
from ch_backup.backup.metadata.common import BackupStorageFormat
from ch_backup.backup.metadata.table_metadata import split_part_name
from ch_backup.calculators import calc_tarball_size
from ch_backup.clickhouse.config import ClickhouseConfig
from ch_backup.clickhouse.object_storage_metadata import (
    FROZEN_METADATA_FNAME,
    ObjectStorageMetadata,
    ObjectStorageMetadataError,
    StorageObject,
    parse_object_storage_metadata,
    replace_object_keys,
)
from ch_backup.config import Config, as_datetime
from ch_backup.encryption import (
    calc_encrypted_size_from_config,
    get_cloud_storage_data_encryption_config,
    get_cloud_storage_data_encryption_metadata,
    get_encryption,
    get_encryption_class,
    local_data_encryption_metadata,
)
from ch_backup.exceptions import (
    BackupMetadataDecryptionError,
    BackupNotFound,
    ClickhouseBackupError,
    ConfigurationError,
    StorageError,
    TerminatingSignal,
    is_broken_executor,
)
from ch_backup.storage.async_pipeline.base_pipeline.exec_pool import ThreadExecPool
from ch_backup.storage.engine import get_storage_engine
from ch_backup.storage.engine.base import PipeLineCompatibleStorageEngine
from ch_backup.storage.engine.s3 import S3RetryingError
from ch_backup.storage.metadata_archive import (
    MetadataArchiveWriter,
    MetadataFiles,
    TemporaryMetadataArchive,
    spool_metadata,
)
from ch_backup.storage.object_copy import (
    CopyEntry,
    ServerSideCopyMode,
    get_s3_disk_location,
    make_storage_config,
    normalize_s3_endpoint,
    parse_server_side_copy_mode,
    physical_storage_id,
    prefixes_overlap,
    same_storage,
    server_side_copy_possible,
    storage_id,
)
from ch_backup.storage.temporary_disk_index import TemporaryDiskIndex
from ch_backup.util import now, utcnow


@dataclass(frozen=True, slots=True)
class _CloudPartOwner:
    reference: StoredPart
    checksum: str


class _CloudPartFingerprints:
    """Look up one backup's part fingerprints in the copy's temporary index."""

    def __init__(self, index: TemporaryDiskIndex, backup: str) -> None:
        self.index = index
        self.backup = backup

    def get(self, identity: tuple[str, str, str]) -> str | None:
        """Read the part fingerprint when one is available."""
        value = self.index.get(json.dumps((self.backup, *identity)))
        return value.decode() if value is not None else None

    def put(self, identity: tuple[str, str, str], value: str) -> None:
        """Record a stored or recomputed fingerprint."""
        self.index.put(json.dumps((self.backup, *identity)), value.encode())


class _RewrittenTarball(NamedTuple):
    """A target disk metadata tarball and its rewritten files."""

    path: str
    files: MetadataFiles


class _CloudPartSource(NamedTuple):
    """Resolved owner metadata and payload location for materializing a linked part."""

    backup: BackupMetadata | CloudStorageBackup
    layout: BackupLayout
    metadata_name: str
    storage: dict
    prefix: str | None
    path_override: str | None
    identify: Callable[[str, str], tuple[str, str, str] | None]
    fingerprints: _CloudPartFingerprints | dict[tuple[str, str, str], str]


class _ScopePlan:
    """
    Objects of a copy scope and target storage locations where they are put.

    Rewritten metadata holds tarballs with disk metadata that are uploaded with modified
    content instead of copying as is: (target path, files). A scope is planned if its
    planning succeeded.
    """

    def __init__(self) -> None:
        """Start an empty, unplanned copy scope."""
        self.entries = CopyEntries()
        self.rewritten_cloud_storage_metadata: list[_RewrittenTarball] = []
        self.planned = False

    def add_metadata(self, archive: _RewrittenTarball) -> None:
        """Combine table metadata on disk without retaining all members in memory."""
        for index, (path, files) in enumerate(self.rewritten_cloud_storage_metadata):
            if path == archive.path:
                with closing(MetadataArchiveWriter()) as writer:
                    for source in (files, archive.files):
                        source_archive = (
                            source
                            if isinstance(source, TemporaryMetadataArchive)
                            else spool_metadata(source)
                        )
                        continuation = None
                        while True:
                            batch, continuation = source_archive.read_batch(
                                continuation
                            )
                            for item in batch:
                                writer.append(item)
                            if continuation is None:
                                break
                    merged = writer.finish()
                self.rewritten_cloud_storage_metadata[index] = _RewrittenTarball(
                    path, merged
                )
                return
        self.rewritten_cloud_storage_metadata.append(archive)

    def count(self) -> int:
        """Return the number of objects and rewritten metadata tarballs."""
        return len(self.entries) + len(self.rewritten_cloud_storage_metadata)


_CopyPlan = dict[CopyScope, _ScopePlan]


# pylint: disable=too-many-instance-attributes
class BackupCopier:
    """
    Copies backups from one storage to another.

    Backup data is copied as is (without decryption), except that ClickHouse object storage
    data can optionally be encrypted in transit. Backup metadata is uploaded to the target
    storage before data with the state "creating" and after with the state "created", so the
    copy becomes valid only when all its data is in place. Interrupted copying is resumed by
    the next run, which skips objects confirmed by the copy context and still present in the
    target storage.

    Copying is split into scopes: "files" copies files of the backup, "cloud_storage" copies
    data and metadata of object storage disks. Scopes may be copied separately, and the copy
    becomes "created" once every scope is confirmed.
    """

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def __init__(
        self,
        config: Config,
        target_config: Config,
        layout: BackupLayout,
        target_layout: BackupLayout,
        ch_config: ClickhouseConfig,
    ) -> None:
        """Initialize copy state and caches.

        Target table listings map (backup, database, table) to part, file and size,
        and are used to check links to incomplete copies.
        """
        self._config = config
        self._target_config = target_config
        self._layout = layout
        self._target_layout = target_layout
        self._ch_config = ch_config
        self._storage: dict = config["storage"]
        self._target_storage: dict = target_config["storage"]
        self._copy_config: dict = target_config["copy"]
        self._reencrypt = self._copy_config["reencrypt"]
        self._target_encryption: dict | None = None
        self._source_encryption: dict | None = None
        self._metadata_read_threads = target_config["multiprocessing"][
            "metadata_read_threads"
        ]
        self._encrypt_cloud_storage_data = bool(
            self._reencrypt or self._copy_config["cloud_storage"].get("encrypt_data")
        )
        self._cloud_storage_data_encryption = (
            get_cloud_storage_data_encryption_config(target_config)
            if self._encrypt_cloud_storage_data
            else None
        )

        self._engines: dict[tuple, PipeLineCompatibleStorageEngine] = {}
        # Metadata of backups in target storage used to resolve deduplication links.
        self._target_backups: dict[str, BackupMetadata | None] = {}
        self._existing_targets: set[str] = set()
        self._unchecked_targets: set[str] = set()
        self._local_referrers: dict[str, set[str]] = {}
        self._target_table_files: StoredFiles = {}
        # Files of backups in source storage used to resolve deduplication links.
        self._source_backup_files: dict[str, TemporaryDiskIndex] = {}
        # Original part identity -> successfully materialized target owner and name.
        self._materialized_parts: dict[tuple, tuple[StoredCopyPart, bool]] = {}
        self._target_deduplication: CopyDeduplication | None = None
        self._local_owner_window: tuple[datetime, datetime] | None = None
        self._target_data_encryption: dict | None = None
        self._cloud_storage_parts: dict[tuple, _CloudPartOwner] = {}
        self._source_owners: dict[str, SourceOwner] = {}
        self._source_cloud_fingerprints: TemporaryDiskIndex | None = None
        # Availability of server-side copy for bucket pairs with particular credentials.
        self._server_side_copy: dict[tuple, bool] = {}
        self._copy_context: CopyContext | None = None
        self._keep_going = False
        self._server_side_copy_mode = ServerSideCopyMode.AUTO
        self._scopes: tuple[CopyScope, ...] = tuple(CopyScope)
        self._report = CopyReport()

    def copy(
        self,
        backup_names: Sequence[str] | None = None,
        *,
        keep_going: bool = False,
        report: CopyReport | None = None,
        command_start: datetime | None = None,
    ) -> tuple[list[str], list[str]]:
        """
        Copy specified backups or all backups in the state "created" if names are not specified.

        Return names of copied backups and names of backups skipped as already copied.
        A copy with scopes left to copy is reported as partial and stays "creating".
        With keep_going, attempt every viable backup before raising an aggregate error.
        Copy scopes are taken from the target configuration, all of them by default.
        The server-side copy mode is taken from the target configuration.
        """
        self._keep_going = keep_going
        self._report = report if report is not None else CopyReport()
        self._report.error = None
        self._report.backups.clear()
        self._unchecked_targets.clear()
        self._local_referrers.clear()
        self._materialized_parts.clear()
        self._target_table_files.clear()
        self._cloud_storage_parts.clear()
        self._source_cloud_fingerprints = None
        try:
            self._validate_configs(utcnow() if command_start is None else command_start)
            backups = self._select_backups(backup_names)
            results = {result.name: result for result in self._report.backups}
            self._validate_backup_names(backups, results)

            copied, skipped = [], []
            for backup in backups:
                result = results[backup.name]
                if result.status == "failed":
                    continue
                try:
                    if self._copy_backup(backup.name, result):
                        result.status = (
                            "copied"
                            if result.backup_state == BackupState.CREATED.value
                            else "partial"
                        )
                        copied.append(backup.name)
                    else:
                        result.status = "skipped"
                        result.backup_state = BackupState.CREATED.value
                        skipped.append(backup.name)
                except (Exception, TerminatingSignal) as e:
                    if not result.errors:
                        result.add_error(e, "planning")
                    if (
                        not keep_going
                        or not isinstance(e, Exception)
                        or is_broken_executor(e)
                    ):
                        raise

            failed = [
                result.name
                for result in self._report.backups
                if result.status == "failed"
            ]
            if failed:
                raise ClickhouseBackupError(
                    f"Copy failed for {len(failed)} backup(s): {', '.join(failed)}"
                )
            return copied, skipped
        except BaseException as e:
            self._report.error = f"{type(e).__name__}: {e}"
            raise

    def _validate_backup_names(
        self, backups: Sequence[BackupMetadata], results: dict[str, BackupCopyResult]
    ) -> None:
        """
        Preserve the shared cloud-storage namespace check used when creating backups.
        """
        names = self._get_target_backup_names(results)
        for backup in backups:
            try:
                _validate_relative_key(backup.name)
                for disk_name in backup.cloud_storage.disks:
                    _validate_relative_key(disk_name)
                existing = names.setdefault(backup.get_sanitized_name(), backup.name)
                if existing != backup.name:
                    raise ClickhouseBackupError(
                        f"Backup with name {backup.name} conflicts with backup {existing} "
                        "in target storage: their sanitized names are equal"
                    )
                try:
                    self._validate_cloud_destination(backup)
                except ConfigurationError:
                    # A completed target needs no external destination for this invocation.
                    existing_target = self._target_layout.get_backup(backup.name)
                    if (
                        existing_target is None
                        or existing_target.state != BackupState.CREATED
                    ):
                        raise
            except Exception as e:
                results[backup.name].add_error(e, "validation")
                if not self._keep_going or is_broken_executor(e):
                    raise

    def _validate_cloud_destination(self, backup: BackupMetadata) -> None:
        """Check that backup deletion cannot reach the external copy destination."""
        if (
            backup.cloud_storage.requires_source_bucket
            and CopyScope.CLOUD_STORAGE in self._scopes
        ):
            storage, prefix = self._get_target_cloud_storage()
            backup_root = _key(self._target_config["backup"]["path_root"]).rstrip("/")
            if same_storage(storage, self._target_storage) and prefixes_overlap(
                prefix, backup_root
            ):
                raise ConfigurationError(
                    "External cloud storage path must not overlap backup.path_root "
                    "in the target backup bucket"
                )

    def _get_target_backup_names(
        self, results: dict[str, BackupCopyResult]
    ) -> dict[str, str]:
        """Reserve unreadable target names without blocking independent backups."""
        names = {}
        candidates = []
        readable_names = []
        target_names = self._target_layout.get_backup_names()
        self._existing_targets = set(target_names)
        for name in target_names:
            if self._target_layout.get_delete_pending(name) is not None:
                names[sanitize_backup_name(name)] = name
            else:
                readable_names.append(name)
        with ThreadExecPool(self._metadata_read_threads) as pool:
            for name, read in read_metadata_in_batches(
                self._target_layout,
                readable_names,
                pool=pool,
                workers=self._metadata_read_threads,
                use_light_meta=True,
            ):
                try:
                    backup = read.result()
                    if backup is None:
                        continue
                    self._unchecked_targets.add(name)
                    if backup.name != name:
                        raise ClickhouseBackupError(
                            f'Target backup metadata name does not match "{name}"'
                        )
                    names[backup.get_sanitized_name()] = name
                    if (
                        self._target_deduplication is not None
                        and self._target_deduplication.eligible(backup)
                        and self._compatible_export_owner(backup)
                    ):
                        candidates.append(backup)
                except Exception as e:
                    self._unchecked_targets.add(name)
                    if name not in results:
                        results[name] = BackupCopyResult(name)
                        self._report.backups.append(results[name])
                    results[name].add_error(e, "target_selection")
                    if not self._keep_going or is_broken_executor(e):
                        raise
                    names[sanitize_backup_name(name)] = name
        if self._target_deduplication is not None:
            self._target_deduplication.load(
                candidates,
                workers=self._target_config["multiprocessing"][
                    "full_metadata_read_threads"
                ],
            )
        return names

    @contextmanager
    def _planning_step(self, result: BackupCopyResult, source: str) -> Iterator[None]:
        """Collect local planning failures while retaining independent work."""
        try:
            yield
        except Exception as e:
            if not self._keep_going or is_broken_executor(e):
                raise
            result.add_error(e, "planning", source=source)

    def _validate_configs(self, command_start: datetime) -> None:
        """Validate copy settings before selecting backups or writing objects."""
        self._server_side_copy_mode = parse_server_side_copy_mode(
            self._copy_config["server_side_copy_mode"]
        )
        if (
            self._server_side_copy_mode == ServerSideCopyMode.STRICT
            and self._encrypt_cloud_storage_data
        ):
            mode = (
                "copy.reencrypt"
                if self._reencrypt
                else "copy.cloud_storage.encrypt_data"
            )
            raise ConfigurationError(
                f"Strict server-side copy is incompatible with {mode}"
            )
        self._scopes = parse_copy_scopes(self._copy_config["scopes"])
        if not isinstance(self._reencrypt, bool):
            raise ConfigurationError("copy.reencrypt must be a boolean")
        if self._reencrypt:
            self._validate_export_encryption()
        if not isinstance(self._copy_config["only_with_data"], bool):
            raise ConfigurationError("copy.only_with_data must be a boolean")
        cutoff = copy_deduplication_cutoff(self._copy_config, command_start)
        start = as_datetime(self._copy_config.get("deduplication_start_time"))
        self._local_owner_window = (start, command_start) if start else None
        self._target_deduplication = (
            CopyDeduplication(
                self._target_layout,
                cutoff,
                command_start,
                local_start=start,
                validate_owner=(
                    self._published_export_owner
                    if self._reencrypt
                    else self._compatible_export_owner
                ),
                index_cloud_parts=(
                    self._remember_cloud_storage_parts
                    if CopyScope.CLOUD_STORAGE in self._scopes
                    and self._copy_config["cloud_storage"]["target"].get("bucket")
                    else None
                ),
            )
            if cutoff is not None
            else None
        )
        if cutoff is not None or start is not None:
            logging.info(
                "Copy target deduplication age cutoff: {}, local start time: {}",
                cutoff,
                start,
            )
        credentials = [
            storage["credentials"]
            for storage in (self._storage, self._target_storage)
            if storage["type"] == "s3"
        ]
        if any(c.get("aws_config_file") for c in credentials) and not all(
            c.get("endpoint_url") for c in credentials
        ):
            raise ConfigurationError(
                "Copy with aws_config_file requires explicit S3 endpoints for source and target"
            )
        if storage_id(self._storage) == storage_id(self._target_storage) and _key(
            self._config["backup"]["path_root"]
        ).rstrip("/") == _key(self._target_config["backup"]["path_root"]).rstrip("/"):
            raise ConfigurationError("Source and target storages are the same")

        # Backup data is copied as is, so it must be readable with the target config.
        for section, keys in (
            ("encryption", ("type", "key", "chunk_size")),
            ("compression", ("type",)),
        ):
            for key in keys:
                if self._reencrypt and section == "encryption":
                    continue
                if self._config[section].get(key) != self._target_config[section].get(
                    key
                ):
                    raise ConfigurationError(
                        f'Config option "{section}.{key}" must be the same for source and target storages'
                    )

        if (
            self._cloud_storage_data_encryption is not None
            and not self._cloud_storage_data_encryption.get("key")
        ):
            raise ConfigurationError(
                "cloud_storage.data_encryption.key or encryption.key is required "
                "when copy.cloud_storage.encrypt_data is enabled"
            )

        if self._cloud_storage_data_encryption is not None:
            get_encryption(
                self._cloud_storage_data_encryption["type"],
                self._cloud_storage_data_encryption,
            )

    def _validate_export_encryption(self) -> None:
        """Require a distinct target key and an unchanged encryption format."""
        target = self._target_config["encryption"]
        cloud = get_cloud_storage_data_encryption_config(self._target_config)
        source = self._config["encryption"]
        configs = [target]
        if CopyScope.FILES in self._scopes:
            configs.append(source)
        for cfg in configs:
            chunk = cfg.get("chunk_size")
            key = cfg.get("key")
            if cfg.get("type") != "nacl" or not isinstance(key, str):
                raise ConfigurationError("Reencrypt requires NaCl encryption keys")
            try:
                crypto = get_encryption("nacl", cfg)
            except (UnicodeError, ValueError):
                raise ConfigurationError("Invalid NaCl encryption key") from None
            if (
                not isinstance(chunk, int)
                or isinstance(chunk, bool)
                or chunk <= 0
                or not isinstance(cfg.get("buffer_size"), int)
                or cfg["buffer_size"] < chunk + crypto.metadata_size()
            ):
                raise ConfigurationError("Invalid reencrypt chunk or buffer size")
        if any(
            cloud[field] != target[field] for field in ("key", "type", "chunk_size")
        ):
            raise ConfigurationError(
                "Cloud data encryption must use target encryption settings"
            )
        self._target_encryption = get_cloud_storage_data_encryption_metadata(target)
        self._source_encryption = None
        if CopyScope.FILES in self._scopes:
            if (
                source["chunk_size"] != target["chunk_size"]
                or source["key"] == target["key"]
            ):
                raise ConfigurationError(
                    "Reencrypt requires different keys and matching chunk sizes"
                )
            self._source_encryption = source

    def _select_backups(
        self, backup_names: Sequence[str] | None
    ) -> list[BackupMetadata]:
        """
        Select backups to copy, older ones first.

        Without the scope "files", copies in target storage are selected instead, so the source
        storage is not accessed: the specified ones, or all copies with the scope "cloud_storage"
        not completed, or the newest of them for "LAST".
        """
        staged = CopyScope.FILES not in self._scopes
        layout = self._target_layout if staged else self._layout
        last = staged and list(backup_names or ()) == ["LAST"]
        if last:
            backup_names = None
        backups = []
        names = (
            sorted(layout.get_backup_names()) if backup_names is None else backup_names
        )
        if backup_names is None:
            names = [name for name in names if layout.get_delete_pending(name) is None]
        results = {name: BackupCopyResult(name) for name in dict.fromkeys(names)}
        self._report.backups.extend(results.values())
        with ThreadExecPool(self._metadata_read_threads) as pool:
            for name, read in read_metadata_in_batches(
                layout,
                results,
                pool=pool,
                workers=self._metadata_read_threads,
                use_light_meta=True,
            ):
                result = results[name]
                try:
                    backup = read.result()
                    if backup_names is None:
                        if not backup:
                            self._report.backups.remove(result)
                            continue
                        ready = (
                            _ready_for_cloud_storage_copy(backup)
                            if staged
                            else backup.state == BackupState.CREATED
                        )
                        if not ready or (
                            self._copy_config["only_with_data"] and backup.is_empty()
                        ):
                            self._report.backups.remove(result)
                            continue
                    if not backup:
                        raise (
                            _files_scope_required(name)
                            if staged
                            else BackupNotFound(name)
                        )
                    if not staged:
                        _check_backup_state(backup)
                    if backup.name != name:
                        raise ClickhouseBackupError(
                            f'Backup metadata name does not match "{name}"'
                        )
                    backups.append(backup)
                except Exception as e:
                    result.add_error(e, "selection")
                    if not self._keep_going or is_broken_executor(e):
                        raise

        # Older backups are copied first, so deduplicated data parts of newer backups
        # can be linked to the copies of older ones.
        backups.sort(key=lambda backup: backup.start_time)
        if last:
            backups = backups[-1:]
        self._report.backups[:] = [results[backup.name] for backup in backups] + [
            result for result in self._report.backups if result.status == "failed"
        ]
        return backups

    # pylint: disable=too-many-branches,too-many-statements
    def _copy_backup(self, backup_name: str, result: BackupCopyResult) -> bool:
        """Copy selected scopes, or return False when the completed copy is skipped.

        Check completed scopes from earlier runs before marking the copy complete.
        """
        self._source_backup_files.clear()
        self._source_owners.clear()
        self._target_backups.clear()
        target_backup = self._target_layout.get_backup(
            backup_name, use_light_meta=False
        )
        backup = self._get_source_backup(backup_name, target_backup)
        if backup.name != backup_name:
            raise ClickhouseBackupError(
                f'Backup metadata name does not match "{backup_name}"'
            )
        _validate_relative_key(backup.name)
        for disk_name in backup.cloud_storage.disks:
            _validate_relative_key(disk_name)
        target_data_encryption = (
            get_cloud_storage_data_encryption_metadata(
                self._cloud_storage_data_encryption
            )
            if self._cloud_storage_data_encryption and backup.cloud_storage.enabled
            else backup.cloud_storage.data_encryption
        )
        pending_meta = self._make_target_metadata(backup)
        pending_meta.copy_reencrypted = self._reencrypt
        published = self._resume_export_publication(backup, target_backup, pending_meta)
        self._target_data_encryption = target_data_encryption
        if self._skip_completed_copy(
            backup, target_backup, target_data_encryption, result, published
        ):
            return False
        if target_backup:
            logging.info(
                (
                    'Resuming copying of backup {} (state in target storage: "{}")'
                    if self._copy_config["resume"]
                    else 'Restarting copying of all objects of backup {} (state in target storage: "{}")'
                ),
                backup_name,
                target_backup.state.value,
            )
        else:
            logging.info("Copying backup {}", backup_name)

        if self._encrypt_cloud_storage_data:
            if backup.cloud_storage.data_copied and not self._reencrypt:
                raise ClickhouseBackupError(
                    f'Encrypting cloud storage data of backup "{backup.name}" created '
                    "with cloud_storage.copy_data is not supported"
                )
            if backup.cloud_storage.data_encryption is not None:
                raise ClickhouseBackupError(
                    f'Cloud storage data of backup "{backup.name}" is already encrypted'
                )

        if self._target_deduplication is not None:
            # A retry can change an owner's metadata or files before failing,
            # leaving its indexed parts unsafe for later backups to reuse.
            # Conservatively discard its old candidates before retry, even if
            # some parts remain usable. Successful publication indexes them again.
            self._target_deduplication.discard_backup(backup.name)
        self._copy_context = CopyContext(
            self._engine(self._target_storage),
            self._target_layout.get_backup_path(backup.name),
            backup,
            data_encryption=target_data_encryption,
            backup_encryption=pending_meta.copy_encryption,
        )
        previous = dict(target_backup.copy_scopes) if target_backup else {}
        plan, target_meta = self._plan_and_validate_copy_scopes(
            backup, pending_meta, previous, result
        )
        pending_meta.copy_journal_id = target_meta.copy_journal_id = (
            self._copy_context.select_local_journal(
                pending_meta,
                target_backup,
                occupied=backup.name in self._existing_targets,
            )
        )
        if target_backup and (
            self._copy_config["resume"] or set(CopyScope) - set(self._scopes)
        ):
            self._copy_context.load()

        if backup.cloud_storage.enabled:
            result.cloud_parts_reused = sum(
                1
                for part in target_meta.get_parts()
                if part.disk_name in backup.cloud_storage.disks and part.link
            )
            result.cloud_parts_to_copy = sum(
                1
                for part in target_meta.get_parts()
                if part.disk_name in backup.cloud_storage.disks and not part.link
            )
            logging.info(
                "Cloud part plan for backup {}: reused={}, to_copy={}, planning_errors={}",
                backup.name,
                result.cloud_parts_reused,
                result.cloud_parts_to_copy,
                len(result.errors),
            )
        result.objects_total = sum(plan[scope].count() for scope in self._scopes)
        self._source_backup_files.clear()
        if self._reencrypt:
            if result.errors:
                raise ClickhouseBackupError(
                    f"Cannot export incomplete plan for backup {backup.name}"
                )
            pending_meta.mark_export_encrypted()
            if target_meta is not pending_meta:
                target_meta.mark_export_encrypted()
            if target_backup is None:
                self._require_empty_prefix(
                    self._target_storage,
                    self._target_layout.get_backup_path(backup.name),
                )
                if (
                    backup.cloud_storage.requires_source_bucket
                    and plan[CopyScope.CLOUD_STORAGE].entries
                ):
                    storage, path = self._get_target_cloud_storage()
                    self._require_empty_prefix(storage, os.path.join(path, backup.name))
        self._transfer_backup(
            backup,
            pending_meta,
            target_meta,
            target_data_encryption,
            plan,
            previous,
            result,
            target_backup,
        )
        return True

    def _check_local_retry(
        self,
        source: BackupMetadata,
        previous: BackupMetadata | None,
        target: BackupMetadata,
        entries: CopyEntries,
    ) -> None:
        """Protect physical parts before publishing metadata or overwriting data."""
        if CopyScope.FILES not in self._scopes:
            return
        if (
            previous
            and previous.local_data_encryption is not None
            and previous.local_data_encryption != target.local_data_encryption
        ):
            raise ClickhouseBackupError(
                f"Conflicting local data encryption for backup {target.name}"
            )

        if self._unchecked_targets.issubset(
            {target.name}
        ) and not self._local_referrers.get(target.name):
            return
        if previous is None and target.name not in self._existing_targets:
            data_root = (
                _key(self._target_layout.get_backup_path(target.name)).rstrip("/")
                + "/data/"
            )
            if not any(
                not part.link and part.disk_name not in target.cloud_storage.disks
                for part in target.get_parts()
            ) and not any(
                same_storage(entry.dst_storage, self._target_storage)
                and _key(entry.dst_path).startswith(data_root)
                for entry in entries
            ):
                return
        risks = (
            self._local_retry_risks(source, previous, target, entries)
            if previous
            else None
        )
        if risks is None or risks:
            for ref in self._retained_local_parts(target.name):
                if risks is None:
                    raise ClickhouseBackupError(
                        f"Cannot replace referenced parts of backup {target.name} without its metadata"
                    )
                if any(
                    risks.contains(directory)
                    for directory in get_data_part_relative_dirs(ref)
                ):
                    raise ClickhouseBackupError(
                        f"Cannot replace referenced part {ref.stored_identity} in backup {target.name}"
                    )

    def _local_retry_risks(
        self,
        source: BackupMetadata,
        previous: BackupMetadata,
        target: BackupMetadata,
        entries: CopyEntries,
    ) -> TemporaryDiskIndex:
        """Find physical addresses whose ownership or stored bytes could change."""
        risks, allowed = self._local_retry_owners(source, previous, target)
        root = _key(self._target_layout.get_backup_path(target.name)).rstrip("/") + "/"
        for entry in entries:
            path = _key(entry.dst_path)
            if not path.startswith(root + "data/") or not same_storage(
                entry.dst_storage, self._target_storage
            ):
                continue
            relative = PurePosixPath(path.removeprefix(root))
            parents = (relative, *relative.parents)
            if same_storage(entry.src_storage, self._storage) and (
                any(
                    (prefixes := allowed.get(str(parent))) is not None
                    and _key(entry.src_path).startswith(tuple(json.loads(prefixes)))
                    for parent in parents
                )
                or (
                    not entry.encrypt
                    and not entry.decrypt
                    and self._same_raw_object(entry.src_path, path)
                )
            ):
                continue
            for parent in parents:
                risks.put(str(parent), b"")
        return risks

    def _local_retry_owners(
        self, source: BackupMetadata, previous: BackupMetadata, target: BackupMetadata
    ) -> tuple[TemporaryDiskIndex, TemporaryDiskIndex]:
        """Index changed ownership and verified source directories of unchanged owners."""
        risks = TemporaryDiskIndex()
        allowed = TemporaryDiskIndex()
        for part in previous.get_parts():
            if part.link or part.disk_name in previous.cloud_storage.disks:
                continue
            stored = target.find_local_owner_part(part)
            original = source.find_part(*part.stored_identity)
            dirs = get_data_part_relative_dirs(part)
            if not (
                stored and original and same_local_owner(previous, target, part, stored)
            ):
                for directory in dirs:
                    risks.put(directory, b"")
                continue
            if previous.local_part_encryption(part) is not None:
                root = _key(self._layout.get_backup_path(original.link or source.name))
                sources = json.dumps(
                    [
                        os.path.join(root, directory) + "/"
                        for directory in get_data_part_relative_dirs(original)
                    ]
                ).encode()
                for directory in dirs:
                    existing = allowed.put_if_absent(directory, sources)
                    if existing is not None and existing != sources:
                        risks.put(directory, b"")
        for part in target.get_parts():
            if (
                not part.link
                and part.disk_name not in target.cloud_storage.disks
                and not previous.find_local_owner_part(part)
            ):
                for directory in get_data_part_relative_dirs(part):
                    risks.put(directory, b"")
        return risks, allowed

    def _retained_local_parts(self, name: str) -> Iterator[PartMetadata]:
        """Read incoming part links from backups discovered during target selection."""
        for neighbor in self._unchecked_targets | self._local_referrers.get(
            name, set()
        ):
            if neighbor == name:
                continue
            backup = self._target_layout.get_backup(neighbor)
            if backup is None:
                raise StorageError(
                    f"Missing full metadata for retained backup {neighbor}"
                )
            for part in backup.get_parts():
                if part.link and part.disk_name not in backup.cloud_storage.disks:
                    self._local_referrers.setdefault(part.link, set()).add(neighbor)
                    if part.link == name:
                        yield part
            self._unchecked_targets.discard(neighbor)

    def _resume_export_publication(
        self,
        backup: BackupMetadata,
        previous: BackupMetadata | None,
        target: BackupMetadata,
    ) -> bool:
        """Check export compatibility and finish publishing a completed copy on retry."""
        if not self._reencrypt:
            if previous and (
                previous.copy_reencrypted
                or previous.copy_encryption != backup.copy_encryption
            ):
                raise ClickhouseBackupError("Target backup requires copy.reencrypt")
            if (
                previous
                and previous.local_data_encryption is not None
                and target.local_data_encryption is not None
                and previous.local_data_encryption != target.local_data_encryption
            ):
                raise ClickhouseBackupError(
                    f"Conflicting local data encryption for backup {backup.name}"
                )
            return previous is not None and previous.state == BackupState.CREATED
        for part in backup.get_detached_parts():
            if part.object_storage:
                raise ClickhouseBackupError(
                    f"Cannot export detached S3 part {part.database}.{part.table}/{part.disk_name}/{part.name}"
                )
        if self._source_encryption is not None:
            source_identity = get_cloud_storage_data_encryption_metadata(
                self._source_encryption
            )
            if (
                backup.copy_encryption
                and backup.copy_encryption.get("target") != source_identity
            ) or (
                backup.local_data_encryption is not None
                and backup.local_data_encryption
                != local_data_encryption_metadata(source_identity)
            ):
                raise ClickhouseBackupError(
                    "Source backup encryption does not match the source key"
                )
            target.copy_encryption = {
                "version": 1,
                "source": source_identity,
                "target": self._target_encryption,
            }
            target.local_data_encryption = local_data_encryption_metadata(
                self._target_encryption
            )
        incompatible_previous = previous is not None and (
            not previous.copy_reencrypted
            or previous.copy_encryption != target.copy_encryption
            or previous.copied_from != target.copied_from
        )
        if (
            incompatible_previous
            or not target.copy_encryption
            or target.copy_encryption.get("target") != self._target_encryption
        ):
            raise ClickhouseBackupError(
                f"Conflicting encryption for target backup {backup.name}"
            )
        if previous is None:
            return False
        full = self._target_layout.get_backup(backup.name)
        if full is None:
            return False
        if (
            full.copy_encryption != target.copy_encryption
            or full.copied_from != target.copied_from
            or full.start_time != backup.start_time
            or full.hostname != backup.hostname
        ):
            raise ClickhouseBackupError(
                f"Conflicting full metadata for backup {backup.name}"
            )
        if full.state != BackupState.CREATED:
            return False
        if full.cloud_storage.enabled and (
            full.cloud_storage.data_encryption != self._target_encryption
            or not full.cloud_storage.encrypted
        ):
            raise ClickhouseBackupError(
                f"Conflicting cloud encryption for backup {backup.name}"
            )
        if (
            full.cloud_storage.requires_source_bucket
            and CopyScope.CLOUD_STORAGE in self._scopes
        ):
            storage, path = self._get_target_cloud_storage()
            expected = self._cloud_location(storage, os.path.join(path, backup.name))
            if full.cloud_storage.source != expected:
                raise ClickhouseBackupError(
                    f"Conflicting cloud destination for backup {backup.name}"
                )
        if not self._target_layout.export_is_published(full):
            self._target_layout.upload_backup_metadata(full, light_only=True)
        return True

    def _require_empty_prefix(self, storage: dict, prefix: str) -> None:
        """Refuse an occupied destination before starting a new export."""
        page, continuation = self._engine(storage).read_listing_page(_key(prefix))
        if page or continuation:
            raise ClickhouseBackupError(
                f'Target prefix "{prefix}" already contains data'
            )

    @staticmethod
    def _cloud_location(storage: dict, path: str) -> CloudStorageSource:
        """Describe a cloud destination without credentials."""
        return {
            "endpoint_url": storage["credentials"]["endpoint_url"],
            "bucket": storage["credentials"]["bucket"],
            "path": path,
        }

    def _raw_export(self, backup: BackupMetadata) -> bool:
        """Identify a bytewise copy whose payload has its own key identity."""
        return not self._reencrypt and backup.copy_encryption is not None

    def _compatible_export_owner(self, backup: BackupMetadata) -> bool:
        """Reuse only published owners encrypted with the same target key."""
        if not self._reencrypt:
            return backup.copy_encryption is None
        return (
            backup.state == BackupState.CREATED
            and backup.copy_encryption is not None
            and backup.copy_encryption.get("target") == self._target_encryption
            and (
                not backup.cloud_storage.data_copied
                or backup.cloud_storage.data_encryption == self._target_encryption
            )
        )

    def _published_export_owner(self, backup: BackupMetadata) -> bool:
        """Verify an owner's full metadata against the other publication records."""
        return self._compatible_export_owner(
            backup
        ) and self._target_layout.export_is_published(backup)

    def _skip_completed_copy(
        self,
        backup: BackupMetadata,
        target_backup: BackupMetadata | None,
        target_data_encryption: dict | None,
        result: BackupCopyResult,
        published: bool,
    ) -> bool:
        """Check target identity and skip a completed copy.

        Even a skipped copy can hold parts needed by later backups in this run.
        Register those parts before returning so their links remain usable.
        """
        if target_backup is None:
            return False
        if (
            target_backup.start_time != backup.start_time
            or target_backup.hostname != backup.hostname
        ):
            raise ClickhouseBackupError(
                f"Backup {backup.name} already exists in target storage and it is not a copy of the source backup"
            )
        if backup.cloud_storage.enabled and (
            target_backup.state in (BackupState.DELETING, BackupState.PARTIALLY_DELETED)
            or (
                target_backup.state == BackupState.FAILED
                and (
                    all(
                        target_backup.copy_scopes.get(scope)
                        == CopyScopeStatus.COMPLETED
                        for scope in CopyScope
                    )
                    or self._target_layout.get_cloud_storage_backup(backup.name)
                    is not None
                )
            )
        ):
            raise ClickhouseBackupError(
                f'Backup "{backup.name}" has pending deletion work and may still own referenced parts'
            )
        if published:
            if (
                not self._reencrypt
                and target_backup.cloud_storage.data_encryption
                != target_data_encryption
            ):
                result.skip_reason = (
                    "already present in target storage with different cloud "
                    "storage data encryption"
                )
                logging.warning(
                    "Backup {} {}, skipping it",
                    backup.name,
                    result.skip_reason,
                )
            parts = backup.get_parts()
            has_linked_parts = any(part.link for part in parts)
            has_linked_cloud_parts = any(
                part.link and part.disk_name in backup.cloud_storage.disks
                for part in parts
            )
            local_deduplication_disabled = self._target_deduplication is None
            if has_linked_cloud_parts or (
                local_deduplication_disabled and has_linked_parts
            ):
                self._remember_materialized_parts(backup, target_backup)
            if result.skip_reason is None:
                logging.info(
                    "Backup {} is already present in target storage, skipping it",
                    backup.name,
                )
            return True
        return False

    def _save_cloud_cleanup_manifest(
        self, target: BackupMetadata, entries: CopyEntries
    ) -> None:
        """Keep all planned external keys for explicit cleanup, including earlier attempts."""
        storage, prefix = self._get_target_cloud_storage()
        destination = {
            "endpoint_url": storage["credentials"]["endpoint_url"],
            "bucket": storage["credentials"]["bucket"],
            "path": os.path.join(prefix, target.name),
        }
        external_entries = (
            entry
            for entry in entries
            if storage_id(entry.dst_storage) == storage_id(storage)
            and entry.dst_path.startswith(destination["path"] + "/")
        )
        CloudCleanupManifests(self._engine(self._target_storage), target.path).merge(
            destination, external_entries
        )

    def _get_source_backup(
        self, backup_name: str, target_backup: BackupMetadata | None
    ) -> BackupMetadata:
        """
        Return metadata of the source backup.

        Without the scope "files", use the copy's full metadata, which retains the source
        cloud storage location until the copy is published, so source storage is not accessed.
        """
        if (
            target_backup is None
            and self._target_layout.get_cloud_storage_backup(backup_name) is not None
        ):
            raise ClickhouseBackupError(
                f"Backup {backup_name} has cloud data but no readable metadata; delete it before copying"
            )
        if CopyScope.FILES in self._scopes:
            backup = self._layout.get_backup(backup_name)
            if not backup:
                raise BackupNotFound(backup_name)
            _check_backup_state(backup)
            return backup
        if target_backup and target_backup.state == BackupState.CREATED:
            return target_backup
        if not target_backup or not _files_copied(target_backup):
            raise _files_scope_required(backup_name)
        return target_backup

    def _plan_and_validate_copy_scopes(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        previous: dict[CopyScope, CopyScopeStatus],
        result: BackupCopyResult,
    ) -> tuple[_CopyPlan, BackupMetadata]:
        """Plan selected scopes and validate destinations before any transfer.

        Earlier completion records do not prove that destination objects still
        exist. Plan those scopes too, so transfer can verify their objects.
        Check that all destinations stay within the target backup prefixes.
        """
        plan: _CopyPlan = {scope: _ScopePlan() for scope in CopyScope}
        planners = {
            CopyScope.FILES: self._plan_files_scope,
            CopyScope.CLOUD_STORAGE: self._plan_cloud_storage_scope,
        }
        for scope, planner in planners.items():
            if (
                scope in self._scopes
                or previous.get(scope) == CopyScopeStatus.COMPLETED
                or not backup.cloud_storage.requires_source_bucket
            ):
                if (
                    scope == CopyScope.CLOUD_STORAGE
                    and backup.cloud_storage.requires_source_bucket
                ):
                    # Cloud-only retries read the pending view. Cloud planning can
                    # now change ownership without changing those source links.
                    target_meta = target_meta.fork_for_copy()
                plan[scope].planned = self._plan_scope(
                    scope, result, partial(planner, backup, target_meta, plan[scope])
                )
        try:
            self._validate_destinations(backup, plan)
        except Exception as e:
            result.add_error(e, "validation")
            raise
        return plan, target_meta

    def _plan_scope(
        self, scope: CopyScope, result: BackupCopyResult, planner: Callable
    ) -> bool:
        """
        Plan objects of the copy scope. Return False if planning failed.

        Failures of a scope that is not copied by this run are only logged:
        the scope is not confirmed then, so the copy is not published.
        """
        if scope in self._scopes or (self._reencrypt and scope == CopyScope.FILES):
            errors = len(result.errors)
            planner(result)
            return len(result.errors) == errors
        scope_result = BackupCopyResult(result.name)
        try:
            planner(scope_result)
        except Exception as e:
            if is_broken_executor(e):
                raise
            scope_result.add_error(e, "planning")
        for error in scope_result.errors:
            logging.warning(
                "Failed to check scope {} of copying of backup {}: {}",
                scope.value,
                result.name,
                error["message"],
            )
        return not scope_result.errors

    def _plan_files_scope(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
    ) -> None:
        """
        Plan copying of files of the backup, its deduplicated data parts and data of object
        storage disks copied into the backup.

        Without the scope "files", objects saved by the run that copied it are checked instead,
        so the source storage is not accessed.
        """
        if CopyScope.FILES not in self._scopes:
            assert self._copy_context is not None
            plan.entries = self._copy_context.load_manifest(CopyScope.FILES)
            return
        self._plan_backup_files(backup, plan, result)
        self._plan_linked_parts(backup, target_meta, plan, result)
        if backup.cloud_storage.data_copied:
            self._plan_full_cloud_storage_objects(backup, target_meta, plan, result)

    def _plan_cloud_storage_scope(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
    ) -> None:
        """Plan copying of data of object storage disks kept in their buckets."""
        if backup.cloud_storage.requires_source_bucket:
            with self._planning_step(result, backup.name):
                self._plan_cloud_storage_objects(backup, target_meta, plan, result)

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-branches,too-many-statements
    def _transfer_backup(
        self,
        backup: BackupMetadata,
        pending_meta: BackupMetadata,
        target_meta: BackupMetadata,
        target_data_encryption: dict | None,
        plan: _CopyPlan,
        previous: dict[CopyScope, CopyScopeStatus],
        result: BackupCopyResult,
        previous_meta: BackupMetadata | None,
    ) -> None:
        """
        Copy selected scopes, publishing CREATED only when every scope is confirmed.

        Statuses of scopes saved by previous runs are not trusted. Failures during cleanup
        are preserved.
        """
        files = plan[CopyScope.FILES].entries
        cloud_entries = plan[CopyScope.CLOUD_STORAGE].entries
        self._leave_out_confirmed_objects(pending_meta, plan, result)
        self._check_local_retry(
            backup, previous_meta, pending_meta, plan[CopyScope.FILES].entries
        )
        if backup.cloud_storage.enabled:
            self._target_layout.claim_cloud_storage(backup.name)
        statuses = self._scope_statuses(backup.name, plan, previous)
        if (
            self._reencrypt
            and CopyScope.FILES not in self._scopes
            and statuses[CopyScope.FILES] != CopyScopeStatus.COMPLETED
        ):
            raise ClickhouseBackupError(
                "Export files are incomplete; repeat the files scope"
            )
        stage = "metadata"
        try:
            self._upload_target_metadata(pending_meta, result, statuses)
            if (
                backup.cloud_storage.requires_source_bucket
                and CopyScope.CLOUD_STORAGE in self._scopes
            ):
                self._save_cloud_cleanup_manifest(target_meta, cloud_entries)
            if (
                CopyScope.FILES in self._scopes
                and plan[CopyScope.FILES].planned
                and backup.cloud_storage.requires_source_bucket
            ):
                assert self._copy_context is not None
                self._copy_context.save_source_owners(self._source_owners)
                target_meta.files_manifest = self._copy_context.save_manifest(
                    CopyScope.FILES, files
                )
                pending_meta.files_manifest = target_meta.files_manifest
            stage = "copy"
            for scope in self._scopes:
                statuses[scope] = CopyScopeStatus.FAILED
                if self._copy_scope(
                    scope,
                    target_meta if self._reencrypt else backup,
                    plan[scope],
                    result,
                    previous.get(scope) == CopyScopeStatus.FAILED,
                ):
                    statuses[scope] = CopyScopeStatus.COMPLETED
            if result.errors:
                raise ClickhouseBackupError(
                    f"Failed to copy backup {backup.name}: {len(result.errors)} error(s), "
                    f"{result.objects_failed} object transfer(s) failed"
                )
            stage = "metadata"
            if all(status == CopyScopeStatus.COMPLETED for status in statuses.values()):
                target_meta.cloud_storage.data_encryption = target_data_encryption
                target_meta.state = BackupState.CREATED
            else:
                target_meta = pending_meta
            self._upload_target_metadata(target_meta, result, statuses)
            self._remember_materialized_parts(
                backup,
                target_meta,
                transferred=(
                    CopyScope.FILES in self._scopes
                    and not result.objects_skipped
                    and not self._reencrypt
                ),
            )
            if (
                self._target_deduplication is not None
                and self._compatible_export_owner(target_meta)
            ):
                self._target_deduplication.add_backup(target_meta, published=True)
            if target_meta.state == BackupState.CREATED:
                logging.info("Backup {} is copied", backup.name)
            else:
                logging.info(
                    "Scopes {} of backup {} are copied, other scopes are pending",
                    ", ".join(scope.value for scope in self._scopes),
                    backup.name,
                )
        except (Exception, TerminatingSignal) as e:
            logging.critical("Copying of backup {} failed", backup.name, exc_info=True)
            if stage == "metadata" or not result.errors:
                result.add_error(e, stage)
            if (
                backup.cloud_storage.enabled
                and target_meta.state == BackupState.CREATED
            ):
                # The storage service can accept the manifest before the response fails.
                raise
            target_meta = pending_meta
            target_meta.state = BackupState.FAILED
            target_meta.cloud_storage.source = backup.cloud_storage.source
            target_meta.cloud_storage.data_encryption = (
                backup.cloud_storage.data_encryption
            )
            target_meta.exception = result.errors[0]["message"]
            try:
                self._upload_target_metadata(target_meta, result, statuses)
            except (Exception, TerminatingSignal) as metadata_error:
                logging.exception(
                    "Saving FAILED metadata for backup {} failed", backup.name
                )
                result.add_error(metadata_error, "metadata")
                if not isinstance(metadata_error, Exception):
                    raise
                if is_broken_executor(metadata_error):
                    raise e from metadata_error
            raise
        finally:
            self._target_backups.pop(backup.name, None)

    def _upload_target_metadata(
        self,
        target_meta: BackupMetadata,
        result: BackupCopyResult,
        statuses: dict[CopyScope, CopyScopeStatus],
    ) -> None:
        """Save scope statuses, switching the cloud source only for a completed copy."""
        if (
            target_meta.state == BackupState.CREATED
            and target_meta.cloud_storage.requires_source_bucket
        ):
            storage, path = self._get_target_cloud_storage()
            target_meta.cloud_storage.source = self._cloud_location(
                storage, os.path.join(path, target_meta.name)
            )
        scopes = {scope.value: status.value for scope, status in statuses.items()}
        target_meta.copy_scopes = dict(statuses)
        target_meta.copy_updated_at = now()
        result.scopes = dict(scopes)
        if target_meta.state == BackupState.CREATED:
            result.backup_state = None
        self._existing_targets.add(target_meta.name)
        self._unchecked_targets.add(target_meta.name)
        self._target_layout.upload_backup_metadata(target_meta)
        result.backup_state = target_meta.state.value

    def _scope_statuses(
        self,
        backup_name: str,
        plan: _CopyPlan,
        previous: dict[CopyScope, CopyScopeStatus],
    ) -> dict[CopyScope, CopyScopeStatus]:
        """
        Return statuses of scopes before copying.

        A scope that is not copied by this run is completed only if all its objects are confirmed.
        """
        statuses = {}
        for scope in CopyScope:
            if scope in self._scopes:
                statuses[scope] = CopyScopeStatus.PENDING
            elif plan[scope].planned and not plan[scope].count():
                statuses[scope] = CopyScopeStatus.COMPLETED
            else:
                if previous.get(scope) == CopyScopeStatus.COMPLETED:
                    logging.warning(
                        "Completed scope {} of backup {} is not confirmed by the copy context "
                        "and target storage, the scope must be copied again",
                        scope.value,
                        backup_name,
                    )
                statuses[scope] = (
                    CopyScopeStatus.FAILED
                    if previous.get(scope) == CopyScopeStatus.FAILED
                    else CopyScopeStatus.PENDING
                )
        return statuses

    def _target_prefixes(
        self, backup: BackupMetadata, plan: _CopyPlan
    ) -> list[tuple[dict, str]]:
        """
        Return storages and paths that hold all planned objects of the copied backup.

        The target location of object storage data is needed only when its objects are planned.
        """
        prefixes = [
            (self._target_storage, self._target_layout.get_backup_path(backup.name)),
            (
                self._target_storage,
                self._target_layout.get_cloud_storage_path(backup.name),
            ),
        ]
        if (
            backup.cloud_storage.requires_source_bucket
            and plan[CopyScope.CLOUD_STORAGE].entries
        ):
            storage, path = self._get_target_cloud_storage()
            prefixes.append((storage, os.path.join(path, backup.name)))
        return prefixes

    def _validate_destinations(self, backup: BackupMetadata, plan: _CopyPlan) -> None:
        """Check the entire plan before publishing metadata or copying any objects."""
        prefixes = self._target_prefixes(backup, plan)
        for _, prefix in prefixes:
            _validate_relative_key(_key(prefix).rstrip("/"))

        def validate(storage: dict, path: str) -> None:
            """Reject destinations outside the expected target prefixes."""
            key = _key(path)
            _validate_relative_key(key)
            if not any(
                storage_id(storage) == storage_id(target_storage)
                and key.startswith(_key(prefix).rstrip("/") + "/")
                for target_storage, prefix in prefixes
            ):
                raise ClickhouseBackupError(
                    f'Copy destination "{path}" is outside the target backup prefixes'
                )

        destinations = TemporaryDiskIndex() if self._reencrypt else None
        if self._reencrypt:
            if len(prefixes) == 3 and any(
                _locations_overlap(*prefixes[-1], storage, path)
                for storage, path in prefixes[:-1]
            ):
                raise ClickhouseBackupError("Cloud export overlaps the target backup")
            if CopyScope.FILES in self._scopes:
                source_paths = (
                    self._layout.get_backup_path(backup.name),
                    self._layout.get_cloud_storage_path(backup.name),
                )
                for storage, target in prefixes:
                    if any(
                        _locations_overlap(storage, target, self._storage, path)
                        for path in source_paths
                    ):
                        raise ClickhouseBackupError(
                            f'Target prefix "{target}" overlaps the source backup'
                        )
        # A resumed export can read ciphertext inside its own target prefix only
        # when the verified files manifest records that exact staged object.
        staged_payload = (
            TemporaryDiskIndex()
            if self._reencrypt and CopyScope.FILES not in self._scopes
            else None
        )
        stage_root = (
            self._target_layout.get_backup_path(
                os.path.join(backup.name, source_dir(backup), "owners")
            ).rstrip("/")
            + "/"
        )
        for scope, scope_plan in plan.items():
            for entry in scope_plan.entries:
                validate(entry.dst_storage, entry.dst_path)
                if destinations is not None:
                    if (
                        staged_payload is not None
                        and scope == CopyScope.FILES
                        and entry.encrypt
                        and not entry.backup_encryption
                        and entry.dst_path.startswith(stage_root)
                    ):
                        staged_payload.put(entry.dst_path, b"")
                    from_stage = (
                        staged_payload is not None
                        and scope == CopyScope.CLOUD_STORAGE
                        and not entry.encrypt
                        and same_storage(entry.src_storage, self._target_storage)
                        and staged_payload.contains(entry.src_path)
                    )
                    self._validate_export_entry(
                        entry, () if from_stage else prefixes, destinations
                    )
            for path, _ in scope_plan.rewritten_cloud_storage_metadata:
                validate(self._target_storage, path)
                if destinations is not None:
                    _reserve_copy_destination(destinations, self._target_storage, path)

    @staticmethod
    def _validate_export_entry(
        entry: CopyEntry,
        prefixes: Sequence[tuple[dict, str]],
        destinations: TemporaryDiskIndex,
    ) -> None:
        """Reject overwrites of source data and duplicate destination paths."""
        for storage, prefix in prefixes:
            if _locations_overlap(storage, prefix, entry.src_storage, entry.src_path):
                raise ClickhouseBackupError(
                    f'Target prefix "{prefix}" overlaps source "{entry.src_path}"'
                )
        _reserve_copy_destination(destinations, entry.dst_storage, entry.dst_path)

    def _make_target_metadata(self, backup: BackupMetadata) -> BackupMetadata:
        """Prepare creating metadata, preserving the original source of a staged copy."""
        target_meta = backup.fork_for_copy()
        # DEPRECATED: ``path`` is populated for backward compatibility
        # with older ch-backup versions and is not used by new code.
        target_meta.path = self._target_layout.get_backup_path(backup.name)
        if CopyScope.FILES in self._scopes:
            target_meta.copied_from = {
                "endpoint_url": self._storage["credentials"]["endpoint_url"],
                "bucket": self._storage["credentials"]["bucket"],
                "path_root": self._config["backup"]["path_root"],
            }
        target_meta.state = BackupState.CREATING
        target_meta.exception = None
        return target_meta

    def _plan_backup_files(
        self, backup: BackupMetadata, plan: _ScopePlan, result: BackupCopyResult
    ) -> None:
        """
        Plan copying of all files from the backup directory except metadata files.

        Disk metadata is planned by the scope "cloud_storage". With data in buckets of object
        storage disks, original disk metadata is also copied into the copy
        context, so the scope "cloud_storage" can be copied without the source storage.
        """
        exclude = {
            BACKUP_META_FNAME,
            BACKUP_LIGHT_META_FNAME,
            COPY_CONTEXT_DIR,
            "delete_pending.json",
            "cloud_storage_info.json",
            ".cloud_storage_owner.json",
        }
        if backup.cloud_storage.data_copied:
            # Plan these from disk metadata, including objects held by older backups.
            exclude.update({"disks", "cloud_storage"})
        elif backup.cloud_storage.enabled:
            exclude.add("disks")
        with self._planning_step(result, backup.name):
            if self._reencrypt:
                self._validate_export_files(backup)
            self._plan_directory(backup.name, plan, result, exclude=exclude)
            if backup.cloud_storage.requires_source_bucket:
                self._plan_source_metadata(backup, plan, result)
                self._stage_cloud_owners(backup, plan, result)

    def _plan_source_metadata(
        self, backup: BackupMetadata, plan: _ScopePlan, result: BackupCopyResult
    ) -> None:
        """Plan copying of original disk metadata into the copy context."""
        dst_dir = self._target_layout.get_backup_path(
            os.path.join(backup.name, source_dir(backup))
        )
        name = backup.get_sanitized_name()
        src_dir = _key(self._layout.get_backup_path(name)).rstrip("/")
        files = self._get_source_backup_files(name)
        if self._reencrypt and CopyScope.CLOUD_STORAGE not in self._scopes:
            self._validate_staged_disk_archives(backup, name, files)
        position = 0
        while batch := files.read_batch(after=position, limit=128):
            for position, file_path, blob in batch:
                size = int(blob)
                if not file_path.startswith("disks/") or file_path.endswith("/"):
                    continue
                with self._planning_step(result, f"{src_dir}/{file_path}"):
                    _validate_relative_key(file_path)
                    plan.entries.append(
                        self._backup_file_entry(
                            f"{src_dir}/{file_path}",
                            os.path.join(dst_dir, file_path),
                            size,
                            backup.cloud_storage.encrypted,
                        )
                    )

    def _validate_staged_disk_archives(
        self,
        backup: BackupMetadata,
        name: str,
        files: TemporaryDiskIndex,
        parts: list[PartMetadata] | None = None,
    ) -> None:
        """Check the disk metadata needed after releasing the source backup and key."""
        root = _key(self._layout.get_backup_path(name)).rstrip("/") + "/"
        for disk in backup.cloud_storage.disks:
            selected: list[TableMetadata] | Literal["all"] = (
                "all"
                if parts is None
                else [
                    backup.get_table(database, table)
                    for database, table in sorted(
                        {(p.database, p.table) for p in parts if p.disk_name == disk}
                    )
                ]
            )
            if not selected:
                continue
            members = TemporaryDiskIndex()
            for path in self._layout.list_cloud_storage_metadata_archives(
                name, disk, backup.cloud_storage.compressed, selected
            ):
                if not files.contains(_key(path).removeprefix(root)):
                    raise ClickhouseBackupError(f'Missing backup file "{path}"')
                archive = self._layout.download_cloud_storage_metadata_archive(
                    backup, path
                )
                for member, data in archive.iter_files():
                    _parse_metadata_file(data, member, path, export=True)
                    members.put(member, b"")
            self._validate_cloud_members(backup, disk, members, parts)

    def _backup_file_entry(
        self, source: str, target: str, size: int, encrypted: bool
    ) -> CopyEntry:
        """Plan transfer of a backup file, preserving its encoded payload."""
        destination_size = size
        if self._reencrypt and not encrypted:
            destination_size = calc_encrypted_size_from_config(
                self._target_config["encryption"], size
            )
        return CopyEntry(
            self._storage,
            self._target_storage,
            source,
            target,
            size,
            destination_size,
            encrypt=self._reencrypt,
            decrypt=self._reencrypt and encrypted,
            backup_encryption=self._reencrypt,
        )

    def _validate_export_files(self, backup: BackupMetadata) -> None:
        """Require the files needed by restore before releasing the source backup."""
        if not backup.encrypted:
            raise ClickhouseBackupError(
                f"Reencrypt requires an encrypted source backup: {backup.name}"
            )
        files = self._get_source_backup_files(backup.name)
        source = self._layout.get_backup_path(backup.name).rstrip("/")

        required = TemporaryDiskIndex()

        def require(path: str) -> int:
            """Return the size of a required source object."""
            _validate_relative_key(path)
            size = _listed_size(files, path)
            if size is None:
                raise ClickhouseBackupError(f'Missing backup file "{source}/{path}"')
            if required.put_if_absent(path, b"") is not None:
                raise ClickhouseBackupError(f'Ambiguous backup file "{source}/{path}"')
            return size

        def check_part(
            part: PartMetadata | DetachedPartMetadata,
            directories: Sequence[str],
            names: Sequence[str],
        ) -> None:
            """Check the same escaped or legacy directory that restore will open."""
            escaped, legacy = directories
            directory = (
                escaped
                if escaped == legacy or files.contains_prefix(escaped + "/")
                else legacy
            )
            sizes = [require(f"{directory}/{name}") for name in names]
            self._check_export_part_size(part, directory, sizes)

        for part in backup.get_parts():
            if not part.encrypted:
                raise ClickhouseBackupError(
                    f"Cannot reencrypt plaintext part {part.database}.{part.table}/{part.name}"
                )
            if not part.link and part.disk_name not in backup.cloud_storage.disks:
                check_part(
                    part,
                    get_data_part_relative_dirs(part),
                    get_data_part_file_names(part),
                )

        for detached in backup.get_detached_parts():
            if not detached.encrypted:
                raise ClickhouseBackupError(
                    f"Cannot reencrypt plaintext detached part {detached.name}"
                )
            directories = [
                _detached_part_path(
                    "",
                    detached.database,
                    detached.table,
                    detached.disk_name,
                    detached.name,
                    escape_names=escape,
                )
                for escape in (True, False)
            ]
            check_part(detached, directories, [detached.name + ".tar"])

        for path in self._export_definition_paths(backup, files):
            require(path)

    def _check_export_part_size(
        self,
        part: PartMetadata | DetachedPartMetadata,
        directory: str,
        sizes: Sequence[int],
    ) -> None:
        """Verify part sizes using the metadata independently of the S3 listing."""
        encryption = self._config["encryption"]
        if part.tarball or isinstance(part, DetachedPartMetadata):
            expected = calc_tarball_size(list(part.files), part.size)
            expected = calc_encrypted_size_from_config(encryption, expected)
            if sizes == [expected] or (
                isinstance(part, PartMetadata)
                and self._layout.matches_legacy_tar_size(part, sizes[0])
            ):
                return
        else:
            overhead = get_encryption_class(encryption["type"]).metadata_size()
            chunk = encryption["chunk_size"] + overhead
            plain = [size - (-(-size // chunk)) * overhead for size in sizes]
            if all(size >= 0 for size in plain) and part.size in (
                sum(plain),
                sum(-(-size // BLOCKSIZE) * BLOCKSIZE for size in plain),
            ):
                return
        raise ClickhouseBackupError(f'Wrong size of backup part "{directory}"')

    @staticmethod
    def _export_definition_paths(
        backup: BackupMetadata, files: TemporaryDiskIndex
    ) -> Iterator[str]:
        """Resolve schema and private definition files in their restore layout."""
        databases = backup.get_databases()
        archive = _db_metadata_path_tar("")
        if files.contains(archive):
            yield archive
        else:
            for db in databases:
                if not backup.get_database(db).has_embedded_metadata():
                    yield _db_metadata_path("", db)
        for db in databases:
            if backup.get_database(db).is_external_db_engine():
                continue
            archive = _table_metadata_path_tar("", db)
            if files.contains(archive):
                yield archive
            else:
                for table in backup.get_tables(db):
                    yield _table_metadata_path("", db, table.name)
        if backup.access_control.acl_ids:
            acl_files = (
                [ACCESS_CONTROL_FNAME]
                if backup.access_control.backup_format == BackupStorageFormat.TAR
                else [f"{acl}.sql" for acl in backup.access_control.acl_ids]
            )
            for name in acl_files:
                yield f"access_control/{name}"
        definitions: Sequence[tuple[Sequence[str], Callable[[str, str], str]]] = (
            (backup.get_udf(), _udf_data_path),
            (backup.get_named_collections(), _named_collections_data_path),
            (backup.get_workload_entities(), _workload_entities_data_path),
            (backup.get_http_handlers(), _http_handlers_data_path),
        )
        for names, make_path in definitions:
            for name in names:
                path = make_path("", name)
                if make_path is _udf_data_path and not files.contains(path):
                    path = _udf_data_path("", name, escape_names=False)
                yield path

    def _owner_stage_name(self, backup: BackupMetadata, owner_name: str) -> str:
        _validate_relative_key(owner_name)
        return os.path.join(backup.name, source_dir(backup), "owners", owner_name)

    def _stage_cloud_owners(
        self, backup: BackupMetadata, plan: _ScopePlan, result: BackupCopyResult
    ) -> None:
        """Preserve linked dependencies without planning the cloud-storage scope."""
        owners: dict[str, list[PartMetadata]] = {}
        for part in backup.get_parts():
            if part.link and part.disk_name in backup.cloud_storage.disks:
                owners.setdefault(part.link, []).append(part)
        for owner_name, parts in owners.items():
            with self._planning_step(result, owner_name):
                owner, record, archives = self._prepare_cloud_owner(owner_name, parts)
                if (
                    owner.cloud_storage.data_encryption
                    != backup.cloud_storage.data_encryption
                ):
                    raise ClickhouseBackupError(
                        "Cloud owner and child encryption metadata differ"
                    )
                stage_root = self._target_layout.get_backup_path(
                    self._owner_stage_name(backup, owner_name)
                )
                if self._reencrypt and CopyScope.CLOUD_STORAGE not in self._scopes:
                    name = owner.get_sanitized_name()
                    self._validate_staged_disk_archives(
                        owner, name, self._get_source_backup_files(name), parts
                    )
                if self._reencrypt:
                    record["cloud_storage"]["encryption"] = True
                self._stage_owner_archives(owner, archives, stage_root, plan)
                if owner.cloud_storage.data_copied:
                    plan.entries.extend_index(
                        self._stage_owner_payload(owner, parts, stage_root, result)
                    )
                    record["data_paths"] = {
                        disk: self._layout.get_cloud_storage_data_path(owner.name, disk)
                        for disk in {part.disk_name for part in parts}
                    }
                    fingerprints = self._cloud_storage_part_fingerprints(owner)
                    record["fingerprints"] = [
                        (*part.stored_identity, fingerprint)
                        for part in parts
                        if (fingerprint := fingerprints.get(part.stored_identity))
                    ]
                self._source_owners[owner_name] = record

    def _prepare_cloud_owner(
        self, owner_name: str, parts: list[PartMetadata]
    ) -> tuple[BackupMetadata, SourceOwner, set[str]]:
        """Validate owner references and collect the missing metadata."""
        owner = self._layout.get_backup(owner_name)
        if owner is None or not (
            owner.cloud_storage.data_copied or owner.cloud_storage.source
        ):
            raise ClickhouseBackupError(f'Cloud data owner "{owner_name}" is missing')
        for part in parts:
            original = owner.find_part(*part.stored_identity)
            if (
                original is None
                or original.link
                or original.checksum != part.checksum
                or original.disk_name != part.disk_name
            ):
                raise ClickhouseBackupError(
                    f'Cloud part "{part.name}" differs from its owner "{owner_name}"'
                )
        tables = {(p.database, p.table) for p in parts}
        record: SourceOwner = {
            "cloud_storage": owner.cloud_storage.dump(),
            "tables": [
                (db, table, owner.get_table(db, table).uuid)
                for db, table in sorted(tables)
            ],
            "fingerprints": [],
            "data_paths": {},
        }
        archives: set[str] = set()
        for part in parts:
            archives.update(
                self._layout.list_cloud_storage_metadata_archives(
                    owner.get_sanitized_name(),
                    part.disk_name,
                    owner.cloud_storage.compressed,
                    [owner.get_table(part.database, part.table)],
                )
            )
            stored_part = owner.find_part(*part.stored_identity)
            assert stored_part is not None
            if fingerprint := stored_part.cloud_storage_fingerprint:
                record["fingerprints"].append((*part.stored_identity, fingerprint))
        if not archives:
            raise ClickhouseBackupError(
                f'Cloud metadata of owner "{owner_name}" is missing'
            )
        return owner, record, archives

    def _stage_owner_archives(
        self,
        owner: BackupMetadata,
        archives: set[str],
        stage_root: str,
        plan: _ScopePlan,
    ) -> None:
        source_root = _key(
            self._layout.get_backup_path(owner.get_sanitized_name())
        ).rstrip("/")
        sizes = self._get_source_backup_files(owner.get_sanitized_name())
        for archive in sorted(archives):
            relative = _key(archive).removeprefix(source_root + "/")
            _validate_relative_key(relative)
            size = _listed_size(sizes, relative)
            if size is None:
                raise KeyError(relative)
            plan.entries.append(
                self._backup_file_entry(
                    archive,
                    os.path.join(stage_root, relative),
                    size,
                    owner.cloud_storage.encrypted,
                )
            )

    def _stage_owner_payload(
        self,
        owner: BackupMetadata,
        parts: list[PartMetadata],
        stage_root: str,
        result: BackupCopyResult,
    ) -> EntryIndex:
        """Stage embedded owner objects so the cloud scope can run after source removal."""
        entries = EntryIndex()
        wanted = {part.stored_identity for part in parts}
        tables = CloudArchiveTables.from_backup(owner)
        for disk in {part.disk_name for part in parts}:
            identify = tables.for_disk(disk)
            prefix = self._layout.get_cloud_storage_data_path(owner.name, disk)
            for archive in self._layout.list_cloud_storage_metadata_archives(
                owner.get_sanitized_name(),
                disk,
                owner.cloud_storage.compressed,
                [
                    owner.get_table(db, table)
                    for db, table in sorted(
                        {
                            (part.database, part.table)
                            for part in parts
                            if part.disk_name == disk
                        }
                    )
                ],
            ):
                source_files = self._layout.download_cloud_storage_metadata_archive(
                    owner, archive
                )
                continuation = None
                while True:
                    batch, continuation = source_files.read_batch(continuation)
                    for name, data in batch:
                        if identify(archive, name) not in wanted:
                            continue
                        self._plan_metadata_objects(
                            data,
                            name,
                            archive,
                            self._storage,
                            prefix,
                            self._target_storage,
                            os.path.join(stage_root, "cloud_storage", disk),
                            entries,
                            result,
                            source_data_encryption=owner.cloud_storage.data_encryption,
                            preserve_encryption=not self._reencrypt,
                        )
                    if continuation is None:
                        break
        return entries

    def _staged_cloud_owner(self, owner_name: str) -> SourceOwner:
        """Read the dependency validated and saved by the files scope."""
        assert self._copy_context is not None
        try:
            if not self._source_owners:
                self._source_owners = self._copy_context.load_source_owners()
            return self._source_owners[owner_name]
        except (StorageError, KeyError, ValueError) as error:
            raise ClickhouseBackupError(
                'Missing staged cloud owner metadata; rerun copy with scope "files"'
            ) from error

    def _plan_directory(
        self,
        relative_path: str,
        plan: _ScopePlan,
        result: BackupCopyResult,
        exclude: set[str],
    ) -> None:
        """Plan source files outside excluded top-level paths."""
        src_dir = _key(self._layout.get_backup_path(relative_path)).rstrip("/")
        dst_dir = self._target_layout.get_backup_path(relative_path)

        files = self._get_source_backup_files(relative_path)
        position = 0
        while batch := files.read_batch(after=position, limit=128):
            for position, file_path, blob in batch:
                size = int(blob)
                # S3 consoles may create a zero-byte object for the directory itself.
                if size == 0 and (
                    not file_path or (self._reencrypt and file_path.endswith("/"))
                ):
                    continue
                if file_path.split("/", 1)[0] in exclude:
                    continue
                path = f"{src_dir}/{file_path}"
                with self._planning_step(result, path):
                    _validate_relative_key(file_path)
                    plan.entries.append(
                        self._backup_file_entry(
                            path, os.path.join(dst_dir, file_path), size, encrypted=True
                        )
                    )

    def _plan_linked_parts(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
    ) -> None:
        """
        Resolve local parts against the independent target window when enabled.

        Without a target window, keep usable source links. Materialize unresolved links
        from source and omit files of newly linked own parts from the copy plan.
        """

        source_key = (
            local_data_encryption_metadata(target_meta.copy_encryption["source"])
            if self._reencrypt and target_meta.copy_encryption
            else backup.local_data_encryption
        )
        output_key = target_meta.local_data_encryption
        excluded_dirs = set()
        for part, source_owner in self._local_source_parts(backup, source_key, result):
            with self._planning_step(
                result,
                f"{part.link or backup.name}/{part.database}/{part.table}/{part.name}",
            ):
                verified = True
                if part.link and part.encrypted:
                    verified = self._linked_source_key_matches(
                        part, source_key, source_owner
                    )
                    if not verified and self._raw_export(backup):
                        raise ClickhouseBackupError(
                            f"Cannot verify source encryption for linked part {part.name}"
                        )
                if not self._raw_export(backup):
                    matches = partial(self._same_stored_part, backup, part)
                    if self._target_deduplication is not None:
                        owner = self._target_deduplication.find_part(
                            part, target_meta, matches, verified=verified
                        )
                        if owner is not None:
                            target_meta.link_part(
                                part, owner.backup_name, owner.part_name
                            )
                            if part.link is None:
                                excluded_dirs.update(get_data_part_relative_dirs(part))
                            continue
                    elif part.link and (
                        self._is_link_valid_in_target(
                            part, local=target_meta, verified=verified, matches=matches
                        )
                        or self._reuse_materialized_part(
                            part, target_meta, verified=verified, matches=matches
                        )
                    ):
                        continue
                if part.link:
                    self._plan_linked_part(
                        target_meta, plan, part, result, source_owner
                    )
                    if not self._reencrypt and not verified:
                        output_key = None
        target_meta.local_data_encryption = output_key
        if excluded_dirs:
            # Drop only the matched local part directories, preserving schema, detached and cloud data.
            prefix = _key(self._layout.get_backup_path(backup.name)).rstrip("/") + "/"
            plan.entries = plan.entries.filtered(
                lambda entry: not entry.src_path.startswith(prefix)
                or not any(
                    str(parent) in excluded_dirs
                    for parent in PurePosixPath(
                        entry.src_path.removeprefix(prefix)
                    ).parents
                )
            )

    def _local_source_parts(
        self,
        backup: BackupMetadata,
        source_key: dict | None,
        result: BackupCopyResult,
    ) -> Iterator[tuple[PartMetadata, BackupMetadata | None]]:
        """Read each required physical owner's metadata once, including failed reads."""

        def owner_to_read(part: PartMetadata) -> str:
            """Select the owner only for parts whose format requires its metadata."""
            return (
                (part.link or "")
                if self._reencrypt or (part.encrypted and source_key is not None)
                else ""
            )

        parts = (
            part
            for part in backup.get_parts()
            if part.disk_name not in backup.cloud_storage.disks
        )
        for name, group in groupby(sorted(parts, key=owner_to_read), key=owner_to_read):
            with self._planning_step(result, name or backup.name):
                try:
                    owner = (
                        self._layout.get_backup(name, allow_pending=True)
                        if name
                        else None
                    )
                except BackupMetadataDecryptionError as exc:
                    if (
                        self._reencrypt
                        or self._raw_export(backup)
                        or is_broken_executor(exc)
                    ):
                        raise
                    logging.warning(
                        "Cannot decrypt metadata of source owner {}, using source files",
                        name,
                    )
                    owner = None
                for part in group:
                    yield part, owner

    @staticmethod
    def _linked_source_key_matches(
        part: PartMetadata,
        expected: dict | None,
        owner: BackupMetadata | None,
    ) -> bool:
        """Check the key of the physical source part before using a target link."""
        if expected is None:
            return False
        assert part.link
        if owner is None or not local_files_published(owner):
            return False
        stored = owner.find_local_owner_part(part)
        encryption = owner.local_part_encryption(stored) if stored else None
        if encryption is None:
            return False
        if encryption != expected:
            raise ClickhouseBackupError(
                f"Cannot verify source encryption for linked part {part.name}"
            )
        return True

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
    def _plan_linked_part(
        self,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        part: PartMetadata,
        result: BackupCopyResult,
        owner: BackupMetadata | None,
    ) -> None:
        """Materialize one local part when its target link is unusable."""
        assert part.link
        target_backup_path = self._target_layout.get_backup_path(target_meta.name)
        source_files = self._get_source_backup_files(part.link)
        physical_part = part
        if self._reencrypt:
            owner_part = (
                owner.find_part(part.database, part.table, part.deduplicated_part_name)
                if owner
                else None
            )
            if (
                not owner_part
                or owner_part.link
                or (
                    owner_part.checksum,
                    owner_part.tarball,
                    set(owner_part.files),
                    owner_part.size,
                )
                != (part.checksum, part.tarball, set(part.files), part.size)
            ):
                raise ClickhouseBackupError(
                    f"Missing or incompatible owner of part {part.name}"
                )
            assert target_meta.copy_encryption is not None
            if (
                owner
                and owner.copy_encryption
                and owner.copy_encryption.get("target")
                != target_meta.copy_encryption["source"]
            ):
                raise ClickhouseBackupError(
                    f"Source key does not match owner of part {part.name}"
                )
            if not owner_part.encrypted:
                raise ClickhouseBackupError(
                    f"Cannot reencrypt plaintext owner of part {part.name}"
                )
            physical_part = owner_part
        file_names = get_data_part_file_names(part)
        part_dirs = get_data_part_relative_dirs(part)
        for part_dir in part_dirs:
            if all(
                source_files.contains(os.path.join(part_dir, f)) for f in file_names
            ):
                break
        else:
            if self._reencrypt or not self._keep_going:
                raise ClickhouseBackupError(
                    f'Data of part "{part.name}" of table "{part.database}"."{part.table}" '
                    f'deduplicated with backup "{part.link}" is not found in source storage'
                )
            # Prefer a complete directory above; otherwise salvage one partial
            # directory without mixing escaped and legacy representations.
            part_dir = max(
                part_dirs,
                key=lambda path: sum(
                    source_files.contains(os.path.join(path, f)) for f in file_names
                ),
            )

        logging.debug(
            'Data part {} of "{}"."{}" deduplicated with backup {} will be copied into the backup',
            part.name,
            part.database,
            part.table,
            part.link,
        )
        _validate_relative_key(part_dir)
        src_dir = os.path.join(self._layout.get_backup_path(part.link), part_dir)
        # Always use the escaped target path, even for legacy source layouts.
        # A retry must overwrite partial files rather than leave a shadowing alias.
        dst_dir = os.path.join(
            target_backup_path, os.path.dirname(part_dirs[0]), part.name
        )
        _validate_relative_key(part.name)
        sizes = []
        error_count = len(result.errors)
        for file_name in file_names:
            with self._planning_step(
                result, os.path.join(part.link, part_dir, file_name)
            ):
                _validate_relative_key(file_name)
                size = _listed_size(source_files, os.path.join(part_dir, file_name))
                if size is None:
                    raise ClickhouseBackupError(
                        f'File "{file_name}" of part "{part.name}" of table '
                        f'"{part.database}"."{part.table}" deduplicated with backup '
                        f'"{part.link}" is not found in source storage'
                    )
                if self._reencrypt:
                    sizes.append(size)
                dst_file_name = f"{part.name}.tar" if part.tarball else file_name
                plan.entries.append(
                    self._backup_file_entry(
                        os.path.join(src_dir, file_name),
                        os.path.join(dst_dir, dst_file_name),
                        size,
                        physical_part.encrypted,
                    )
                )
        if len(result.errors) == error_count:
            if self._reencrypt:
                self._check_export_part_size(physical_part, part_dir, sizes)
            target_meta.unlink_part(part)

    def _same_stored_part(
        self, backup: BackupMetadata, part: PartMetadata, owner: str, stored_name: str
    ) -> bool:
        """Compare legacy files at the physical addresses used by restore."""
        if self._reencrypt or self._server_side_copy_mode == ServerSideCopyMode.STRICT:
            return False
        for component in (
            owner,
            part.link or backup.name,
            part.deduplicated_part_name,
            stored_name,
            *part.files,
        ):
            _validate_relative_key(component)
        try:
            sources = self._layout.get_data_part_files(backup.name, part)
            targets = self._target_layout.get_data_part_files(
                owner, part, stored_name=stored_name
            )
        except (
            StorageError,
            S3RetryingError,
            OSError,
            BotoCoreError,
            ClientError,
        ) as exc:
            if is_broken_executor(exc):
                raise
            logging.warning(
                "Cannot locate files for comparing part {} ({})",
                part.name,
                type(exc).__name__,
            )
            return False
        return bool(sources) and all(
            self._same_raw_object(src, dst) for src, dst in zip(sources, targets)
        )

    def _same_raw_object(
        self,
        source: str,
        target: str,
        src_storage: dict | None = None,
        dst_storage: dict | None = None,
    ) -> bool:
        """Compare stored bytes in bounded chunks before trusting an unknown key."""
        if self._server_side_copy_mode == ServerSideCopyMode.STRICT:
            return False
        objects = (
            (self._engine(dst_storage or self._target_storage), _key(target)),
            (self._engine(src_storage or self._storage), _key(source)),
        )
        try:
            for engine, path in objects:
                _validate_relative_key(path)
                if not engine.path_exists(path):
                    return False
            with ExitStack() as stack:
                readers = []
                for engine, path in objects:
                    handle = engine.create_multipart_download(path)
                    stack.callback(engine.complete_multipart_download, handle)
                    readers.append(
                        partial(
                            engine.download_part,
                            handle,
                            1024 * 1024,
                            range_len=8 * 1024 * 1024,
                        )
                    )
                while True:
                    left, right = (read() for read in readers)
                    if left != right:
                        return False
                    if left is None:
                        return True

        except (
            StorageError,
            S3RetryingError,
            OSError,
            BotoCoreError,
            ClientError,
        ) as exc:
            if is_broken_executor(exc):
                raise
            logging.warning(
                "Cannot compare stored object {} ({})", target, type(exc).__name__
            )
        return False

    @staticmethod
    def _materialized_part_key(part: PartMetadata, backup: BackupMetadata) -> tuple:
        """Identify stored bytes and their representation at the destination."""
        return (
            part.link,
            *part.stored_identity,
            part.checksum,
            part.disk_name,
            part.tarball,
            part.encrypted,
            part.disk_name in backup.cloud_storage.disks,
        )

    def _local_owner_in_window(self, owner: BackupMetadata) -> bool:
        """Check the physical owner's timestamp before retaining a source link."""
        return self._local_owner_window is None or (
            owner.start_time is not None
            and self._local_owner_window[0]
            <= owner.start_time
            <= self._local_owner_window[1]
        )

    def _remember_materialized_parts(
        self,
        source: BackupMetadata,
        target: BackupMetadata,
        *,
        transferred: bool = False,
    ) -> None:
        """Remember completed target parts for later copies in this run.

        Several source backups can link to the same part in an older backup.
        After copying that part for one backup, later copies can link to the
        target files instead of transferring them again. Record the target's
        stored owner and part name, which can differ from the original link.

        Wait for CREATED because unfinished copy metadata can describe files
        that did not transfer successfully. Reusing those entries could leave
        later backups with links to missing data.
        """
        if target.state != BackupState.CREATED or self._raw_export(target):
            return
        for part in source.get_parts():
            if not part.link:
                continue
            local = part.disk_name not in source.cloud_storage.disks
            if local and (
                self._target_deduplication is not None
                or not self._local_owner_in_window(target)
            ):
                continue
            if not local and not (
                source.cloud_storage.data_copied and target.cloud_storage.data_copied
            ):
                continue
            stored = target.find_part(*part.logical_identity)
            if not stored:
                continue
            if local and (
                stored.link or stored.disk_name in target.cloud_storage.disks
            ):
                continue
            if (
                stored.checksum == part.checksum
                and stored.disk_name == part.disk_name
                and stored.tarball == part.tarball
                and (self._reencrypt or stored.encrypted == part.encrypted)
            ):
                key = self._materialized_part_key(part, target)
                self._materialized_parts.setdefault(
                    key,
                    (
                        StoredCopyPart(
                            stored.link or target.name,
                            target.start_time,
                            stored.deduplicated_part_name,
                            target.local_part_encryption(stored),
                        ),
                        transferred and local and part.tarball,
                    ),
                )

    def _reuse_materialized_part(
        self,
        part: PartMetadata,
        target: BackupMetadata,
        *,
        verified: bool = True,
        matches: Callable[[str, str], bool] | None = None,
    ) -> bool:
        """Reuse a completed materialization of this physical source part."""
        key = self._materialized_part_key(part, target)
        cached = self._materialized_parts.get(key)
        if cached is None:
            return False
        owner, transferred = cached
        if part.disk_name not in target.cloud_storage.disks and not owner.matches(
            target.local_part_encryption(part), verified, matches, identical=transferred
        ):
            return False
        target.link_part(part, owner.backup_name, owner.part_name)
        return True

    def _is_link_valid_in_target(
        self,
        part: PartMetadata,
        local: BackupMetadata | None = None,
        *,
        verified: bool = True,
        matches: Callable[[str, str], bool] | None = None,
    ) -> bool:
        """Check the target owner and verify stored files in an incomplete local copy."""
        assert part.link
        if self._target_layout.get_delete_pending(part.link) is not None:
            return False
        if part.link not in self._target_backups:
            try:
                owner = self._target_layout.get_backup(part.link)
                if (
                    owner
                    and self._reencrypt
                    and not self._published_export_owner(owner)
                ):
                    owner = None
                self._target_backups[part.link] = owner
            except Exception as e:
                optional = local is not None and isinstance(
                    e, BackupMetadataDecryptionError
                )
                if is_broken_executor(e) or not (optional or self._keep_going):
                    raise
                logging.warning(
                    "Cannot read target dependency {}, using source data: {}",
                    part.link,
                    e,
                )
                self._target_backups[part.link] = None

        target_backup = self._target_backups[part.link]
        if (
            not target_backup
            or target_backup.name != part.link
            or not self._compatible_export_owner(target_backup)
            or (local is not None and not self._local_owner_in_window(target_backup))
        ):
            return False
        complete = target_backup.state in (
            BackupState.CREATED,
            BackupState.PARTIALLY_DELETED,
        )
        if not complete and not (local is not None and _files_copied(target_backup)):
            return False

        target_part = target_backup.find_part(*part.stored_identity)
        if target_part and local is not None:
            owner_part = StoredCopyPart(
                target_backup.name,
                target_backup.start_time,
                target_part.deduplicated_part_name,
                target_backup.local_part_encryption(target_part),
            )
            if (
                target_part.link
                or target_part.disk_name in target_backup.cloud_storage.disks
                or target_part.encrypted != part.encrypted
                or target_part.tarball != part.tarball
                or set(target_part.files) != set(part.files)
            ):
                return False
            if target_part.checksum != part.checksum or not owner_part.matches(
                local.local_part_encryption(part), verified, matches
            ):
                return False
        return bool(
            target_part
            and not target_part.link
            and target_part.checksum == part.checksum
            and (
                complete
                or _part_data_exists(
                    self._target_layout,
                    target_backup.name,
                    target_part,
                    False,
                    {},
                    self._target_table_files,
                )
            )
        )

    def _get_source_backup_files(
        self,
        backup_name: str,
        layout: BackupLayout | None = None,
        storage: dict | None = None,
    ) -> TemporaryDiskIndex:
        """
        Return sizes of files of the backup in source storage keyed by path relative to backup directory.

        Files of another layout and storage, such as source metadata in the copy context, are
        listed the same way.
        """
        if backup_name not in self._source_backup_files:
            layout = layout or self._layout
            backup_dir = _key(layout.get_backup_path(backup_name)).rstrip("/")
            files = TemporaryDiskIndex()
            continuation = None
            while True:
                page, continuation = self._engine(
                    storage or self._storage
                ).read_listing_page(backup_dir, continuation)
                for path, size in page:
                    files.put(path[len(backup_dir) + 1 :], str(size).encode("ascii"))
                if continuation is None:
                    break
            self._source_backup_files[backup_name] = files
        return self._source_backup_files[backup_name]

    # pylint: disable=too-many-locals
    def _plan_full_cloud_storage_objects(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
    ) -> None:
        """
        Copy full cloud backups into the target backup's own storage layout.

        Materialize linked parts whose owning backup is absent at the destination.
        Each disk keeps its own object prefix, as expected by full-backup restore.
        """
        entries: EntryIndex = EntryIndex()
        for table in backup.get_tables():
            for disk_name in backup.cloud_storage.disks:
                parts = [p for p in table.get_parts() if p.disk_name == disk_name]
                if not parts:
                    continue
                with self._planning_step(
                    result, f"{backup.name}/{disk_name}/{table.database}/{table.name}"
                ):
                    dst_prefix = _key(
                        self._target_layout.get_cloud_storage_data_path(
                            backup.name, disk_name
                        )
                    )
                    files = self._full_cloud_storage_metadata(
                        backup,
                        target_meta,
                        table,
                        disk_name,
                        parts,
                        dst_prefix,
                        entries,
                        result,
                    )
                    if files.count_files():
                        remote_path = cloud_storage_metadata_archive_path(
                            self._target_layout.get_cloud_storage_path(backup.name),
                            table.database,
                            table.name,
                            disk_name,
                            backup.cloud_storage.compressed,
                        )
                        plan.rewritten_cloud_storage_metadata.append(
                            _RewrittenTarball(remote_path, files)
                        )
        plan.entries.extend_index(entries)

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals,too-many-branches
    def _full_cloud_storage_metadata(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        table: TableMetadata,
        disk_name: str,
        parts: list[PartMetadata],
        dst_prefix: str,
        entries: EntryIndex,
        copy_result: BackupCopyResult,
    ) -> TemporaryMetadataArchive:
        """Rewrite metadata and plan objects from each owning backup."""
        sources: dict[str, list[PartMetadata]] = {}
        for part in parts:
            if (
                part.link
                and not self._raw_export(backup)
                and self._cloud_part_is_in_target(part)
            ):
                target_owner = self._target_backups[part.link]
                if target_owner and target_owner.cloud_storage.data_copied:
                    logging.debug(
                        "Cloud part reuse: backup={}, part={}/{}/{}, owner={}",
                        backup.name,
                        *part.logical_identity,
                        part.link,
                    )
                    continue
            if (
                part.link
                and not self._raw_export(backup)
                and self._reuse_materialized_part(part, target_meta)
            ):
                continue
            if part.link:
                logging.debug(
                    "Cloud part materialization: backup={}, part={}/{}/{}, source_owner={}, "
                    "reason=no_usable_target_owner",
                    backup.name,
                    *part.logical_identity,
                    part.link,
                )
            sources.setdefault(part.link or backup.name, []).append(part)

        with closing(MetadataArchiveWriter()) as writer:
            for source_name, source_parts in sources.items():
                with self._planning_step(copy_result, source_name):
                    source: BackupMetadata | CloudStorageBackup | None = backup
                    if source_name != backup.name:
                        try:
                            source = self._layout.get_backup(
                                source_name, allow_pending=True
                            )
                        except (StorageError, S3RetryingError):
                            source = None
                        if source is None:
                            source = self._layout.get_cloud_storage_backup(source_name)
                    if (
                        isinstance(source, CloudStorageBackup)
                        and disk_name not in source.cloud_storage.disks
                    ):
                        raise ClickhouseBackupError(
                            f"Missing cloud disk {disk_name} in backup {source_name}"
                        )
                    if (
                        self._reencrypt
                        and source
                        and source.cloud_storage.data_encryption is not None
                    ):
                        raise ClickhouseBackupError(
                            f'Cloud storage data of backup "{source_name}" is already encrypted'
                        )
                    if source is None or not source.cloud_storage.data_copied:
                        raise ClickhouseBackupError(
                            f'Backup "{source_name}" holding cloud storage data is missing or holds no copied data'
                        )
                    if (
                        source.cloud_storage.data_encryption
                        != backup.cloud_storage.data_encryption
                    ):
                        raise ClickhouseBackupError(
                            "Cloud owner and child encryption metadata differ"
                        )
                    src_prefix = _key(
                        self._layout.get_cloud_storage_data_path(source_name, disk_name)
                    )
                    names = {part.deduplicated_part_name: part for part in source_parts}
                    found = set()
                    planned_members = TemporaryDiskIndex() if self._reencrypt else None
                    table_paths = cloud_table_paths(table)
                    for (
                        remote_path
                    ) in self._layout.list_cloud_storage_metadata_archives(
                        source.get_sanitized_name(),
                        disk_name,
                        source.cloud_storage.compressed,
                        [table],
                    ):
                        with self._planning_step(copy_result, remote_path):
                            metadata_files = (
                                self._layout.download_cloud_storage_metadata_archive(
                                    source, remote_path
                                )
                            )
                            continuation = None
                            while True:
                                batch, continuation = metadata_files.read_batch(
                                    continuation
                                )
                                for file_name, data in batch:
                                    with self._planning_step(
                                        copy_result, f"{remote_path}:{file_name}"
                                    ):
                                        member = cloud_part_member(file_name)
                                        if member and member[0] in table_paths:
                                            table_path, owner_name, filename = member
                                            if owner_name not in names:
                                                continue
                                            part = names[owner_name]
                                            if planned_members is not None:
                                                planned_members.put(
                                                    f"{owner_name}/{filename}", b""
                                                )
                                            target_file = (
                                                f"{table_path}/{part.name}/{filename}"
                                            )
                                        elif planned_members is not None:
                                            continue
                                        else:
                                            components = file_name.split("/")
                                            for index, name in enumerate(
                                                components[:-1]
                                            ):
                                                if name in names:
                                                    break
                                            else:
                                                continue
                                            part = names[components[index]]
                                            components[index] = part.name
                                            target_file = "/".join(components)
                                        if (
                                            os.path.basename(file_name)
                                            != FROZEN_METADATA_FNAME
                                        ):
                                            found.add(part.name)
                                        data = self._plan_metadata_objects(
                                            data,
                                            file_name,
                                            remote_path,
                                            self._storage,
                                            src_prefix,
                                            self._target_storage,
                                            dst_prefix,
                                            entries,
                                            copy_result,
                                            source_data_encryption=source.cloud_storage.data_encryption,
                                        )
                                        writer.append((target_file, data))
                                if continuation is None:
                                    break
                    for part in source_parts:
                        with self._planning_step(
                            copy_result, f"{source_name}/{part.name}"
                        ):
                            if part.name not in found:
                                raise ClickhouseBackupError(
                                    f'Metadata of cloud storage part "{part.name}" is missing in backup "{source_name}"'
                                )
                            if planned_members is not None:
                                for name in part.files:
                                    if (
                                        name != FROZEN_METADATA_FNAME
                                        and not planned_members.contains(
                                            f"{part.deduplicated_part_name}/{name}"
                                        )
                                    ):
                                        raise ClickhouseBackupError(
                                            f"Missing cloud metadata of {source_name}/{part.name}/{name}"
                                        )
                            if part.link:
                                target_meta.unlink_part(part)
            return writer.finish()

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def _plan_metadata_objects(
        self,
        data: bytes,
        file_name: str,
        remote_path: str,
        src_storage: dict,
        src_prefix: str | None,
        dst_storage: dict,
        dst_prefix: str,
        entries: EntryIndex,
        result: BackupCopyResult,
        *,
        source_data_encryption: dict | None = None,
        src_path_override: str | None = None,
        preserve_encryption: bool = False,
    ) -> bytes:
        """Plan referenced objects and rewrite their destination keys."""
        metadata = _parse_metadata_file(
            data, file_name, remote_path, export=self._reencrypt
        )
        if metadata is None:
            return data
        dst_keys = []
        for obj in metadata.objects:
            with self._planning_step(result, f"{remote_path}:{file_name}:{obj.key}"):
                entry = _cloud_storage_copy_entry(
                    src_storage,
                    src_prefix,
                    dst_storage,
                    dst_prefix,
                    obj,
                    metadata.full_object_keys,
                    encrypt=self._encrypt_cloud_storage_data
                    and not preserve_encryption,
                    data_encryption=(
                        self._cloud_storage_data_encryption
                        if self._encrypt_cloud_storage_data and not preserve_encryption
                        else source_data_encryption
                    ),
                    src_path_override=src_path_override,
                )
                _add_cloud_storage_copy_entry(entries, entry)
                dst_keys.append(entry.dst_path)
        # An incomplete file must not be rewritten with a shortened object list.
        # Collected planning errors keep the backup FAILED until a successful retry.
        return (
            replace_object_keys(data, dst_keys)
            if metadata.full_object_keys and len(dst_keys) == len(metadata.objects)
            else data
        )

    def _cloud_storage_part_fingerprints(
        self,
        backup: BackupMetadata,
        layout: BackupLayout | None = None,
        metadata_name: str | None = None,
    ) -> _CloudPartFingerprints:
        """Keep original object identity across freeze metadata changes and later copies."""
        if self._source_cloud_fingerprints is None:
            self._source_cloud_fingerprints = TemporaryDiskIndex()
        index = self._source_cloud_fingerprints
        fingerprints = _CloudPartFingerprints(index, backup.name)
        complete = json.dumps(backup.name)
        if index.contains(complete):
            return fingerprints
        with index.importing():
            for table in backup.get_tables():
                for name, raw in table.raw_metadata["parts"].items():
                    if raw.get("cloud_storage_fingerprint"):
                        part = PartMetadata.load(table.database, table.name, name, raw)
                        if fingerprint := self._usable_cloud_fingerprint(
                            part.cloud_storage_fingerprint
                        ):
                            fingerprints.put(part.logical_identity, fingerprint)
            tables = CloudArchiveTables.from_backup(backup)
            for disk in backup.cloud_storage.disks:
                for identity, fingerprint in self._disk_part_fingerprints(
                    backup,
                    layout or self._layout,
                    metadata_name or backup.get_sanitized_name(),
                    disk,
                    partial(self._cloud_part_to_hash, backup, tables.for_disk(disk)),
                ):
                    fingerprints.put(identity, fingerprint)
            index.put(complete, b"")
        return fingerprints

    def _cloud_part_to_hash(
        self,
        backup: BackupMetadata,
        identify: Callable[[str, str], tuple[str, str, str] | None],
        archive: str,
        name: str,
    ) -> tuple[str, str, str] | None:
        identity = identify(archive, name)
        part = backup.find_part(*identity) if identity else None
        if (
            part
            and not part.link
            and not self._usable_cloud_fingerprint(part.cloud_storage_fingerprint)
        ):
            return identity
        return None

    def _usable_cloud_fingerprint(self, fingerprint: str | None) -> str | None:
        if any(
            self._copy_config["cloud_storage"]["source"].get(key) is not None
            for key in ("endpoint_url", "bucket", "path")
        ):
            return None
        return fingerprint if fingerprint and fingerprint.startswith("v2:") else None

    def _disk_part_fingerprints(
        self,
        backup: BackupMetadata | CloudStorageBackup,
        layout: BackupLayout,
        metadata_name: str,
        disk: str,
        identify: Callable[[str, str], tuple[str, str, str] | None],
    ) -> Iterator[tuple[tuple[str, str, str], str]]:
        sums = TemporaryDiskIndex()
        seen_files = TemporaryDiskIndex()
        for archive in layout.list_cloud_storage_metadata_archives(
            metadata_name,
            disk,
            backup.cloud_storage.compressed,
            "all",
        ):
            try:
                source_files = layout.download_cloud_storage_metadata_archive(
                    backup, archive
                )

                def metadata_files(
                    archive_files: TemporaryMetadataArchive,
                ) -> Iterator[tuple[str, bytes]]:
                    continuation = None
                    while True:
                        batch, continuation = archive_files.read_batch(
                            continuation, include_empty=True
                        )
                        yield from batch
                        if continuation is None:
                            break

                for name, data in metadata_files(source_files):
                    identity = identify(archive, name)
                    if identity is None:
                        continue
                    key = json.dumps(identity)
                    previous = sums.get(key)
                    if previous == b"":
                        continue
                    filename = name.split(identity[2] + "/", 1)[1]
                    if (
                        seen_files.put_if_absent(json.dumps((*identity, filename)), b"")
                        is not None
                    ):
                        sums.put(key, b"")
                        continue
                    if not data or os.path.basename(name) == FROZEN_METADATA_FNAME:
                        continue
                    try:
                        reference = self._cloud_file_reference(
                            backup, disk, filename, data
                        )
                    except ClickhouseBackupError:
                        reference = None
                    if reference is None:
                        sums.put(key, b"")
                        continue
                    record = json.dumps(reference, separators=(",", ":")).encode()
                    digest = hashlib.sha256(record).digest()
                    total = int.from_bytes(previous or b"", "big") + int.from_bytes(
                        digest, "big"
                    )
                    sums.put(key, (total % (1 << 256)).to_bytes(32, "big"))
            except Exception as error:
                if is_broken_executor(error) or isinstance(error, sqlite3.Error):
                    raise
                # The normal planner reports unreadable archives and handles keep-going.
                return

        after = 0
        while batch := sums.read_batch(after, 1024):
            for after, key, digest in batch:
                if digest:
                    database, table, part_name = json.loads(key)
                    yield (database, table, part_name), "v2:" + digest.hex()

    def _cloud_file_reference(
        self,
        backup: BackupMetadata | CloudStorageBackup,
        disk: str,
        filename: str,
        data: bytes,
    ) -> tuple | None:
        metadata = parse_object_storage_metadata(data)
        if metadata.inline_data:
            return None
        storage, prefix, override = (
            (
                self._storage,
                self._layout.get_cloud_storage_data_path(backup.name, disk),
                None,
            )
            if backup.cloud_storage.data_copied
            else self._get_source_cloud_storage(backup, disk)
        )
        objects = tuple(
            (
                storage_id(storage),
                _cloud_storage_object_paths(
                    obj, metadata.full_object_keys, prefix, override
                )[0],
                obj.size,
            )
            for obj in metadata.objects
        )
        return filename, objects

    def _remember_cloud_storage_parts(self, backup: BackupMetadata) -> None:
        if backup.state != BackupState.CREATED or not backup.cloud_storage.source:
            return
        storage, prefix = self._get_target_cloud_storage()
        source = backup.cloud_storage.source
        if (
            normalize_s3_endpoint(source.get("endpoint_url"))
            != normalize_s3_endpoint(storage["credentials"]["endpoint_url"])
            or source["bucket"] != storage["credentials"]["bucket"]
            or _key(source["path"]).rstrip("/") != os.path.join(prefix, backup.name)
        ):
            return
        for part in backup.get_parts():
            fingerprint = part.cloud_storage_fingerprint
            if not part.link and fingerprint and fingerprint.startswith("v2:"):
                self._cloud_storage_parts.setdefault(
                    _cloud_part_reuse_key(
                        part,
                        backup.get_table(part.database, part.table).uuid,
                        fingerprint,
                        backup.cloud_storage.data_encryption,
                    ),
                    _CloudPartOwner(
                        part.resolve_stored_reference(backup.name),
                        part.checksum,
                    ),
                )

    def _link_cloud_storage_parts(
        self,
        backup: BackupMetadata,
        target: BackupMetadata,
        layout: BackupLayout,
        metadata_name: str,
    ) -> None:
        references = self._cloud_storage_part_fingerprints(
            backup, layout, metadata_name
        )
        for part in backup.get_parts():
            identity = part.logical_identity
            fingerprint = references.get(identity)
            if fingerprint is None:
                continue
            target.set_cloud_storage_fingerprint(part, fingerprint)
            owner = self._cloud_storage_parts.get(
                _cloud_part_reuse_key(
                    part,
                    backup.get_table(part.database, part.table).uuid,
                    fingerprint,
                    self._target_data_encryption,
                )
            )
            if owner and owner.reference.owner != backup.name:
                target.link_part(
                    part,
                    owner.reference.owner,
                    owner.reference.name,
                    checksum=owner.checksum,
                )
                logging.debug(
                    "Cloud part reuse: backup={}, part={}/{}/{}, owner={}, stored_part={}",
                    backup.name,
                    *part.logical_identity,
                    owner.reference.owner,
                    owner.reference.name,
                )
            else:
                logging.debug(
                    "Cloud part copy required: backup={}, part={}/{}/{}, reason={}",
                    backup.name,
                    *part.logical_identity,
                    ("same_backup" if owner else "no_compatible_owner"),
                )

    # pylint: disable=too-many-locals,too-many-statements
    def _plan_cloud_storage_objects(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
    ) -> None:
        """
        Plan copying of objects storing data of object storage disks.

        Read object references from ClickHouse disk metadata archives to avoid bloating
        backup_struct.json with per-part object lists.
        Objects of the backup are copied under "<target path>/<backup name>/" keeping keys relative
        to the disk key prefix. Metadata files with full object keys are rewritten to reference
        the copied objects. Other disk metadata is copied as is from the copy context, where the
        scope "files" copies it, unless it failed to be planned: it could overwrite rewritten disk
        metadata uploaded by an earlier run. Without the scope "files", disk metadata is also read
        from the copy context, so the source storage is not accessed.
        """
        target_storage, target_path = self._get_target_cloud_storage()
        dst_prefix = os.path.join(target_path, backup.name)
        source_name = os.path.join(backup.name, source_dir(backup))
        layout, storage, name = (
            (self._layout, self._storage, backup.get_sanitized_name())
            if CopyScope.FILES in self._scopes
            else (self._target_layout, self._target_storage, source_name)
        )
        disks_dir = _key(os.path.join(layout.get_backup_path(name), "disks"))
        source_disks_dir = os.path.join(
            self._target_layout.get_backup_path(source_name), "disks"
        )
        dst_dir = os.path.join(
            self._target_layout.get_cloud_storage_path(backup.name),
            "disks",
        )
        sizes = self._get_source_backup_files(name, layout, storage)

        tables = CloudArchiveTables.from_backup(backup)
        legacy_disks = set()
        if not self._raw_export(backup):
            self._link_cloud_storage_parts(backup, target_meta, layout, name)
        entries: EntryIndex = EntryIndex()
        for disk_name in backup.cloud_storage.disks:
            with self._planning_step(result, disk_name):
                identify = tables.for_disk(disk_name)
                source_location: tuple[dict, str | None, str | None] | None = None
                missing_parts = {
                    part.logical_identity
                    for part in backup.get_parts()
                    if part.disk_name == disk_name and not part.link
                }
                has_links = any(
                    part.link and part.disk_name == disk_name
                    for part in backup.get_parts()
                )
                if self._reencrypt and missing_parts:
                    source_location = self._get_source_cloud_storage(backup, disk_name)
                    src_storage, src_prefix, override = source_location
                    source_prefix = src_prefix if override is None else override
                    if source_prefix is not None and _locations_overlap(
                        src_storage, source_prefix, target_storage, dst_prefix
                    ):
                        raise ClickhouseBackupError(
                            "Target cloud prefix overlaps the source disk"
                        )
                paths = layout.list_cloud_storage_metadata_archives(
                    name, disk_name, backup.cloud_storage.compressed, "all"
                )
                planned_members = TemporaryDiskIndex() if self._reencrypt else None
                for remote_path in paths:
                    with self._planning_step(result, remote_path):
                        errors = len(result.errors)
                        relative_path = _key(remote_path)[len(disks_dir) + 1 :]
                        dst_path = os.path.join(dst_dir, relative_path)
                        if "/" not in relative_path:
                            legacy_disks.add(disk_name)
                        source_files = layout.download_cloud_storage_metadata_archive(
                            backup, remote_path
                        )
                        with closing(MetadataArchiveWriter()) as writer:
                            rewritten = has_links
                            continuation = None
                            while True:
                                batch, continuation = source_files.read_batch(
                                    continuation
                                )
                                for file_name, data in batch:
                                    if planned_members is not None:
                                        _validate_relative_key(file_name)
                                        planned_members.put(file_name, b"")
                                    identity = identify(remote_path, file_name)
                                    if (
                                        identity
                                        and os.path.basename(file_name)
                                        != FROZEN_METADATA_FNAME
                                    ):
                                        missing_parts.discard(identity)
                                    part = (
                                        backup.find_part(*identity)
                                        if identity
                                        else None
                                    )
                                    stored_part = (
                                        target_meta.find_part(*part.logical_identity)
                                        if part
                                        else None
                                    )
                                    if stored_part and stored_part.link:
                                        rewritten = True
                                        continue
                                    if (
                                        os.path.basename(file_name)
                                        == FROZEN_METADATA_FNAME
                                    ):
                                        writer.append((file_name, data))
                                        continue
                                    rewritten_data = data
                                    with self._planning_step(
                                        result, f"{remote_path}:{file_name}"
                                    ):
                                        if source_location is None:
                                            source_location = (
                                                self._get_source_cloud_storage(
                                                    backup, disk_name
                                                )
                                            )
                                        src_storage, src_prefix, src_path_override = (
                                            source_location
                                        )
                                        rewritten_data = self._plan_metadata_objects(
                                            data,
                                            file_name,
                                            remote_path,
                                            src_storage,
                                            src_prefix,
                                            target_storage,
                                            dst_prefix,
                                            entries,
                                            result,
                                            source_data_encryption=backup.cloud_storage.data_encryption,
                                            src_path_override=src_path_override,
                                        )
                                        if rewritten_data != data:
                                            rewritten = True
                                    writer.append((file_name, rewritten_data))
                                if continuation is None:
                                    break
                            files = writer.finish()
                        if rewritten or (
                            self._reencrypt and len(result.errors) == errors
                        ):
                            if files.count_files():
                                plan.rewritten_cloud_storage_metadata.append(
                                    _RewrittenTarball(dst_path, files)
                                )
                        elif len(result.errors) == errors:
                            size = _listed_size(sizes, f"disks/{relative_path}")
                            if size is None:
                                raise KeyError(f"disks/{relative_path}")
                            plan.entries.append(
                                CopyEntry(
                                    self._target_storage,
                                    self._target_storage,
                                    os.path.join(source_disks_dir, relative_path),
                                    dst_path,
                                    size,
                                    size,
                                )
                            )

                if planned_members is not None:
                    self._validate_cloud_members(backup, disk_name, planned_members)

                if missing_parts:
                    raise ClickhouseBackupError(
                        f"Missing disk metadata for cloud parts in backup {backup.name}: {sorted(missing_parts)}"
                    )

        for archive in self._plan_linked_cloud_parts(
            backup, target_meta, entries, result, legacy_disks
        ):
            plan.add_metadata(archive)
        plan.entries.extend_index(entries)

    def _plan_linked_cloud_parts(
        self,
        backup: BackupMetadata,
        target_meta: BackupMetadata,
        entries: EntryIndex,
        result: BackupCopyResult,
        legacy_disks: set[str],
    ) -> Iterator[_RewrittenTarball]:
        """Read each owner's disk once and emit one archive for each destination."""
        groups: dict[tuple[str, str], list[PartMetadata]] = {}
        for part in backup.get_parts():
            if not part.link or part.disk_name not in backup.cloud_storage.disks:
                continue
            stored = target_meta.find_part(*part.logical_identity)
            if (
                stored
                and not self._raw_export(backup)
                and self._cloud_part_is_in_target(stored)
            ):
                continue
            logging.debug(
                "Cloud part materialization: backup={}, part={}/{}/{}, source_owner={}, "
                "reason=no_usable_target_owner",
                backup.name,
                *part.logical_identity,
                part.link,
            )
            groups.setdefault((part.link, part.disk_name), []).append(part)
        if not groups:
            return

        # A disk-wide source archive can contain many target tables. Spool their
        # entries in a private temporary database so only one TAR writer stays open.
        with closing(sqlite3.connect("")) as spool:
            spool.execute(
                "CREATE TABLE files (destination TEXT, part_id INTEGER, name TEXT, data BLOB)"
            )
            spool.execute("CREATE TABLE complete (part_id INTEGER PRIMARY KEY)")
            spool.execute("CREATE INDEX by_destination ON files (destination)")
            legacy_tables = (
                CloudArchiveTables.from_backup(target_meta) if legacy_disks else None
            )
            for (owner, disk), parts in groups.items():
                with self._planning_step(result, f"{owner}/{disk}"):
                    source = self._cloud_part_source(backup, owner, disk, parts)
                    self._spool_materialized_cloud_files(
                        source,
                        parts,
                        target_meta,
                        entries,
                        result,
                        (
                            legacy_tables.for_disk(disk)
                            if legacy_tables and disk in legacy_disks
                            else None
                        ),
                        spool,
                    )
            rows_by_destination = spool.execute(
                "SELECT destination, name, data FROM files JOIN complete USING (part_id) "
                "ORDER BY destination, files.rowid"
            )
            for destination, members in groupby(
                rows_by_destination, key=lambda row: row[0]
            ):
                with closing(MetadataArchiveWriter()) as writer:
                    for _, name, data in members:
                        writer.append((name, data))
                    yield _RewrittenTarball(destination, writer.finish())

    def _cloud_part_is_in_target(self, part: PartMetadata) -> bool:
        if not part.link or not self._is_link_valid_in_target(part):
            return False
        owner = self._target_backups[part.link]
        assert owner is not None
        stored = owner.find_part(part.database, part.table, part.deduplicated_part_name)
        return bool(
            stored
            and owner.cloud_storage.data_encryption == self._target_data_encryption
            and stored.disk_name == part.disk_name
            and part.disk_name in owner.cloud_storage.disks
            and (owner.cloud_storage.data_copied or owner.cloud_storage.source)
        )

    def _cloud_part_source(
        self, backup: BackupMetadata, owner: str, disk: str, parts: list[PartMetadata]
    ) -> _CloudPartSource:
        record = (
            self._staged_cloud_owner(owner)
            if CopyScope.FILES not in self._scopes
            else None
        )
        if record is not None:
            source: BackupMetadata | CloudStorageBackup | None = CloudStorageBackup(
                owner, CloudStorageMetadata.load(record["cloud_storage"])
            )
            layout = self._target_layout
            metadata_name = self._owner_stage_name(backup, owner)
        else:
            source = self._layout.get_backup(owner)
            layout = self._layout
            metadata_name = sanitize_backup_name(owner)
        if source is None or not (
            source.cloud_storage.data_copied or source.cloud_storage.source
        ):
            raise ClickhouseBackupError(
                f'Backup "{owner}" holding cloud storage data is missing or holds no copied data'
            )
        if source.cloud_storage.data_encryption != backup.cloud_storage.data_encryption:
            raise ClickhouseBackupError(
                "Cloud owner and child encryption metadata differ"
            )
        source_prefix: str | None
        if source.cloud_storage.data_copied:
            storage = self._target_storage if record is not None else self._storage
            source_prefix = (
                record["data_paths"][disk]
                if record is not None
                else self._layout.get_cloud_storage_data_path(source.name, disk)
            )
            path_override = (
                os.path.join(
                    self._target_layout.get_backup_path(metadata_name),
                    "cloud_storage",
                    disk,
                )
                if record is not None
                else None
            )
        else:
            storage, source_prefix, path_override = self._get_source_cloud_storage(
                source, disk
            )
        fingerprints: _CloudPartFingerprints | dict[tuple[str, str, str], str]
        identify: Callable[[str, str], tuple[str, str, str] | None]
        if record is None:
            assert isinstance(source, BackupMetadata)
            identify = CloudArchiveTables.from_backup(source).for_disk(disk)
            fingerprints = self._cloud_storage_part_fingerprints(
                source, layout, metadata_name
            )
        else:
            identify = CloudArchiveTables(record["tables"]).for_disk(disk)
            fingerprints = self._staged_owner_fingerprints(
                source, record, metadata_name, disk, parts, identify
            )
        return _CloudPartSource(
            source,
            layout,
            metadata_name,
            storage,
            source_prefix,
            path_override,
            identify,
            fingerprints,
        )

    def _staged_owner_fingerprints(
        self,
        source: CloudStorageBackup | BackupMetadata,
        record: SourceOwner,
        metadata_name: str,
        disk: str,
        parts: list[PartMetadata],
        identify: Callable[[str, str], tuple[str, str, str] | None],
    ) -> dict[tuple[str, str, str], str]:
        """Use the original identity for staged bytes. External references use this run's source overrides."""
        wanted = {p.stored_identity for p in parts}
        fingerprints = {
            (db, table, name): value
            for db, table, name, value in record["fingerprints"]
            if (db, table, name) in wanted
            and (
                source.cloud_storage.data_copied
                or self._usable_cloud_fingerprint(value)
            )
        }
        missing = wanted.difference(fingerprints)
        if source.cloud_storage.data_copied or not missing:
            return fingerprints

        def identify_missing(archive: str, name: str) -> tuple[str, str, str] | None:
            identity = identify(archive, name)
            return identity if identity in missing else None

        fingerprints.update(
            self._disk_part_fingerprints(
                source, self._target_layout, metadata_name, disk, identify_missing
            )
        )
        return fingerprints

    def _spool_materialized_cloud_files(
        self,
        source: _CloudPartSource,
        parts: list[PartMetadata],
        target: BackupMetadata,
        entries: EntryIndex,
        result: BackupCopyResult,
        identify_legacy: Callable[[str, str], tuple[str, str, str] | None] | None,
        spool: sqlite3.Connection,
    ) -> None:
        """Rewrite each selected member for all child names that reference it."""
        disk = parts[0].disk_name
        aliases: dict[tuple[str, str, str], list[PartMetadata]] = {}
        for part in parts:
            with self._planning_step(result, f"{source.backup.name}/{part.name}"):
                if isinstance(source.backup, BackupMetadata):
                    original = source.backup.find_part(*part.stored_identity)
                    if (
                        original is None
                        or original.link
                        or original.checksum != part.checksum
                        or original.disk_name != disk
                    ):
                        raise ClickhouseBackupError(
                            f'Cloud storage part "{part.deduplicated_part_name}" is missing or differs in backup "{source.backup.name}"'
                        )
                aliases.setdefault(part.stored_identity, []).append(part)

        tables = {(db, table) for db, table, _ in aliases}
        root = self._target_layout.get_cloud_storage_path(target.name)
        destinations = {
            (db, table): cloud_storage_metadata_archive_path(
                root,
                None if identify_legacy else db,
                None if identify_legacy else table,
                disk,
                target.cloud_storage.compressed,
            )
            for db, table in tables
        }
        target_storage, prefix = self._get_target_cloud_storage()
        staged_encrypted = (
            self._reencrypt
            and source.layout is self._target_layout
            and source.backup.cloud_storage.data_copied
        )
        planned_members = TemporaryDiskIndex() if self._reencrypt else None
        found = set()
        failed: set[tuple[str, str, str]] = set()
        for archive, identity, name, data in self._cloud_owner_archive_entries(
            source,
            disk,
            [target.get_table(db, table) for db, table in sorted(tables)],
            result,
            failed,
        ):
            if identity not in aliases:
                continue
            if planned_members is not None:
                planned_members.put(name, b"")
            errors = len(result.errors)
            with self._planning_step(result, f"{archive}:{name}"):
                data = self._plan_metadata_objects(
                    data,
                    name,
                    archive,
                    source.storage,
                    source.prefix,
                    target_storage,
                    os.path.join(prefix, target.name),
                    entries,
                    result,
                    source_data_encryption=(
                        self._cloud_storage_data_encryption
                        if staged_encrypted
                        else source.backup.cloud_storage.data_encryption
                    ),
                    preserve_encryption=staged_encrypted,
                    src_path_override=source.path_override,
                )
                components = name.split("/")
                database, table_name, stored_name = identity
                index = components.index(stored_name)
                destination = destinations[(database, table_name)]
                for part in aliases[identity]:
                    components[index] = part.name
                    target_name = "/".join(components)
                    if (
                        identify_legacy
                        and identify_legacy(destination, target_name)
                        != part.logical_identity
                    ):
                        raise ClickhouseBackupError(
                            f'Cannot identify part "{part.name}" in disk archive "{destination}"'
                        )
                    spool.execute(
                        "INSERT INTO files VALUES (?, ?, ?, ?)",
                        (destination, id(part), target_name, data),
                    )
            if len(result.errors) != errors:
                failed.add(identity)
            elif os.path.basename(name) != FROZEN_METADATA_FNAME:
                found.add(identity)
        if planned_members is not None:
            self._validate_cloud_members(target, disk, planned_members, parts)
        for identity, linked_parts in aliases.items():
            if identity in failed:
                continue
            for part in linked_parts:
                with self._planning_step(result, f"{source.backup.name}/{part.name}"):
                    if identity not in found:
                        raise ClickhouseBackupError(
                            f'Metadata of cloud storage part "{identity[2]}" is missing in backup "{source.backup.name}"'
                        )
                    fingerprint = source.fingerprints.get(identity)
                    if fingerprint:
                        target.set_cloud_storage_fingerprint(part, fingerprint)
                    target.unlink_part(part)
                    # A later member can fail after valid rows for this part reached the spool.
                    # Only complete parts enter the output TAR in keep-going mode.
                    spool.execute("INSERT INTO complete VALUES (?)", (id(part),))

    def _cloud_owner_archive_entries(
        self,
        source: _CloudPartSource,
        disk: str,
        tables: list[TableMetadata],
        result: BackupCopyResult,
        failed: set[tuple[str, str, str]],
    ) -> Iterator[tuple[str, tuple[str, str, str], str, bytes]]:
        """Read each matching table archive or the owner's single disk-wide archive."""
        for archive in source.layout.list_cloud_storage_metadata_archives(
            source.metadata_name,
            disk,
            source.backup.cloud_storage.compressed,
            tables,
        ):
            seen = set()
            with self._planning_step(result, archive):
                source_files = source.layout.download_cloud_storage_metadata_archive(
                    source.backup, archive
                )
                continuation = None
                while True:
                    batch, continuation = source_files.read_batch(continuation)
                    for name, data in batch:
                        identity = source.identify(archive, name)
                        if identity is not None:
                            seen.add(identity)
                            yield archive, identity, name, data
                    if continuation is None:
                        break
                continue
            # Discard earlier members if the remaining TAR data could not be read.
            failed.update(seen)

    @staticmethod
    def _validate_cloud_members(
        backup: BackupMetadata,
        disk: str,
        files: TemporaryDiskIndex,
        selected: list[PartMetadata] | None = None,
    ) -> None:
        """Check each file at the physical owner's part name."""
        for part in selected if selected is not None else backup.get_parts():
            if part.disk_name != disk or (selected is None and part.link):
                continue
            table = backup.get_table(part.database, part.table)
            paths = cloud_table_paths(table)
            expected = set(part.files) - {FROZEN_METADATA_FNAME}
            if not any(
                all(
                    files.contains(f"{path}/{part.deduplicated_part_name}/{name}")
                    for name in expected
                )
                for path in paths
            ):
                raise ClickhouseBackupError(
                    f"Missing cloud metadata of {table.database}.{table.name}/{disk}/{part.name}"
                )

    def _get_target_cloud_storage(self) -> tuple[dict, str]:
        """
        Return storage config and path where objects of object storage disks are copied to.
        """
        conf = self._copy_config["cloud_storage"]["target"]
        if not conf.get("bucket"):
            raise ConfigurationError(
                "Backup contains data on object storage disks, the bucket to copy it to must be set "
                '(option --target-cloud-storage-bucket or "copy.cloud_storage.target.bucket" config option)'
            )

        credentials = self._target_storage["credentials"]
        endpoint_url = conf.get("endpoint_url") or credentials["endpoint_url"]
        aws_config_file = credentials.get("aws_config_file")
        if conf.get("access_key_id"):
            credentials = conf
            aws_config_file = None

        storage = make_storage_config(
            self._target_storage,
            endpoint_url=endpoint_url,
            bucket=conf["bucket"],
            access_key_id=credentials.get("access_key_id"),
            secret_access_key=credentials.get("secret_access_key"),
            aws_config_file=aws_config_file,
        )
        return storage, _key(conf.get("path") or "").rstrip("/")

    def _get_source_cloud_storage(
        self, backup: BackupMetadata | CloudStorageBackup, disk_name: str
    ) -> tuple[dict, str | None, str | None]:
        """
        Return storage config, original key prefix (None if unknown), and optional path override.
        """
        conf = self._copy_config["cloud_storage"]["source"]
        disk_location = self._get_disk_location(disk_name)
        if backup.cloud_storage.source:
            # Data was copied out of the disk by previous copying of the backup.
            source = backup.cloud_storage.source
            endpoint_url = conf.get("endpoint_url")
            if not endpoint_url:
                # Metadata is not authenticated. Only use an endpoint from trusted config.
                trusted_endpoints = [self._storage["credentials"]["endpoint_url"]]
                if disk_location:
                    trusted_endpoints.append(disk_location[0])
                stored_endpoint = normalize_s3_endpoint(source.get("endpoint_url"))
                for endpoint in trusted_endpoints:
                    if normalize_s3_endpoint(endpoint) == stored_endpoint:
                        endpoint_url = endpoint
                        break
                else:
                    raise ConfigurationError(
                        "Cloud storage source endpoint in backup metadata does not match "
                        "a configured storage or disk endpoint; set "
                        '"copy.cloud_storage.source.endpoint_url" explicitly'
                    )
            bucket, path = source["bucket"], source["path"]
        elif disk_location:
            endpoint_url, bucket, path = disk_location
        elif conf.get("bucket"):
            endpoint_url = self._storage["credentials"]["endpoint_url"]
            bucket, path = conf["bucket"], None
        else:
            raise ConfigurationError(
                f'Failed to determine location of data of object storage disk "{disk_name}" from ClickHouse config, '
                "set it explicitly (options --cloud-storage-source-bucket, --cloud-storage-source-path "
                'or "copy.cloud_storage.source" config section)'
            )

        endpoint_url = conf.get("endpoint_url") or endpoint_url
        bucket = conf.get("bucket") or bucket

        aws_config_file = None
        if conf.get("access_key_id"):
            credentials = (conf["access_key_id"], conf.get("secret_access_key"))
        else:
            disk_keys = self._get_disk_credentials(disk_name)
            if disk_keys is None:
                aws_config_file = self._storage["credentials"].get("aws_config_file")
            credentials = disk_keys or (
                self._storage["credentials"]["access_key_id"],
                self._storage["credentials"]["secret_access_key"],
            )

        storage = make_storage_config(
            self._storage,
            endpoint_url=endpoint_url,
            bucket=bucket,
            access_key_id=credentials[0],
            secret_access_key=credentials[1],
            aws_config_file=aws_config_file,
        )
        return (
            storage,
            _key(path).rstrip("/") if path is not None else None,
            _key(conf["path"]).rstrip("/") if conf.get("path") is not None else None,
        )

    def _get_disk_config(self, disk_name: str) -> dict | None:
        try:
            disks = self._ch_config.config.get("storage_configuration", {}).get(
                "disks", {}
            )
        except OSError as e:
            logging.debug(f"Failed to load ClickHouse config: {e}")
            return None
        return disks.get(disk_name) if disks else None

    def _get_disk_location(self, disk_name: str) -> tuple[str, str, str] | None:
        """
        Return endpoint URL, bucket and key prefix of the object storage disk from ClickHouse config.
        Support path-style and S3 virtual-host endpoints.
        """
        return get_s3_disk_location(self._get_disk_config(disk_name) or {})

    def _get_disk_credentials(self, disk_name: str) -> tuple[str, str] | None:
        disk_config = self._get_disk_config(disk_name) or {}
        access_key_id = disk_config.get("access_key_id")
        secret_access_key = disk_config.get("secret_access_key")
        if isinstance(access_key_id, str) and isinstance(secret_access_key, str):
            return access_key_id, secret_access_key
        return None

    def _leave_out_confirmed_objects(
        self,
        backup: BackupMetadata,
        plan: _CopyPlan,
        result: BackupCopyResult,
    ) -> None:
        """
        Leave out objects of each scope copied by previous runs.

        A matching size alone does not prove that an existing object belongs to this copy,
        and a record of the copy context alone does not prove that the object was not
        deleted since then, e.g. by a failed or partial delete. Only objects with both
        are left out. Without resuming, only scopes that are not copied by this run are checked.
        """
        context = self._copy_context
        assert context is not None
        if not context.has_records():
            return
        listing = self._list_target_objects(backup, plan)

        def pending(
            entry: CopyEntry, *, check_bytes: bool, sizes: TemporaryDiskIndex = listing
        ) -> bool:
            """Keep objects unless both their target size and journal record match."""
            blob = sizes.get(
                json.dumps([storage_id(entry.dst_storage), _key(entry.dst_path)])
            )
            return (
                blob is None
                or int(blob) != entry.dst_size
                or not context.is_recorded(entry)
                or (
                    check_bytes
                    and (
                        entry.encrypt
                        or entry.decrypt
                        or not self._same_raw_object(
                            entry.src_path,
                            entry.dst_path,
                            entry.src_storage,
                            entry.dst_storage,
                        )
                    )
                )
            )

        for scope, scope_plan in plan.items():
            if scope in self._scopes and not self._copy_config["resume"]:
                continue
            check_bytes = (
                scope == CopyScope.FILES
                and scope in self._scopes
                and backup.local_data_encryption is None
                and backup.copy_encryption is None
                and not backup.files_are_plaintext()
            )
            scope_plan.entries = scope_plan.entries.filtered(
                partial(pending, check_bytes=check_bytes)
            )
            scope_plan.rewritten_cloud_storage_metadata = [
                _RewrittenTarball(path, files)
                for path, files in scope_plan.rewritten_cloud_storage_metadata
                if not context.is_archive_recorded(
                    self._target_storage,
                    path,
                    files,
                    _listed_size(
                        listing,
                        json.dumps([storage_id(self._target_storage), _key(path)]),
                    ),
                )
            ]
        del listing, pending
        context.forget()
        total = result.objects_total or 0
        result.objects_skipped = total - sum(
            plan[scope].count() for scope in self._scopes
        )
        logging.info(
            "Resuming copying of backup {}: {} of {} objects are confirmed and skipped",
            backup.name,
            result.objects_skipped,
            total,
        )

    def _copy_scope(
        self,
        scope: CopyScope,
        backup: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
        failed_before: bool,
    ) -> bool:
        """
        Copy objects of the scope. Return True if the scope is planned and copied completely.

        Objects that failed to copy are listed in the copy context. The list is replaced
        when objects fail and removed only once the scope succeeds, also when objects left
        by the failed run are confirmed copied.
        """
        context = self._copy_context
        assert context is not None
        errors = len(result.errors)
        copied = False
        with FailedObjects() as failures:
            try:
                self._copy_objects(backup, plan, result, failures)
                copied = True
            except Exception as e:
                if len(result.errors) == errors:
                    result.add_error(e, "copy")
                if not self._keep_going or is_broken_executor(e):
                    raise
            finally:
                if failures or (
                    copied and plan.planned and (plan.count() or failed_before)
                ):
                    context.save_failures(scope, failures)
        return plan.planned and len(result.errors) == errors

    # pylint: disable=too-many-locals,too-many-statements
    def _copy_objects(
        self,
        backup: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
        failures: FailedObjects,
    ) -> None:
        """
        Copy objects and upload rewritten metadata tarballs, recording them in the copy context.

        Objects that failed to copy are added to failures.
        """
        context = self._copy_context
        assert context is not None
        errors = len(result.errors)
        total_size = 0
        continuation = None
        while True:
            batch, continuation = plan.entries.read_batch(continuation, limit=128)
            total_size += sum(entry.size for entry in batch)
            if continuation is None:
                break
        logging.info("Copying {} objects ({} bytes)", len(plan.entries), total_size)

        def completed(entry: CopyEntry) -> None:
            """Count the copied object and record it in the copy context."""
            result.completed(entry.size)
            context.record(entry)
            context.flush()

        def failed(entry: CopyEntry, error: BaseException) -> None:
            """Report the object that failed to copy."""
            result.add_error(
                error,
                "copy",
                source=entry.src_path,
                target=entry.dst_path,
                object_failed=True,
            )
            failures.append(entry, f"{type(error).__name__}: {error}")

        uploaded_archives: list[_RewrittenTarball] = []

        def uploaded(remote_path: str, files: MetadataFiles) -> None:
            """Count the uploaded tarball and keep it to be recorded in the copy context."""
            result.completed()
            uploaded_archives.append(_RewrittenTarball(remote_path, files))

        try:
            self._target_layout.copy_objects(
                self._resolve_copy_mode(plan.entries, result, on_error=failed),
                keep_going=self._keep_going,
                source_encryption=self._source_encryption,
                callback=completed,
                on_error=failed,
            )
            self._upload_rewritten_metadata(backup, plan, result, uploaded)
        except (Exception, TerminatingSignal) as e:
            # Submission can fail after other uploads have already started. Wait before
            # publishing FAILED and releasing the locks, preserving the original error.
            if len(result.errors) == errors:
                result.add_error(e, "copy")
            try:
                self._target_layout.wait(keep_going=True)
            except (Exception, TerminatingSignal) as drain_error:
                result.add_error(drain_error, "wait")
                logging.exception("Failed to drain pending copy operations")
                if not isinstance(drain_error, Exception):
                    raise
                if is_broken_executor(drain_error):
                    raise e from drain_error
            finally:
                context.flush(force=True)
            raise
        try:
            self._target_layout.wait(keep_going=self._keep_going)
            self._record_archives(backup, uploaded_archives)
        except BaseException:
            context.flush(force=True)
            raise
        context.flush(force=True, required=self._reencrypt)
        if len(result.errors) > errors:
            raise ClickhouseBackupError(
                f"Failed to copy backup {backup.name}: {len(result.errors)} error(s), "
                f"{result.objects_failed} object transfer(s) failed"
            )

    def _upload_rewritten_metadata(
        self,
        backup: BackupMetadata,
        plan: _ScopePlan,
        result: BackupCopyResult,
        uploaded: Callable,
    ) -> None:
        """Schedule metadata uploads after object copies, waiting every 256 archives."""
        for index, (remote_path, files) in enumerate(
            plan.rewritten_cloud_storage_metadata, 1
        ):
            errors_before_upload = len(result.errors)
            try:
                self._target_layout.upload_cloud_storage_metadata_files(
                    backup,
                    remote_path,
                    files,
                    callback=partial(uploaded, remote_path, files),
                    on_error=partial(
                        result.add_error,
                        stage="copy_metadata",
                        target=remote_path,
                        object_failed=True,
                    ),
                )
            except Exception as e:
                # Validation can fail before the upload registers its error callback.
                # Synchronous pipeline errors may already have called it.
                if len(result.errors) == errors_before_upload:
                    result.add_error(
                        e,
                        "copy_metadata",
                        target=remote_path,
                        object_failed=True,
                    )
                if not self._keep_going or is_broken_executor(e):
                    raise
            if index % 256 == 0:
                self._target_layout.wait(keep_going=self._keep_going)

    def _record_archives(
        self,
        backup: BackupMetadata,
        archives: list[_RewrittenTarball],
    ) -> None:
        """
        Record uploaded rewritten metadata tarballs in the copy context with their sizes in the target storage.

        Tarballs missing in the listing or uploaded when the listing fails are not recorded,
        so the next run uploads them again.
        """
        context = self._copy_context
        assert context is not None
        if not archives:
            return
        try:
            sizes = self._list(
                self._target_storage,
                _key(
                    os.path.join(
                        self._target_layout.get_cloud_storage_path(backup.name),
                        "disks",
                    )
                ),
            )
        except Exception as e:
            if is_broken_executor(e):
                raise
            logging.warning(
                "Failed to list disk metadata of backup {}: {}", backup.name, e
            )
            return
        for path, files in archives:
            size = _listed_size(sizes, _key(path))
            if size is not None:
                context.record_archive(self._target_storage, path, files, size)

    def _resolve_copy_mode(
        self,
        entries: CopyEntries,
        copy_result: BackupCopyResult | None = None,
        on_error: Callable[[CopyEntry, BaseException], None] | None = None,
    ) -> Iterator[CopyEntry]:
        """
        Mark objects that can be copied on the server side.

        Availability of server-side copy is checked by copying the first object of each pair
        of source and target buckets with the same credentials. Such objects are excluded from the result.
        """
        continuation = None
        while True:
            batch, continuation = entries.read_batch(continuation, limit=128)
            for entry in batch:
                if self._server_side_copy_mode == ServerSideCopyMode.DISABLED:
                    yield entry
                    continue
                try:
                    resolved = self._resolve_object_copy_mode(entry, copy_result)
                except Exception as e:
                    if (
                        self._server_side_copy_mode != ServerSideCopyMode.STRICT
                        or is_broken_executor(e)
                    ):
                        raise
                    if on_error is not None:
                        on_error(entry, e)
                    if not self._keep_going:
                        raise
                    continue
                if resolved is not None:
                    yield resolved
            if continuation is None:
                break

    def _resolve_object_copy_mode(
        self, entry: CopyEntry, copy_result: BackupCopyResult | None
    ) -> CopyEntry | None:
        """Resolve one object's mode, returning None when the probe already copied it."""
        if entry.encrypt or entry.decrypt:
            if self._server_side_copy_mode == ServerSideCopyMode.STRICT:
                raise StorageError(
                    "Transformed objects cannot be copied on the server side"
                )
            return entry._replace(server_side=False)

        pair = (storage_id(entry.src_storage), storage_id(entry.dst_storage))
        cache_key = (
            _storage_cache_key(entry.src_storage),
            _storage_cache_key(entry.dst_storage),
        )
        available = self._server_side_copy.get(cache_key)
        if available is None:
            available = False
            if server_side_copy_possible(entry.src_storage, entry.dst_storage):
                try:
                    available = self._engine(entry.dst_storage).try_copy_object(
                        entry.src_storage["credentials"]["bucket"],
                        entry.src_path,
                        entry.dst_path,
                    )
                except Exception as e:
                    if (
                        self._server_side_copy_mode == ServerSideCopyMode.STRICT
                        or is_broken_executor(e)
                    ):
                        raise
                    logging.warning(
                        "Server-side copy probe failed, using streamed copy: {}", e
                    )
                    # A failed probe does not establish that this pair cannot copy server-side.
                    return entry._replace(server_side=False)
            self._server_side_copy[cache_key] = available
            if available:
                if copy_result is not None:
                    copy_result.completed(entry.size)
                if self._copy_context is not None:
                    self._copy_context.record(entry)
                logging.info(
                    "Objects are copied on the server side from {} to {}",
                    *pair,
                )
                return None
            if self._server_side_copy_mode != ServerSideCopyMode.STRICT:
                logging.warning(
                    "Server-side copy from {} to {} is not available, objects are copied through ch-backup",
                    *pair,
                )

        if self._server_side_copy_mode == ServerSideCopyMode.STRICT and not available:
            raise StorageError(
                f"Server-side copy from {pair[0]} to {pair[1]} is not available"
            )
        return entry._replace(server_side=available)

    def _list_target_objects(
        self, backup: BackupMetadata, plan: _CopyPlan
    ) -> TemporaryDiskIndex:
        """
        Return sizes of objects of the copied backup in target storages.

        On failure nothing is returned, so all objects are copied again.
        """
        listing: TemporaryDiskIndex = TemporaryDiskIndex()
        listed = set()
        try:
            for storage, prefix in self._target_prefixes(backup, plan):
                key = (storage_id(storage), _key(prefix).rstrip("/"))
                if key in listed:
                    continue
                listed.add(key)
                continuation = None
                while True:
                    page, continuation = self._engine(storage).read_listing_page(
                        key[1], continuation
                    )
                    for path, size in page:
                        listing.put(
                            json.dumps([key[0], path]), str(size).encode("ascii")
                        )
                    if continuation is None:
                        break
        except Exception as e:
            if is_broken_executor(e):
                raise
            logging.warning(
                "Failed to list copied objects of backup {}, copying all objects: {}",
                backup.name,
                e,
            )
            listing.clear()
        return listing

    def _list(self, storage: dict, prefix: str) -> TemporaryDiskIndex:
        """Index a listing without retaining all keys in RAM."""
        listing: TemporaryDiskIndex = TemporaryDiskIndex()
        continuation = None
        while True:
            page, continuation = self._engine(storage).read_listing_page(
                prefix, continuation
            )
            for path, size in page:
                listing.put(path, str(size).encode("ascii"))
            if continuation is None:
                break
        return listing

    def _engine(self, storage: dict) -> PipeLineCompatibleStorageEngine:
        """Reuse a client for the same storage credentials and configuration."""
        key = _storage_cache_key(storage)
        if key not in self._engines:
            self._engines[key] = get_storage_engine(storage)
        return self._engines[key]


def _storage_cache_key(storage: dict) -> tuple:
    """Identify a storage client, including its credentials. Never log this key."""
    credentials = storage["credentials"]
    return (
        storage_id(storage),
        credentials.get("access_key_id"),
        credentials.get("secret_access_key"),
        credentials.get("aws_config_file") or None,
        json.dumps(
            {
                name: storage.get(name, {})
                for name in (
                    "boto_config",
                    "module_config",
                    "proxy_resolver",
                    "_aws_config",
                )
            },
            sort_keys=True,
        ),
    )


def _parse_metadata_file(
    data: bytes, file_name: str, remote_path: str, *, export: bool
) -> ObjectStorageMetadata | None:
    """Read the disk member and verify object references before releasing the source."""
    _validate_relative_key(file_name)
    if os.path.basename(file_name) == FROZEN_METADATA_FNAME:
        return None
    try:
        metadata = parse_object_storage_metadata(data)
    except ObjectStorageMetadataError as e:
        raise ClickhouseBackupError(
            f'Failed to parse metadata file "{file_name}" from "{remote_path}": {e}'
        ) from e

    if export:
        for obj in metadata.objects:
            _validate_relative_key(obj.key)
            if obj.size < 0:
                raise ClickhouseBackupError(
                    f'Invalid object size in "{remote_path}:{file_name}"'
                )
    return metadata


# pylint: disable=too-many-positional-arguments
def _cloud_storage_copy_entry(
    src_storage: dict,
    src_prefix: str | None,
    dst_storage: dict,
    dst_prefix: str,
    obj: StorageObject,
    full_object_key: bool,
    *,
    encrypt: bool = False,
    data_encryption: dict | None = None,
    src_path_override: str | None = None,
) -> CopyEntry:
    """
    Make copy entry for the object referenced from metadata file of object storage disk.
    Object is copied to the target prefix keeping its key relative to the disk key prefix.
    """
    src_path, relative_key = _cloud_storage_object_paths(
        obj, full_object_key, src_prefix, src_path_override
    )
    destination = os.path.join(dst_prefix, relative_key)
    if not _key(destination).startswith(_key(dst_prefix).rstrip("/") + "/"):
        raise ClickhouseBackupError(
            f'Copy destination "{destination}" escapes "{dst_prefix}"'
        )
    return CopyEntry(
        src_storage,
        dst_storage,
        src_path,
        destination,
        obj.size,
        (
            calc_encrypted_size_from_config(data_encryption, obj.size)
            if data_encryption is not None
            else obj.size
        ),
        encrypt=encrypt,
    )


def _cloud_storage_object_paths(
    obj: StorageObject,
    full_object_key: bool,
    src_prefix: str | None,
    src_path_override: str | None,
) -> tuple[str, str]:
    """Return the actual source key and its path relative to the copy destination."""
    _validate_relative_key(obj.key)
    if full_object_key:
        src_path = obj.key
        if src_prefix and obj.key.startswith(src_prefix + "/"):
            relative_key = obj.key[len(src_prefix) + 1 :]
        else:
            relative_key = obj.key
        if src_path_override is not None:
            if src_prefix is None:
                raise ConfigurationError(
                    f'Cannot apply source path override to full object key "{obj.key}": '
                    "original source prefix is unknown; provide the original ClickHouse disk configuration"
                )
            if src_prefix and not obj.key.startswith(src_prefix + "/"):
                raise ConfigurationError(
                    f'Cannot apply source path override to full object key "{obj.key}": '
                    f'key is outside original source prefix "{src_prefix}"'
                )
            src_path = os.path.join(src_path_override, relative_key)
    else:
        read_prefix = (
            src_path_override if src_path_override is not None else src_prefix or ""
        )
        src_path = os.path.join(read_prefix, obj.key)
        relative_key = obj.key

    _validate_relative_key(relative_key)
    return src_path, relative_key


def _locations_overlap(
    storage: dict, prefix: str, other_storage: dict, other_prefix: str
) -> bool:
    """Check whether two paths share a bucket and overlap on a key boundary."""
    if physical_storage_id(storage) != physical_storage_id(other_storage):
        return False
    first = _key(prefix).rstrip("/")
    second = _key(other_prefix).rstrip("/")
    return (
        not first
        or not second
        or first == second
        or first.startswith(second + "/")
        or second.startswith(first + "/")
    )


def _reserve_copy_destination(
    index: TemporaryDiskIndex, storage: dict, path: str
) -> None:
    """Require a single writer for each exported object."""
    key = json.dumps([storage_id(storage), _key(path)])
    if index.put_if_absent(key, b"") is not None:
        raise ClickhouseBackupError(f'Multiple export objects map to "{path}"')


def _validate_relative_key(key: str) -> None:
    """Reject unsafe relative paths without changing the identity of S3 keys."""
    if not key or key.startswith("/") or any(p in (".", "..") for p in key.split("/")):
        raise ClickhouseBackupError(f'Unsafe copy object key "{key}"')


def _add_cloud_storage_copy_entry(entries: EntryIndex, entry: CopyEntry) -> None:
    """Deduplicate object destinations and reject conflicting sources or sizes."""
    planned = entries.get_or_insert(entry.dst_path, entry)
    if (storage_id(planned.src_storage), planned.src_path, planned.size) != (
        storage_id(entry.src_storage),
        entry.src_path,
        entry.size,
    ):
        raise ClickhouseBackupError(
            f'Objects "{planned.src_path}" and "{entry.src_path}" can\'t be copied to the same location'
        )


def _check_backup_state(backup: BackupMetadata) -> None:
    if backup.state != BackupState.CREATED:
        raise ClickhouseBackupError(
            f'Backup {backup.name} is in the state "{backup.state.value}", '
            f'only backups in the state "{BackupState.CREATED.value}" can be copied'
        )


def _files_scope_required(backup_name: str) -> ClickhouseBackupError:
    """Return the error for copying of the scope "cloud_storage" before the scope "files"."""
    return ClickhouseBackupError(
        f"Source metadata of backup {backup_name} is not found in target storage, "
        'its scope "files" must be copied first'
    )


def _files_copied(backup: BackupMetadata) -> bool:
    """Check that the backup is an incomplete copy with the scope "files" completed."""
    return (
        backup.state in (BackupState.CREATING, BackupState.FAILED)
        and backup.copy_scopes.get(CopyScope.FILES) == CopyScopeStatus.COMPLETED
    )


def _ready_for_cloud_storage_copy(backup: BackupMetadata) -> bool:
    """Check that the scope "cloud_storage" of the copy is not completed and can be copied alone."""
    return (
        _files_copied(backup)
        and backup.cloud_storage.requires_source_bucket
        and backup.copy_scopes.get(CopyScope.CLOUD_STORAGE) != CopyScopeStatus.COMPLETED
    )


def _key(path: str | None) -> str:
    """
    Return object key for the path.
    """
    return (path or "").lstrip("/")


def _listed_size(index: TemporaryDiskIndex, key: str) -> int | None:
    """Decode a listed size while preserving absent objects."""
    blob = index.get(key)
    return None if blob is None else int(blob)


def _cloud_part_reuse_key(
    part: PartMetadata,
    table_uuid: str | None,
    fingerprint: str,
    encryption: dict | None,
) -> tuple:
    """Keep original object identity separate from the requested stored representation."""
    representation = (
        None
        if encryption is None
        else tuple(
            encryption.get(field)
            for field in ("version", "type", "chunk_size", "key_id")
        )
    )
    if representation is not None and any(value is None for value in representation):
        raise ClickhouseBackupError("Incomplete cloud data encryption identity")
    return (
        part.database,
        part.table,
        table_uuid,
        part.disk_name,
        split_part_name(part.name)[:4],
        part.encrypted,
        fingerprint,
        representation,
    )
