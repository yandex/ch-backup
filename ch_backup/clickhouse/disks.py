"""
Clickhouse-disks controls temporary cloud storage disks management.
"""

# pylint: disable=too-many-lines

import copy
import hashlib
import os
import re
import shlex
import shutil
from collections import defaultdict
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from subprocess import PIPE, Popen
from tempfile import mkdtemp
from types import TracebackType
from typing import Any, Callable, Iterator, Literal, Sequence
from urllib.parse import ParseResult, urlparse
from uuid import UUID

import xmltodict
from botocore.credentials import Credentials

from ch_backup import logging
from ch_backup.backup.cloud_storage_decryption import (
    CloudStorageDecryption,
    DecryptionLocation,
    resolve_restore_decryption_locations,
)
from ch_backup.backup.layout import BackupLayout, table_shadow_relpath
from ch_backup.backup.metadata import (
    BackupMetadata,
    PartMetadata,
    sanitize_backup_name,
)
from ch_backup.backup.metadata.cloud_storage_metadata import CloudStorageBackup
from ch_backup.backup.metadata.table_metadata import TableMetadata
from ch_backup.backup.restore_context import PartState, RestoreContext
from ch_backup.clickhouse.config import ClickhouseConfig
from ch_backup.clickhouse.control import ClickhouseCTL
from ch_backup.clickhouse.models import Disk, FrozenPart, Table
from ch_backup.config import Config
from ch_backup.exceptions import ConfigurationError, StorageError
from ch_backup.storage.async_pipeline.base_pipeline.exec_pool import ThreadExecPool
from ch_backup.storage.engine.s3 import S3RetryingError
from ch_backup.storage.engine.s3.s3_client_factory import StorageSession
from ch_backup.storage.object_copy import (
    DEFAULT_S3_ENDPOINT,
    cloud_credentials,
    get_s3_disk_location,
    normalize_s3_endpoint,
    s3_origin,
    static_credentials,
)
from ch_backup.util import (
    is_equal_s3_endpoints,
    s3_uri_from_path_style_to_virtual_hosted,
)


class ClickHouseDisksException(RuntimeError):
    """
    ClickHouse-disks call error.
    """

    pass


CH_DISK_CONFIG_PATH = "/dev/stdin"
CH_DISK_HISTORY_FILE_PATH = "/tmp/.disks-file-history"
SSE_C_KEY = "server_side_encryption_customer_key_base64"
CH_OBJECT_STORAGE_REQUEST_TIMEOUT_MS = 1 * 60 * 60 * 1000
CH_DISKS_S3_RETRY_MIN_VERSION = "25.9"
CH_DISKS_S3_RETRY_CONFIG_KEYS = (
    "s3_retry_attempts",
    "s3_retry_initial_delay_ms",
    "s3_retry_max_delay_ms",
    "s3_slow_all_threads_after_network_error",
)
BACKUP_DISK_CONFIG_KEYS = (
    "type",
    "object_storage_type",
    "metadata_type",
    "request_timeout_ms",
)
DEDUPLICATED_DIR_SUFFIX = "_deduplicated"


class ClickHouseDiskManager:
    """
    Base for managers of temporary cloud storage disks.
    """

    # pylint: disable=too-many-positional-arguments,too-many-arguments
    def __init__(
        self,
        ch_ctl: ClickhouseCTL,
        backup_layout: BackupLayout,
        config: Config,
        backup_meta: BackupMetadata,
        ch_config: ClickhouseConfig,
    ) -> None:
        self._ch_ctl = ch_ctl
        self._backup_layout = backup_layout
        self._config = config
        self._ch_disks_config = config.get("clickhouse_disks") or {}
        self._metadata = ExitStack()
        self._backup_meta = backup_meta
        self._ch_config = ch_config

        self._disks: dict[str, dict] = {}
        self._disk_credentials: dict[str, Credentials] = {}
        self._ch_availible_disks: dict[str, Disk] = {}

    def _disk_config(self, *names: str) -> bytes:
        """Encode only the disks used by one utility command."""
        retry_config = {}
        if self._ch_ctl.ch_version_ge(CH_DISKS_S3_RETRY_MIN_VERSION):
            retry_config = {
                key: self._ch_disks_config.get(key)
                for key in CH_DISKS_S3_RETRY_CONFIG_KEYS
                if self._ch_disks_config.get(key) is not None
            }

        disks = {}
        for name in names:
            disk = self._ch_availible_disks[name]
            conf = dict(self._disks[name], metadata_path=disk.path, **retry_config)
            if len(names) == 2:
                _raise_request_timeout(conf)
            if name in self._disk_credentials:
                keys = self._disk_credentials[name].get_frozen_credentials()
                conf.update(
                    access_key_id=keys.access_key, secret_access_key=keys.secret_key
                )
                if keys.token:
                    if not self._ch_ctl.ch_version_ge("24.6"):
                        raise ConfigurationError(
                            "S3 session_token requires clickhouse-disks 24.6 or later"
                        )
                    conf["session_token"] = keys.token
            disks[name] = conf
        return xmltodict.unparse(
            {
                "clickhouse": {
                    "storage_configuration": {"disks": disks},
                    "history-file": CH_DISK_HISTORY_FILE_PATH,
                }
            }
        ).encode()

    def _read_configured_disks(self) -> None:
        """
        Read currently configured disks from the ClickHouse configuration.
        """
        self._ch_availible_disks = self._ch_ctl.get_disks().copy()
        storage = self._ch_config.config.get("storage_configuration", {})
        self._disks = storage.get("disks", {}).copy()

    def _backup_disk_config(self, backup_name: str, disk_name: str) -> dict:
        """
        Build a disk configuration pointing to data of a disk in the backup.

        Only settings known to be safe for the backup storage are taken from
        the original disk. Others, like a proxy or encryption, belong to the
        storage of the original disk, and a shared local metadata path would
        make the cleanup of the temporary disk remove data of the original one.
        """
        return self._storage_disk_config(
            disk_name,
            self._config["storage"],
            self._backup_layout.get_cloud_storage_data_path(backup_name, disk_name),
        )

    def _storage_disk_config(
        self, disk_name: str, storage_config: dict, key_prefix: str
    ) -> dict:
        """Build a disk configuration pointing to a given object storage location."""
        disk_config = {
            key: value
            for key, value in self._disks[disk_name].items()
            if key in BACKUP_DISK_CONFIG_KEYS
        }
        _set_backup_storage(disk_config, storage_config, key_prefix)
        return disk_config

    def _temporary_disk(self, disk_name: str, name: str, config: dict) -> Disk:
        """Keep the utility's metadata outside all server disks and their shadow trees."""
        disk = self._ch_availible_disks.get(disk_name)
        if not disk or not disk.keeps_object_metadata:
            raise ClickHouseDisksException(
                f'Disk "{disk_name}" must be an S3 disk with local metadata'
            )
        if name in self._ch_availible_disks or name in self._disks:
            raise ClickHouseDisksException(f'Disk "{name}" already exists')

        root = os.path.abspath(self._config["clickhouse"]["tmp_path"])
        os.makedirs(root, exist_ok=True)
        path = mkdtemp(prefix="disks_tmp_", dir=root)
        self._metadata.callback(shutil.rmtree, path)
        temporary = Disk(name, os.path.join(path, ""), "s3")
        self._ch_availible_disks[name] = temporary
        config.pop("send_metadata", None)
        config["skip_access_check"] = "true"
        self._disks[name] = config
        return temporary

    def _cleanup(
        self, exc_type: type[BaseException] | None, value: BaseException | None
    ) -> bool:
        """Drain outstanding transfers before removing their local metadata."""
        try:
            if exc_type is not None:
                self._backup_layout.wait(keep_going=True)
            return self._metadata.__exit__(exc_type, value, None)
        except BaseException:
            if exc_type is None:
                raise
            logging.exception("Failed to clean up temporary disk metadata")
            return False


# pylint: disable=too-many-instance-attributes
class ClickHouseTemporaryDisks(ClickHouseDiskManager):
    """
    Manages temporary cloud storage disks.
    """

    # pylint: disable=too-many-positional-arguments,too-many-arguments
    def __init__(
        self,
        ch_ctl: ClickhouseCTL,
        backup_layout: BackupLayout,
        config: Config,
        backup_meta: BackupMetadata,
        source_bucket: str | None,
        source_path: str | None,
        source_endpoint: str | None,
        ch_config: ClickhouseConfig,
        desired_tables: Sequence[TableMetadata] | Literal["all"] = "all",
        use_local_copy: bool = False,
        skip_cloud_storage: bool = False,
        keep_going: bool = False,
    ):
        super().__init__(ch_ctl, backup_layout, config, backup_meta, ch_config)
        self._use_local_copy = use_local_copy
        self._skip_cloud_storage = skip_cloud_storage
        self._source_bucket = source_bucket
        self._source_path = source_path
        self._source_endpoint = source_endpoint
        if (
            backup_meta.cloud_storage.requires_source_bucket
            and backup_meta.select_disks_with_stored_cloud_parts()
            and source_bucket is None
            and not backup_meta.cloud_storage.source
            and not skip_cloud_storage
        ):
            raise RuntimeError(
                "Backup contains cloud storage data, cloud-storage-source-bucket must be set."
            )
        self._desired_tables: Sequence[TableMetadata] | Literal["all"] = desired_tables
        self._keep_going = keep_going
        self._decryption: CloudStorageDecryption | None = None
        self._process_credentials: Credentials | None = None

    def __enter__(self):
        try:
            return self._enter()
        except BaseException as e:
            self._cleanup(type(e), e)
            raise

    def _enter(self):
        """Create temporary disks and finish their asynchronous metadata loads."""
        self._read_configured_disks()
        if not self._skip_cloud_storage:
            disks_to_restore: list[
                tuple[
                    BackupMetadata | CloudStorageBackup,  # Backup holding the parts
                    str,  # Source disk name
                    Sequence[TableMetadata] | Literal["all"],  # Tables to restore
                    str | None,  # Linked backup name, or None for the requested backup
                ]
            ] = [
                (self._backup_meta, disk, self._desired_tables, None)
                for disk in self._backup_meta.select_disks_with_stored_cloud_parts()
            ]
            disks_to_restore.extend(
                (owner, disk, tables, owner.name)
                for owner, disk, tables in self._linked_backups_data()
            )
            disk_configs = {
                (owner.name, disk): self._source_disk_config(owner, disk)
                for owner, disk, _tables, _link in disks_to_restore
            }
            decryption_locations = resolve_restore_decryption_locations(
                self._config,
                self._backup_layout,
                self._backup_meta,
                [
                    (owner, disk, disk_configs[owner.name, disk], self._disks[disk])
                    for owner, disk, _tables, _link in disks_to_restore
                ],
            )
            auth = {}
            if (
                disks_to_restore
                and not decryption_locations
                and not self._use_local_copy
            ):
                auth = cloud_credentials(
                    self._config["restore"]["cloud_storage"].get("source", {})
                )
            for owner, disk, _, link in disks_to_restore:
                self._create_temporary_disk(
                    owner,
                    disk,
                    link=link,
                    disk_config=disk_configs[owner.name, disk],
                    decryption_location=decryption_locations.get((owner.name, disk)),
                    auth=auth,
                )
            for owner, disk, tables, link in disks_to_restore:
                self._restore_metadata(
                    owner,
                    disk,
                    tables,
                    self._ch_availible_disks[_get_tmp_disk_name(disk, link)],
                    decryption_locations.get((owner.name, disk)),
                )
        self._backup_layout.wait()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        return self._cleanup(exc_type, value)

    def _cleanup(
        self, exc_type: type[BaseException] | None, value: BaseException | None
    ) -> bool:
        """Remove plaintext staging and then the temporary ClickHouse disks."""
        if self._decryption is not None:
            try:
                self._decryption.cleanup()
            except BaseException as e:
                if exc_type is not None:
                    logging.exception("Failed to clean decrypted cloud storage staging")
                else:
                    super()._cleanup(type(e), e)
                    raise
        return super()._cleanup(exc_type, value)

    def _linked_backups_data(
        self,
    ) -> Iterator[tuple[BackupMetadata | CloudStorageBackup, str, list[TableMetadata]]]:
        """
        Yield backups holding data of deduplicated parts on cloud storage disks.

        Such data stays in the backup it was copied into and is read through a
        temporary disk of that backup.
        """
        if not self._backup_meta.cloud_storage.disks:
            return

        links: dict[str, dict[str, dict[tuple[str, str], TableMetadata]]] = defaultdict(
            lambda: defaultdict(dict)
        )
        for table in self._tables_to_restore():
            for part in table.get_parts():
                if not part.link:
                    continue
                if part.disk_name not in self._backup_meta.cloud_storage.disks:
                    continue

                links[part.link][part.disk_name][(table.database, table.name)] = table

        for backup_name, disks in links.items():
            backup_meta: BackupMetadata | CloudStorageBackup | None
            try:
                backup_meta = self._backup_layout.get_backup(
                    backup_name,
                    use_light_meta=True,
                    allow_pending=True,
                )
            except (StorageError, S3RetryingError):
                backup_meta = None
            if backup_meta is None:
                backup_meta = self._backup_layout.get_cloud_storage_backup(backup_name)
            elif isinstance(backup_meta, BackupMetadata):
                backup_meta = backup_meta.as_cloud_owner()
            if backup_meta is None or not (
                backup_meta.cloud_storage.data_copied
                or backup_meta.cloud_storage.source
            ):
                raise ClickHouseDisksException(
                    f'Backup "{backup_name}" holding data of deduplicated parts'
                    " is missing or holds no copied data"
                )
            for disk_name, tables in disks.items():
                if (
                    isinstance(backup_meta, CloudStorageBackup)
                    and disk_name not in backup_meta.cloud_storage.disks
                ):
                    raise ClickHouseDisksException(
                        f"Missing cloud disk {disk_name} in backup {backup_name}"
                    )
                yield backup_meta, disk_name, list(tables.values())

    def _tables_to_restore(self) -> Sequence[TableMetadata]:
        """
        Return tables of the backup whose data is going to be restored.
        """
        if self._desired_tables == "all":
            return self._backup_meta.get_tables()

        return self._desired_tables

    def _create_temporary_disk(
        self,
        backup_meta: BackupMetadata | CloudStorageBackup,
        disk_name: str,
        link: str | None = None,
        *,
        disk_config: dict,
        decryption_location: DecryptionLocation | None = None,
        auth: dict | None = None,
    ) -> None:
        """
        Create a temporary disk with data of a disk in a given backup.

        In-place restore reuses existing objects and cannot decrypt them.
        Reject copied cloud data even when its location matches the disk,
        so live parts do not reuse objects that belong to a copied backup.
        """
        if self._use_local_copy and backup_meta.cloud_storage.data_encryption:
            raise ClickHouseDisksException(
                f'Backup "{backup_meta.name}" holds encrypted cloud storage data,'
                " it cannot be restored with use_inplace_cloud_restore."
            )
        if self._use_local_copy and (
            backup_meta.cloud_storage.data_copied or backup_meta.cloud_storage.source
        ):
            raise ClickHouseDisksException(
                f'Backup "{backup_meta.name}" holds a copy of cloud storage data,'
                " it cannot be restored with use_inplace_cloud_restore."
            )

        tmp_disk_name = _get_tmp_disk_name(disk_name, link)
        logging.debug(f"Creating tmp disk {tmp_disk_name}")

        original = self._disks[disk_name]
        settings = None
        if decryption_location:
            storage = decryption_location.staging_storage
            disk_config = self._storage_disk_config(
                disk_name, storage, decryption_location.staging_path
            )
            settings = storage.get("_aws_config")
        elif auth:
            disk_config = {
                key: value
                for key, value in disk_config.items()
                if key
                in (*BACKUP_DISK_CONFIG_KEYS, "endpoint", "proxy", "region", SSE_C_KEY)
            }
            settings = auth.get("aws_config")
            if not settings:
                disk_config.update(auth)
        elif backup_meta.cloud_storage.data_copied:
            settings = self._config["storage"].get("_aws_config")

        if self._use_local_copy and not is_equal_s3_endpoints(
            disk_config["endpoint"], original.get("endpoint") or ""
        ):
            raise RuntimeError(
                "The source and original endpoints must match for inplace restore."
            )

        if settings:
            if self._process_credentials is None:
                self._process_credentials = StorageSession(settings).get_credentials()
            self._disk_credentials[tmp_disk_name] = self._process_credentials
        if (
            settings
            or auth
            or (decryption_location and self._ch_ctl.ch_version_ge("25.1"))
        ):
            self._check_native_copy(disk_config, original, bool(settings))
        self._temporary_disk(disk_name, tmp_disk_name, disk_config)
        if not self._use_local_copy:
            self._disk_config(tmp_disk_name, disk_name)

    def _check_native_copy(self, source: dict, target: dict, process: bool) -> None:
        """
        ClickHouse 24.x checks the source size with the target credentials.
        Keep existing staging setups on 24.x where the target can read both buckets.
        """
        if not self._ch_ctl.ch_version_ge("24.1"):
            return
        if not process and all(
            source.get(key) == target.get(key)
            for key in ("access_key_id", "secret_access_key", "session_token")
        ):
            return
        if self._ch_ctl.ch_version_ge("25.1"):
            source["s3_allow_native_copy"] = "false"
            return
        src = get_s3_disk_location(source)
        dst = get_s3_disk_location(target)
        if (
            not src
            or not dst
            or s3_origin(urlparse(src[0])) == s3_origin(urlparse(dst[0]))
        ):
            raise ConfigurationError(
                "ClickHouse 24.x cannot use separate S3 credentials on the same endpoint. "
                "Use clickhouse-disks 25.1 or later."
            )

    def _restore_metadata(
        self,
        backup_meta: BackupMetadata | CloudStorageBackup,
        disk_name: str,
        desired_tables: Sequence[TableMetadata] | Literal["all"],
        source_disk: Disk,
        decryption_location: DecryptionLocation | None,
    ) -> None:
        """Start transfers only after checking every owner's temporary disk."""
        rewrite_paths = None
        if decryption_location:
            if self._decryption is None:
                self._decryption = CloudStorageDecryption(
                    self._config, self._backup_layout
                )
            self._decryption.decrypt(
                backup_meta,
                disk_name,
                desired_tables,
                decryption_location,
                keep_going=self._keep_going,
            )
            rewrite_paths = (
                decryption_location.source_path,
                decryption_location.staging_path,
            )

        logging.debug(f'Restoring Cloud Storage "shadow" data of disk "{disk_name}"')
        self._backup_layout.download_cloud_storage_metadata(
            backup_meta,
            source_disk,
            disk_name,
            desired_tables,
        )
        if rewrite_paths is not None and rewrite_paths[0] != rewrite_paths[1]:
            self._backup_layout.wait()
            assert self._decryption is not None
            metadata_root = os.path.join(
                source_disk.path,
                "shadow",
                backup_meta.get_sanitized_name(),
            )
            self._decryption.rewrite_metadata(metadata_root, *rewrite_paths)

    def _source_disk_config(
        self, backup_meta: BackupMetadata | CloudStorageBackup, disk_name: str
    ) -> dict:
        """
        Build a disk configuration pointing to the location of the data.
        """
        if disk_name not in self._disks:
            raise ClickHouseDisksException(
                f'Disk "{disk_name}" is present in backup cloud storage metadata'
                f" but is missing from ClickHouse storage_configuration."
                f" Add the disk to the ClickHouse configuration and retry."
            )

        if backup_meta.cloud_storage.data_copied:
            return self._backup_disk_config(backup_meta.name, disk_name)

        disk_config = copy.copy(self._disks[disk_name])
        endpoint = urlparse(disk_config["endpoint"])
        source_bucket = self._source_bucket or ""
        source_path = self._source_path or ""
        source_endpoint_url = self._source_endpoint
        recorded_location = backup_meta.cloud_storage.source
        own_location = backup_meta.name == self._backup_meta.name
        if recorded_location and (self._source_bucket is None or not own_location):
            source_bucket = recorded_location["bucket"]
            source_path = (
                self._source_path
                if own_location and self._source_path is not None
                else recorded_location["path"]
            )
            source_endpoint_url = (
                self._source_endpoint
                or recorded_location["endpoint_url"]
                or DEFAULT_S3_ENDPOINT
            )
            logging.info(
                "Using cloud storage data location for {}: bucket {}, path {}",
                backup_meta.name,
                source_bucket,
                source_path,
            )
        if source_endpoint_url:

            def parse_endpoint(value: str) -> ParseResult:
                return urlparse(
                    value if "://" in value else f"{endpoint.scheme}://{value}"
                )

            source_endpoint = parse_endpoint(source_endpoint_url)
            backup_endpoint = normalize_s3_endpoint(
                self._config["storage"]["credentials"]["endpoint_url"]
            )
            trusted = {s3_origin(endpoint), s3_origin(parse_endpoint(backup_endpoint))}
            if self._source_endpoint:
                trusted.add(s3_origin(source_endpoint))
            if (
                s3_origin(source_endpoint) not in trusted
                or source_endpoint.scheme not in ("http", "https")
                or not source_endpoint.hostname
                or source_endpoint.username is not None
                or source_endpoint.password is not None
            ):
                raise ClickHouseDisksException(
                    f'Cloud storage source endpoint in backup "{backup_meta.name}" does not match '
                    "a configured endpoint. Set --cloud-storage-source-endpoint explicitly"
                )
            endpoint = source_endpoint
        if any(
            value.startswith("/") or "${" in value
            for value in (source_bucket, source_path)
        ):
            raise ClickHouseDisksException(
                "Invalid S3 bucket or path for clickhouse-disks"
            )
        disk_config["endpoint"] = os.path.join(
            f"{endpoint.scheme}://{endpoint.netloc}",
            source_bucket,
            source_path,
            "",
        )
        sse_key = disk_config.pop(SSE_C_KEY, None)
        if sse_key and not recorded_location:
            src = get_s3_disk_location(disk_config)
            dst = get_s3_disk_location(self._disks[disk_name])
            if (
                src
                and dst
                and src[1]
                and src[1] == dst[1]
                and s3_origin(urlparse(src[0])) == s3_origin(urlparse(dst[0]))
            ):
                disk_config[SSE_C_KEY] = sse_key
        return disk_config

    # pylint: disable=too-many-positional-arguments
    def copy_parts(
        self,
        backup_meta: BackupMetadata,
        parts_to_copy: list[tuple[Table, PartMetadata]],
        max_proccesses_count: int,
        keep_going: bool,
        part_callback: Callable,
        restore_context: RestoreContext,
        on_error: Callable[[PartMetadata, BaseException], None] | None = None,
    ) -> None:
        """
        Copy parts from temporary cloud storage disk to actual.

        If clickhouse greater or equal than 24.1 then we are able to use s3-server-side copy.
        Spawns no more than max_processes_count of clickhouse-disks subproceses to copy part from tmp disk.
        """

        prepared_parts = []
        for table, part in parts_to_copy:
            try:
                copy_command = self._prepare_copy_command(
                    backup_meta, table, part, restore_context
                )
                prepared_parts.append((part, copy_command))
            except Exception as error:
                if on_error:
                    on_error(part, error)
                if keep_going:
                    continue
                raise

        if not prepared_parts:
            return
        # All destinations are clean. Save COPYING for the entire batch
        # before any worker can create objects, including partial copies.
        restore_context.dump_state()

        if max_proccesses_count > 1 and not self._ch_ctl.ch_version_ge("23.3"):
            logging.warning(
                "It is unsafe to use cloud_storage_restore_workers > 1 with clickhouse version < 23.3"
                f"(cloud_storage_restore_workers: {max_proccesses_count}, ch_version: {self._ch_ctl.get_version()}"
            )
        with ThreadExecPool(max_proccesses_count) as executor:
            for part, copy_command in prepared_parts:
                try:
                    executor.submit(
                        f"Restore of part {part.name}",
                        copy_command,
                        callback=partial(part_callback, part),
                        on_error=partial(on_error, part) if on_error else None,
                    )
                except Exception as error:
                    if on_error:
                        on_error(part, error)
                    raise
            executor.wait_all(keep_going)

    def _prepare_copy_command(
        self,
        backup_meta: BackupMetadata,
        table: Table,
        part: PartMetadata,
        restore_context: RestoreContext,
    ) -> Callable[[], None]:
        """
        Clean an incomplete destination and prepare its copy command.

        A REFRESH can change the inner table's UUID after backup.
        """
        stored_part = part.resolve_stored_reference(backup_meta.name)

        routine_tag = f"{table.database}.{table.name}::{stored_part.name}"
        target_disk = self._ch_availible_disks[part.disk_name]
        source_disk = self._ch_availible_disks[
            _get_tmp_disk_name(part.disk_name, part.link)
        ]
        for path, disk in table.paths_with_disks:
            if disk.name == target_disk.name:
                table_path = os.path.relpath(path, target_disk.path)
                target_path = os.path.join(table_path, "detached")
                if self._ch_ctl.ch_version_ge("23.7"):
                    target_path = os.path.join(target_path, part.name, "")
                    target_part_path = target_path
                else:
                    target_part_path = os.path.join(target_path, stored_part.name)
                source_table = table_path
                if table.name.startswith(".inner_id."):
                    saved_uuid = backup_meta.get_table(*table.key).uuid
                    if saved_uuid and saved_uuid != table.uuid:
                        saved_uuid = str(UUID(saved_uuid))
                        source_table = f"store/{saved_uuid[:3]}/{saved_uuid}"
                source_path = os.path.join(
                    "shadow",
                    sanitize_backup_name(stored_part.owner),
                    source_table,
                    stored_part.name,
                    "",
                )
                if (
                    source_table != table_path
                    and not Path(source_disk.path, source_path).is_dir()
                ):
                    raise ClickHouseDisksException(
                        f"Missing part metadata at {source_path}"
                    )
                self._prepare_part_copy(
                    target_disk,
                    target_part_path,
                    routine_tag,
                    remove_objects=restore_context.owns_cloud_part(part),
                )
                # pylint: disable=protected-access
                restore_context._databases[part.database][part.table][
                    part.name
                ] = PartState.COPYING
                return partial(
                    self._copy_dir,
                    source_disk.name,
                    source_path,
                    target_disk.name,
                    target_path,
                    routine_tag,
                )

        raise RuntimeError(
            f'Disk "{target_disk.name}" path not found for table `{table.database}`.`{table.name}`'
        )

    def _prepare_part_copy(
        self, disk: Disk, path: str, routine_tag: str, *, remove_objects: bool
    ) -> None:
        full_path = Path(disk.path) / path

        if full_path.exists():
            # The directory may come from an earlier inplace restore, even if
            # this invocation copies objects. Only a recorded object copy owns
            # its S3 objects; unknown/legacy directories get metadata-only cleanup.
            logging.info("Removing incomplete part {} from disk {}", path, disk.name)
            if remove_objects:
                _ch_disks_remove(
                    self._ch_ctl,
                    disk.name,
                    path,
                    routine_tag,
                    self._disk_config(disk.name),
                )
            else:
                shutil.rmtree(full_path)
        full_path.parent.mkdir(parents=True, exist_ok=True)

    # pylint: disable=too-many-positional-arguments
    def _copy_dir(
        self,
        from_disk: str,
        from_path: str,
        to_disk: str,
        to_path: str,
        routine_tag: str,
    ) -> None:
        if self._use_local_copy:
            self._os_copy(from_disk, from_path, to_disk, to_path, routine_tag)
        else:
            _ch_disks_copy(
                self._ch_ctl,
                from_disk,
                from_path,
                to_disk,
                to_path,
                routine_tag,
                self._disk_config(from_disk, to_disk),
            )

    # pylint: disable=too-many-positional-arguments
    def _os_copy(
        self,
        from_disk: str,
        from_path: str,
        to_disk: str,
        to_path: str,
        routine_tag: str,
    ) -> None:
        from_full_path = os.path.join(
            self._ch_availible_disks[from_disk].path, from_path
        )
        to_full_path = os.path.join(self._ch_availible_disks[to_disk].path, to_path)

        result = _exec(
            routine_tag,
            exe="/bin/cp",
            common_args=["-rf", from_full_path, to_full_path],
        )
        logging.info(f"os copy result for {routine_tag}: {result}")


class ClickHouseBackupDisks(ClickHouseDiskManager):
    """
    Prepare all backup disks before starting the copy workers.
    """

    _backup_disks: dict[str, Disk]

    def __enter__(self) -> "ClickHouseBackupDisks":
        self._backup_layout.write_legacy_cloud_owner(self._backup_meta.name)
        self._read_configured_disks()
        try:
            self._backup_disks = {
                disk.name: self._temporary_disk(
                    disk.name,
                    _get_backup_disk_name(disk.name),
                    self._backup_disk_config(self._backup_meta.name, disk.name),
                )
                for disk in list(self._ch_availible_disks.values())
                if disk.keeps_object_metadata and disk.name in self._disks
            }
        except BaseException:
            self._metadata.close()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._cleanup(exc_type, value)

    def exclude_frozen_parts(
        self, disks: dict[str, Disk], parts: Sequence[FrozenPart]
    ) -> None:
        """
        Move frozen data of a batch of parts aside from the data of their table.

        Such parts are left out of the copy, and their frozen data is released by
        SYSTEM UNFREEZE at the end of the backup: ClickHouse decrements the
        reference count kept in the metadata of the objects and, on a disk with
        zero-copy replication, asks ZooKeeper whether a replica still needs them.
        """
        for part in parts:
            part_path = os.path.relpath(part.path, disks[part.disk_name].path)
            if not part_path.startswith("shadow/"):
                raise ClickHouseDisksException(
                    f'Path "{part.path}" of part {part.name} holds no frozen data'
                )

            excluded_dir = os.path.dirname(part.path) + DEDUPLICATED_DIR_SUFFIX
            if not os.path.isdir(excluded_dir):
                os.mkdir(excluded_dir)
                self._ch_ctl.chown_dir(excluded_dir)
            os.rename(part.path, os.path.join(excluded_dir, part.name))

    def copy_table_data(self, disk_name: str, table: Table) -> Disk:
        """
        Copy frozen table data from a given disk into the backup bucket.

        Before 23.7, clickhouse-disks appends the source directory name to the
        destination. Newer versions require the full destination path.
        """
        assert table.path_on_disk, f"Table {table} doesn't store data on disk"

        if disk_name not in self._backup_disks:
            raise ClickHouseDisksException(
                f'Disk "{disk_name}" is missing or does not keep S3 metadata locally'
            )
        backup_disk = self._backup_disks[disk_name]
        shadow_path = os.path.join(
            table_shadow_relpath(
                self._backup_meta.get_sanitized_name(), table.path_on_disk
            ),
            "",
        )
        target_path = os.path.join(backup_disk.path, shadow_path)
        os.makedirs(os.path.dirname(target_path.rstrip("/")), exist_ok=True)
        destination = shadow_path
        if not self._ch_ctl.ch_version_ge("23.7"):
            destination = os.path.dirname(shadow_path.rstrip("/"))
        _ch_disks_copy(
            self._ch_ctl,
            disk_name,
            shadow_path,
            backup_disk.name,
            destination,
            f"Backup of {table.database}.{table.name} on disk {disk_name}",
            self._disk_config(disk_name, backup_disk.name),
        )
        return backup_disk


def _set_backup_storage(
    disk_config: dict, storage_config: dict, key_prefix: str
) -> None:
    """
    Point a disk configuration to a location in the backup storage.
    """
    disk_config["endpoint"] = _backup_storage_endpoint(storage_config, key_prefix)
    disk_config.update(static_credentials(storage_config["credentials"]))

    proxy = _backup_storage_proxy(storage_config)
    if proxy:
        disk_config["proxy"] = proxy


def _backup_storage_endpoint(storage_config: dict, key_prefix: str) -> str:
    """
    Build the backup storage URL of a given key prefix.

    "auto" addressing style is built as path-style, since it puts no
    requirements on the bucket name.
    """
    credentials = storage_config["credentials"]
    endpoint_url = normalize_s3_endpoint(credentials["endpoint_url"])
    url = f"{endpoint_url}/{credentials['bucket']}/{key_prefix.strip('/')}/"
    if "${" in url:
        raise ClickHouseDisksException("Invalid S3 endpoint for clickhouse-disks")

    if storage_config["boto_config"]["addressing_style"] == "virtual":
        return s3_uri_from_path_style_to_virtual_hosted(url)

    return url


def _backup_storage_proxy(storage_config: dict) -> dict | None:
    """
    Build the proxy configuration for reaching the backup storage, if any.

    ClickHouse is given the resolver rather than a host resolved once, so that
    it picks a proxy per request and drops one that fails. The endpoint always
    gets a path: the resolve request line is built out of the path alone.
    """
    proxy_resolver = storage_config.get("proxy_resolver", {})
    resolver_uri = proxy_resolver.get("uri")
    if not resolver_uri:
        return None

    endpoint = urlparse(resolver_uri)
    if not endpoint.path:
        endpoint = endpoint._replace(path="/")

    return {
        "resolver": {
            "endpoint": endpoint.geturl(),
            "proxy_scheme": "http",
            "proxy_port": str(proxy_resolver["proxy_port"]),
        }
    }


def _raise_request_timeout(disk_config: dict) -> bool:
    """
    Raise request timeout of a disk configuration, keeping a larger one intact.

    Returns whether the timeout was raised.
    """
    if int(disk_config.get("request_timeout_ms", 0)) >= (
        CH_OBJECT_STORAGE_REQUEST_TIMEOUT_MS
    ):
        return False

    disk_config["request_timeout_ms"] = str(CH_OBJECT_STORAGE_REQUEST_TIMEOUT_MS)
    return True


# pylint: disable=too-many-positional-arguments
def _ch_disks_copy(
    ch_ctl: ClickhouseCTL,
    from_disk: str,
    from_path: str,
    to_disk: str,
    to_path: str,
    routine_tag: str,
    config_xml: bytes,
) -> None:
    """
    Copy a directory between disks with the clickhouse-disks utility.
    """
    command = "copy"
    common_args = ["--config", CH_DISK_CONFIG_PATH]
    if ch_ctl.ch_version_ge("24.7"):
        command_args = [
            "--recursive",
            "--disk-from",
            from_disk,
            "--disk-to",
            to_disk,
            from_path,
            to_path,
        ]
    elif ch_ctl.ch_version_ge("23.9"):
        command_args = [
            "--disk-from",
            from_disk,
            "--disk-to",
            to_disk,
            from_path,
            to_path,
        ]
    else:
        command_args = [
            "--diskFrom",
            from_disk,
            "--diskTo",
            to_disk,
            from_path,
            to_path,
        ]

    _exec(
        routine_tag,
        exe="/usr/bin/clickhouse-disks",
        common_args=common_args,
        command=command,
        command_args=command_args,
        query=ch_ctl.ch_version_ge("24.7"),
        config_xml=config_xml,
    )


def _ch_disks_remove(
    ch_ctl: ClickhouseCTL, disk: str, path: str, routine_tag: str, config_xml: bytes
) -> None:
    """Remove a directory and its objects through the ClickHouse disk."""
    command = "remove"
    common_args = ["--config", CH_DISK_CONFIG_PATH, "--disk", disk]
    command_args = [path]
    if ch_ctl.ch_version_ge("24.7"):
        command_args = ["--recursive", path]

    _exec(
        routine_tag,
        exe="/usr/bin/clickhouse-disks",
        common_args=common_args,
        command=command,
        command_args=command_args,
        query=ch_ctl.ch_version_ge("24.7"),
        config_xml=config_xml,
    )


def _get_tmp_disk_name(disk_name: str, backup_name: str | None = None) -> str:
    """
    Return name of the temporary disk used to restore data of a given disk.

    A backup name is set for a disk reading data of another backup, where data
    of deduplicated parts is left. A digest keeps the disk identifier short
    and avoids merging owner names that differ only in punctuation.
    """
    name = f"{disk_name}_source_tmp"
    if backup_name:
        return f"{name}_{hashlib.sha256(backup_name.encode()).hexdigest()}"
    return name


def _get_backup_disk_name(disk_name: str) -> str:
    """
    Avoid the old registered disk name, which ClickHouse retains until restart.
    """
    return f"{disk_name}_backup_tmp"


def _quote_query_argument(argument: str) -> str:
    """Quote for clickhouse-disks' command parser, not for a shell."""
    # Boost split_unix escapes both quote types and backslashes, even inside
    # quotes. Newer ClickHouse first splits on unquoted semicolons, preserving
    # backslashes only inside single quotes. After a literal apostrophe, reopen
    # that single-quoted region; the double quote balances Boost's quote state.
    escaped = argument.replace("\\", "\\\\").replace('"', '\\"').replace("'", "\\''\"")
    return "'" + escaped + "'"


def _exec(
    routine_tag: str,
    exe: str,
    common_args: list[str],
    command: str | None = None,
    command_args: list[str] | None = None,
    *,
    query: bool = False,
    config_xml: bytes | None = None,
) -> Any:
    """
    Run a command and return its output lines.

    clickhouse-disks may exit successfully after printing an exception to stderr.
    Older versions, including 24.8, omit the "Error: " prefix. These commands
    emit errors to stderr, so any nonempty diagnostic must fail the call before
    a partially copied part can be marked as downloaded.
    """
    proc_logger = logging.getLogger("clickhouse-disks").bind(tag=routine_tag)
    args = [
        exe,
        *common_args,
    ]
    if command:
        command_with_args = [command, *command_args] if command_args else [command]
        if query:
            args += ["--query", " ".join(map(_quote_query_argument, command_with_args))]
        else:
            args += command_with_args

    logging.debug("Executing {}", shlex.join(args))

    try:
        proc = Popen(args, stdin=PIPE, stdout=PIPE, stderr=PIPE)  # noqa: S603
    except OSError as e:
        raise ClickHouseDisksException(f"Failed to start {exe}: {e}") from e

    with proc:
        stdout, stderr = proc.communicate(config_xml)
        errors = []
        if config_xml is not None:
            if proc.returncode or stderr.strip():
                if match := re.search(
                    rb"(?m)^(?:Error: )?(Code: [0-9]{1,6})\b", stderr
                ):
                    errors.append(match[1].decode("ascii"))
                if match := re.search(
                    rb"\b(?:AccessDenied|NoSuchKey|NoSuchBucket|InvalidAccessKeyId|"
                    rb"SignatureDoesNotMatch|ExpiredToken|InvalidToken)\b",
                    stderr,
                ):
                    errors.append(match[0].decode("ascii"))
                raise ClickHouseDisksException(
                    f"{exe} call failed with exitcode: {proc.returncode}, command: {command}, tag: {routine_tag}, errors: {errors}"
                )
            return []
        for line in stderr.splitlines():
            message = line.decode("utf-8").strip()
            proc_logger.info(message)
            if message:
                errors.append(message)
        if proc.returncode != 0 or errors:
            raise ClickHouseDisksException(
                f"{exe} call failed with exitcode: {proc.returncode}, errors: {errors}"
            )

        return list(map(lambda b: b.decode("utf-8"), stdout.splitlines(keepends=True)))
