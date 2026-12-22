"""Restore staging for encrypted object storage data."""

import hashlib
import json
import os
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal, Sequence
from urllib.parse import urlparse

from ch_backup import logging
from ch_backup.backup.layout import BackupLayout, CloudArchiveTables
from ch_backup.backup.metadata import BackupMetadata, TableMetadata
from ch_backup.backup.metadata.cloud_storage_metadata import CloudStorageBackup
from ch_backup.clickhouse.object_storage_metadata import (
    FROZEN_METADATA_FNAME,
    ObjectStorageMetadataError,
    parse_object_storage_metadata,
    replace_object_keys,
)
from ch_backup.config import Config
from ch_backup.encryption import validate_cloud_storage_data_encryption_config
from ch_backup.exceptions import (
    ClickhouseBackupError,
    ConfigurationError,
    TerminatingSignal,
    is_broken_executor,
)
from ch_backup.storage import StorageLoader
from ch_backup.storage.engine import delete_key_batches, get_storage_engine
from ch_backup.storage.object_copy import (
    CopyEntry,
    get_s3_disk_location,
    make_storage_config,
    normalize_s3_endpoint,
    physical_storage_id,
    prefixes_overlap,
    s3_origin,
    same_storage,
)

DEFAULT_DECRYPTED_SUFFIX = "_decrypted"


@dataclass(frozen=True)
class DecryptionLocation:
    """Source and staging locations checked together before any staging cleanup."""

    source_storage: dict
    source_path: str
    staging_storage: dict
    staging_path: str


def _endpoint_id(endpoint: str | None) -> tuple:
    url = urlparse(normalize_s3_endpoint(endpoint))
    return s3_origin(url), url.path, url.params, url.query, url.fragment


def _external_source_storage(
    config: Config | dict, disk: dict, endpoint: str, bucket: str, path: str
) -> dict:
    storage = config["storage"]
    credentials = storage["credentials"]
    if bucket != credentials["bucket"] or _endpoint_id(endpoint) != _endpoint_id(
        credentials["endpoint_url"]
    ):
        return make_storage_config(
            storage,
            endpoint,
            bucket,
            disk.get("access_key_id"),
            disk.get("secret_access_key"),
        )
    allowed = config["restore"]["cloud_storage"].get("allowed_backup_prefix")
    if allowed is not None:
        if not isinstance(allowed, str) or not allowed.strip("/"):
            raise ConfigurationError(
                "allowed_backup_prefix must be a nonempty S3 key prefix"
            )
        prefix = _normalize_prefix(allowed)
        if path != prefix and not path.startswith(prefix + "/"):
            raise ConfigurationError(
                f'Encrypted source "{path}" is outside allowed_backup_prefix "{prefix}"'
            )
    return storage


# pylint: disable=too-many-locals
def resolve_restore_decryption_locations(
    config: Config | dict,
    layout: BackupLayout,
    requested_backup: BackupMetadata,
    disks: Sequence[tuple[BackupMetadata | CloudStorageBackup, str, dict, dict]],
) -> dict[tuple[str, str], DecryptionLocation]:
    """Resolve all owners before staging cleanup can affect another owner's source."""
    locations = {}
    for owner, disk_name, source_disk, destination_disk in disks:
        logging.info(
            "Preparing cloud restore: backup={}, owner={}, disk={}",
            requested_backup.name,
            owner.name,
            disk_name,
        )
        encryption = owner.cloud_storage.data_encryption
        if encryption != requested_backup.cloud_storage.data_encryption:
            raise ConfigurationError(
                "Cloud owner and child encryption metadata differ: "
                f"backup={requested_backup.name}, owner={owner.name}, disk={disk_name}"
            )
        if encryption is None:
            continue
        validate_cloud_storage_data_encryption_config(config, encryption)
        if owner.cloud_storage.data_copied:
            source_storage = config["storage"]
            source_path = layout.get_cloud_storage_data_path(owner.name, disk_name)
        else:
            source = get_s3_disk_location(source_disk)
            if source is None:
                raise ConfigurationError(
                    f'Cannot determine encrypted source of disk "{disk_name}"'
                )
            endpoint, bucket, source_path = source
            source_storage = _external_source_storage(
                config, source_disk, endpoint, bucket, source_path
            )
        staging_storage, staging_path = resolve_decryption_staging(
            config,
            source_storage,
            source_path,
            destination_disk,
        )
        locations[owner.name, disk_name] = DecryptionLocation(
            source_storage,
            _normalize_prefix(source_path),
            staging_storage,
            staging_path,
        )

    allocations = {}
    for key, location in locations.items():
        shared = False
        for other in locations.values():
            if same_storage(
                location.staging_storage, other.source_storage
            ) and prefixes_overlap(location.staging_path, other.source_path):
                raise ConfigurationError(
                    "Decryption staging overlaps a cloud owner's encrypted source"
                )
            if (
                location is not other
                and location.staging_path == other.staging_path
                and same_storage(location.staging_storage, other.staging_storage)
            ):
                shared = True

        configured_root = config["restore"]["cloud_storage"]["decryption_staging"].get(
            "path"
        )
        if configured_root is not None or shared:
            digest = hashlib.sha256(json.dumps(key).encode()).hexdigest()
            location = replace(
                location, staging_path=f"{location.staging_path}/{digest}"
            )
        allocations[key] = location

    for location in allocations.values():
        for other in allocations.values():
            # Owner/disk subdirectories separate a shared root. Independently
            # selected roots must not place one allocation inside another.
            if (
                location is not other
                and same_storage(location.staging_storage, other.staging_storage)
                and prefixes_overlap(location.staging_path, other.staging_path)
            ):
                raise ConfigurationError(
                    "Cloud owners have overlapping decryption staging paths"
                )
    return allocations


class CloudStorageDecryption:
    """Decrypt copied object storage data into restore staging."""

    def __init__(self, config: Config | dict, backup_layout: BackupLayout) -> None:
        self._layout = backup_layout
        self._storage_loader = StorageLoader(config)
        self._staging_prefixes: dict[tuple, tuple[dict, set[str]]] = {}

    # pylint: disable=too-many-positional-arguments,too-many-locals
    def decrypt(
        self,
        backup: BackupMetadata | CloudStorageBackup,
        disk_name: str,
        desired_tables: Sequence[TableMetadata] | Literal["all"],
        location: DecryptionLocation,
        keep_going: bool = False,
    ) -> None:
        """Decrypt objects referenced by disk metadata into staging."""
        source_storage, source_path = location.source_storage, location.source_path
        staging_storage, staging_path = location.staging_storage, location.staging_path
        validate_staging_sources(
            staging_storage, staging_path, [(source_storage, source_path)]
        )
        logging.info(
            "Cloud decryption staging: owner={}, disk={}, source_bucket={}, source_prefix={}, "
            "staging_bucket={}, staging_prefix={}",
            backup.name,
            disk_name,
            source_storage["credentials"]["bucket"],
            source_path,
            staging_storage["credentials"]["bucket"],
            staging_path,
        )
        remote_paths = self._layout.list_restore_metadata_archives(
            backup, disk_name, desired_tables
        )
        staging = self._staging_prefixes.setdefault(
            physical_storage_id(staging_storage), (staging_storage, set())
        )
        if staging_path not in staging[1]:
            self._cleanup_prefix(staging_storage, staging_path)
            staging[1].add(staging_path)

        # A linked part can share an archive with parts still being transferred.
        # Only the stored names referenced by this child are safe to decrypt.
        identify = None
        requested = set()
        if isinstance(backup, BackupMetadata) and backup.cloud_part_journal:
            if desired_tables == "all":
                raise ClickhouseBackupError(
                    "Incomplete cloud owner requires explicit links"
                )
            identify = CloudArchiveTables(
                (table.database, table.name, table.uuid) for table in desired_tables
            ).for_disk(disk_name)
            requested = {
                part.stored_identity
                for table in desired_tables
                for part in table.get_parts()
                if part.link == backup.name and part.disk_name == disk_name
            }
        entries: dict[str, CopyEntry] = {}
        for remote_path in remote_paths:
            for file_name, data in self._layout.read_cloud_storage_metadata_archive(
                backup, remote_path
            ):
                if identify and identify(remote_path, file_name) not in requested:
                    continue
                if os.path.basename(file_name) == FROZEN_METADATA_FNAME:
                    continue
                try:
                    metadata = parse_object_storage_metadata(data)
                except ObjectStorageMetadataError as e:
                    raise ClickhouseBackupError(
                        f'Failed to parse metadata file "{file_name}" '
                        f'from "{remote_path}": {e}'
                    ) from e

                for obj in metadata.objects:
                    relative_key = _object_relative_key(
                        obj.key, source_path, metadata.full_object_keys
                    )
                    entry = CopyEntry(
                        source_storage,
                        staging_storage,
                        (
                            obj.key
                            if metadata.full_object_keys
                            else os.path.join(source_path, relative_key)
                        ),
                        os.path.join(staging_path, relative_key),
                        obj.size,
                        obj.size,
                        decrypt=True,
                    )
                    previous = entries.setdefault(entry.dst_path, entry)
                    if (
                        physical_storage_id(previous.src_storage),
                        previous.src_path,
                        previous.size,
                    ) != (
                        physical_storage_id(entry.src_storage),
                        entry.src_path,
                        entry.size,
                    ):
                        raise ClickhouseBackupError(
                            f'Multiple encrypted objects map to staging key "{entry.dst_path}"'
                        )

        logging.info(
            "Decrypting {} cloud storage objects of disk {} into restore staging",
            len(entries),
            disk_name,
        )
        self._decrypt_entries(entries, disk_name, keep_going)

    def cleanup(self) -> None:
        """Remove all plaintext objects under the registered staging prefixes."""
        for storage, prefixes in self._staging_prefixes.values():
            for prefix in sorted(prefixes):
                self._cleanup_prefix(storage, prefix)
        self._staging_prefixes.clear()

    @staticmethod
    def _cleanup_prefix(storage: dict, prefix: str) -> None:
        """Remove all objects under one exclusive staging prefix."""
        engine = get_storage_engine(storage)
        planned = None
        confirmed = 0
        try:
            paths = engine.list_dir(prefix, recursive=True, absolute=True)
            planned = len(paths)
            logging.info(
                "Plaintext staging cleanup planned: bucket={}, prefix={}, planned={}",
                storage["credentials"]["bucket"],
                prefix,
                planned,
            )
            for count in delete_key_batches(
                engine, paths, storage["bulk_delete_chunk_size"]
            ):
                confirmed += count
        except (Exception, TerminatingSignal):
            logging.error(
                "Plaintext staging cleanup failed: bucket={}, prefix={}, confirmed={}, planned={}; "
                "plaintext may remain; retry cleanup of this staging location",
                storage["credentials"]["bucket"],
                prefix,
                confirmed,
                planned,
            )
            raise
        logging.info(
            "Plaintext staging cleanup completed: bucket={}, prefix={}, confirmed={}",
            storage["credentials"]["bucket"],
            prefix,
            confirmed,
        )

    def _decrypt_entries(
        self, entries: dict[str, CopyEntry], disk_name: str, keep_going: bool
    ) -> None:
        """Run decryption jobs and drain already submitted jobs on failure."""
        failures = 0

        def failed(_error: BaseException) -> None:
            nonlocal failures
            failures += 1

        index = 0
        try:
            for index, entry in enumerate(entries.values(), 1):
                try:
                    self._storage_loader.copy_object(
                        entry, is_async=True, on_error=failed
                    )
                except (Exception, TerminatingSignal) as e:
                    if (
                        not keep_going
                        or not isinstance(e, Exception)
                        or is_broken_executor(e)
                    ):
                        raise
                if index % 256 == 0:
                    self._storage_loader.wait(keep_going=keep_going)
            if index % 256:
                self._storage_loader.wait(keep_going=keep_going)
        except (Exception, TerminatingSignal):
            try:
                self._storage_loader.wait(keep_going=True)
            except (Exception, TerminatingSignal):
                logging.exception("Failed to drain cloud storage decryption jobs")
            raise

        if failures:
            if not keep_going:
                raise ClickhouseBackupError(
                    f"Failed to decrypt {failures} cloud storage objects of disk {disk_name}"
                )
            logging.warning(
                "Failed to decrypt {} of {} cloud storage objects of disk {}; "
                "restore continues with keep-going",
                failures,
                len(entries),
                disk_name,
            )

    @staticmethod
    def rewrite_metadata(
        metadata_root: str, source_path: str, staging_path: str
    ) -> None:
        """Point full object keys in downloaded metadata to decryption staging."""
        source_path = _normalize_prefix(source_path)
        staging_path = _normalize_prefix(staging_path)
        if source_path == staging_path:
            return

        for file_path in Path(metadata_root).rglob("*"):
            if not file_path.is_file() or file_path.name == FROZEN_METADATA_FNAME:
                continue
            try:
                data = file_path.read_bytes()
                metadata = parse_object_storage_metadata(data)
                if not metadata.full_object_keys:
                    continue
                keys = [
                    os.path.join(
                        staging_path,
                        _object_relative_key(obj.key, source_path, full_key=True),
                    )
                    for obj in metadata.objects
                ]
                file_path.write_bytes(replace_object_keys(data, keys))
            except ObjectStorageMetadataError as e:
                raise ClickhouseBackupError(
                    f'Failed to rewrite cloud storage metadata file "{file_path}"'
                ) from e


# pylint: disable=too-many-locals
def resolve_decryption_staging(
    config: Config | dict,
    source_storage: dict,
    source_path: str,
    destination_disk: dict,
) -> tuple[dict, str]:
    """Resolve the staging root before allocating paths for a multi-owner restore."""
    staging_config = config["restore"]["cloud_storage"]["decryption_staging"]
    disk_location = get_s3_disk_location(destination_disk)
    if disk_location is None:
        if not staging_config.get("endpoint_url") or not staging_config.get("bucket"):
            raise ConfigurationError(
                "Failed to determine decryption staging location from ClickHouse disk; "
                "set restore.cloud_storage.decryption_staging explicitly"
            )
        disk_endpoint = disk_bucket = None
    else:
        disk_endpoint, disk_bucket, _ = disk_location

    endpoint_url = staging_config.get("endpoint_url") or disk_endpoint
    bucket = staging_config.get("bucket") or disk_bucket
    if (
        not isinstance(endpoint_url, str)
        or not endpoint_url
        or not isinstance(bucket, str)
        or not bucket
    ):
        raise ConfigurationError("Invalid decryption staging endpoint or bucket")
    configured_access_key = staging_config.get("access_key_id")
    configured_secret_key = staging_config.get("secret_access_key")
    if bool(configured_access_key) != bool(configured_secret_key):
        raise ConfigurationError(
            "Decryption staging access_key_id and secret_access_key must be set together"
        )
    if (
        staging_config.get("endpoint_url") is not None
        or staging_config.get("bucket") is not None
    ) and not configured_access_key:
        raise ConfigurationError(
            "Decryption staging credentials are required when endpoint or bucket is overridden"
        )
    if configured_access_key:
        access_key_id = configured_access_key
        secret_access_key = configured_secret_key
    else:
        access_key_id = destination_disk.get("access_key_id")
        secret_access_key = destination_disk.get("secret_access_key")
    if bool(access_key_id) != bool(secret_access_key):
        raise ConfigurationError(
            "Resolved decryption staging access_key_id and secret_access_key "
            "must be set together"
        )

    storage = make_storage_config(
        config["storage"],
        endpoint_url,
        bucket,
        access_key_id,
        secret_access_key,
    )
    source_path = _normalize_prefix(source_path)
    configured_path = staging_config.get("path")
    if configured_path is None:
        staging_path = source_path
        if physical_storage_id(source_storage) == physical_storage_id(storage):
            staging_path = f"{source_path}{DEFAULT_DECRYPTED_SUFFIX}"
    else:
        staging_path = _normalize_prefix(configured_path)

    validate_staging_sources(storage, staging_path, [(source_storage, source_path)])
    return storage, staging_path


def validate_staging_sources(
    staging: dict, path: str, sources: Sequence[tuple[dict, str]]
) -> None:
    """Reject staging that overlaps any protected data on the same S3 service."""
    path = _normalize_prefix(path)
    if not path:
        raise ConfigurationError("Decryption staging path must not be the bucket root")
    if any(
        physical_storage_id(storage) == physical_storage_id(staging)
        and prefixes_overlap(_normalize_prefix(source), path)
        for storage, source in sources
    ):
        raise ConfigurationError(
            "Decryption staging path must not overlap cloud storage source paths"
        )


def _normalize_prefix(path: str) -> str:
    prefix = path.strip("/")
    if any(part in (".", "..") for part in prefix.split("/")):
        raise ConfigurationError(f'Unsafe decryption staging path "{path}"')
    return prefix


def _object_relative_key(key: str, source_path: str, full_key: bool) -> str:
    if (
        not key
        or key.startswith("/")
        or any(part in (".", "..") for part in key.split("/"))
    ):
        raise ClickhouseBackupError(f'Unsafe cloud storage object key "{key}"')
    if not full_key:
        return key
    if not source_path:
        return key
    prefix = f"{source_path}/"
    if not key.startswith(prefix):
        raise ClickhouseBackupError(
            f'Cloud storage object key "{key}" is outside source prefix "{source_path}"'
        )
    return key[len(prefix) :]
