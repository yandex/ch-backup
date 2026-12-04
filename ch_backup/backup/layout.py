"""
Management of backup data layout.
"""

# pylint: disable=too-many-lines

import json
import os
from concurrent.futures import Future
from contextlib import closing, contextmanager
from functools import lru_cache, partial
from io import IOBase
from itertools import islice
from pathlib import Path, PurePosixPath
from tarfile import BLOCKSIZE
from tempfile import NamedTemporaryFile
from typing import (
    Any,
    BinaryIO,
    Callable,
    Iterable,
    Iterator,
    Literal,
    Sequence,
)
from urllib.parse import quote

from nacl.exceptions import CryptoError

from ch_backup import logging
from ch_backup.backup.cloud_cleanup import (
    CloudCleanupManifests,
    CloudObjectDeletionIndex,
    CloudPruneJournal,
)
from ch_backup.backup.metadata import (
    BackupMetadata,
    BackupState,
    DetachedPartMetadata,
    PartMetadata,
    sanitize_backup_name,
    split_part_name,
)
from ch_backup.backup.metadata.cloud_storage_metadata import (
    CloudStorageBackup,
    CloudStorageMetadata,
)
from ch_backup.backup.metadata.table_metadata import TableMetadata
from ch_backup.calculators import calc_encrypted_size, calc_tarball_size
from ch_backup.clickhouse.models import Database, DetachedPart, Disk, FrozenPart, Table
from ch_backup.clickhouse.object_storage_metadata import (
    ObjectStorageMetadataError,
    parse_object_storage_metadata,
)
from ch_backup.config import Config
from ch_backup.encryption import get_encryption_class
from ch_backup.exceptions import (
    ConfigurationError,
    InvalidBackupStruct,
    StorageError,
    TerminatingSignal,
    is_broken_executor,
)
from ch_backup.storage import StorageLoader
from ch_backup.storage.async_pipeline.base_pipeline.exec_pool import ThreadExecPool
from ch_backup.storage.engine.s3 import S3RetryingError
from ch_backup.storage.metadata_archive import (
    MetadataArchiveWriter,
    MetadataFiles,
    TemporaryMetadataArchive,
    spool_metadata,
)
from ch_backup.storage.object_copy import CopyEntry
from ch_backup.util import (
    CLOUD_STORAGE_EXCLUDE_FILE_NAMES,
    dir_is_empty,
    escape_metadata_file_name,
    now,
)

BACKUP_META_FNAME = "backup_struct.json"
BACKUP_LIGHT_META_FNAME = "backup_light_struct.json"
DELETE_PENDING_FNAME = "delete_pending.json"
CLOUD_STORAGE_INFO_FNAME = "cloud_storage_info.json"
CLOUD_STORAGE_OWNER_FNAME = ".cloud_storage_owner.json"
ACCESS_CONTROL_FNAME = "access_control.tar"
DATABASES_FNAME = "databases.tar"
COMPRESSED_EXTENSION = ".gz"
CLOUD_STORAGE_METADATA_DIR = "disks"
CLOUD_STORAGE_DATA_DIR = "cloud_storage"
MAX_PLAINTEXT_CLOUD_METADATA_FILE_SIZE = 1024 * 1024


def read_metadata_in_batches(
    layout: "BackupLayout",
    names: Iterable[str],
    *,
    pool: ThreadExecPool,
    workers: int,
    use_light_meta: bool = False,
) -> Iterator[tuple[str, Future[BackupMetadata | None]]]:
    """Submit batches; the caller owns the pool and awaits each future before advancing."""
    names = iter(names)
    while batch := list(islice(names, workers)):
        reads = [
            (
                name,
                pool.submit_future(
                    layout.get_backup, name, use_light_meta=use_light_meta
                ),
            )
            for name in batch
        ]
        yield from reads
        del reads


# pylint: disable=too-many-public-methods
class BackupLayout:
    """
    Class responsible for management of backup data layout.
    """

    def __init__(self, config: Config) -> None:
        self._storage_loader = StorageLoader(config)
        self._config = config["backup"]
        self._access_control_path = config["clickhouse"]["access_control_path"]
        self._metadata_path = config["clickhouse"]["metadata_path"]
        self._named_collections_path = config["clickhouse"]["named_collections_path"]
        enc_conf = config["encryption"]
        self._encryption_chunk_size = enc_conf["chunk_size"]
        self._encryption_metadata_size = get_encryption_class(
            enc_conf["type"]
        ).metadata_size()

    def upload_backup_metadata(
        self, backup: BackupMetadata, light_only: bool = False
    ) -> None:
        """
        Upload backup metadata.
        """
        remote_path = self._backup_metadata_path(backup.name)
        remote_light_path = self._backup_light_metadata_path(backup.name)
        previous_encryption = backup.metadata_encrypted
        try:
            if backup.state == BackupState.CREATED and backup.cloud_storage.enabled:
                previous = self.get_cloud_storage_backup(backup.name)
                if (
                    previous is not None
                    and previous.cloud_storage.dump() != backup.cloud_storage.dump()
                ):
                    raise StorageError(
                        "Cloud restore descriptor cannot be changed after publication"
                    )
                self._storage_loader.upload_data(
                    json.dumps(
                        {
                            "version": 1,
                            "backup_name": backup.name,
                            "cloud_storage": backup.cloud_storage.dump(),
                        }
                    ),
                    remote_path=os.path.join(
                        self.get_backup_path(backup.name), CLOUD_STORAGE_INFO_FNAME
                    ),
                )
            if not light_only:
                backup.metadata_encrypted = False
                logging.debug("Saving backup metadata in {}", remote_path)
                try:
                    with NamedTemporaryFile() as metadata:
                        for chunk in backup.iter_json():
                            metadata.write(
                                chunk.encode("utf-8", errors="surrogateescape")
                            )
                        metadata.flush()
                        self._storage_loader.upload_file(metadata.name, remote_path)
                except Exception:
                    backup.metadata_encrypted = previous_encryption
                    raise
            logging.debug("Saving backup light metadata in {}", remote_light_path)
            self._storage_loader.upload_data(
                backup.dump_json(light=True), remote_path=remote_light_path
            )
        except Exception as e:
            raise StorageError("Failed to upload backup metadata") from e

    def upload_database_create_statements(
        self, backup_meta: BackupMetadata, databases: list[Database]
    ) -> list[Database]:
        """
        Upload database create statements from metadata files as a tarball.
        """
        file_names: list[str] = []
        data_list: list[bytes] = []
        backed_up_databases: list[Database] = []

        for db in databases:
            local_path = os.path.join(
                self._metadata_path, f"{escape_metadata_file_name(db.name)}.sql"
            )
            try:
                create_statement = Path(local_path).read_bytes()
                data_list.append(create_statement)
                file_names.append(db.name)
                backed_up_databases.append(db)
            except OSError as e:
                logging.warning(
                    f'Cannot load a create statement of the database "{db.name}". Skipping it. Reason: {str(e)}',
                )

        if not file_names:
            return backed_up_databases

        remote_path = _db_metadata_path_tar(self.get_backup_path(backup_meta.name))
        try:
            logging.debug(
                "Uploading metadata (create statements) for {} databases",
                len(file_names),
            )
            self._storage_loader.upload_data_tarball(
                file_names=file_names,
                data_list=data_list,
                remote_path=remote_path,
                encryption=backup_meta.encrypted,
            )
        except Exception as e:
            msg = f"Failed to create async upload of {remote_path}"
            raise StorageError(msg) from e

        return backed_up_databases

    def upload_create_statements(
        self,
        backup_meta: BackupMetadata,
        db: Database,
        create_statements: list[tuple[str, str]],
    ) -> None:
        """
        Upload table create statements as a tarball.
        Each tuple in create_statements contains (table_name, create_statement).
        """
        if not create_statements:
            return

        file_names: list[str] = []
        data_list: list[bytes] = []

        for table_name, create_statement in create_statements:
            file_names.append(table_name)
            data_list.append(create_statement.encode("utf-8", errors="surrogateescape"))

        remote_path = _table_metadata_path_tar(
            self.get_backup_path(backup_meta.name), db.name
        )
        try:
            logging.debug(
                'Uploading metadata (create statements) for {} tables in database "{}"',
                len(file_names),
                db.name,
            )
            self._storage_loader.upload_data_tarball(
                file_names=file_names,
                data_list=data_list,
                remote_path=remote_path,
                encryption=backup_meta.encrypted,
                is_async=True,
            )
        except Exception as e:
            msg = f"Failed to create async upload of {remote_path}"
            raise StorageError(msg) from e

    def upload_access_control_file(self, backup_name: str, file_name: str) -> None:
        """
        Upload access control list.
        """
        local_path = os.path.join(self._access_control_path, file_name)
        remote_path = _access_control_data_path(
            self.get_backup_path(backup_name), file_name
        )
        try:
            logging.debug('Uploading access control data "{}"', local_path)
            self._storage_loader.upload_file(
                local_path=local_path, remote_path=remote_path, encryption=True
            )
        except Exception as e:
            msg = f'Failed to upload access control metadata file "{remote_path}"'
            raise StorageError(msg) from e

    def upload_access_control_files(
        self, local_path: str, backup_name: str, file_names: list[str]
    ) -> None:
        """
        Upload access control list.
        """
        remote_path = _access_control_data_path(
            self.get_backup_path(backup_name), ACCESS_CONTROL_FNAME
        )
        try:
            logging.debug('Uploading access control data "{}"', local_path)
            self._storage_loader.upload_files_tarball(
                local_path, remote_path, files=file_names, encryption=True
            )

        except Exception as e:
            msg = f'Failed to upload access control metadata file "{remote_path}"'
            raise StorageError(msg) from e

    def upload_udf(self, backup_name: str, file_name: str, metadata: str) -> None:
        """
        Upload user defined function data
        """
        remote_path = _udf_data_path(self.get_backup_path(backup_name), file_name)
        try:
            self._storage_loader.upload_data(
                data=metadata, remote_path=remote_path, encryption=True
            )
        except Exception as e:
            msg = f'Failed to upload udf metadata "{remote_path}"'
            raise StorageError(msg) from e

    def upload_http_handler(self, backup_name: str, name: str, statement: str) -> None:
        """Upload a handler definition with metadata encryption enabled."""
        remote_path = _http_handlers_data_path(self.get_backup_path(backup_name), name)
        try:
            self._storage_loader.upload_data(
                data=statement, remote_path=remote_path, encryption=True
            )
        except Exception as e:
            raise StorageError(
                f'Failed to upload HTTP handler metadata "{remote_path}"'
            ) from e

    def get_http_handler_create_statement(
        self, backup_meta: BackupMetadata, name: str
    ) -> str:
        """Download a SQL-defined HTTP handler definition."""
        remote_path = _http_handlers_data_path(
            self.get_backup_path(backup_meta.name), name
        )
        return self._storage_loader.download_data(remote_path, encryption=True)

    def upload_data_part(
        self,
        backup_meta: BackupMetadata,
        fpart: FrozenPart,
        callback: Callable,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        """
        Upload part data.
        """
        logging.debug(
            'Uploading data part {} of "{}"."{}"',
            fpart.name,
            fpart.database,
            fpart.table,
        )

        remote_dir_path = _part_path(
            self.get_backup_path(backup_meta.name),
            fpart.database,
            fpart.table,
            fpart.name,
        )
        remote_path = os.path.join(remote_dir_path, fpart.name + ".tar")
        try:
            self._storage_loader.upload_files_tarball(
                dir_path=fpart.path,
                files=fpart.files,
                remote_path=remote_path,
                is_async=True,
                encryption=backup_meta.encrypted,
                delete=True,
                callback=callback,
                on_error=on_error,
            )
        except Exception as e:
            msg = f"Failed to create async upload of {remote_path}"
            raise StorageError(msg) from e

    def has_frozen_cloud_storage_data(
        self, backup_meta: BackupMetadata, disk: Disk, table: Table
    ) -> bool:
        """
        Return True if a cloud storage disk holds shadow data of a table.
        """
        assert table.path_on_disk, f"Table {table} doesn't store data on disk"

        shadow_path = _table_shadow_path(
            disk.path, backup_meta.get_sanitized_name(), table.path_on_disk
        )
        return not dir_is_empty(shadow_path, CLOUD_STORAGE_EXCLUDE_FILE_NAMES)

    def upload_detached_part(
        self,
        backup_meta: BackupMetadata,
        detached_part: DetachedPart,
        callback: Callable,
    ) -> None:
        """Upload a detached part without removing it from ClickHouse storage."""
        logging.debug(
            'Uploading detached data part {} of "{}"."{}" from disk {}',
            detached_part.name,
            detached_part.database,
            detached_part.table,
            detached_part.disk_name,
        )
        remote_dir_path = _detached_part_path(
            self.get_backup_path(backup_meta.name),
            detached_part.database,
            detached_part.table,
            detached_part.disk_name,
            detached_part.name,
        )
        remote_path = os.path.join(remote_dir_path, detached_part.name + ".tar")
        try:
            self._storage_loader.upload_files_tarball(
                dir_path=detached_part.path,
                files=detached_part.files,
                remote_path=remote_path,
                is_async=True,
                encryption=backup_meta.encrypted,
                delete=False,
                callback=callback,
            )
        except Exception as e:
            raise StorageError(f"Failed to create async upload of {remote_path}") from e

    def upload_cloud_storage_metadata(
        self,
        backup_meta: BackupMetadata,
        disk: Disk,
        table: Table,
        source_disk: Disk | None = None,
    ) -> None:
        """
        Upload disk metadata files of a table as a tarball.

        Metadata is read from source_disk when data is copied into the backup:
        ClickHouse writes metadata of the copies to a temporary disk.
        """
        self.claim_cloud_storage(backup_meta.name)
        assert table.path_on_disk, f"Table {table} doesn't store data on disk"

        backup_name = backup_meta.get_sanitized_name()
        compression = backup_meta.cloud_storage.compressed
        remote_path = cloud_storage_metadata_archive_path(
            self.get_backup_path(backup_name),
            table.database,
            table.name,
            disk.name,
            compression,
        )
        shadow_path = _table_shadow_path(
            (source_disk or disk).path, backup_name, table.path_on_disk
        )

        logging.debug(f'Uploading "{shadow_path}" content to "{remote_path}"')

        try:
            self._storage_loader.upload_files_tarball_scan(
                dir_path=shadow_path,
                remote_path=remote_path,
                tar_base_dir=table.path_on_disk,
                exclude_file_names=CLOUD_STORAGE_EXCLUDE_FILE_NAMES,
                is_async=True,
                encryption=backup_meta.cloud_storage.encrypted,
                delete=False,
                compression=compression,
                file_reader=(
                    self._read_plaintext_cloud_metadata
                    if not backup_meta.cloud_storage.encrypted
                    else None
                ),
            )
        except StorageError:
            raise
        except Exception as e:
            msg = f'Failed to upload "{shadow_path}" content to "{remote_path}"'
            raise StorageError(msg) from e

    def upload_named_collections_ddl_from_file(
        self, local_path: str, backup_name: str, nc_name: str
    ) -> None:
        """
        Upload named collection create statement file.
        """
        remote_path = _named_collections_data_path(
            self.get_backup_path(backup_name), nc_name
        )
        try:
            logging.debug('Uploading named collection create statement "{}"', nc_name)
            self._storage_loader.upload_file(
                local_path, remote_path=remote_path, encryption=True
            )
        except Exception as e:
            msg = f"Failed to create async upload of {remote_path}"
            raise StorageError(msg) from e

    def upload_workload_entity(
        self, backup_name: str, entity_name: str, statement: str
    ) -> None:
        """
        Upload workload entity create statement.
        """
        remote_path = _workload_entities_data_path(
            self.get_backup_path(backup_name), entity_name
        )
        try:
            logging.debug(
                'Uploading workload entity create statement "{}"', entity_name
            )
            self._storage_loader.upload_data(
                statement, remote_path=remote_path, encryption=True
            )
        except Exception as e:
            msg = f"Failed to create async upload of {remote_path}"
            raise StorageError(msg) from e

    def get_udf_create_statement(
        self, backup_meta: BackupMetadata, filename: str
    ) -> str:
        """
        Download user defined function create statement.
        """
        remote_path = self._get_escaped_if_exists(
            _udf_data_path, self.get_backup_path(backup_meta.name), filename
        )
        return self._storage_loader.download_data(remote_path, encryption=True)

    def get_local_nc_create_statement(self, nc_name: str) -> str | None:
        """
        Read named collection create statement from local file.
        """
        local_path = os.path.join(
            self._named_collections_path, f"{escape_metadata_file_name(nc_name)}.sql"
        )
        try:
            return Path(local_path).read_bytes().decode("utf-8")
        except OSError as e:
            logging.debug(
                'Cannot load a create statement of the named collection "{}": {}',
                nc_name,
                str(e),
            )
            return None

    def get_named_collection_create_statement(
        self, backup_meta: BackupMetadata, filename: str
    ) -> str:
        """
        Download named collection create statement.
        """
        remote_path = _named_collections_data_path(
            self.get_backup_path(backup_meta.name), filename
        )
        return self._storage_loader.download_data(remote_path, encryption=True)

    def get_workload_entity_create_statement(
        self, backup_meta: BackupMetadata, filename: str
    ) -> str:
        """
        Download workload entity create statement.
        """
        remote_path = _workload_entities_data_path(
            self.get_backup_path(backup_meta.name), filename
        )
        return self._storage_loader.download_data(remote_path, encryption=True)

    def get_backup_names(self) -> Sequence[str]:
        """
        Get names of existing backups.
        """
        return self._storage_loader.list_dir(
            self._config["path_root"], recursive=False, absolute=False
        )

    def get_delete_pending(self, backup_name: str) -> dict | None:
        """Read deletion intent independently of the backup's metadata."""
        path = os.path.join(
            self.get_backup_path(backup_name), DELETE_PENDING_FNAME
        ).lstrip("/")
        try:
            if not self._storage_loader.path_exists(path):
                return None
            marker = json.loads(self._storage_loader.download_data(path))
            references = marker["referenced_by"]
            valid = (
                isinstance(marker["version"], int),
                not isinstance(marker["version"], bool),
                marker["version"] == 1,
                marker["backup_name"] == backup_name,
                marker["state"] in ("deleting", "partially_deleted"),
                isinstance(marker["requested_at"], str),
                isinstance(marker["reason"], str),
            )
            if not all(valid):
                raise ValueError("Invalid deletion marker")
            if references is not None and (
                not isinstance(references, list)
                or not all(isinstance(name, str) for name in references)
                or not isinstance(marker["references_checked_at"], str)
            ):
                raise ValueError("Invalid deletion marker references")
            return marker
        except Exception as error:
            raise StorageError(
                f"Failed to read deletion marker for {backup_name}"
            ) from error

    def save_delete_pending(
        self,
        backup_name: str,
        reason: str,
        referenced_by: Sequence[str] | None = None,
        *,
        last_error: str | None = None,
    ) -> dict:
        """Persist intent and optionally replace a completely checked reference snapshot.

        Call under the storage lock. None preserves the last successful snapshot;
        an empty sequence records a completed scan that found no references.
        """
        marker = self.get_delete_pending(backup_name)
        timestamp = now().isoformat()
        if marker is None:
            marker = {
                "version": 1,
                "backup_name": backup_name,
                "state": "deleting",
                "requested_at": timestamp,
                "reason": reason,
                "referenced_by": None,
                "references_checked_at": None,
            }
        marker["last_attempt_at"] = timestamp
        marker["last_error"] = last_error
        if referenced_by is not None:
            marker["referenced_by"] = sorted(set(referenced_by))
            marker["references_checked_at"] = timestamp
            marker["state"] = "partially_deleted" if referenced_by else "deleting"
        path = os.path.join(
            self.get_backup_path(backup_name), DELETE_PENDING_FNAME
        ).lstrip("/")
        try:
            self._storage_loader.upload_data(json.dumps(marker), remote_path=path)
        except Exception as error:
            raise StorageError(
                f"Failed to save deletion marker for {backup_name}"
            ) from error
        return marker

    def get_pending_deletions(self) -> dict[str, dict]:
        """Discover deletion intents even when both backup manifests are gone."""
        markers = {}
        for name in self.get_backup_names():
            marker = self.get_delete_pending(name)
            if marker is not None:
                markers[name] = marker
        return markers

    def cloud_storage_owned(self, backup_name: str) -> bool:
        """Verify a claim created before writing cloud payload into an empty prefix."""
        path = os.path.join(
            self.get_cloud_storage_path(backup_name), CLOUD_STORAGE_OWNER_FNAME
        ).lstrip("/")
        if not self._storage_loader.path_exists(path):
            return False
        try:
            claim = json.loads(self._storage_loader.download_data(path))
            if (
                claim != {"version": 1, "backup_name": backup_name}
                or not isinstance(claim["version"], int)
                or isinstance(claim["version"], bool)
            ):
                raise ValueError("Conflicting cloud storage owner")
            return True
        except Exception as error:
            raise StorageError(
                f"Invalid cloud storage ownership for {backup_name}"
            ) from error

    def is_cloud_storage_companion(
        self, name: str, owner: str, *, allow_legacy: bool = False
    ) -> bool:
        """Identify a separate cloud payload directory by its contents and owner."""
        children = set(
            self._storage_loader.list_dir(
                self.get_backup_path(name), recursive=False, absolute=False
            )
        )
        if not children or children - {
            "disks",
            "cloud_storage",
            CLOUD_STORAGE_OWNER_FNAME,
        }:
            return False
        if CLOUD_STORAGE_OWNER_FNAME in children:
            return self.cloud_storage_owned(owner)
        if allow_legacy:
            backup = self.get_backup(owner, use_light_meta=True, allow_pending=True)
            settings = backup or self.get_cloud_storage_backup(owner)
            return settings is not None and settings.cloud_storage.enabled
        return False

    def claim_cloud_storage(self, backup_name: str, *, adopt: bool = False) -> None:
        """Claim empty cloud directories, or adopt legacy data after explicit owner confirmation."""
        if adopt:
            backup = self.get_backup(backup_name)
            if backup is None or not backup.cloud_storage.enabled:
                raise StorageError(
                    "Legacy adoption requires readable full cloud metadata"
                )
            sanitized = sanitize_backup_name(backup_name)
            for name in self.get_backup_names():
                if name == backup_name or sanitize_backup_name(name) != sanitized:
                    continue
                children = self._storage_loader.list_dir(
                    self.get_backup_path(name), recursive=False, absolute=False
                )
                if (
                    name != sanitized
                    or not children
                    or not set(children)
                    <= {"disks", "cloud_storage", CLOUD_STORAGE_OWNER_FNAME}
                ):
                    raise StorageError(f"Cloud prefix conflicts with backup {name}")
        if self.cloud_storage_owned(backup_name):
            return
        if not adopt and self._list_backup_cloud_files(backup_name):
            raise StorageError(
                f"Cloud prefix of {backup_name} is not owned; use adopt-cloud-storage after verifying its owner"
            )
        path = os.path.join(
            self.get_cloud_storage_path(backup_name), CLOUD_STORAGE_OWNER_FNAME
        ).lstrip("/")
        self._storage_loader.upload_data(
            json.dumps({"version": 1, "backup_name": backup_name}), remote_path=path
        )

    def get_cloud_storage_backup(self, backup_name: str) -> CloudStorageBackup | None:
        """Read independent restore settings; absence never implies cloud ownership."""
        path = os.path.join(
            self.get_backup_path(backup_name), CLOUD_STORAGE_INFO_FNAME
        ).lstrip("/")
        if not self._storage_loader.path_exists(path):
            return None
        try:
            data = json.loads(self._storage_loader.download_data(path))
            cloud = data["cloud_storage"]
            if not isinstance(cloud, dict):
                raise ValueError("Invalid cloud storage descriptor")
            valid: tuple[bool, ...] = (
                isinstance(data["version"], int),
                not isinstance(data["version"], bool),
                data["version"] == 1,
                data["backup_name"] == backup_name,
                all(
                    isinstance(cloud[field], bool)
                    for field in ("encryption", "compression", "data_copied")
                ),
                isinstance(cloud["disks"], list),
                all(isinstance(disk, str) and disk for disk in cloud["disks"]),
            )
            if not all(valid):
                raise ValueError("Invalid cloud storage descriptor")
            encryption = cloud.get("data_encryption")
            if encryption is not None:
                if not isinstance(encryption, dict):
                    raise ValueError("Invalid cloud data encryption descriptor")
                valid = (
                    set(encryption) == {"version", "type", "chunk_size", "key_id"},
                    isinstance(encryption["version"], int),
                    not isinstance(encryption["version"], bool),
                    encryption["version"] == 1,
                    isinstance(encryption["type"], str),
                    isinstance(encryption["chunk_size"], int),
                    not isinstance(encryption["chunk_size"], bool),
                    encryption["chunk_size"] > 0,
                    isinstance(encryption["key_id"], str),
                    len(encryption["key_id"]) == 32,
                )
                if not all(valid):
                    raise ValueError("Invalid cloud data encryption descriptor")
                get_encryption_class(encryption["type"])
            return CloudStorageBackup(backup_name, CloudStorageMetadata.load(cloud))
        except Exception as error:
            raise StorageError(
                f"Failed to read cloud storage descriptor for {backup_name}"
            ) from error

    def _load_metadata(
        self, path: str, allow_legacy_encryption: bool
    ) -> BackupMetadata:
        try:
            data = self._storage_loader.download_data(path, encoding=None)
            try:
                backup = BackupMetadata.load_json(data)
                if allow_legacy_encryption:
                    backup.metadata_encrypted = False
                return backup
            except (json.JSONDecodeError, UnicodeDecodeError):
                if not allow_legacy_encryption:
                    raise
            # Reuse the download pipeline's decryption without fetching the object again.
            data = self._storage_loader.decrypt_data(data)
            backup = BackupMetadata.load_json(data)
            backup.metadata_encrypted = True
            return backup
        except CryptoError as e:
            raise StorageError(
                f"Failed to decrypt legacy backup metadata {path}: "
                "incorrect encryption key or corrupt ciphertext"
            ) from e
        except ConfigurationError as e:
            raise StorageError(
                f"Backup metadata {path} is not valid plaintext JSON; {e}"
            ) from e
        except Exception as e:
            raise StorageError(f"Failed to download backup metadata {path}") from e

    def get_backup(
        self,
        backup_name: str,
        use_light_meta: bool = False,
        *,
        allow_pending: bool = False,
        fallback_to_full: bool = True,
    ) -> BackupMetadata | None:
        """
        Download metadata, optionally falling back to full when light is missing or unreadable.

        Return only light fields on fallback to keep backup listings small.
        """
        if not allow_pending and self.get_delete_pending(backup_name) is not None:
            raise StorageError(f"Backup {backup_name} is pending deletion")
        path = (
            self._backup_light_metadata_path(backup_name)
            if use_light_meta
            else self._backup_metadata_path(backup_name)
        )

        light_error = None
        backup: BackupMetadata | None
        try:
            if self._storage_loader.path_exists(path):
                backup = self._load_metadata(path, not use_light_meta)
                if backup.name != backup_name:
                    raise StorageError(
                        f"Metadata name does not match backup directory {backup_name}"
                    )
                if not use_light_meta:
                    self._validate_reference_parts(backup)
                return backup
        except (StorageError, S3RetryingError) as error:
            if not use_light_meta or not fallback_to_full:
                raise
            light_error = error

        if not use_light_meta or not fallback_to_full:
            return None
        backup = self.get_backup(backup_name, allow_pending=allow_pending)
        if backup is None:
            if light_error is not None:
                raise light_error
            return None
        logging.warning(
            "Using full metadata instead of light for backup {}", backup_name
        )
        try:
            return BackupMetadata.load(backup.dump(light=True))
        except Exception as error:
            raise StorageError(
                f"Failed to derive light metadata for backup {backup_name}"
            ) from error

    def export_is_published(self, backup: BackupMetadata) -> bool:
        """Require agreement between the records written at export publication."""
        light = self.get_backup(
            backup.name, use_light_meta=True, fallback_to_full=False
        )
        if (
            light is None
            or backup.state not in (BackupState.CREATED, BackupState.PARTIALLY_DELETED)
            or (
                light.start_time,
                light.hostname,
                light.state,
                light.copy_scopes,
                light.copy_updated_at,
                light.copy_encryption,
            )
            != (
                backup.start_time,
                backup.hostname,
                backup.state,
                backup.copy_scopes,
                backup.copy_updated_at,
                backup.copy_encryption,
            )
            or light.cloud_storage.dump() != backup.cloud_storage.dump()
        ):
            return False
        if not backup.cloud_storage.enabled:
            return True
        cloud = self.get_cloud_storage_backup(backup.name)
        return (
            cloud is not None
            and cloud.cloud_storage.dump() == backup.cloud_storage.dump()
        )

    # pylint: disable=too-many-locals,too-many-branches
    def get_backups(
        self,
        use_light_meta: bool = False,
        *,
        unreadable: dict[str, str] | None = None,
        strict_inventory: bool = False,
        pending: dict[str, dict] | None = None,
        excluded_backup_names: frozenset[str] = frozenset(),
    ) -> list[BackupMetadata]:
        """
        Return existing backups, newest first.

        If unreadable is provided, collect per-backup read errors there.
        Skip names in excluded_backup_names without reading their metadata.
        """
        logging.debug(
            "Collecting {} of existing backups",
            "light metadata" if use_light_meta else "metadata",
        )

        backups = []
        names = self.get_backup_names()
        companions = {
            sanitize_backup_name(name)
            for name in names
            if sanitize_backup_name(name) != name
        }
        names = [name for name in names if name not in excluded_backup_names]
        for name in names:
            try:
                marker = self.get_delete_pending(name)
            except StorageError as marker_error:
                if (strict_inventory and pending is None) or unreadable is None:
                    raise
                unreadable[name] = str(marker_error)
                logging.warning("{}", marker_error)
                continue
            if marker is not None:
                if pending is not None:
                    pending[name] = marker
                continue
            logging.debug(
                "Collecting {} of backup: {}",
                "light metadata" if use_light_meta else "metadata",
                name,
            )
            try:
                backup = self.get_backup(name, use_light_meta)
            except (StorageError, S3RetryingError) as exc:
                if unreadable is None:
                    raise
                error: BaseException = exc
                while error.__cause__ is not None:
                    error = error.__cause__
                message = str(error).strip().split("\n", 1)[0]
                unreadable[name] = (
                    (
                        "corrupt_metadata"
                        if isinstance(error, (ValueError, KeyError, TypeError))
                        else "metadata_unavailable"
                    )
                    if strict_inventory
                    else f"{type(error).__name__}: {message}"
                )
                logging.exception("Failed to read metadata of backup {}", name)
                continue
            if backup:
                backups.append(backup)
            elif strict_inventory:
                if name in companions:
                    owners = [
                        owner
                        for owner in names
                        if owner != name and sanitize_backup_name(owner) == name
                    ]
                    if len(owners) == 1 and self.is_cloud_storage_companion(
                        name, owners[0]
                    ):
                        continue
                if not self._storage_loader.list_dir(
                    self.get_backup_path(name), recursive=True, absolute=False
                ):
                    continue
                if unreadable is None:
                    raise StorageError(f"Missing metadata for backup {name}")
                unreadable[name] = "missing_metadata"

        return sorted(backups, key=lambda b: b.start_time, reverse=True)

    def reload_backup(
        self, backup: BackupMetadata, use_light_meta: bool = False
    ) -> BackupMetadata:
        """
        Reload backup metadata.
        """
        path = (
            self._backup_light_metadata_path(backup.name)
            if use_light_meta
            else self._backup_metadata_path(backup.name)
        )

        reloaded = self._load_metadata(path, not use_light_meta)
        if reloaded.name != backup.name:
            raise StorageError(
                f"Metadata name does not match backup directory {backup.name}"
            )
        if not use_light_meta:
            self._validate_reference_parts(reloaded)
        return reloaded

    @staticmethod
    def _validate_reference_parts(backup: BackupMetadata) -> None:
        """Reject malformed links before treating a manifest as a complete reference map."""
        try:
            for table in backup.get_tables():
                for raw in table.raw_metadata["parts"].values():
                    if any(
                        raw.get(field) is not None and not isinstance(raw[field], str)
                        for field in ("link", "link_part_name")
                    ):
                        raise ValueError("Invalid raw part reference")
            for part in backup.get_parts():
                valid = (
                    part.link is None
                    or (
                        isinstance(part.link, str)
                        and bool(part.link)
                        and "/" not in part.link
                        and part.link not in (".", "..")
                    ),
                    isinstance(part.deduplicated_part_name, str),
                    bool(part.deduplicated_part_name),
                    part.deduplicated_part_name not in (".", ".."),
                    "/" not in part.deduplicated_part_name,
                )
                if not all(valid):
                    raise ValueError("Invalid part reference")
        except Exception as error:
            raise StorageError(
                f"Invalid part references of backup {backup.name}"
            ) from error

    def get_database_create_statement(
        self, backup_meta: BackupMetadata, db_name: str
    ) -> str:
        """
        Download and return database create statement.
        """
        remote_path = _db_metadata_path(self.get_backup_path(backup_meta.name), db_name)
        return self._storage_loader.download_data(
            remote_path, encryption=backup_meta.encrypted
        )

    def get_database_create_statements(
        self, backup_meta: BackupMetadata, db_names: list[str]
    ) -> list[tuple[str, str]]:
        """
        Download and return database create statements.
        """
        remote_path = _db_metadata_path_tar(self.get_backup_path(backup_meta.name))
        if not self._storage_loader.path_exists(remote_path):
            logging.debug(
                f"File {remote_path} doesn't exist, fallback to old metadata style"
            )
            return [
                (db_name, self.get_database_create_statement(backup_meta, db_name))
                for db_name in db_names
            ]

        data: list[tuple[str, Any]] = self._storage_loader.download_data_tarball(
            remote_path, encryption=backup_meta.encrypted
        )
        for i, (name, sql) in enumerate(data):
            data[i] = (name, sql.decode("utf-8", errors="surrogateescape"))
        return data

    def write_database_metadata(self, db: Database, db_sql: str) -> None:
        """
        Write db sql to metadata file to prepare ATTACH query.
        """
        metadata_path = os.path.join(
            self._metadata_path, f"{escape_metadata_file_name(db.name)}.sql"
        )
        with open(metadata_path, "w", encoding="utf-8") as f:
            f.write(db_sql)

    def get_table_create_statement(
        self, backup_meta: BackupMetadata, db_name: str, table_name: str
    ) -> str:
        """
        Download and return table create statement.
        """
        remote_path = _table_metadata_path(
            self.get_backup_path(backup_meta.name), db_name, table_name
        )
        data = self._storage_loader.download_data(
            remote_path, encryption=backup_meta.encrypted, encoding=None
        )
        return data.decode("utf-8", errors="surrogateescape")

    def get_table_create_statements(
        self,
        backup_meta: BackupMetadata,
        db_name: str,
        table_names: list[str],
        *,
        keep_going: bool = False,
    ) -> list[tuple[str, str]]:
        """
        Download and return table create statements.
        """
        remote_path = _table_metadata_path_tar(
            self.get_backup_path(backup_meta.name), db_name
        )
        if not self._storage_loader.path_exists(remote_path):
            logging.debug(
                f"File {remote_path} doesn't exist, fallback to old metadata style"
            )
            statements = []
            for table_name in table_names:
                try:
                    statement = self.get_table_create_statement(
                        backup_meta, db_name, table_name
                    )
                except Exception as error:
                    if not keep_going:
                        raise
                    logging.warning(
                        "Failed to load schema for table {}.{}: {}. "
                        "Skipping schema and data restore due to --keep-going flag",
                        db_name,
                        table_name,
                        repr(error),
                    )
                    continue
                statements.append((table_name, statement))
            return statements

        data: list[tuple[str, Any]] = self._storage_loader.download_data_tarball(
            remote_path,
            encryption=backup_meta.encrypted,
            compression=False,
        )
        for i, (name, sql) in enumerate(data):
            data[i] = (name, sql.decode("utf-8", errors="surrogateescape"))
        return data

    def download_access_control_file(
        self, local_path: str, backup_name: str, file_name: str
    ) -> None:
        """
        Download access control object metadata and save on disk.
        """
        validate_access_control_filenames([file_name])
        _validate_part_file_paths(local_path, [file_name])
        remote_path = _access_control_data_path(
            self.get_backup_path(backup_name), file_name
        )
        local_path = os.path.join(local_path, file_name)
        logging.debug(
            'Downloading access control metadata "{}" to "{}', remote_path, local_path
        )
        try:
            with open(local_path, "xb", buffering=0) as destination:
                self._storage_loader.download_file(
                    remote_path, destination, encryption=True
                )
        except Exception as e:
            msg = f"Failed to download access control metadata file {remote_path}"
            raise StorageError(msg) from e

    def check_access_control_file(self, backup_name: str, file_name: str) -> bool:
        """
        Check that access control file of a backup is present in storage.
        """
        remote_path = _access_control_data_path(
            self.get_backup_path(backup_name), file_name
        )
        return self._storage_loader.path_exists(remote_path)

    def download_access_control(self, local_path: str, backup_name: str) -> None:
        """
        Download access control object metadata and save on disk.
        """
        remote_path = _access_control_data_path(
            self.get_backup_path(backup_name), ACCESS_CONTROL_FNAME
        )
        logging.debug(
            'Downloading access control metadata "{}" to "{}', remote_path, local_path
        )
        try:
            self._storage_loader.download_files(
                remote_path, local_path, encryption=True, local_part=False
            )
        except Exception as e:
            msg = f"Failed to download access control metadata file {remote_path}"
            raise StorageError(msg) from e

    def download_data_part(
        self,
        backup_meta: BackupMetadata,
        part: PartMetadata,
        fs_part_path: str,
        callback: Callable,
        on_error: Callable[[PartMetadata, BaseException], None] | None = None,
    ) -> None:
        """
        Download a whole part, reporting success only after every file is written.
        """
        stored_part = part.resolve_stored_reference(backup_meta.name)
        pending = 1 if part.tarball else len(part.files)
        failed = False

        def downloaded() -> None:
            nonlocal pending
            pending -= 1
            if pending == 0 and not failed:
                callback(part)

        def download_failed(error: BaseException) -> None:
            nonlocal failed
            if not failed:
                failed = True
                if on_error:
                    on_error(part, error)

        logging.debug(
            'Downloading data part {} (stored as {}) of "{}"."{}"',
            part.name,
            stored_part.name,
            part.database,
            part.table,
        )

        try:
            if not part.tarball:
                _validate_part_file_paths(fs_part_path, part.files)
            os.makedirs(fs_part_path, exist_ok=True)

            backup_path = self.get_backup_path(stored_part.owner)
            remote_dir_path = self._get_escaped_if_exists(
                _part_path,
                backup_path,
                stored_part.database,
                stored_part.table,
                stored_part.name,
            )

            if part.tarball:
                remote_path = os.path.join(remote_dir_path, f"{stored_part.name}.tar")
                logging.debug("Downloading part tarball file: {}", remote_path)
                self._storage_loader.download_files(
                    remote_path=remote_path,
                    local_path=fs_part_path,
                    is_async=True,
                    encryption=part.encrypted,
                    callback=downloaded,
                    on_error=download_failed,
                )
            else:
                # ExecPool invokes callbacks in the collecting thread. Count all
                # files up front, also when workers=0 runs callbacks during submit.
                for filename in part.files:
                    local_path = os.path.join(fs_part_path, filename)
                    remote_path = os.path.join(remote_dir_path, filename)
                    logging.debug("Downloading part file: {}", remote_path)
                    os.makedirs(os.path.dirname(local_path), exist_ok=True)
                    self._storage_loader.download_file(
                        remote_path=remote_path,
                        local_path=local_path,
                        is_async=True,
                        encryption=part.encrypted,
                        callback=downloaded,
                        on_error=download_failed,
                    )
                if not part.files:
                    callback(part)
        except (Exception, TerminatingSignal) as error:
            # Includes failures before submit. Later successful file callbacks
            # must not publish a partially scheduled part as downloaded.
            download_failed(error)
            raise

    def download_detached_part(
        self,
        backup_meta: BackupMetadata,
        part: DetachedPartMetadata,
        fs_part_path: str,
        callback: Callable | None = None,
    ) -> None:
        """Download a detached-part archive to a staging directory."""
        logging.debug(
            'Downloading detached part {} of "{}"."{}" to disk {}',
            part.name,
            part.database,
            part.table,
            part.disk_name,
        )
        os.makedirs(fs_part_path, exist_ok=False)
        remote_dir_path = self._get_escaped_if_exists(
            _detached_part_path,
            self.get_backup_path(backup_meta.name),
            part.database,
            part.table,
            part.disk_name,
            part.name,
        )
        remote_path = os.path.join(remote_dir_path, f"{part.name}.tar")
        try:
            self._storage_loader.download_files(
                remote_path=remote_path,
                local_path=fs_part_path,
                is_async=True,
                encryption=part.encrypted,
                callback=callback,
                local_part=not part.object_storage,
            )
        except Exception as e:
            raise StorageError(
                f"Failed to download detached part tarball file {remote_path}"
            ) from e

    def check_data_part(self, backup_name: str, part: PartMetadata) -> bool:
        """
        Check availability of part data in storage.
        """
        stored_part = part.resolve_stored_reference(backup_name)

        try:
            resolved_backup_path = self.get_backup_path(stored_part.owner)
            remote_dir_path = self._get_escaped_if_exists(
                _part_path,
                resolved_backup_path,
                stored_part.database,
                stored_part.table,
                stored_part.name,
            )
            remote_files = self._storage_loader.list_dir(remote_dir_path)
            files = dict.fromkeys(remote_files, 0)
            tar_name = f"{stored_part.name}.tar"
            if part.tarball and tar_name in files:
                files[tar_name] = self._storage_loader.get_file_size(
                    os.path.join(remote_dir_path, tar_name)
                )
            return self.check_data_part_files(part, files)

        except S3RetryingError:
            logging.warning(
                f"Failed to check data part {part.name}, consider it's broken",
                exc_info=True,
            )
            return False

    def get_table_data_files(
        self, backup_name: str, database: str, table: str, *, strict: bool = False
    ) -> dict[str, dict[str, int]]:
        """
        List data of a table stored in a backup at once: file sizes grouped by part name.

        Backups made by older versions keep data under unescaped names, they are
        listed if nothing is found under escaped ones. A failed listing gives no
        files, so the parts are uploaded again.
        """
        backup_path = self.get_backup_path(backup_name)
        try:
            for escape_names in (True, False):
                prefix = _part_path(
                    backup_path, database, table, "", escape_names=escape_names
                ).strip("/")
                parts: dict[str, dict[str, int]] = {}
                for key, size in self._storage_loader.list_dir_with_sizes(
                    prefix
                ).items():
                    part_name, _, file_name = key[len(prefix) + 1 :].partition("/")
                    parts.setdefault(part_name, {})[file_name] = size
                if not strict and parts:
                    return parts
                if escape_names:
                    escaped = parts
                    if (
                        _part_path(
                            backup_path, database, table, "", escape_names=False
                        ).strip("/")
                        == prefix
                    ):
                        return parts
                elif strict:
                    return {**parts, **escaped}
        except S3RetryingError:
            if strict:
                raise
            logging.warning(
                f"Failed to list data of {database}.{table} in backup {backup_name}, consider it's broken",
                exc_info=True,
            )
        return {}

    def check_data_part_files(self, part: PartMetadata, files: dict[str, int]) -> bool:
        """
        Check data of a part against sizes of its stored files keyed by file name.
        """
        tar_name = f"{part.deduplicated_part_name}.tar"
        if part.tarball:
            if tar_name not in files:
                return False
            target_size = self._target_part_size(part, encrypted=part.encrypted)
            if target_size != files[tar_name]:
                logging.warning(
                    f"Part {tar_name} size not match {target_size} != {files[tar_name]}"
                )
                return False
            return True

        notfound_files = set(part.files) - set(files)
        if notfound_files:
            logging.warning(
                "Some files of part {} were not found: {}",
                part.deduplicated_part_name,
                ", ".join(notfound_files),
            )
            return False

        return True

    def check_detached_part(
        self, backup_name: str, part: DetachedPartMetadata, *, for_restore: bool = False
    ) -> bool:
        """Check archive size and presence, using restore's lookup in for_restore mode."""
        try:
            remote_dir_path = self._get_escaped_if_exists(
                _detached_part_path,
                self.get_backup_path(backup_name),
                part.database,
                part.table,
                part.disk_name,
                part.name,
            )
            remote_path = os.path.join(remote_dir_path, f"{part.name}.tar")
            if for_restore:
                exists = self._storage_loader.path_exists(remote_path)
            else:
                exists = self._storage_loader.list_dir(remote_dir_path) == [
                    f"{part.name}.tar"
                ]
            if not exists:
                logging.warning(
                    "Detached part archive was not found in {}", remote_dir_path
                )
                return False

            actual_size = self._storage_loader.get_file_size(remote_path)
            target_size = self._target_part_size(part, encrypted=part.encrypted)
            if target_size != actual_size:
                logging.warning(
                    f"Detached part {part.name} size does not match {target_size} != {actual_size}"
                )
                return False
            return True
        except S3RetryingError:
            if for_restore:
                raise
            logging.warning(
                f"Failed to check detached data part {part.name}, consider it broken",
                exc_info=True,
            )
            return False

    def list_cloud_storage_metadata_archives(
        self,
        backup_name: str,
        disk_name: str,
        compression: bool,
        desired_tables: Sequence[TableMetadata] | Literal["all"],
        *,
        mixed_format: Literal["prefer_disk", "reject", "include"] = "prefer_disk",
    ) -> Sequence[str]:
        """
        Return remote paths of tarballs with cloud storage metadata of the specified disk.
        """
        if not disk_name or disk_name in (".", "..") or "/" in disk_name:
            raise ConfigurationError(
                "Cloud storage disk name must be one path component"
            )
        backup_path = self.get_backup_path(backup_name)
        # Check if metadata is stored as 'disks/s3.tar.gz' for backwards compatibility
        legacy_archive_path = self.get_legacy_disk_metadata_path(
            backup_name, disk_name, compression
        )
        disk_wide = self._storage_loader.path_exists(legacy_archive_path)
        if disk_wide and mixed_format == "prefer_disk":
            return [legacy_archive_path]

        metadata_directory = os.path.join(
            backup_path, CLOUD_STORAGE_METADATA_DIR, disk_name
        )
        existing_archive_paths = self._storage_loader.list_dir(
            metadata_directory, recursive=True, absolute=True
        )
        # Cleanup reads the keys in these archives. Reject listings outside
        # the requested disk before they can authorize payload deletion.
        for archive_path in existing_archive_paths:
            try:
                relative_path = PurePosixPath(archive_path).relative_to(
                    metadata_directory
                )
            except ValueError as error:
                raise ConfigurationError(
                    "Cloud metadata archive is outside its disk directory"
                ) from error
            if not relative_path.parts or ".." in relative_path.parts:
                raise ConfigurationError(
                    "Cloud metadata archive is outside its disk directory"
                )
        if desired_tables != "all":
            available = set(existing_archive_paths)
            selected = set()
            for table in desired_tables:
                path = cloud_storage_metadata_archive_path(
                    backup_path, table.database, table.name, disk_name, compression
                )
                if path not in available:
                    legacy = _legacy_table_archive_path(metadata_directory, path)
                    if legacy not in available:
                        if not disk_wide:
                            logging.warning(f"Missing path {path} on remote")
                        continue
                    path = legacy
                selected.add(path)
            existing_archive_paths = list(selected)

        if disk_wide:
            if mixed_format == "include":
                return [legacy_archive_path, *existing_archive_paths]
            # A copied disk can contain both disk-wide and per-table archives.
            # Selecting the disk-wide archive alone would silently omit those parts.
            if any(
                path.endswith((".tar", ".tar.gz")) for path in existing_archive_paths
            ):
                raise StorageError(
                    f'Cloud metadata for "{backup_name}" on disk "{disk_name}" contains '
                    "both disk-wide and per-table archives. Restore cannot select all parts safely."
                )
            return [legacy_archive_path]
        return existing_archive_paths

    def list_restore_metadata_archives(
        self,
        backup: BackupMetadata | CloudStorageBackup,
        disk_name: str,
        desired_tables: Sequence[TableMetadata] | Literal["all"],
    ) -> Sequence[str]:
        """Select archives for restore, including owners with only a restore descriptor."""
        return self.list_cloud_storage_metadata_archives(
            backup.get_sanitized_name(),
            disk_name,
            backup.cloud_storage.compressed,
            desired_tables,
            mixed_format=(
                "reject"
                if (
                    backup.cloud_storage.source
                    or (isinstance(backup, BackupMetadata) and backup.copied_from)
                )
                else "prefer_disk"
            ),
        )

    def get_legacy_disk_metadata_path(
        self, backup_name: str, disk_name: str, compressed: bool
    ) -> str:
        """Return the key of the shared metadata archive in older backups."""
        return cloud_storage_metadata_archive_path(
            self.get_backup_path(backup_name), None, None, disk_name, compressed
        )

    @contextmanager
    def _get_cloud_storage_metadata_dst(
        self,
        backup_meta: BackupMetadata | CloudStorageBackup,
        disk: Disk,
        file_path: str | None = None,
    ) -> Iterator[str | BinaryIO]:
        """
        Opening file only once is necessary when file is actually a named pipe.
        Reader may receive EOF when file is closed, but not all metadata is downloaded.
        """
        if file_path:
            with open(file_path, "bw", buffering=0) as file:
                yield file
        else:
            backup_name = backup_meta.get_sanitized_name()
            path = os.path.join(disk.path, "shadow", backup_name)
            os.makedirs(path, exist_ok=True)
            yield path

    def has_cloud_storage_metadata(
        self, backup_name: str, database: str, table: str, disk_name: str
    ) -> bool:
        """
        Check that disk metadata of a table is stored in a backup.
        """
        backup_path = self.get_cloud_storage_path(backup_name)
        return any(
            self._storage_loader.path_exists(
                cloud_storage_metadata_archive_path(
                    backup_path, database, table, disk_name, compressed
                )
            )
            for compressed in (True, False)
        )

    def read_cloud_storage_metadata_archive(
        self, backup_meta: BackupMetadata | CloudStorageBackup, remote_path: str
    ) -> list[tuple[str, bytes]]:
        """Return a mutable list for callers that need the complete archive in memory."""
        archive = self.download_cloud_storage_metadata_archive(backup_meta, remote_path)
        files = []
        continuation = None
        while True:
            batch, continuation = archive.read_batch(continuation)
            files.extend(batch)
            if continuation is None:
                return files

    def download_cloud_storage_metadata_archive(
        self, backup_meta: BackupMetadata | CloudStorageBackup, remote_path: str
    ) -> TemporaryMetadataArchive:
        """Download a complete cloud metadata tarball and transfer its ownership."""
        try:
            with NamedTemporaryFile(delete=False) as destination:
                path = destination.name
            try:
                self._storage_loader.download_file(
                    remote_path,
                    path,
                    encryption=backup_meta.cloud_storage.encrypted,
                    compression=backup_meta.cloud_storage.compressed,
                )
                return TemporaryMetadataArchive(path)
            except BaseException:
                Path(path).unlink(missing_ok=True)
                raise
        except Exception as e:
            msg = f'Failed to download tarball file "{remote_path}"'
            raise StorageError(msg) from e

    def read_cloud_copy_manifest(
        self, backup_name: str
    ) -> list[tuple[dict, CloudObjectDeletionIndex]]:
        """Read planned external keys grouped by the destination of each attempt."""
        return CloudCleanupManifests(
            self._storage_loader, self.get_backup_path(backup_name)
        ).keys()

    def collect_cloud_object_keys_for_deletion(
        self, backup_meta: BackupMetadata, object_prefix: str
    ) -> CloudObjectDeletionIndex:
        """Read archived disk metadata to select copied payload objects for deletion.

        Reject keys outside the copy's prefix. Archive deletion is a separate
        step, so the returned index identifies payload objects only. Archive
        reads and key storage use the same disk-backed primitives as copy.
        """
        object_keys_to_delete = CloudObjectDeletionIndex()
        if backup_meta.cloud_storage.source:
            object_keys_to_delete.update(self._prune_journal(backup_meta).keys())
        linked = {
            part.logical_identity for part in backup_meta.get_parts() if part.link
        }
        tables = CloudArchiveTables.from_backup(backup_meta) if linked else None
        for disk, path, archive in self._cloud_cleanup_archives(backup_meta):
            identify = tables.for_disk(disk) if tables else None
            for entry_path, metadata_contents in archive.iter_files():
                if identify and identify(path, entry_path) in linked:
                    continue
                if os.path.basename(entry_path) not in CLOUD_STORAGE_EXCLUDE_FILE_NAMES:
                    object_keys_to_delete.update(
                        _resolve_cloud_object_keys_within_prefix(
                            metadata_contents, object_prefix
                        )
                    )
        return object_keys_to_delete

    def _prune_journal(self, backup: BackupMetadata) -> CloudPruneJournal:
        assert backup.cloud_storage.source
        return CloudPruneJournal(
            self._storage_loader,
            self.get_backup_path(backup.name),
            dict(backup.cloud_storage.source),
        )

    def _cloud_cleanup_archives(
        self, backup_meta: BackupMetadata
    ) -> Iterator[tuple[str, str, TemporaryMetadataArchive]]:
        # A partial delete can remove an owned part from logical metadata while
        # its archive and objects remain. Read each existing archive, even when
        # the remaining parts on that disk are all links.
        required_disks = set(backup_meta.select_disks_with_stored_cloud_parts())
        for disk_name in backup_meta.cloud_storage.disks:
            archive_paths = self.list_cloud_storage_metadata_archives(
                backup_meta.get_sanitized_name(),
                disk_name,
                backup_meta.cloud_storage.compressed,
                "all",
                mixed_format="include",
            )
            if not archive_paths and disk_name in required_disks:
                raise InvalidBackupStruct(
                    f'Cannot identify copied cloud objects: disk metadata for "{disk_name}" is missing'
                )
            for archive_path in archive_paths:
                yield disk_name, archive_path, self.download_cloud_storage_metadata_archive(
                    backup_meta, archive_path
                )

    def prepare_partial_cloud_cleanup(
        self,
        backup: BackupMetadata,
        retained: set[tuple[str, str, str]],
        prefix: str,
        delete_keys: Callable[[CloudObjectDeletionIndex], None],
    ) -> Callable[[], None]:
        """Scan all archives before deciding which objects the surviving parts can release."""
        journal = self._prune_journal(backup)
        candidates = CloudObjectDeletionIndex()
        candidates.update(journal.keys())
        had_pending = bool(candidates)
        missing = set(retained)
        linked = {part.logical_identity for part in backup.get_parts() if part.link}
        replacements = {}
        tables = CloudArchiveTables.from_backup(backup)
        for disk, path, archive in self._cloud_cleanup_archives(backup):
            identify = tables.for_disk(disk)
            changed = False
            with closing(MetadataArchiveWriter()) as writer:
                for member, data in archive.iter_files(include_empty=True):
                    identity = identify(path, member)
                    keep = identity is None or identity in retained
                    if keep:
                        writer.append((member, data))
                    else:
                        changed = True
                        # Older archives can contain members of outgoing links. Their
                        # relative keys describe the other owner's storage.
                        if identity in linked:
                            continue
                    if (
                        not data
                        or os.path.basename(member) in CLOUD_STORAGE_EXCLUDE_FILE_NAMES
                    ):
                        continue
                    keys = _resolve_cloud_object_keys_within_prefix(data, prefix)
                    if keep:
                        candidates.protect(keys)
                        if identity:
                            missing.discard(identity)
                    else:
                        candidates.update(keys)
                if changed:
                    replacements[path] = writer.finish()
        if missing:
            raise InvalidBackupStruct(
                f"Disk metadata of retained cloud parts is missing: {sorted(missing)}"
            )

        def prune():
            # After a TAR is replaced, only the journal can identify its removed keys.
            if candidates:
                journal.save(candidates)
            for path, replacement in replacements.items():
                self.upload_cloud_storage_metadata_files(backup, path, replacement)
                self.wait()
            if candidates:
                delete_keys(candidates)
            if had_pending or candidates:
                journal.clear()

        return prune

    def upload_cloud_storage_metadata_files(
        self,
        backup_meta: BackupMetadata,
        remote_path: str,
        files: MetadataFiles,
        callback: Callable | None = None,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        """
        Upload files with cloud storage metadata as a tarball.
        """
        try:
            archive = (
                files
                if isinstance(files, TemporaryMetadataArchive)
                else spool_metadata(files)
            )
            if not backup_meta.cloud_storage.encrypted:
                continuation = None
                while True:
                    batch, continuation = archive.read_batch(continuation)
                    self._validate_plaintext_cloud_metadata(batch)
                    if continuation is None:
                        break

            pending_archive: TemporaryMetadataArchive | None = archive

            def completed() -> None:
                """Release the upload's archive ownership after its success callback."""
                nonlocal pending_archive
                try:
                    if callback:
                        callback()
                finally:
                    pending_archive = None

            def failed(error: BaseException) -> None:
                """Release the upload's archive ownership after its error callback."""
                nonlocal pending_archive
                try:
                    if on_error:
                        on_error(error)
                finally:
                    pending_archive = None

            self._storage_loader.upload_file(
                local_path=archive.path(),
                is_async=True,
                remote_path=remote_path,
                encryption=backup_meta.cloud_storage.encrypted,
                compression=backup_meta.cloud_storage.compressed,
                callback=completed,
                on_error=failed,
            )
        except StorageError:
            raise
        except Exception as e:
            msg = f'Failed to create async upload of "{remote_path}"'
            raise StorageError(msg) from e

    @staticmethod
    def _read_plaintext_cloud_metadata(file_path: Path) -> bytes:
        """Bound memory and return exactly the bytes checked for plaintext upload."""
        with file_path.open("rb") as source:
            data = source.read(MAX_PLAINTEXT_CLOUD_METADATA_FILE_SIZE + 1)
        if len(data) > MAX_PLAINTEXT_CLOUD_METADATA_FILE_SIZE:
            raise StorageError(
                f'Cannot publish unencrypted disk metadata "{file_path}": '
                "files larger than 1 MiB require cloud_storage.encryption=true"
            )
        BackupLayout._validate_plaintext_cloud_metadata([(str(file_path), data)])
        return data

    @staticmethod
    def _validate_plaintext_cloud_metadata(files: Iterable[tuple[str, bytes]]) -> None:
        """Reject inline contents; empty files carry no data to disclose."""
        for file_name, data in files:
            if not data:
                continue
            try:
                metadata = parse_object_storage_metadata(data)
            except ObjectStorageMetadataError as e:
                raise StorageError(
                    f'Cannot publish unencrypted disk metadata "{file_name}": '
                    "unsupported or malformed metadata"
                ) from e
            if metadata.inline_data:
                raise StorageError(
                    f'Cannot publish unencrypted disk metadata "{file_name}": '
                    "inline file data requires cloud_storage.encryption=true"
                )

    def cloud_storage_metadata_exists(
        self, backup_meta: BackupMetadata, disk: Disk
    ) -> bool:
        """
        Check if cloud storage metadata for a given backup is already present in the shadow directory
        """
        with self._get_cloud_storage_metadata_dst(backup_meta, disk) as path:
            assert isinstance(path, str)
            return os.path.exists(path)

    # pylint: disable=too-many-positional-arguments
    def download_cloud_storage_metadata(
        self,
        backup_meta: BackupMetadata | CloudStorageBackup,
        disk: Disk,
        source_disk_name: str,
        desired_tables: Sequence[TableMetadata] | Literal["all"],
        file_path: str | None = None,
    ) -> None:
        """
        Download files packed in tarball and unpacks them into specified directory.
        It is also possible to download all files to a single tar.
        """
        compression = backup_meta.cloud_storage.compressed
        encryption = backup_meta.cloud_storage.encrypted
        metadata_remote_paths = self.list_restore_metadata_archives(
            backup_meta, source_disk_name, desired_tables
        )

        with self._get_cloud_storage_metadata_dst(backup_meta, disk, file_path) as dst:
            for remote_path in metadata_remote_paths:
                try:
                    if isinstance(dst, str):
                        self._storage_loader.download_files(
                            remote_path=remote_path,
                            local_path=dst,
                            local_part=False,
                            is_async=True,
                            encryption=encryption,
                            compression=compression,
                        )
                    elif isinstance(dst, IOBase):
                        self._storage_loader.download_file(
                            remote_path=remote_path,
                            local_path=dst,
                            is_async=False,
                            encryption=encryption,
                            compression=compression,
                        )
                except Exception as e:
                    msg = f'Failed to download tarball file "{remote_path}"'
                    raise StorageError(msg) from e

    def _legacy_cloud_archives(
        self, backup_name: str, backup: BackupMetadata | None, keys: list[str]
    ) -> set[str]:
        """Verify unclaimed cloud keys and keep the archives needed for a deletion retry."""
        root = self.get_cloud_storage_path(backup_name).lstrip("/")
        disks = f"{root}/{CLOUD_STORAGE_METADATA_DIR}/"
        data = f"{root}/{CLOUD_STORAGE_DATA_DIR}/"
        archives = {key for key in keys if key.startswith(disks)}
        blobs = {key for key in keys if key.startswith(data)}
        if not archives and not blobs:
            return set()

        error = StorageError(
            f"Cloud prefix of {backup_name} is not owned; adopt it before deletion"
        )
        if (
            backup is None
            or backup.name != backup_name
            or not backup_name.isalnum()
            or self._storage_loader.path_exists(f"{root}/{CLOUD_STORAGE_INFO_FNAME}")
        ):
            raise error
        expected = _legacy_archive_disks(backup, root)
        if blobs and backup.cloud_storage.data_copied is not True:
            raise error
        if not archives.issubset(expected):
            raise error
        if not blobs:
            return set()
        for path in archives:
            prefix = f"{data}{expected[path]}/"
            with closing(
                self.download_cloud_storage_metadata_archive(backup, path)
            ) as archive:
                for name, raw in archive.iter_files():
                    if os.path.basename(name) in CLOUD_STORAGE_EXCLUDE_FILE_NAMES:
                        continue
                    metadata = parse_object_storage_metadata(raw)
                    if metadata.full_object_keys:
                        blobs.difference_update(
                            obj.key
                            for obj in metadata.objects
                            if obj.key.startswith(prefix)
                        )
                    else:
                        blobs.difference_update(
                            prefix + obj.key for obj in metadata.objects
                        )
        if blobs:
            raise error
        return archives

    def delete_backup(
        self,
        backup_name: str,
        unfreeze: Callable[[], None],
        *,
        full_backup: BackupMetadata | None = None,
    ) -> None:
        """
        Delete backup data and metadata from storage.
        """
        owns_cloud = self.cloud_storage_owned(backup_name)
        backup_path = self.get_backup_path(backup_name)
        logging.debug("Deleting data in {}", backup_path)
        full_metadata = self._backup_metadata_path(backup_name)
        light_metadata = self._backup_light_metadata_path(backup_name)
        deleting_files = self._storage_loader.list_dir(
            backup_path, recursive=True, absolute=True
        )
        cloud_path = self.get_cloud_storage_path(backup_name)
        if cloud_path != backup_path:
            deleting_files = [
                *deleting_files,
                *self._list_backup_cloud_files(backup_name),
            ]
        deferred_archives = (
            set()
            if owns_cloud
            else self._legacy_cloud_archives(
                backup_name, full_backup, [path.lstrip("/") for path in deleting_files]
            )
        )
        pending_marker = os.path.join(backup_path, DELETE_PENDING_FNAME)
        metadata_paths = {
            full_metadata.lstrip("/"),
            light_metadata.lstrip("/"),
            pending_marker.lstrip("/"),
            os.path.join(backup_path, CLOUD_STORAGE_INFO_FNAME).lstrip("/"),
            os.path.join(backup_path, CLOUD_STORAGE_OWNER_FNAME).lstrip("/"),
        }
        payload_files = [
            path
            for path in deleting_files
            if path.lstrip("/") not in metadata_paths
            and path.lstrip("/") not in deferred_archives
        ]
        self._delete_cloud_archives_last(payload_files, deferred_archives)
        self.wait()
        unfreeze()
        if owns_cloud:
            owner_path = os.path.join(
                self.get_cloud_storage_path(backup_name), CLOUD_STORAGE_OWNER_FNAME
            ).lstrip("/")
            self._storage_loader.delete_files([owner_path], is_async=False)
        descriptor = os.path.join(backup_path, CLOUD_STORAGE_INFO_FNAME)
        if any(path.lstrip("/") == descriptor.lstrip("/") for path in deleting_files):
            self._storage_loader.delete_files([descriptor], is_async=False)
        self._storage_loader.delete_files([full_metadata], is_async=False)
        self._storage_loader.delete_files([light_metadata], is_async=False)
        if any(
            path.lstrip("/") == pending_marker.lstrip("/") for path in deleting_files
        ):
            self._storage_loader.delete_files([pending_marker], is_async=False)

    def clean_pending_backup(
        self,
        backup_name: str,
        references: dict[str, dict[str, set[str]]],
        referenced_by: set[str],
    ) -> bool:
        """Clean local parts using fresh references, leaving uncertain cloud data intact.

        The caller must hold the common exclusive storage lock from the complete
        retained reference scan through cleanup. Existing intent is required. Return
        True only after the prefix and marker are gone; never unfreeze an unknown original.
        """
        if self.get_delete_pending(backup_name) is None:
            raise StorageError(f"No deletion intent for backup {backup_name}")
        backup_path = self.get_backup_path(backup_name)
        protected = {
            _part_path(backup_path, database, table, part, escape_names)
            .lstrip("/")
            .rstrip("/")
            + "/"
            for database, tables in references.items()
            for table, parts in tables.items()
            for part in parts
            for escape_names in (True, False)
        }
        full_backup = None
        if (
            not referenced_by
            and self._list_backup_cloud_files(backup_name)
            and not self.cloud_storage_owned(backup_name)
        ):
            full_backup = self.get_backup(backup_name, allow_pending=True)
            if full_backup is None:
                raise StorageError(
                    f"Cloud storage ownership of backup {backup_name} is unknown; keeping deletion pending"
                )
        self.save_delete_pending(backup_name, "retry", sorted(referenced_by))
        if not referenced_by:
            self.delete_backup(backup_name, lambda: None, full_backup=full_backup)
            return True
        data_path = os.path.join(backup_path, "data")
        files = self._storage_loader.list_dir(data_path, recursive=True, absolute=True)
        prefix = data_path.lstrip("/").rstrip("/") + "/"
        if any(not path.lstrip("/").startswith(prefix) for path in files):
            raise StorageError(
                f"Unexpected data path while deleting backup {backup_name}"
            )
        deleting = []
        for path in files:
            key = path.lstrip("/")
            if not any(
                key[: index + 1] in protected
                for index, char in enumerate(key)
                if char == "/"
            ):
                deleting.append(path)
        if deleting:
            self._delete_files(deleting)
        self.wait()
        return False

    def _delete_cloud_archives_last(
        self, files: Sequence[str], deferred_archives: set[str]
    ) -> None:
        """Keep the archives used to verify legacy blobs until their deletion succeeds."""
        if files:
            self._delete_files(files)
        if deferred_archives:
            self.wait()
            self._delete_files(sorted(deferred_archives))

    def prepare_legacy_cloud_file_deletion(
        self, backup: BackupMetadata, references: dict[str, dict[str, set[str]]]
    ) -> Callable[[], None]:
        """Verify cloud files before partial deletion changes the owner's manifest."""
        files = self._list_backup_cloud_files(backup.name)
        deferred_archives: set[str] = set()
        if files:
            # A missing part has no disk in the manifest. Its dependent may still
            # need cloud files, even if every object belongs to this backup.
            for database, tables in references.items():
                for table, names in tables.items():
                    for name in names:
                        if backup.find_part(database, table, name) is None:
                            raise InvalidBackupStruct(
                                f"Referenced part {database}.{table}/{name} is missing from {backup.name}"
                            )
            deferred_archives = self._legacy_cloud_archives(
                backup.name, backup, [path.lstrip("/") for path in files]
            )
        if deferred_archives:
            files = [
                path for path in files if path.lstrip("/") not in deferred_archives
            ]
        return partial(self._delete_cloud_archives_last, files, deferred_archives)

    def delete_backup_cloud_files(self, backup_name: str) -> None:
        """Remove disk-metadata archives and payload held in backup storage.

        The caller must preserve these files while cloud parts remain referenced
        or external payload still needs its archives for cleanup. External payload
        uses a separately prepared deletion operation.
        """
        logging.debug("Deleting cloud files in backup storage for {}", backup_name)

        files = self._list_backup_cloud_files(backup_name)
        if files and not self.cloud_storage_owned(backup_name):
            raise StorageError(
                f"Cloud prefix of {backup_name} is not owned; adopt it before deletion"
            )
        self._delete_files(files)

    def _list_backup_cloud_files(self, backup_name: str) -> list[str]:
        """
        List disk-metadata archives and cloud payload held in backup storage.

        Only the two directories are listed, never the whole path: it is formed
        from the sanitized backup name and may belong to another backup whose
        name differs only in the characters that get sanitized.
        """
        cloud_storage_path = self.get_cloud_storage_path(backup_name)

        deleting_files: list[str] = []
        for directory in (
            os.path.join(cloud_storage_path, CLOUD_STORAGE_METADATA_DIR),
            self.get_cloud_storage_data_path(backup_name),
        ):
            deleting_files += self._storage_loader.list_dir(
                directory, recursive=True, absolute=True
            )
        return deleting_files

    def delete_data_parts(
        self,
        backup_meta: BackupMetadata,
        parts: Sequence[PartMetadata],
        is_async: bool = True,
    ) -> None:
        """
        Delete backup data parts from storage.
        """
        if not parts:
            return

        deleting_files: list[str] = []
        for part in parts:
            part_files = self.get_data_part_files(backup_meta.name, part)
            logging.debug("Deleting data part {}", part.name)
            deleting_files.extend(part_files)

        self._delete_files(deleting_files, is_async)

    def get_data_part_files(self, backup_name: str, part: PartMetadata) -> list[str]:
        """
        Return remote paths of data part files.
        """
        stored_part = part.resolve_stored_reference(backup_name)
        part_path = self._get_escaped_if_exists(
            _part_path,
            self.get_backup_path(stored_part.owner),
            stored_part.database,
            stored_part.table,
            stored_part.name,
        )
        return [os.path.join(part_path, f) for f in get_data_part_file_names(part)]

    def copy_objects(
        self,
        entries: Iterable[CopyEntry],
        *,
        keep_going: bool = False,
        source_encryption: dict | None = None,
        callback: Callable[[CopyEntry], None] | None = None,
        on_error: Callable[[CopyEntry, BaseException], None] | None = None,
    ) -> None:
        """
        Copy objects from one storage to another as is.
        """
        copy_object = self._storage_loader.copy_object
        if source_encryption is not None:
            copy_object = partial(copy_object, source_encryption=source_encryption)
        index = 0
        for index, entry in enumerate(entries, 1):
            try:
                copy_object(
                    entry,
                    is_async=True,
                    callback=partial(callback, entry) if callback else None,
                    on_error=partial(on_error, entry) if on_error else None,
                )
            except Exception as e:
                if not keep_going or is_broken_executor(e):
                    msg = f"Failed to create async copy of {entry.src_path} to {entry.dst_path}"
                    raise StorageError(msg) from e
            # Workers limit running copies, not queued futures and their callbacks.
            # Drain regularly even if all jobs have already finished in the workers.
            if index % 256 == 0:
                self.wait(keep_going=keep_going)
        if index % 256:
            self.wait(keep_going=keep_going)

    def delete_detached_parts(
        self,
        backup_meta: BackupMetadata,
        parts: Sequence[DetachedPartMetadata],
    ) -> None:
        """Delete detached part archives from backup storage."""
        if not parts:
            return
        deleting_files: list[str] = []
        for part in parts:
            part_path = self._get_escaped_if_exists(
                _detached_part_path,
                self.get_backup_path(backup_meta.name),
                part.database,
                part.table,
                part.disk_name,
                part.name,
            )
            logging.debug("Deleting detached data part {}", part_path)
            deleting_files.append(os.path.join(part_path, f"{part.name}.tar"))
        self._delete_files(deleting_files)

    def wait(self, keep_going: bool = False) -> None:
        """
        Wait for completion of data upload and download.
        """
        try:
            logging.memory_usage()
            logging.debug(
                f"Waiting for completion of async operations with keep_going={keep_going}"
            )
            self._storage_loader.wait(keep_going)
        except Exception as e:
            raise StorageError("Failed to complete async operations") from e

    def get_backup_path(self, backup_name: str) -> str:
        """
        Get backup path by backup name.
        """
        return os.path.join(self._config["path_root"], backup_name)

    def get_cloud_storage_path(self, backup_name: str) -> str:
        """
        Get path of the backup directory with cloud storage metadata and data.

        ClickHouse writes cloud storage data under the sanitized backup name,
        so the whole directory is addressed by it.
        """
        return self.get_backup_path(sanitize_backup_name(backup_name))

    def get_cloud_storage_data_path(
        self, backup_name: str, disk_name: str | None = None
    ) -> str:
        """
        Get path of cloud storage data copied into a backup.
        """
        path = os.path.join(
            self.get_cloud_storage_path(backup_name), CLOUD_STORAGE_DATA_DIR
        )
        return os.path.join(path, disk_name) if disk_name else path

    def _delete_files(self, remote_paths: Sequence[str], is_async: bool = True) -> None:
        """
        Delete files from storage.
        """
        try:
            self._storage_loader.delete_files(
                remote_paths=remote_paths, is_async=is_async
            )
        except Exception as e:
            msg = f'Failed to delete files {", ".join(remote_paths)}'
            raise StorageError(msg) from e

    def _backup_metadata_path(self, backup_name: str) -> str:
        return os.path.join(self.get_backup_path(backup_name), BACKUP_META_FNAME)

    def _backup_light_metadata_path(self, backup_name: str) -> str:
        return os.path.join(self.get_backup_path(backup_name), BACKUP_LIGHT_META_FNAME)

    def _target_part_size(
        self, part: PartMetadata | DetachedPartMetadata, encrypted: bool
    ) -> int:
        """
        Predicts tar archive size after encryption.
        """
        tar_size = calc_tarball_size(list(part.raw_metadata.files), part.size)

        if not encrypted:
            return tar_size

        return calc_encrypted_size(
            tar_size, self._encryption_chunk_size, self._encryption_metadata_size
        )

    def matches_legacy_tar_size(self, part: PartMetadata, stored_size: int) -> bool:
        """Allow per-file padding for a raw byte count, including an unpadded final file."""
        size = stored_size
        if part.encrypted:
            chunk = self._encryption_chunk_size + self._encryption_metadata_size
            chunks = -(-size // chunk)
            size -= chunks * self._encryption_metadata_size
            if (
                size < 0
                or calc_encrypted_size(
                    size, self._encryption_chunk_size, self._encryption_metadata_size
                )
                != stored_size
            ):
                return False
        payload = size - calc_tarball_size(part.files, 0)
        padding = payload - part.size
        if padding < 0:
            return False
        if remainder := payload % BLOCKSIZE:
            padded_files = min(len(part.files) - 1, part.size - remainder)
        else:
            padded_files = min(len(part.files), part.size)
        return padding <= padded_files * (BLOCKSIZE - 1)

    def _get_escaped_if_exists(
        self, path_function: Callable, *args: Any, **kwargs: Any
    ) -> str:
        """
        Return escaped path if it exists. Otherwise return regular path.
        """
        path = path_function(*args, escape_names=True, **kwargs)
        if self._storage_loader.path_exists(path, is_dir=True):
            return path
        return path_function(*args, escape_names=False, **kwargs)


def validate_access_control_filenames(filenames: Sequence[str]) -> None:
    """Validate all legacy ACL names before downloading any file."""
    if len(set(filenames)) != len(filenames):
        raise StorageError("Duplicate access control filename")
    if any(
        not filename
        or filename in (".", "..")
        or Path(filename).name != filename
        or "\x00" in filename
        for filename in filenames
    ):
        raise StorageError("Invalid access control filename")


def _validate_part_file_paths(path: str, filenames: Sequence[str]) -> None:
    """Check all legacy filenames before submitting even the first download."""
    root = Path(path).resolve()
    for filename in filenames:
        relative = Path(filename)
        if (
            relative.is_absolute()
            or ".." in relative.parts
            or root not in (root / relative).resolve().parents
        ):
            raise StorageError(f'Invalid part filename: "{filename}"')


def get_data_part_relative_dirs(part: PartMetadata) -> list[str]:
    """
    Return possible paths of the directory with data part files relative to the backup directory.
    Escaped path goes first, unescaped path is used by backups made by older versions.
    """
    return [
        _part_path(
            "",
            *part.stored_identity,
            escape_names=escape_names,
        )
        for escape_names in (True, False)
    ]


def get_data_part_file_names(part: PartMetadata) -> list[str]:
    """
    Return names of data part files stored in the data part directory.
    """
    if part.tarball:
        return [f"{part.deduplicated_part_name}.tar"]
    return list(part.files)


def _access_control_data_path(backup_path: str, file_name: str) -> str:
    """
    Return S3 path to access control data.
    """
    return os.path.join(backup_path, "access_control", file_name)


def _udf_data_path(backup_path: str, udf_file: str, escape_names: bool = True) -> str:
    """
    Return S3 path to UDF data
    """
    if escape_names:
        return os.path.join(backup_path, "udf", _quote(udf_file))
    return os.path.join(backup_path, "udf", udf_file)


def _db_metadata_path(backup_path: str, db_name: str) -> str:
    """
    Return S3 path to database metadata.
    """
    return os.path.join(backup_path, "metadata", _quote(db_name) + ".sql")


def _db_metadata_path_tar(backup_path: str) -> str:
    """
    Return S3 path to databases metadata.
    """
    return os.path.join(backup_path, "metadata", DATABASES_FNAME)


def _table_metadata_path(backup_path: str, db_name: str, table_name: str) -> str:
    """
    Return S3 path to table metadata.
    """
    return os.path.join(
        backup_path, "metadata", _quote(db_name), _quote(table_name) + ".sql"
    )


def _table_metadata_path_tar(backup_path: str, db_name: str) -> str:
    """
    Return S3 path to tables metadata tarball for a database.
    """
    return os.path.join(backup_path, "metadata", f"{_quote(db_name)}.tar")


def _named_collections_data_path(backup_path: str, nc_name: str) -> str:
    """
    Return S3 path to named collections.
    """
    return os.path.join(backup_path, "named_collections", _quote(nc_name) + ".sql")


def _http_handlers_data_path(backup_path: str, name: str) -> str:
    """Return the escaped object path for a SQL-defined HTTP handler."""
    return os.path.join(backup_path, "http_handlers", _quote(name) + ".sql")


def _workload_entities_data_path(backup_path: str, entity_name: str) -> str:
    """
    Return S3 path to workload entities.
    """
    return os.path.join(backup_path, "workload_entities", _quote(entity_name) + ".sql")


def _part_path(
    backup_path: str,
    db_name: str,
    table_name: str,
    part_name: str,
    escape_names: bool = True,
) -> str:
    """
    Return S3 path to data part.
    """
    if escape_names:
        return os.path.join(
            backup_path, "data", _quote(db_name), _quote(table_name), part_name
        )
    return os.path.join(backup_path, "data", db_name, table_name, part_name)


# pylint: disable=too-many-positional-arguments
def _detached_part_path(
    backup_path: str,
    db_name: str,
    table_name: str,
    disk_name: str,
    part_name: str,
    escape_names: bool = True,
) -> str:
    """Return storage path to a detached part archive."""
    if escape_names:
        return os.path.join(
            backup_path,
            "detached",
            _quote(db_name),
            _quote(table_name),
            _quote(disk_name),
            _quote(part_name),
        )
    return os.path.join(
        backup_path, "detached", db_name, table_name, disk_name, part_name
    )


def _legacy_archive_disks(backup: BackupMetadata, root: str) -> dict[str, str]:
    """Map table archives to disks declared by an original backup manifest."""
    cloud = backup.cloud_storage
    if backup.copied_from is not None or backup.copy_scopes or cloud.source is not None:
        return {}
    if not isinstance(cloud.disks, list) or not isinstance(cloud.compressed, bool):
        return {}
    if not all(
        isinstance(d, str) and d and "/" not in d and d not in (".", "..")
        for d in cloud.disks
    ):
        return {}
    paths = {}
    tables = backup.get_tables()
    for disk in cloud.disks:
        paths[
            cloud_storage_metadata_archive_path(
                root, None, None, disk, cloud.compressed
            )
        ] = disk
        disk_path = os.path.join(root, CLOUD_STORAGE_METADATA_DIR, disk)
        for table in tables:
            path = cloud_storage_metadata_archive_path(
                root, table.database, table.name, disk, cloud.compressed
            )
            paths[path] = paths[_legacy_table_archive_path(disk_path, path)] = disk
    return paths


def _legacy_table_archive_path(disk_path: str, path: str) -> str:
    """Return the old spelling where dots and hyphens in table and database names were literal."""
    suffix = path.removeprefix(disk_path + "/")
    return os.path.join(disk_path, suffix.replace("%2D", "-").replace("%2E", "."))


def cloud_storage_metadata_archive_path(
    backup_path: str,
    db_name: str | None,
    table_name: str | None,
    disk_name: str,
    compressed: bool = False,
) -> str:
    """
    Returns path to store tarball with cloud storage shadow metadata.
    """
    extension = ".tar"
    if compressed:
        extension += COMPRESSED_EXTENSION
    if table_name or db_name:
        assert table_name and db_name
        return os.path.join(
            backup_path,
            CLOUD_STORAGE_METADATA_DIR,
            disk_name,
            _quote(db_name),
            f"{_quote(table_name)}{extension}",
        )
    return os.path.join(
        backup_path, CLOUD_STORAGE_METADATA_DIR, f"{disk_name}{extension}"
    )


def table_shadow_relpath(backup_name: str, table_path_on_disk: str) -> str:
    """
    Returns path to frozen table data relative to the root of a disk.
    """
    return os.path.join("shadow", backup_name, table_path_on_disk)


def _table_shadow_path(
    disk_path: str, backup_name: str, table_path_on_disk: str
) -> str:
    """
    Returns path to frozen table data on given disk.
    """
    return os.path.join(
        disk_path, table_shadow_relpath(backup_name, table_path_on_disk)
    )


def _quote(value: str) -> str:
    return quote(value, safe="").translate(
        {
            ord("."): "%2E",
            ord("-"): "%2D",
        }
    )


def _resolve_cloud_object_keys_within_prefix(
    metadata_contents: bytes, object_prefix: str
) -> set[str]:
    """Resolve relative keys and reject objects outside this backup's payload prefix."""
    metadata = parse_object_storage_metadata(metadata_contents)
    object_keys = {
        obj.key if metadata.full_object_keys else os.path.join(object_prefix, obj.key)
        for obj in metadata.objects
    }
    if any(
        not object_key.startswith(object_prefix + "/")
        or object_key == object_prefix + "/"
        or any(component in (".", "..") for component in object_key.split("/"))
        for object_key in object_keys
    ):
        raise ConfigurationError(
            "Cloud object in disk metadata is outside the copied backup prefix"
        )
    return object_keys


class CloudArchiveTables:
    """Resolve table TARs by name and disk-wide TAR members by their stored paths."""

    def __init__(
        self,
        tables: Iterable[tuple[str, str, str | None]],
        backup: BackupMetadata | None = None,
    ) -> None:
        self._backup = backup
        self._archives: dict[tuple[str, str], tuple[str, str]] = {}
        self._paths: dict[tuple[str, str], tuple[str, str]] = {}
        self._uuids: dict[str, tuple[str, str] | None] = {}
        for database, name, uuid in tables:
            table = (database, name)
            self._archives[_quote(database), _quote(name)] = table
            self._archives[quote(database, safe=""), quote(name, safe="")] = table
            self._paths[
                escape_metadata_file_name(database), escape_metadata_file_name(name)
            ] = table
            if uuid:
                self._uuids[uuid] = table if uuid not in self._uuids else None

    @classmethod
    def from_backup(cls, backup: BackupMetadata) -> "CloudArchiveTables":
        """Use part metadata to exclude candidates known to belong to another disk."""
        return cls(((t.database, t.name, t.uuid) for t in backup.get_tables()), backup)

    def for_disk(self, disk: str) -> Callable[[str, str], tuple[str, str, str] | None]:
        """Resolve members while reading consecutive entries of the same archive."""

        @lru_cache(maxsize=1)
        def archive_table(path: str) -> tuple[bool, tuple[str, str] | None]:
            tar = path.removesuffix(".gz")
            if not tar.endswith(".tar"):
                return False, None
            stem = "/" + tar.removesuffix(".tar")
            parent, _, name = stem.rpartition("/")
            directory, _, db = parent.rpartition("/")
            disk_dir = f"/{CLOUD_STORAGE_METADATA_DIR}/{disk}"
            if directory.endswith(disk_dir):
                return False, self._archives.get((db, name))
            return stem.endswith(disk_dir), None

        def identify(archive: str, entry: str) -> tuple[str, str, str] | None:
            directories = entry.removeprefix("./").split("/")[:-1]
            disk_wide, table = archive_table(archive)
            if disk_wide:
                if len(directories) < 4:
                    return None
                layout, first, second = directories[:3]
                if layout == "store":
                    table = self._uuids.get(second)
                elif layout == "data":
                    table = self._paths.get((first, second))
                directories = directories[3:]
            if table is None:
                return None
            for part_name in reversed(directories):
                try:
                    split_part_name(part_name)
                except ValueError:
                    continue
                identity = (*table, part_name)
                if self._backup is not None:
                    part = self._backup.find_part(*identity)
                    if part is not None and part.disk_name != disk:
                        return None
                return identity
            return None

        return identify
