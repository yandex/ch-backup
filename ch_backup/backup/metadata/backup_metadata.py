"""
Backup metadata.
"""

import copy
import json
import os
import socket
from contextlib import suppress
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Iterator, Literal, Sequence

from ch_backup.backup.metadata.access_control_metadata import AccessControlMetadata
from ch_backup.backup.metadata.backup_state import BackupState
from ch_backup.backup.metadata.cloud_storage_metadata import CloudStorageMetadata
from ch_backup.backup.metadata.common import BackupStorageFormat
from ch_backup.backup.metadata.detached_part_metadata import DetachedPartMetadata
from ch_backup.backup.metadata.part_metadata import PartMetadata
from ch_backup.backup.metadata.table_metadata import DataSkippedReason, TableMetadata
from ch_backup.clickhouse.models import Database
from ch_backup.encryption import read_local_data_encryption
from ch_backup.exceptions import (
    ConfigurationError,
    InvalidBackupStruct,
    UnknownBackupStateError,
)
from ch_backup.util import now


def sanitize_backup_name(name: str) -> str:
    """
    Return backup name usable as a directory name on ClickHouse side.

    '-' character is replaced to '_' to avoid unnecessary escaping.
    """
    return name.replace("-", "_")


class StaleBackupState(UnknownBackupStateError):
    """The light record still has a known state after the full record changed."""

    def __init__(self, backup: "BackupMetadata") -> None:
        """Keep the corrected summary for replanning under the writer lock."""
        super().__init__(
            f"Full metadata of backup {backup.name} has unknown state {backup.state}"
        )
        self.summary = backup.to_light()


class CopyScope(Enum):
    """
    Parts of a backup copied by the "copy" command.
    """

    FILES = "files"
    CLOUD_STORAGE = "cloud_storage"


def parse_copy_scopes(value: Any) -> tuple[CopyScope, ...]:
    """Validate configured copy scopes and return them in execution order."""
    if (
        not isinstance(value, list)
        or not value
        or any(name not in [scope.value for scope in CopyScope] for name in value)
    ):
        raise ConfigurationError(
            'copy.scopes must be a non-empty list of "files" and/or "cloud_storage"'
        )
    return tuple(scope for scope in CopyScope if scope.value in value)


class CopyScopeStatus(Enum):
    """
    Statuses of copying of a scope saved in metadata of the copy.
    """

    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"


# pylint: disable=too-many-public-methods
class BackupMetadata:
    """
    Backup metadata.
    """

    # pylint: disable=too-many-instance-attributes
    # pylint: disable=too-many-arguments
    # pylint: disable=too-many-positional-arguments
    # pylint: disable=too-many-public-methods
    def __init__(
        self,
        name: str,
        version: str,
        ch_version: str,
        time_format: str,
        hostname: str = None,
        labels: dict = None,
        schema_only: bool = False,
        encrypted: bool = True,
        path: str | None = None,
    ) -> None:
        self.name = name
        # DEPRECATED: ``path`` is kept solely for backward compatibility with
        # older versions of ch-backup that read the full backup path from
        # metadata. New code MUST NOT rely on it — use ``name`` instead and
        # resolve the storage path through ``BackupLayout.get_backup_path()``.
        # TODO: remove the ``path`` field completely in a few releases once
        #       all running hosts are guaranteed to be on a version that does
        #       not read it.  Tracked in a separate ticket.
        self.path = path if path is not None else name
        self.version = version
        self.ch_version = ch_version
        self.hostname = hostname or socket.getfqdn()
        self.labels = labels or {}
        self.time_format = time_format
        self.start_time = now()
        self.end_time: datetime | None = None
        self.size = 0
        self.real_size = 0
        self.schema_only = schema_only
        self.encrypted = encrypted
        # None means an older light metadata file does not identify the full JSON format.
        self.metadata_encrypted: bool | None = False
        self.cloud_storage: CloudStorageMetadata = CloudStorageMetadata()
        # Location of the storage the backup was copied from (for backups created by "copy" command).
        self.copied_from: dict | None = None
        self.files_manifest: dict | None = None
        self.cloud_part_journal: dict | None = None
        self.copy_reencrypted = False
        self.copy_encryption: dict[str, Any] | None = None
        self.local_data_encryption: dict | None = None
        self.copy_scopes: dict[CopyScope, CopyScopeStatus] = {}
        self._stored_copy_scopes: dict | None = None
        self.copy_updated_at: datetime | None = None
        self._skipped_data_counts = (0, 0)

        self._state = BackupState.CREATING
        self._exception: str | None = None
        self._databases: dict[str, dict] = {}
        self._access_control = AccessControlMetadata()
        self._user_defined_functions: list[str] = []
        self._named_collections: list[str] = []
        self._workload_entities: list[str] = []
        self._http_handlers: list[str] = []

    def __str__(self) -> str:
        return self.dump_json()

    @property
    def state(self) -> BackupState:
        """
        Backup state.
        """
        return self._state

    @state.setter
    def state(self, value: BackupState) -> None:
        """Assign a state explicitly supported by this writer."""
        if not isinstance(value, BackupState):
            raise UnknownBackupStateError(f"Invalid state for backup {self.name}")
        value.require_known(self.name)
        self._state = value

    @property
    def exception(self) -> str | None:
        """
        Exception type and message for failed backup.
        """
        return self._exception

    @exception.setter
    def exception(self, value: str | None) -> None:
        self._exception = value

    @property
    def start_time_str(self) -> str:
        """
        String representation of backup start time.
        """
        return self._format_time(self.start_time)

    @property
    def end_time_str(self) -> str | None:
        """
        String representation of backup end time.
        """
        return self._format_time(self.end_time) if self.end_time else None

    def update_end_time(self) -> None:
        """
        Set end time to the current time.
        """
        self.end_time = now()

    def check_state_for_delete(self, full: "BackupMetadata") -> None:
        """Replan deletion if this light record hides an unknown full state."""
        if self.state.is_known and not full.state.is_known:
            raise StaleBackupState(full)

    def check_state_for_purge(self, full: "BackupMetadata") -> None:
        """Stop purge if the manifests disagree and either state is unknown."""
        if self.state != full.state and not (
            self.state.is_known and full.state.is_known
        ):
            raise InvalidBackupStruct(
                f"Backup {self.name} has different states in light ({self.state}) "
                f"and full ({full.state}) metadata"
            )

    @property
    def has_copy_scopes(self) -> bool:
        """Only legacy metadata omits scopes. Newer statuses may all be unknown."""
        return bool(self.copy_scopes) or self._stored_copy_scopes is not None

    def files_copied(self) -> bool:
        """Check whether an unfinished copy has completed its files scope."""
        return (
            self.state.can_resume_copy
            and self.copy_scopes.get(CopyScope.FILES) == CopyScopeStatus.COMPLETED
        )

    def can_own_cloud_parts(self) -> bool:
        """Incomplete copies need positive per-part evidence, even after pruning."""
        if self.cloud_part_journal is not None:
            return (
                self.state.can_resume_copy
                or self.state == BackupState.PARTIALLY_DELETED
            ) and not self.cloud_part_journal.get("deleting")
        return self.state.has_published_parts and (
            not self.has_copy_scopes
            or self.copy_scopes.get(CopyScope.CLOUD_STORAGE)
            == CopyScopeStatus.COMPLETED
        )

    def as_cloud_owner(self) -> "BackupMetadata":
        """Resolve links at the destination while retaining the source for resume."""
        if self.cloud_part_journal is None:
            return self
        owner = copy.copy(self)
        owner.cloud_storage = copy.copy(self.cloud_storage)
        owner.cloud_storage.source = self.cloud_part_journal["destination"]
        owner.cloud_storage.data_encryption = self.cloud_part_journal["encryption"]
        return owner

    def to_light(self) -> "BackupMetadata":
        """Return the summary represented by the light manifest."""
        return BackupMetadata.load(self.dump(light=True))

    def dump(self, light: bool = False) -> dict:
        """Serialize metadata with legacy part links for older readers."""
        databases = {} if light else self._databases_with_legacy_part_links()
        return self._dump_fields(databases, light)

    def _dump_fields(self, databases: dict[str, dict], light: bool) -> dict:
        """Build metadata fields around the supplied database tree."""
        meta: dict[str, Any] = {}
        if self.copied_from:
            meta["copied_from"] = self.copied_from
        if self.local_data_encryption is not None and self.copy_encryption is None:
            meta["local_data_encryption"] = self.local_data_encryption
        if (
            self.has_copy_scopes
            or self.copy_updated_at
            or self.copy_encryption is not None
        ):
            meta["copy"] = {}
            if self.has_copy_scopes:
                meta["copy"]["scopes"] = {
                    scope.value: status.value
                    for scope, status in self.copy_scopes.items()
                } or self._stored_copy_scopes
            if self.copy_encryption is not None:
                meta["copy"]["encryption"] = self.copy_encryption
                meta["copy"]["reencrypted"] = self.copy_reencrypted
            if self.cloud_part_journal is not None:
                meta["copy"]["cloud_part_journal"] = self.cloud_part_journal
            if self.files_manifest is not None:
                meta["copy"]["files_manifest"] = self.files_manifest
            if self.copy_updated_at:
                meta["copy"]["updated_at"] = self._format_time(self.copy_updated_at)
        data_skipped_tables, incomplete_tables = self.count_skipped_data_tables()
        if data_skipped_tables:
            meta["data_skipped_tables"] = data_skipped_tables
        if incomplete_tables:
            meta["incomplete_tables"] = incomplete_tables
        if self.metadata_encrypted is not None:
            meta["metadata_encrypted"] = self.metadata_encrypted

        return {
            "databases": databases,
            "access_controls": self._access_control.dump() if not light else {},
            "user_defined_functions": self._user_defined_functions if not light else [],
            "named_collections": self._named_collections if not light else [],
            "workload_entities": self._workload_entities if not light else [],
            "http_handlers": self._http_handlers if not light else [],
            "cloud_storage": self.cloud_storage.dump(),
            "meta": {
                **meta,
                "name": self.name,
                # DEPRECATED: kept for backward compatibility; see __init__.
                "path": self.path,
                "version": self.version,
                "ch_version": self.ch_version,
                "hostname": self.hostname,
                "time_format": self.time_format,
                "start_time": self.start_time_str,
                "end_time": self.end_time_str,
                "bytes": self.size,
                "real_bytes": self.real_size,
                "state": self._state.value,
                "exception": self._exception,
                "labels": self.labels,
                # TODO: clean up backward-compatibility logic (delete 'date_fmt'); it's required changes in int api
                # to replace 'date_fmt' with 'time_format'.
                "date_fmt": self.time_format,
                "schema_only": self.schema_only,
                "encrypted": self.encrypted,
            },
        }

    def _databases_with_legacy_part_links(self) -> dict[str, dict]:
        """
        Return a copy of ``self._databases`` where every part's ``link``
        field is rewritten from a plain backup name (new format) to a full
        storage path (legacy format).

        Required for backward compatibility with ch-backup versions that
        still read the ``link`` field as a full storage path.

        Dictionaries of databases, tables and parts are copied, so the result
        can be changed without changing the metadata. Other values, such as
        lists of part files, are shared: deep copying of them took most of the
        time of saving metadata of a large backup.
        """
        # ``self.path`` is in the form "<path_root>/<backup_name>". Strip the
        # backup name to obtain the path root that prefixes any source backup.
        path_root = os.path.dirname(self.path) if self.path else ""

        return self._copy_databases(path_root)

    def _copy_databases(self, path_root: str = "") -> dict[str, dict]:
        """Copy the part records and share their read-only file lists."""
        # Defensive: in some test fixtures ``_databases`` may be an empty list.
        if not isinstance(self._databases, dict):
            return copy.deepcopy(self._databases)
        databases = {}
        for db_name, raw_db in self._databases.items():
            db = databases[db_name] = dict(raw_db)
            if "tables" not in db:
                continue
            tables = db["tables"] = {}
            for table_name, raw_table in raw_db["tables"].items():
                table = tables[table_name] = dict(raw_table)
                if "detached_parts" in raw_table:
                    table["detached_parts"] = {
                        disk: {name: dict(part) for name, part in records.items()}
                        for disk, records in raw_table["detached_parts"].items()
                    }
                if "parts" not in table:
                    continue
                parts = table["parts"] = {}
                for part_name, raw_part in raw_table["parts"].items():
                    part = parts[part_name] = dict(raw_part)
                    link = part.get("link")
                    # Skip already legacy-formatted links (defensive).
                    if link and "/" not in link and path_root:
                        part["link"] = os.path.join(path_root, link)
        return databases

    def iter_json(self) -> Iterator[str]:
        """Serialize without copying the database tree; copy parts only to convert links."""
        encoder = json.JSONEncoder(separators=(",", ":"))
        path_root = os.path.dirname(self.path) if self.path else ""
        yield from _iter_json_with_legacy_part_links(
            self._dump_fields(self._databases, False), encoder, path_root, ()
        )

    def dump_json(
        self,
        light: bool = False,
        pretty: bool = False,
        database: str | None = None,
        table: str | None = None,
    ) -> str:
        """
        Return json representation of backup metadata.

        Args:
            light: If True, return lightweight metadata without detailed information
            pretty: If True, format JSON with indentation
            database: Filter to show only this database
            table: Filter to show only this table (format: db.table or table when database is set)

        Returns:
            JSON string representation of backup metadata

        Raises:
            ValueError: If database or table not found, or if table format is invalid
        """
        indent = 2 if pretty else None
        separators = None if pretty else (",", ":")

        # If no filters, use standard dump
        if not database and not table:
            return json.dumps(self.dump(light), separators=separators, indent=indent)

        # Apply filters
        data = self.dump(light)

        # Parse table specification if provided
        table_name = None
        if table:
            if "." in table:
                db_name, table_name = table.split(".", 1)
                if database and database != db_name:
                    raise ValueError(
                        f'Table specification "{table}" conflicts with database "{database}"'
                    )
                database = db_name
            elif database:
                table_name = table
            else:
                raise ValueError(
                    f'Table "{table}" must be in format "database.table" or database must be specified'
                )

        # Filter by database
        if database:
            if database not in data["databases"]:
                raise ValueError(f'Database "{database}" not found in backup')
            data["databases"] = {database: data["databases"][database]}

            # Filter by table if specified
            if table_name:
                if table_name not in data["databases"][database]["tables"]:
                    raise ValueError(
                        f'Table "{database}.{table_name}" not found in backup'
                    )
                data["databases"][database]["tables"] = {
                    table_name: data["databases"][database]["tables"][table_name]
                }

        return json.dumps(data, separators=(",", ":"), indent=indent)

    @classmethod
    def load(cls, data: dict) -> "BackupMetadata":
        """
        Deserialize backup metadata.
        """
        # pylint: disable=protected-access
        try:
            meta = data["meta"]
            backup = cls.__new__(cls)
            backup.name = meta["name"]
            # DEPRECATED: kept for backward compatibility — fall back to the
            # backup name when the legacy ``path`` field is missing (new
            # backups still write it for forward compatibility).
            backup.path = meta.get("path", meta["name"])
            backup.hostname = meta["hostname"]
            backup.time_format = meta["time_format"]
            backup._databases = data["databases"]

            if "access_control" in data:
                # For backward compatibility
                backup._access_control = AccessControlMetadata(
                    data.get("access_control", []),
                    data.get("access_control_meta", {}),
                    BackupStorageFormat.PLAIN,
                )
            else:
                # Stored under a new name for forward compatibility
                backup._access_control = AccessControlMetadata.load(
                    data.get("access_controls", {})
                )

            backup.cloud_storage = CloudStorageMetadata.load(
                data.get("cloud_storage", {})
            )
            backup.start_time = cls._load_time(meta, "start_time")  # type: ignore[assignment]
            backup.end_time = cls._load_time(meta, "end_time")
            backup.size = meta["bytes"]
            backup.real_size = meta["real_bytes"]
            backup._state = BackupState(meta["state"])
            backup._exception = meta.get("exception", None)
            backup.ch_version = meta["ch_version"]
            backup.labels = meta["labels"]
            backup.version = meta["version"]
            backup.schema_only = meta.get("schema_only", False)
            backup.encrypted = meta.get("encrypted", True)
            backup.metadata_encrypted = meta.get("metadata_encrypted")
            backup.copied_from = meta.get("copied_from")
            backup.copy_scopes = {}
            copy_meta = meta.get("copy") or {}
            backup._stored_copy_scopes = copy_meta.get("scopes")
            backup.copy_encryption = copy_meta.get("encryption")
            backup.local_data_encryption = read_local_data_encryption(
                backup.copy_encryption.get("target")
                if backup.copy_encryption is not None
                else meta.get("local_data_encryption")
            )
            if (
                "local_data_encryption" in meta
                and backup.copy_encryption is None
                and backup.local_data_encryption is None
            ):
                raise ValueError("Invalid local_data_encryption descriptor")
            backup.copy_reencrypted = copy_meta.get("reencrypted", False)
            backup.files_manifest = copy_meta.get("files_manifest")
            backup.cloud_part_journal = copy_meta.get("cloud_part_journal")
            for scope in CopyScope:
                with suppress(ValueError):
                    backup.copy_scopes[scope] = CopyScopeStatus(
                        (backup._stored_copy_scopes or {}).get(scope.value)
                    )
            backup.copy_updated_at = cls._load_time(
                copy_meta, "updated_at", backup.time_format
            )
            backup._skipped_data_counts = (
                meta.get("data_skipped_tables", 0),
                meta.get("incomplete_tables", 0),
            )
            # TODO remove after a several weeks/months, when backups rotated
            # OR NOT TODO, because of backward compatibility
            backup._user_defined_functions = data.get(
                "user_defined_functions", meta.get("user_defined_functions", [])
            )
            backup._named_collections = data.get(
                "named_collections", meta.get("named_collections", [])
            )
            backup._workload_entities = data.get(
                "workload_entities", meta.get("workload_entities", [])
            )
            backup._http_handlers = data.get("http_handlers", [])

            return backup

        except (ValueError, KeyError) as e:
            raise InvalidBackupStruct(e)

    @classmethod
    def load_json(cls, data):
        """
        Deserialize backup metadata from JSON representation.

        Equal names of part files are loaded as one string object. Lists of files
        make up most of the metadata of a large backup, and the same names repeat
        in parts of a table. Every part keeps its own list.
        """
        names: dict[str, str] = {}

        def share_file_names(obj: dict) -> dict:
            files = obj.get("files")
            if isinstance(files, list) and "checksum" in obj:
                obj["files"] = [names.setdefault(name, name) for name in files]
            return obj

        return cls.load(json.loads(data, object_hook=share_file_names))

    def get_databases(self) -> Sequence[str]:
        """
        Get databases.
        """
        return tuple(self._databases.keys())

    def get_database(self, db_name: str) -> Database:
        """
        Get database.
        """
        db_meta = self._databases[db_name]
        return Database(
            db_name,
            db_meta.get("engine"),
            db_meta.get("metadata_path"),
            db_meta.get("uuid"),
            db_meta.get("engine_full"),
        )

    def add_database(self, db: Database) -> None:
        """
        Add database to backup metadata.
        """
        assert db.name not in self._databases

        self._databases[db.name] = {
            "engine": db.engine,
            "metadata_path": db.metadata_path,
            "uuid": db.uuid,
            "engine_full": db.engine_full,
            "tables": {},
        }

    def get_tables(self, db_name: str | None = None) -> Sequence[TableMetadata]:
        """
        Get tables for the specified database.
        """
        result = []
        databases = [db_name] if db_name else self._databases.keys()
        for db in databases:
            for table_name, raw_metadata in self._databases[db]["tables"].items():
                result.append(TableMetadata.load(db, table_name, raw_metadata))

        return result

    def get_table(self, db_name: str, table_name: str) -> TableMetadata:
        """
        Get the specified table.
        """
        return TableMetadata.load(
            db_name, table_name, self._databases[db_name]["tables"][table_name]
        )

    def add_table(self, table: TableMetadata) -> None:
        """
        Add table to backup metadata.
        """
        tables = self._databases[table.database]["tables"]

        assert table.name not in tables

        tables[table.name] = table.raw_metadata

        for part in table.get_parts():
            self.size += part.size
            if not part.link:
                self.real_size += part.size
        for detached_part in table.get_detached_parts():
            self.size += detached_part.size
            self.real_size += detached_part.size

    def add_udf(self, udf_name: str) -> None:
        """
        Add user defined function in metadata.
        """
        assert udf_name not in self._user_defined_functions
        self._user_defined_functions.append(udf_name)

    def add_named_collection(self, nc_name: str) -> None:
        """
        Add named collection in metadata.
        """
        assert nc_name not in self._named_collections
        self._named_collections.append(nc_name)

    def get_udf(self) -> list[str]:
        """
        Get user defined function data.
        """
        return self._user_defined_functions

    def get_parts(self) -> Sequence[PartMetadata]:
        """
        Get data parts of all tables.
        """
        parts: list[PartMetadata] = []
        for db_name in self.get_databases():
            for table in self.get_tables(db_name):
                parts.extend(table.get_parts())

        return parts

    def iter_parts(self) -> Iterator[PartMetadata]:
        """Yield parts in manifest order without sorting or collecting them."""
        for db_name, database in self._databases.items():
            for table_name, table in database["tables"].items():
                for name, raw in table["parts"].items():
                    yield PartMetadata.load(db_name, table_name, name, raw)

    def iter_local_parts(self) -> Iterator[PartMetadata]:
        """Yield parts stored on local disks."""
        for part in self.iter_parts():
            if part.disk_name not in self.cloud_storage.disks:
                yield part

    def get_detached_parts(self) -> Sequence[DetachedPartMetadata]:
        """Get detached data parts of all tables."""
        parts: list[DetachedPartMetadata] = []
        for db_name in self.get_databases():
            for table in self.get_tables(db_name):
                parts.extend(table.get_detached_parts())
        return parts

    def get_named_collections(self) -> list[str]:
        """
        Get named collections data.
        """
        return self._named_collections

    def add_workload_entity(self, entity_name: str) -> None:
        """
        Add workload entity in metadata.
        """
        assert entity_name not in self._workload_entities
        self._workload_entities.append(entity_name)

    def get_workload_entities(self) -> list[str]:
        """
        Get workload entities data.
        """
        return self._workload_entities

    def add_http_handler(self, name: str) -> None:
        """
        Add a SQL-defined HTTP handler to the backup.
        """
        assert name not in self._http_handlers
        self._http_handlers.append(name)

    def get_http_handlers(self) -> list[str]:
        """
        Return names of SQL-defined HTTP handlers in the backup.
        """
        return self._http_handlers

    def find_part(
        self, db_name: str, table_name: str, part_name: str
    ) -> PartMetadata | None:
        """
        Find and return data part. If not found, None is returned.
        """
        try:
            part = self._databases[db_name]["tables"][table_name]["parts"][part_name]
            return PartMetadata.load(db_name, table_name, part_name, part)
        except KeyError:
            return None

    def add_part(self, part: PartMetadata) -> None:
        """
        Add data part to backup metadata.
        """
        self.get_table(part.database, part.table).add_part(part)

        self.size += part.size
        if not part.link:
            self.real_size += part.size

    def local_part_encryption(self, part: PartMetadata) -> dict | Literal[False] | None:
        """Return the local part's key and format, False for plaintext, or None if unknown."""
        if part.disk_name in self.cloud_storage.disks:
            return None
        if part.encrypted is True:
            return self.local_data_encryption
        return False if part.encrypted is False else None

    def fork_for_copy(self) -> "BackupMetadata":
        """Start a copy-planning view. Its source part tree stays read-only.

        Each view owns its header and part dictionaries. File lists and other
        metadata that copy planning only reads stay shared.
        """
        target: BackupMetadata = copy.copy(self)
        target.cloud_storage = copy.copy(self.cloud_storage)
        # pylint: disable-next=protected-access
        target._databases = self._copy_databases()
        return target

    def set_cloud_storage_fingerprint(
        self, part: PartMetadata, fingerprint: str
    ) -> None:
        """Store the fingerprint in this backup's part record.

        Decoded part objects are snapshots. Updating one alone would lose the
        fingerprint on the next metadata read. The supplied part stays unchanged.
        """
        current = self._databases[part.database]["tables"][part.table]["parts"][
            part.name
        ]
        current["cloud_storage_fingerprint"] = fingerprint

    def select_disks_with_stored_cloud_parts(self) -> list[str]:
        """Select disks that may contain cloud parts stored by this backup.

        A disk containing only links has no parts to delete here. Include disks
        absent from part metadata because their ownership cannot be determined.
        """
        parts = self.get_parts()
        disks_with_stored_parts = {part.disk_name for part in parts if not part.link}
        disks_with_linked_parts = {part.disk_name for part in parts if part.link}
        return [
            disk_name
            for disk_name in self.cloud_storage.disks
            if disk_name in disks_with_stored_parts
            or disk_name not in disks_with_linked_parts
        ]

    def unlink_part(self, part: PartMetadata) -> None:
        """
        Turn deduplicated data part into a regular one, i.e. stored within the backup itself.
        """
        raw_part = self._databases[part.database]["tables"][part.table]["parts"][
            part.name
        ]
        if not raw_part.get("link"):
            return

        raw_part["link"] = None
        raw_part["link_part_name"] = None
        self.real_size += part.size

    def link_part(
        self,
        part: PartMetadata,
        backup_name: str,
        part_name: str,
        *,
        checksum: str | None = None,
    ) -> None:
        """Reference a physical owner, preserving the logical size of this backup."""
        raw_part = self._databases[part.database]["tables"][part.table]["parts"][
            part.name
        ]
        if not raw_part.get("link"):
            self.real_size -= part.size
        if checksum is not None:
            raw_part["checksum"] = checksum
        raw_part["link"] = backup_name
        raw_part["link_part_name"] = part_name if part_name != part.name else None

    def mark_export_encrypted(self) -> None:
        """Mark the exported schema and archives as encrypted."""
        self.encrypted = True
        if self.cloud_storage.enabled:
            self.cloud_storage.encrypted = True
        for table in self.get_tables():
            for part in table.raw_metadata["parts"].values():
                if (part.get("disk_name") or "default") not in self.cloud_storage.disks:
                    part["encrypted"] = True
            for parts in table.raw_metadata.get("detached_parts", {}).values():
                for part in parts.values():
                    part["encrypted"] = True

    def skip_table_data(self, db_name: str, table_name: str, reason: str) -> None:
        """
        Drop data parts of a table and record why its data was left out.

        Parts collected before a failure go as well: after a failure that is not
        put down to a part it is not known which of the parts are left out.
        Cloud storage disks left without parts go too, since restore creates a
        temporary disk for every disk of the backup.
        """
        table = self.get_table(db_name, table_name)
        self.remove_parts(table, table.get_parts())
        self._databases[db_name]["tables"][table_name]["data_skipped_reason"] = reason
        self.cloud_storage.retain_disks({part.disk_name for part in self.get_parts()})

    def skip_part(self, db_name: str, table_name: str, part_name: str) -> None:
        """
        Record a data part of a table that was left out of the backup.
        """
        raw_table = self._databases[db_name]["tables"][table_name]
        raw_table.setdefault("skipped_parts", []).append(part_name)

    def get_skipped_data_tables(self) -> tuple[list[str], list[str]]:
        """
        Return names of tables left without data after a failure to back it up,
        and of tables left without some of their parts.
        """
        data_skipped_tables, incomplete_tables = [], []
        for db_name, db in self._databases.items():
            for table_name, raw_table in db["tables"].items():
                name = f"{db_name}.{table_name}"
                if (
                    raw_table.get("data_skipped_reason")
                    == DataSkippedReason.BACKUP_FAILED
                ):
                    data_skipped_tables.append(name)
                elif raw_table.get("skipped_parts"):
                    incomplete_tables.append(name)
        return data_skipped_tables, incomplete_tables

    def count_skipped_data_tables(self) -> tuple[int, int]:
        """
        Return numbers of tables left without data and without some parts.

        Light metadata holds no tables, so the numbers loaded with it are used.
        """
        if not self._databases:
            return self._skipped_data_counts
        data_skipped_tables, incomplete_tables = self.get_skipped_data_tables()
        return len(data_skipped_tables), len(incomplete_tables)

    def add_detached_part(self, part: DetachedPartMetadata) -> None:
        """Add a detached data part to backup metadata."""
        table = self.get_table(part.database, part.table)
        table.add_detached_part(part)
        self._databases[part.database]["tables"][part.table]["detached_parts"] = (
            table.raw_metadata["detached_parts"]
        )
        self.size += part.size
        self.real_size += part.size

    def remove_parts(self, table: TableMetadata, parts: list[PartMetadata]) -> None:
        """
        Remove data parts from backup metadata.
        """
        _parts = self._databases[table.database]["tables"][table.name]["parts"]

        for part in parts:
            del _parts[part.name]

            self.size -= part.size
            if not part.link:
                self.real_size -= part.size

    def remove_detached_parts(
        self, table: TableMetadata, parts: list[DetachedPartMetadata]
    ) -> None:
        """Remove detached parts from backup metadata and size counters."""
        detached_parts = self._databases[table.database]["tables"][table.name].get(
            "detached_parts", {}
        )
        for part in parts:
            disk_parts = detached_parts[part.disk_name]
            del disk_parts[part.name]
            if not disk_parts:
                del detached_parts[part.disk_name]
            self.size -= part.size
            self.real_size -= part.size

        if not detached_parts:
            self._databases[table.database]["tables"][table.name].pop(
                "detached_parts", None
            )

    def is_empty(self) -> bool:
        """
        Return True if backup has no data.
        """
        return self.size == 0

    @property
    def access_control(self) -> AccessControlMetadata:
        """
        Get access control objects.
        """
        return self._access_control

    def set_access_control(self, objects: Sequence[dict[str, Any]]) -> None:
        """
        Build and add access control objects to backup metadata.
        """
        self._access_control = AccessControlMetadata.from_ch_objects(objects)

    def get_sanitized_name(self) -> str:
        """
        ClickHouse will place shadow data under this directory.
        """
        return sanitize_backup_name(self.name)

    def _format_time(self, value: datetime) -> str:
        return value.strftime(self.time_format)

    @staticmethod
    def _load_time(
        meta: dict, attr: str, time_format: str | None = None
    ) -> datetime | None:
        """Read a timestamp using the supplied format or the metadata format."""
        attr_value = meta.get(attr)
        if not attr_value:
            return None

        result = datetime.strptime(attr_value, time_format or meta["time_format"])
        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)

        return result


def _iter_json_with_legacy_part_links(
    value: Any, encoder: json.JSONEncoder, path_root: str, field_path: tuple[str, ...]
) -> Iterator[str]:
    """Convert links along databases/<db>/tables/<table>/parts/<part> while encoding."""
    contains_part_metadata = not field_path or field_path[0] == "databases"
    if len(field_path) >= 3:
        contains_part_metadata = contains_part_metadata and field_path[2] == "tables"
    if len(field_path) >= 5:
        contains_part_metadata = contains_part_metadata and field_path[4] == "parts"
    if not isinstance(value, dict) or not contains_part_metadata:
        yield from encoder.iterencode(value)
        return
    if len(field_path) == 6:
        link = value.get("link")
        if link and "/" not in link and path_root:
            value = {**value, "link": os.path.join(path_root, link)}
        yield encoder.encode(value)
        return
    yield "{"
    for index, (key, child) in enumerate(value.items()):
        if index:
            yield ","
        yield encoder.encode(key)
        yield ":"
        yield from _iter_json_with_legacy_part_links(
            child, encoder, path_root, (*field_path, key)
        )
    yield "}"
