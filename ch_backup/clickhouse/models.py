"""
ClickHouse resource models.
"""

import os
import re
from enum import Enum
from types import SimpleNamespace

import ch_backup.logging
from ch_backup.clickhouse.ddl import CreateQuery
from ch_backup.util import Slotted, escape


class WorkloadEntityType(Enum):
    """
    Workload scheduling entities types
    """

    RESOURCE = "resource"
    WORKLOAD = "workload"


class Disk(SimpleNamespace):
    """
    ClickHouse disk.
    """

    # pylint: disable=too-many-positional-arguments
    def __init__(
        self,
        name: str,
        path: str,
        disk_type: str,
        object_storage_type: str | None = None,
        metadata_storage_type: str | None = None,
        cache_path: str | None = None,
    ):
        super().__init__()
        self.name = name
        self.path = path
        self._type = disk_type
        self._object_storage_type = object_storage_type
        self._metadata_storage_type = metadata_storage_type
        self.cache_path = cache_path

    @property
    def type(self) -> str:
        """
        Returns disk type.
        It can be RAM, Local or some kind of ObjectStorage
        """
        if self._type == "ObjectStorage":
            assert self._object_storage_type
            return self._object_storage_type.lower()
        return self._type.lower()

    @type.setter
    def type(self, value: str) -> None:
        self._type = value

    @property
    def keeps_object_metadata(self) -> bool:
        """
        Tell whether local files of the disk describe objects in the bucket.

        Only disks with local metadata keep such files. A plain disk derives
        object keys from the paths and keeps no metadata at all, a cache disk
        keeps the data itself. Versions before 24.3 report no metadata type,
        and plain disks do not exist there.
        """
        return (
            self.type == "s3"
            and not self.cache_path
            and (self._metadata_storage_type or "Local").lower() == "local"
        )


_QUOTED_TEXT_RE = re.compile(
    r"'(?:[^'\\]|\\.|'')*'|`(?:[^`\\]|\\.|``)*`|['`].*", re.DOTALL
)
_UNIQUE_KEY_RE = re.compile(r"\bUNIQUE KEY[\s(]")


class Table(SimpleNamespace):
    """
    ClickHouse table.
    """

    ZERO_UUID = "00000000-0000-0000-0000-000000000000"

    # pylint: disable=too-many-positional-arguments
    def __init__(
        self,
        database: str,
        name: str,
        engine: str,
        disks: list[Disk],
        data_paths: list[str],
        metadata_path: str,
        create_statement: str,
        uuid: str | None,
    ) -> None:
        super().__init__()
        self.database = database
        self.name = name
        self.engine = engine
        self._create_statement: str | CreateQuery = create_statement
        self._uuid = uuid
        self.paths_with_disks = self._map_paths_to_disks(disks, data_paths)
        self.metadata_path = metadata_path
        self.data_skipped_reason: str | None = None

        self.path_on_disk = None
        if self.paths_with_disks:
            path, disk = self.paths_with_disks[0]
            self.path_on_disk = os.path.relpath(path, disk.path)

    def __repr__(self) -> str:
        """Identify the table without exposing its schema or storage credentials."""
        return f"Table(database={self.database!r}, name={self.name!r})"

    @property
    def create_statement(self) -> str:
        """Return standalone SQL for backup and schema comparison."""
        return str(self._create_statement)

    @create_statement.setter
    def create_statement(self, statement: str) -> None:
        self._create_statement = statement

    @property
    def qualified_name(self) -> str:
        """Return the quoted database and table name from metadata."""
        return f"`{escape(self.database)}`.`{escape(self.name)}`"

    @property
    def restore_schema(self) -> CreateQuery:
        """Split saved DDL on first use so restore can edit its target and body independently."""
        if isinstance(self._create_statement, str):
            self._create_statement = CreateQuery.parse(
                self._create_statement, unqualified_target=self.qualified_name
            )
        return self._create_statement

    @property
    def uuid(self) -> str | None:
        """
        Return table UUID or None if it's a zero UUID (for Ordinary databases).
        """
        if self._uuid == self.ZERO_UUID:
            return None
        return self._uuid

    @uuid.setter
    def uuid(self, value: str | None) -> None:
        """
        Set table UUID.
        """
        self._uuid = value

    @classmethod
    def make_dummy(
        cls, database: str, name: str, uuid: str = None, metadata_path: str = ""
    ) -> "Table":
        """
        Make dummy instance of Table only with database and table name.
        """
        return cls(database, name, "", [], [], metadata_path, "", uuid)

    def _map_paths_to_disks(
        self, disks: list[Disk], data_paths: list[str]
    ) -> list[tuple[str, Disk]]:
        return list(
            map(
                lambda data_path: (data_path, self._map_path_to_disk(disks, data_path)),
                data_paths,
            )
        )

    def is_replicated(self) -> bool:
        """
        Return True if table engine belongs to replicated merge tree table engine family, or False otherwise.
        """
        return Table.engine_is_replicated(self.engine)

    @staticmethod
    def engine_is_replicated(engine: str) -> bool:
        """
        A static method for determining whether an engine is replicated or not.
        """
        return "MergeTree" in engine and "Replicated" in engine

    def is_merge_tree(self) -> bool:
        """
        Return True if table engine belongs to merge tree table engine family, or False otherwise.
        """
        return self.engine.find("MergeTree") != -1

    def has_unique_key(self) -> bool:
        """
        Return True if the table is declared with a UNIQUE KEY clause.

        ClickHouse 26.5+ rejects ALTER ... PARTITION on such tables, so they can
        neither be frozen nor restored with ATTACH PART. Only the MergeTree family
        accepts the clause, and it is formatted like ORDER BY, so a single column
        comes without parentheses. Quoted text is dropped before the lookup, so a
        COMMENT clause or a column name mentioning UNIQUE KEY does not count.
        """
        if not self.is_merge_tree() or "UNIQUE KEY" not in self.create_statement:
            return False
        statement = _QUOTED_TEXT_RE.sub("", self.create_statement)
        return _UNIQUE_KEY_RE.search(statement) is not None

    def is_view(self) -> bool:
        """
        Return True if table engine is a view (either View or MaterializedView), or False otherwise.
        """
        return self.engine in ("View", "LiveView", "MaterializedView")

    def is_distributed(self) -> bool:
        """
        Return True if it's Distributed table engine, or False otherwise.
        """
        return self.engine == "Distributed"

    def is_materialized_view(self) -> bool:
        """
        Return True if it's MaterializedView table engine, or False otherwise.
        """
        return self.engine == "MaterializedView"

    def is_external_engine(self) -> bool:
        """
        Return True if the specified table engine is intended to use for integration with external systems.
        """
        return self.engine in (
            "COSN",
            "ExternalDistributed",
            "HDFS",
            "Hive",
            "JDBC",
            "Kafka",
            "MeiliSearch",
            "MongoDB",
            "MySQL",
            "ODBC",
            "PostgreSQL",
            "MaterializedPostgreSQL",
            "RabbitMQ",
            "S3",
            "URL",
            "AzureBlobStorage",
            "AzureQueue",
            "DeltaLake",
            "Hudi",
            "NATS",
            "Redis",
            "SQLite",
        ) or self.engine.startswith("Iceberg")

    def __hash__(self) -> int:  # type: ignore
        return hash((self.database, self.name))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Table):
            return NotImplemented
        return self.database == other.database and self.name == other.name

    def is_dictionary(self) -> bool:
        """
        Return True if table is dictionary.
        """
        return self.engine == "Dictionary"

    @staticmethod
    def _map_path_to_disk(disks: list[Disk], data_path: str) -> Disk:
        matched_disks = list(
            filter(lambda disk: data_path.startswith(disk.path), disks)
        )

        # Disks are sorted by their length of path.
        # We return disk with longest path matched to given data_path here.
        return matched_disks[0]


class Database(SimpleNamespace):
    """
    ClickHouse database.
    """

    # pylint: disable=too-many-positional-arguments
    def __init__(
        self,
        name: str,
        engine: str | None,
        metadata_path: str | None,
        uuid: str | None,
        engine_full: str | None,
    ) -> None:
        super().__init__()
        self.name = name
        self.engine = engine
        self.metadata_path = metadata_path
        self.uuid = uuid
        self.engine_full = engine_full

    def __repr__(self) -> str:
        """Identify the database without exposing engine arguments."""
        return f"Database(name={self.name!r})"

    def is_atomic(self) -> bool:
        """
        Return True if database engine is Atomic or derived.
        """
        return self.engine in ["Atomic", "Replicated"]

    def is_replicated_db_engine(self) -> bool:
        """
        Return True if database engine is Replicated, or False otherwise.
        """
        return self.engine == "Replicated"

    def is_external_db_engine(self) -> bool:
        """
        Return True if the specified database engine is intended to use for integration with external systems.
        """
        return self.engine in (
            "MySQL",
            "MaterializedMySQL",
            "PostgreSQL",
            "MaterializedPostgreSQL",
        )

    def has_embedded_metadata(self) -> bool:
        """
        Return True if db create statement shouldn't be uploaded and applied with restore.
        """
        return self.name in [
            "default",
            "system",
            "_temporary_and_external_tables",
            "information_schema",
            "INFORMATION_SCHEMA",
        ]

    def set_engine_from_sql(self, db_sql: str) -> None:
        """
        Parse database engine from create query and set it.
        """
        match = re.search(r"(?i)Engine\s*=\s*(?P<engine>\S+)", db_sql)
        if match is None:
            ch_backup.logging.warning(
                f'Failed to parse engine for database "{self.name}"'
            )
        else:
            self.engine = match.group("engine")


class FrozenPart(Slotted):
    """
    Freezed data part.
    """

    __slots__ = (
        "database",
        "table",
        "name",
        "disk_name",
        "path",
        "checksum",
        "size",
        "files",
    )

    # pylint: disable=too-many-positional-arguments
    def __init__(
        self,
        database: str,
        table: str,
        name: str,
        disk_name: str,
        path: str,
        checksum: str,
        size: int,
        files: list[str],
    ):
        super().__init__()
        self.database = database
        self.table = table
        self.name = name
        self.disk_name = disk_name
        self.path = path
        self.checksum = checksum
        self.size = size
        self.files = files


DETACH_REASONS = frozenset(
    {
        "broken",
        "unexpected",
        "noquorum",
        "ignored",
        "broken-on-start",
        "clone",
        "attaching",
        "deleting",
        "tmp-fetch",
        "covered-by-broken",
        "merge-not-byte-identical",
        "mutate-not-byte-identical",
        "broken-from-backup",
    }
)


class DetachedPart(Slotted):
    """A detached data part scanned from a table's detached directory."""

    __slots__ = (
        "database",
        "table",
        "name",
        "reason",
        "disk_name",
        "object_storage",
        "path",
        "checksum",
        "size",
        "files",
    )

    # pylint: disable=too-many-positional-arguments
    def __init__(
        self,
        database: str,
        table: str,
        name: str,
        reason: str | None,
        disk_name: str,
        path: str,
        checksum: str,
        size: int,
        files: list[str],
        object_storage: bool = False,
    ) -> None:
        super().__init__()
        self.database = database
        self.table = table
        self.name = name
        self.reason = reason
        self.disk_name = disk_name
        self.object_storage = object_storage
        self.path = path
        self.checksum = checksum
        self.size = size
        self.files = files
