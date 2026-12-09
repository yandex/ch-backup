"""
Clickhouse-control classes module
"""

# pylint: disable=too-many-lines

import os
import re
import shutil
import time
from contextlib import contextmanager, suppress
from hashlib import md5
from pathlib import Path
from tarfile import BLOCKSIZE  # type: ignore
from typing import Any, Callable, Generator, Iterable, Sequence
from uuid import uuid4

from ch_backup import logging
from ch_backup.backup.metadata import DetachedPartMetadata, TableMetadata
from ch_backup.backup.metadata.table_metadata import split_part_name
from ch_backup.backup.restore_context import RestoreContext
from ch_backup.calculators import calc_aligned_files_size
from ch_backup.clickhouse.client import (
    ClickhouseClient,
    ClickhouseConnectTimeout,
    ClickhouseError,
    ClickhouseMissingDependency,
)
from ch_backup.clickhouse.ddl import has_query_parameters, replace_ddl_target
from ch_backup.clickhouse.models import (
    DETACH_REASONS,
    Database,
    DetachedPart,
    Disk,
    FrozenPart,
    Table,
    WorkloadEntityType,
)
from ch_backup.clickhouse.storage_schema import StoragePolicy
from ch_backup.exceptions import ClickhouseBackupError, ConfigurationError
from ch_backup.logic.part_restore import (
    LOCAL_RESTORE_DIR,
    is_local_restore_workspace,
)
from ch_backup.storage.async_pipeline.base_pipeline.exec_pool import ThreadExecPool
from ch_backup.util import (
    CLOUD_STORAGE_EXCLUDE_FILE_NAMES,
    chown_dir_contents,
    chown_file,
    escape,
    list_dir_files,
    retry,
    scan_dir_files,
    sql_string_literal,
    strip_query,
)
from ch_backup.zookeeper.zookeeper import ZookeeperCTL

ACCESS_ENTITY_CHAR = {
    "users": "U",
    "roles": "R",
    "quotas": "Q",
    "row_policies": "P",
    "settings_profiles": "S",
}

GET_TABLES_SQL = strip_query(
    """
    SELECT
        database,
        name,
        engine,
        engine_full,
        create_table_query,
        data_paths,
        metadata_path,
        uuid
    FROM system.tables
    WHERE ({db_condition})
      AND ({tables_condition})
      AND engine NOT IN ('Proxy', 'StorageProxy')

    UNION ALL

    SELECT
        database,
        name,
        engine,
        engine_full,
        create_table_query,
        [],
        metadata_path,
        uuid
    FROM system.tables
    WHERE ({db_condition})
      AND ({tables_condition})
      AND engine IN ('Proxy', 'StorageProxy')

    ORDER BY metadata_modification_time
    FORMAT JSON
"""
)

# 'WHERE engine != StorageProxy' in first SELECT still
# throws exception if StorageProxy table is not responding,
# only filter by database and name works
GET_TABLES_SQL_23_8 = strip_query(
    """
    SELECT
        database,
        name,
        engine,
        engine_full,
        create_table_query,
        data_paths,
        metadata_path,
        uuid
    FROM system.tables
    WHERE ({db_condition})
      AND ({tables_condition})
      AND name
        NOT IN (SELECT name FROM system.tables
            WHERE ({db_condition}) AND engine = 'StorageProxy')

    UNION ALL

    SELECT
        database,
        name,
        engine,
        engine_full,
        create_table_query,
        [],
        metadata_path,
        uuid
    FROM system.tables
    WHERE ({db_condition})
      AND ({tables_condition})
      AND engine = 'StorageProxy'

    ORDER BY metadata_modification_time
    FORMAT JSON
"""
)

# engine_full shares the CREATE AST already read for create_table_query.
# It adds no catalog lookup and lets _make_table resolve cold TableProxy engines.
# Exclude external databases before table enumeration, which accesses their sources.
GET_TABLES_SHORT_SQL = strip_query(
    """
    SELECT
        database,
        name,
        uuid,
        engine,
        engine_full,
        create_table_query
    FROM system.tables
    WHERE ({db_condition})
      AND ({tables_condition})
      AND database IN (
          SELECT name FROM system.databases
          WHERE engine NOT IN ('MySQL', 'MaterializedMySQL', 'PostgreSQL', 'MaterializedPostgreSQL')
      )
    ORDER BY metadata_modification_time
    FORMAT JSON
"""
)

GET_DETACHED_TABLES_SQL = strip_query(
    """
    SELECT
        database,
        table,
        uuid,
        metadata_path
    FROM system.detached_tables
    WHERE database IN (
        SELECT name FROM system.databases
        WHERE engine IN ('Atomic', 'Ordinary', 'Replicated', 'Lazy')
    )
    FORMAT JSON
"""
)

GET_REPLICAS_SQL = strip_query(
    """
    SELECT
        database,
        table,
        is_readonly,
        zookeeper_path,
        replica_name
    FROM system.replicas
    WHERE ({db_condition})
      AND ({tables_condition})
      AND ({readonly_condition})
    ORDER BY database, table
    FORMAT JSON
"""
)

CHECK_TABLE_SQL = strip_query(
    """
    SELECT count()
    FROM system.tables
    WHERE database = {db_name} AND name = {table_name}
    FORMAT TSVRaw
"""
)

GET_REFRESHABLE_MATERIALIZED_VIEWS_SQL = strip_query(
    """
    SELECT
        database,
        view
    FROM system.view_refreshes
    {status_condition}
    FORMAT JSON
"""
)

SYSTEM_STOP_VIEW_SQL = strip_query(
    """
    SYSTEM STOP VIEW `{db_name}`.`{view_name}`
"""
)

SYSTEM_START_VIEW_SQL = strip_query(
    """
    SYSTEM START VIEW `{db_name}`.`{view_name}`
"""
)

DATABASE_ATTACH_SQL = strip_query(
    """
    ATTACH DATABASE {db_name:Identifier}
"""
)

# TODO: Bind {part_name:String} once ClickHouse versions before 24.1 are unsupported.
# Both 23.3 and 23.8 require a string literal here.
PART_ATTACH_SQL = strip_query(
    """
    ALTER TABLE {{db_name:Identifier}}.{{table_name:Identifier}}
    ATTACH PART {part_name}
"""
)

ATTACH_LOG_SETTINGS = {
    "log_queries": 1,
    "log_queries_probability": 1,
    "log_queries_min_type": "QUERY_START",
    "log_queries_min_query_duration_ms": 0,
}

RESTORE_QUERY_EVENTS_SQL = (
    "SELECT {node} AS node, groupArray(query) AS queries, groupArray({event}) AS events "
    "FROM system.{source} WHERE query_id = {{attempt:String}} AND is_initial_query FORMAT JSON"
)

TABLE_ATTACH_SQL = strip_query(
    """
    ATTACH TABLE {db_name:Identifier}.{table_name:Identifier}
"""
)

FREEZE_TABLE_SQL = strip_query(
    """
    ALTER TABLE `{db_name}`.`{table_name}`
    FREEZE WITH NAME '{backup_name}'
"""
)

FREEZE_PARTITION_SQL = strip_query(
    """
    ALTER TABLE `{db_name}`.`{table_name}`
    FREEZE PARTITION ID '{partition}' WITH NAME '{backup_name}'
"""
)

SYSTEM_UNFREEZE_SQL = strip_query(
    """
    SYSTEM UNFREEZE WITH NAME '{backup_name}'
"""
)

KILL_RUNNING_FREEZE_SQL = strip_query(
    """
    KILL QUERY WHERE query_kind='Alter' AND user={user} AND query ilike '%ALTER TABLE%FREEZE%'
"""
)

DROP_TABLE_IF_EXISTS_SQL = strip_query(
    """
    DROP TABLE IF EXISTS {db_name:Identifier}.{table_name:Identifier} NO DELAY
"""
)

DROP_DICTIONARY_IF_EXISTS_SQL = strip_query(
    """
    DROP DICTIONARY IF EXISTS {db_name:Identifier}.{table_name:Identifier} NO DELAY
"""
)

DROP_DATABASE_IF_EXISTS_SQL = strip_query(
    """
    DROP DATABASE IF EXISTS {db_name:Identifier} NO DELAY
"""
)

DROP_UDF_SQL = strip_query(
    """
    DROP FUNCTION `{udf_name}`
"""
)

DROP_NAMED_COLLECTION_SQL = strip_query(
    """
    DROP NAMED COLLECTION `{nc_name}`
"""
)

TRUNCATE_TABLE_IF_EXISTS_SQL = strip_query(
    """
    TRUNCATE TABLE IF EXISTS `{db_name}`.`{table_name}`
"""
)

RESTORE_REPLICA_SQL = strip_query(
    """
    SYSTEM RESTORE REPLICA `{db_name}`.`{table_name}`
"""
)

DROP_REPLICA_BY_ZK_PATH_SQL = strip_query(
    """
    SYSTEM DROP REPLICA '{replica_name}' FROM ZKPATH '{zk_path}'
"""
)

DROP_DATABASE_REPLICA_BY_ZK_PATH_SQL = strip_query(
    """
    SYSTEM DROP DATABASE REPLICA '{replica_name}' FROM ZKPATH '{zk_path}'
"""
)

GET_DDL_QUEUE_STATUS_SQL = strip_query(
    """
    SELECT
        entry,
        status,
        exception_code
    FROM system.distributed_ddl_queue
    WHERE cluster = {db_name}
      AND status != 'Finished'
    ORDER BY entry
    FORMAT JSON
"""
)

GET_DATABASES_SQL = strip_query(
    """
    SELECT
        name,
        engine,
        metadata_path,
        uuid,
        CAST(engine_full, 'Nullable(String)') AS engine_full
    FROM system.databases
    WHERE
        engine = 'Replicated' AND
        name NOT IN ('system', '_temporary_and_external_tables', 'information_schema', 'INFORMATION_SCHEMA', {system_db})
    UNION ALL
    SELECT
        name,
        engine,
        metadata_path,
        uuid,
        CAST(NULL, 'Nullable(String)') AS engine_full
    FROM system.databases
    WHERE
        engine != 'Replicated' AND
        name NOT IN ('system', '_temporary_and_external_tables', 'information_schema', 'INFORMATION_SCHEMA', {system_db})
    FORMAT JSON
"""
)

GET_DATABASES_SQL_22_8 = strip_query(
    """
    SELECT
        name,
        engine,
        metadata_path,
        uuid
    FROM system.databases
    WHERE name NOT IN ('system', '_temporary_and_external_tables', 'information_schema', 'INFORMATION_SCHEMA', {system_db})
    FORMAT JSON
"""
)

CREATE_IF_NOT_EXISTS_SYSTEM_DB_SQL = strip_query(
    "CREATE DATABASE IF NOT EXISTS `{system_db}`"
)
CREATE_IF_NOT_EXISTS_DEDUP_TABLE_SQL = strip_query(
    """
    CREATE TABLE IF NOT EXISTS `{system_db}`._deduplication_info (
        database String,
        table String,
        name String,
        backup_name String,
        link_part_name String,
        checksum String,
        size Int64,
        files Array(String),
        tarball Bool,
        disk_name String,
        verified Bool,
        encrypted Bool
    )
    ENGINE = MergeTree()
    ORDER BY (database, table, name, checksum)
"""
)
CREATE_IF_NOT_EXISTS_DEDUP_TABLE_CURRENT_SQL = strip_query(
    """
    CREATE TABLE IF NOT EXISTS `{system_db}`._deduplication_info_current (
        name String,
        checksum String,
    )
    ENGINE = MergeTree()
    ORDER BY (name, checksum)
"""
)

INSERT_DEDUP_INFO_BATCH_SQL = strip_query(
    "INSERT INTO `{system_db}`.`{table}` VALUES {batch}"
)

GET_DEDUPLICATED_PARTS_SQL = strip_query(
    """
    SELECT
        `{system_db}`._deduplication_info_current.name AS current_name,
        `{system_db}`._deduplication_info.*
    FROM `{system_db}`._deduplication_info
    JOIN `{system_db}`._deduplication_info_current
    ON _deduplication_info.checksum = _deduplication_info_current.checksum
    WHERE database={database} AND table={table}
    ORDER BY _deduplication_info.backup_name DESC
    LIMIT 1 BY current_name
    FORMAT JSON
"""
)

SHOW_CREATE_DATABASE_SQL = strip_query(
    """
    SHOW CREATE DATABASE `{db_name}`
    FORMAT TSVRaw
"""
)

GET_DATABASE_ENGINE = strip_query(
    """
    SELECT engine FROM system.databases WHERE name={db_name}
    FORMAT TSVRaw
"""
)

GET_DATABASE_METADATA_PATH = strip_query(
    """
    SELECT metadata_path FROM system.databases WHERE name={db_name}
    FORMAT JSON
"""
)

GET_VERSION_SQL = strip_query(
    """
    SELECT version()
    FORMAT TSVRaw
"""
)

GET_MACROS_SQL = strip_query(
    """
    SELECT macro, substitution FROM system.macros
    FORMAT JSON
"""
)

GET_ACCESS_CONTROL_OBJECTS_SQL = strip_query(
    """
    SELECT id, name
    FROM system.{type}
    WHERE storage IN ('disk', 'local directory', 'local_directory', 'replicated')
    FORMAT JSON
"""
)

GET_DISK_SQL = strip_query(
    """
    SELECT name, path, type, cache_path FROM system.disks
    WHERE name = {disk_name}
    FORMAT JSON
"""
)

GET_DISK_SQL_24_3 = strip_query(
    """
    SELECT name, path, type, object_storage_type, metadata_type, cache_path FROM system.disks
    WHERE name = {disk_name}
    FORMAT JSON
"""
)

GET_DISKS_SQL = strip_query(
    """
    SELECT name, path, type FROM system.disks
    ORDER BY length(path) DESC
    FORMAT JSON
"""
)

GET_DISKS_SQL_22_8 = strip_query(
    """
    SELECT name, path, type, cache_path FROM system.disks
    ORDER BY length(path) DESC
    FORMAT JSON
"""
)

GET_DISKS_SQL_24_3 = strip_query(
    """
    SELECT name, path, type, object_storage_type, metadata_type, cache_path FROM system.disks
    ORDER BY length(path) DESC
    FORMAT JSON
"""
)

GET_UDF_QUERY_SQL = strip_query(
    """
    SELECT name, create_query FROM system.functions WHERE origin == 'SQLUserDefined'
    FORMAT JSON
"""
)

GET_NAMED_COLLECTIONS_QUERY_SQL = strip_query(
    """
    SELECT name FROM system.named_collections
    FORMAT JSON
"""
)

GET_SQL_NAMED_COLLECTIONS_CREATE_QUERY_SQL = strip_query(
    "SELECT name, create_query FROM system.named_collections WHERE source = 'SQL' FORMAT JSON"
)
GET_ACCESS_STORAGE_TYPES_SQL = strip_query(
    "SELECT DISTINCT type FROM system.user_directories FORMAT JSON"
)
GET_LOCAL_ACCESS_ENTITIES_SQL = strip_query(
    """
    SELECT {columns} FROM system.{table}
    WHERE storage IN (SELECT name FROM system.user_directories WHERE type = 'local_directory')
    FORMAT JSON
"""
)
SHOW_CREATE_ACCESS_ENTITY_SQL = strip_query("SHOW CREATE {type} {name} FORMAT TSVRaw")
SHOW_GRANTS_SQL = strip_query("SHOW GRANTS FOR {name} FORMAT TSVRaw")
DROP_ACCESS_ENTITY_SQL = strip_query("DROP {type} IF EXISTS {name}")
ACCESS_ENTITY_TABLES = {
    "ROLE": "roles",
    "SETTINGS PROFILE": "settings_profiles",
    "USER": "users",
    "QUOTA": "quotas",
}

GET_WORKLOAD_ENTITIES_QUERY_SQL = strip_query(
    f"""
    SELECT name, type, create_query FROM (
        SELECT name, '{WorkloadEntityType.WORKLOAD.value}' AS type, create_query FROM system.workloads
        UNION ALL
        SELECT name, '{WorkloadEntityType.RESOURCE.value}' AS type, create_query FROM system.resources
    )
    ORDER BY name
    FORMAT JSON
"""  # noqa: S608
)

DECRYPT_AES_CTR_QUERY_SQL = strip_query(
    """
    SELECT decrypt('aes-{key_size}-ctr', unhex('{data_hex}'), unhex('{key_hex}'), unhex('{iv_hex}')) AS data
    FORMAT JSON
"""
)

RELOAD_CONFIG_SQL = strip_query(
    """
    SYSTEM RELOAD CONFIG
"""
)

RELOAD_USERS_SQL = strip_query(
    """
    SYSTEM RELOAD USERS
"""
)

RENAME_TABLE_SQL = strip_query(
    """
    RENAME TABLE {db_name:Identifier}.{old_table_name:Identifier} TO {db_name:Identifier}.{new_table_name:Identifier}
"""
)


GET_ZOOKEEPER_ADMIN_USER = strip_query(
    """
    SELECT
        name,
        value
    FROM system.zookeeper
    WHERE (path = '/clickhouse/access/U') AND (name = 'admin')
    FORMAT JSON
"""
)

GET_ZOOKEEPER_ADMIN_UUID = strip_query(
    """
    SELECT
        name,
        value
    FROM system.zookeeper
    WHERE (path = '/clickhouse/access/uuid') AND (value LIKE 'ATTACH USER admin%')
    FORMAT JSON
"""
)

_CHECK_ZOOKEEPER_SQL = strip_query(
    """
    SELECT 1
    FROM system.zookeeper
    WHERE path = '/'
    LIMIT 1
    FORMAT Null
"""
)

GET_PARTITIONS = strip_query(
    """
    SELECT DISTINCT partition_id
    FROM system.parts
    WHERE database = {db_name} AND table = {table_name} AND active = 1
    FORMAT JSONCompact
"""
)

GET_ACTIVE_PARTS_SQL = strip_query(
    """
    SELECT name
    FROM system.parts
    WHERE database = {db_name} AND table = {table_name} AND active = 1
    FORMAT JSONCompact
"""
)

METADATA_PLACEHOLDER_FOR_MISSED_DETACHED_TABLE = strip_query(
    """
ATTACH TABLE _ UUID '{uuid}'
(
    `a` UInt32
)
ENGINE = MergeTree
ORDER BY a
SETTINGS index_granularity = 8192
"""
)


# pylint: disable=too-many-public-methods
class ClickhouseCTL:
    """
    ClickHouse control tool.
    """

    # pylint: disable=too-many-instance-attributes

    def __init__(
        self, ch_ctl_config: dict, main_config: dict, backup_config: dict
    ) -> None:
        self._ch_ctl_config = ch_ctl_config
        self._main_config = main_config
        self._backup_config = backup_config
        self._root_data_path = self._ch_ctl_config["data_path"]
        self._shadow_data_path = os.path.join(self._root_data_path, "shadow")
        self._timeout = self._ch_ctl_config["timeout"]
        self._freeze_timeout = self._ch_ctl_config["freeze_timeout"]
        self._unfreeze_timeout = self._ch_ctl_config["unfreeze_timeout"]
        self._restore_replica_timeout = self._ch_ctl_config["restore_replica_timeout"]
        self._refreshable_views_stop_timeout = self._ch_ctl_config[
            "refreshable_views_stop_timeout"
        ]
        self._drop_replica_timeout = self._ch_ctl_config["drop_replica_timeout"]
        settings = self._ch_ctl_config.get("settings")
        if settings is not None and not isinstance(settings, dict):
            raise ConfigurationError(
                f'"settings" must be a mapping, got {type(settings).__name__}'
            )
        self._ch_client = ClickhouseClient(self._ch_ctl_config)
        self._ch_version = self._ch_client.query(GET_VERSION_SQL)
        self._disks = self.get_disks()
        self._missing_detached_disks_warned: set[str] = set()
        if settings is None:
            settings = {
                "allow_deprecated_database_ordinary": 1,
                "allow_deprecated_syntax_for_merge_tree": 1,
                "allow_experimental_database_materialized_postgresql": 1,
                "allow_experimental_database_materialized_mysql": 1,
                "allow_experimental_database_replicated": 1,
                "allow_experimental_funnel_functions": 1,
                "allow_experimental_hash_functions": 1,
                "allow_experimental_live_view": 1,
                "allow_experimental_window_view": 1,
                "allow_experimental_object_type": 1,
                "allow_suspicious_codecs": 1,
                "allow_suspicious_low_cardinality_types": 1,
                "check_table_dependencies": 0,
                "kafka_disable_num_consumers_limit": 1,
            }
            if self.ch_version_ge("22.9"):
                settings["allow_experimental_annoy_index"] = 1
                settings["allow_suspicious_fixed_string_types"] = 1
            if self.ch_version_ge("23.1"):
                settings["allow_experimental_inverted_index"] = 1
            if self.ch_version_ge("23.8"):
                settings["format_display_secrets_in_show_and_select"] = 1
            if self.ch_version_ge("23.12"):
                settings["allow_experimental_refreshable_materialized_view"] = 1
                settings["allow_suspicious_ttl_expressions"] = 1
            if self.ch_version_ge("24.9"):
                settings["database_replicated_allow_explicit_uuid"] = 1
        self._ch_client.settings.update(settings)

    def chown_detached_table_parts(
        self,
        table: Table,
        context: RestoreContext,
        disk_names: Iterable[str] | None = None,
    ) -> None:
        """
        Change permissions (owner and group) of detached data parts for the
        specified table. New values for permissions are taken from the config.
        If disk names are provided, only their detached directories are changed.
        """
        selected_disks = (
            disk_names
            if disk_names is not None
            else (disk.name for _, disk in table.paths_with_disks)
        )
        detached_paths = dict.fromkeys(
            self._get_table_detached_path(table, disk_name)
            for disk_name in selected_disks
        )
        for detached_path in detached_paths:
            try:
                self.chown_dir(detached_path)
            except FileNotFoundError:
                logging.warning(
                    f"table {table.database}.{table.name} path {detached_path} not found"
                )
                context.add_failed_chown(table.database, table.name, detached_path)

    def restore_node(self) -> str:
        """Identify the ClickHouse node behind the configured HTTP endpoint."""
        return self._ch_client.query(
            "SELECT " + self._restore_node_sql() + " FORMAT TSVRaw",
            allow_redirects=False,
        )

    def _restore_node_sql(self) -> str:
        """ClickHouse 20.1 introduced the persistent server UUID."""
        if self.ch_version_ge("20.1"):
            return "concat(hostName(), '/', toString(serverUUID()))"
        return "hostName()"

    def check_attach_log(self, node: str) -> None:
        """Require one completed probe in the issuing node's log before target changes."""
        query_id = str(uuid4())
        query = f"SELECT {self._restore_node_sql()} FORMAT TSVRaw"
        actual_node = self._ch_client.query(
            query,
            settings={"query_id": query_id, **ATTACH_LOG_SETTINGS},
            should_retry=False,
            allow_redirects=False,
        )
        if actual_node != node or not self._wait_query(
            re.compile(re.escape(query)), query_id, node, running=False
        ):
            raise ClickhouseBackupError(
                f"Cannot verify query logging on restore node {node} for probe {query_id}"
            )

    @retry(ClickhouseConnectTimeout)
    def attach_part(
        self, table: Table, part_name: str, query_id: str | None = None
    ) -> None:
        """Use a tracked, single-dispatch request when restoring a journaled attempt."""
        sql = PART_ATTACH_SQL.format(part_name=sql_string_literal(part_name))
        if query_id is None:
            self._execute_ddl(sql, db_name=table.database, table_name=table.name)
            return
        result = self._ch_client.query(
            sql,
            settings={
                "param_db_name": table.database,
                "param_table_name": table.name,
                "query_id": query_id,
                "wait_end_of_query": 1,
                **ATTACH_LOG_SETTINGS,
            },
            sensitive=True,
            should_retry=False,
            allow_redirects=False,
        )
        if result != "":
            raise ClickhouseBackupError("Unexpected response to ATTACH PART")

    def attach_succeeded(
        self, table: Table, part_name: str, query_id: str, node: str
    ) -> bool:
        """Wait for a terminal event on the issuing node, including the log flush delay."""

        # ClickHouse logs the substituted identifiers and may omit their backticks.
        def identifier(name: str) -> str:
            """Match how ClickHouse logs a bound identifier."""
            quoted = re.escape(f"`{escape(name)}`")
            if re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", name):
                return f"(?:{quoted}|{name})"
            return quoted

        action = rf"ATTACH PART {re.escape(sql_string_literal(part_name))}"
        command = re.compile(
            rf"ALTER TABLE {identifier(table.database)}\.{identifier(table.name)}"
            rf"\s+(?:{action}|\({action}\))"
        )
        return self._wait_query(
            command, query_id, node, running=True
        ) and self._wait_query(command, query_id, node, running=False)

    def _wait_query(
        self, command: re.Pattern, query_id: str, node: str, *, running: bool
    ) -> bool:
        """Wait for the request to leave processes or its exact completion to reach the log."""
        sql = RESTORE_QUERY_EVENTS_SQL.format(
            node=self._restore_node_sql(),
            source="processes" if running else "query_log",
            event="'Running'" if running else "toString(type)",
        )
        deadline = time.monotonic() + self._timeout
        while True:
            try:
                row = self._ch_client.query(
                    sql,
                    settings={"param_attempt": query_id},
                    should_retry=False,
                    allow_redirects=False,
                )["data"][0]
            except ClickhouseMissingDependency as error:
                if running or not error.has_error_name("UNKNOWN_TABLE"):
                    raise
            else:
                if row["node"] != node or any(
                    not command.fullmatch(q) for q in row["queries"]
                ):
                    return False
                events = sorted(row["events"])
                if running:
                    if not events:
                        return True
                elif events in (["QueryFinish"], ["QueryFinish", "QueryStart"]):
                    return True
                elif events not in ([], ["QueryStart"]):
                    return False
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.25)

    def attach_table(self, table: TableMetadata | Table) -> None:
        """Attach a detached table."""
        self._execute_ddl(
            TABLE_ATTACH_SQL, db_name=table.database, table_name=table.name
        )

    def kill_old_freeze_queries(self):
        """
        Collect all freeze queries from prev backup and kill them all.
        """
        # An empty match is normal here. ClickHouse 26.11 started raising for it by default.
        settings = {"kill_throw_if_noop": 0} if self.ch_version_ge("26.10") else None
        self._ch_client.query(
            KILL_RUNNING_FREEZE_SQL.format(
                user=sql_string_literal(self._ch_ctl_config["user"])
            ),
            settings=settings,
        )

    # pylint: disable=too-many-positional-arguments
    def freeze_table(
        self,
        backup_name: str,
        table: Table,
        parallelize_freeze_in_ch: bool,
        freeze_partition_threads: int,
        clickhouse_query_max_threads: int,
    ) -> None:
        """
        Make snapshot of the specified table.
        To execute freeze efficiently, we should parallelize freeze operations. We have two options where we can parallelize:
        1) parallelize_freeze_in_ch = False
        Inside ch-backup: We can perform several `ALTER TABLE FREEZE PARTITION` queries.
        2) parallelize_freeze_in_ch = True
        Inside clickhouse(preferable): Since 25.11 clickhouse can parallelize `ALTER TABLE FREEZE` queries. https://github.com/ClickHouse/ClickHouse/pull/71743
        """
        # Table has no partitions or created with deprecated syntax.
        # FREEZE PARTITION ID with deprecated syntax throws segmentation fault in CH.
        freeze_by_partitions = (
            not parallelize_freeze_in_ch
            and freeze_partition_threads > 0
            and "PARTITION BY" in table.create_statement
        )

        query_settings: dict[str, Any] = {"max_threads": 1}

        # Since https://github.com/ClickHouse/ClickHouse/pull/75016
        if self.ch_version_ge("25.2"):
            query_settings["max_execution_time"] = self._freeze_timeout

        if freeze_by_partitions:
            with ThreadExecPool(max(1, freeze_partition_threads)) as pool:
                partitions_to_freeze = self.list_partitions(table)
                for partition in partitions_to_freeze:
                    query_sql = FREEZE_PARTITION_SQL.format(
                        db_name=escape(table.database),
                        table_name=escape(table.name),
                        backup_name=backup_name,
                        partition=partition,
                    )
                    pool.submit(
                        f'Freeze partition "{partition}"',
                        self._ch_client.query,
                        query_sql,
                        settings=query_settings,
                        timeout=self._freeze_timeout,
                        should_retry=False,
                        new_session=True,
                    )
                pool.wait_all(
                    keep_going=False,
                    timeout=self._freeze_timeout,
                )
            return

        if parallelize_freeze_in_ch:
            if self.ch_version_ge("25.11"):
                query_settings["max_threads"] = max(1, clickhouse_query_max_threads)
            else:
                logging.warning(
                    "Parallel freeze available only with ch >= 25.11. See https://github.com/ClickHouse/ClickHouse/pull/71743"
                )

        query_sql = FREEZE_TABLE_SQL.format(
            db_name=escape(table.database),
            table_name=escape(table.name),
            backup_name=backup_name,
        )
        self._ch_client.query(
            query_sql,
            settings=query_settings,
            timeout=self._freeze_timeout,
            should_retry=False,
            new_session=True,
        )

    def list_partitions(self, table: Table) -> list[str]:
        """
        Get list of active partitions for table.
        """
        query_sql = GET_PARTITIONS.format(
            db_name=sql_string_literal(table.database),
            table_name=sql_string_literal(table.name),
        )
        result = self._ch_client.query(query_sql, should_retry=False)["data"]
        return [partition[0] for partition in result]

    def get_active_parts(self, table: Table) -> set[str]:
        """
        Get names of active parts of table.
        """
        query_sql = GET_ACTIVE_PARTS_SQL.format(
            db_name=sql_string_literal(table.database),
            table_name=sql_string_literal(table.name),
        )
        result = self._ch_client.query(query_sql, should_retry=False)["data"]
        return {part[0] for part in result}

    def system_unfreeze(self, backup_name: str) -> None:
        """
        Unfreeze all partitions from all disks.
        """
        if self.ch_version_ge("22.6"):
            query_sql = SYSTEM_UNFREEZE_SQL.format(backup_name=backup_name)
            self._ch_client.query(query_sql, timeout=self._unfreeze_timeout)

    def remove_freezed_data(
        self, backup_name: str | None = None, table: Table | None = None
    ) -> None:
        """
        Remove all freezed partitions from all local disks.
        """
        if not (backup_name is None) == (table is None):
            raise RuntimeError(
                "Both backup_name and table should be None or not None at the same time"
            )

        if backup_name and table:
            for table_data_path, disk in table.paths_with_disks:
                if disk.type == "local":
                    table_relative_path = os.path.relpath(table_data_path, disk.path)
                    shadow_path = os.path.join(
                        disk.path, "shadow", backup_name, table_relative_path
                    )
                    logging.debug("Removing shadow data: {}", shadow_path)
                    self._remove_shadow_data(shadow_path)
        else:
            for disk in self._disks.values():
                if disk.type == "local":
                    shadow_path = os.path.join(disk.path, "shadow")
                    logging.debug("Removing shadow data: {}", shadow_path)
                    self._remove_shadow_data(shadow_path)

    def remove_freezed_part(self, part: FrozenPart) -> None:
        """
        Remove the freezed part.
        """
        logging.debug("Removing freezed part: {}", part.path)
        self._remove_shadow_data(part.path)

    def get_databases(
        self, exclude_dbs: Sequence[str] | None = None
    ) -> Sequence[Database]:
        """
        Get list of all databases.
        """
        if not exclude_dbs:
            exclude_dbs = []

        result: list[Database] = []
        system_database = sql_string_literal(self._backup_config["system_database"])

        query = (
            GET_DATABASES_SQL.format(system_db=system_database)
            if self.ch_version_ge("23.3")
            else GET_DATABASES_SQL_22_8.format(system_db=system_database)
        )

        ch_resp = self._ch_client.query(query)
        if "data" in ch_resp:
            result = [
                Database(
                    row["name"],
                    row["engine"],
                    row["metadata_path"],
                    row["uuid"],
                    row.get("engine_full"),
                )
                for row in ch_resp["data"]
                if row["name"] not in exclude_dbs
            ]

        return result

    def get_database_schema(self, db_name: str) -> str:
        """
        Return database schema (CREATE DATABASE query).
        """
        query_sql = SHOW_CREATE_DATABASE_SQL.format(db_name=escape(db_name))
        return self._ch_client.query(query_sql)

    def get_database_engine(self, db_name: str) -> str:
        """
        Return database engine.
        """
        query_sql = GET_DATABASE_ENGINE.format(db_name=sql_string_literal(db_name))
        return self._ch_client.query(query_sql)

    def get_tables(
        self,
        db_name: str = None,
        tables: Sequence[str] | None = None,
        short_query: bool = False,
        *,
        include_uuids: bool = False,
    ) -> Sequence[Table]:
        """
        Get database tables.

        A short query does not access the source of table if it was built from an external source.
        Example: CREATE ... AS postgresql() or CREATE ... AS s3().
        """
        db_condition = f"database = {sql_string_literal(db_name)}" if db_name else "1"
        tables_condition = (
            f"has(cast({_format_string_array(tables)}, 'Array(String)'), name)"
            if tables
            else "1"
        )

        base_query_sql = ""
        if short_query:
            base_query_sql = GET_TABLES_SHORT_SQL
        elif self.ch_version_ge("24.3"):
            base_query_sql = GET_TABLES_SQL
        else:
            base_query_sql = GET_TABLES_SQL_23_8

        query_sql = base_query_sql.format(
            db_condition=db_condition,
            tables_condition=tables_condition,
        )
        result: list[Table] = []
        settings = (
            {"show_table_uuid_in_table_create_query_if_not_nil": 1}
            if include_uuids
            else None
        )
        for row in self._ch_client.query(query_sql, settings=settings)["data"]:
            result.append(self._make_table(row))

        return result

    def create_metadata_for_missed_detached_table(
        self, metadata_path: str, uuid: str
    ) -> None:
        """
        Clickhouse keeps info about detached tables in memory and doesn't expect that
        metadata could be removed. So we put the file manually to remove the info from clickhouse.
        """
        attach_statement = METADATA_PLACEHOLDER_FOR_MISSED_DETACHED_TABLE.format(
            uuid=uuid
        )
        if self.ch_version_ge("25.3"):
            metadata_file_path = f"{self._root_data_path}/{metadata_path}"
        else:
            # Until 25.3 the metadata is path abs.
            metadata_file_path = metadata_path

        with open(metadata_file_path, "w", encoding="utf-8") as f:
            f.write(attach_statement)

    def get_detached_tables(self) -> Sequence[Table]:
        """
        Get detached tables.
        """
        result: list[Table] = []

        if not self.ch_version_ge("24.8"):
            logging.warning(
                "Skip getting detached tables, because system.detached_tables exists only for ch >= 24.8."
            )
            return result

        for row in self._ch_client.query(GET_DETACHED_TABLES_SQL)["data"]:
            result.append(
                Table.make_dummy(
                    row["database"], row["table"], row["uuid"], row["metadata_path"]
                )
            )
        return result

    def get_table(
        self, db_name: str, table_name: str, short_query: bool = False
    ) -> Table | None:
        """
        Get table by name, returns None if no table has found.
        """
        tables = self.get_tables(db_name, [table_name], short_query)

        if len(tables) > 1:
            raise RuntimeError(
                f"Found several tables, when expected to find single table: database {db_name}, table {table_name}"
            )

        return tables[0] if len(tables) == 1 else None

    def get_replicas(
        self,
        db_name: str | None = None,
        tables: Sequence[str] = None,
        readonly: bool | None = None,
    ) -> list[dict]:
        """
        Get table replicas from system.replicas
        """
        db_condition = f"database = {sql_string_literal(db_name)}" if db_name else "1"
        tables_condition = (
            f"has(cast({_format_string_array(tables)}, 'Array(String)'), table)"
            if tables
            else "1"
        )
        readonly_condition = (
            f"is_readonly={int(readonly)}" if readonly is not None else "1"
        )

        query_sql = GET_REPLICAS_SQL.format(
            db_condition=db_condition,
            tables_condition=tables_condition,
            readonly_condition=readonly_condition,
        )

        return self._ch_client.query(query_sql)["data"]

    def does_table_exist(self, db_name: str, table_name: str) -> bool:
        """
        Return True if the specified table exists.
        """
        query_sql = CHECK_TABLE_SQL.format(
            db_name=sql_string_literal(db_name),
            table_name=sql_string_literal(table_name),
        )
        return bool(int(self._ch_client.query(query_sql)))

    def attach_database(self, db: Database) -> None:
        """
        Restore database.
        """
        self._execute_ddl(DATABASE_ATTACH_SQL, db_name=db.name)

    def restore_database(self, db: Database, database_schema: str) -> None:
        """
        Restore database.
        """
        self._execute_ddl(
            replace_ddl_target(database_schema, "{db_name:Identifier}"),
            db_name=db.name,
        )

    def restore_udf(self, udf_statement):
        """
        Restore user defined function.
        """
        self._ch_client.query(udf_statement, sensitive=True)

    def restore_named_collection(self, nc_statement):
        """
        Restore named collection.
        """
        self._ch_client.query(nc_statement, sensitive=True)

    def restore_http_handler(self, statement: str) -> None:
        """Restore a handler without logging its query or retrying CREATE."""
        self._ch_client.query(statement, sensitive=True, should_retry=False)

    def drop_http_handler(self, name: str) -> None:
        """Drop an existing SQL-defined HTTP handler."""
        escaped_name = escape(name)
        self._ch_client.query(
            f"DROP HANDLER `{escaped_name}`", sensitive=True, should_retry=False
        )

    def restore_access_entity(self, statement: str) -> None:
        """
        Run an access statement without retries.
        """
        self._ch_client.query(statement, sensitive=True, should_retry=False)

    def get_local_access_statements(self) -> list[str]:
        """
        Return statements recreating local access entities. Roles and profiles refer to each
        other and to users, so they are created bare and altered after users. ClickHouse
        creates a user before it resolves GRANTEES and then fails on a grantee created later,
        so users are created with IF NOT EXISTS to let the retry pass and are altered after
        all are created. Grants go last.
        """
        entities = self._get_local_access_entities()
        mutual = [(t, n) for t in ("ROLE", "SETTINGS PROFILE") for n in entities[t]]
        users = [self._show_create_access_entity("USER", n) for n in entities["USER"]]
        statements = [f"CREATE {t} {n}" for t, n in mutual]
        statements += [
            re.sub("^CREATE USER", "CREATE USER IF NOT EXISTS", s) for s in users
        ]
        statements += [
            re.sub("^CREATE", "ALTER", self._show_create_access_entity(t, n))
            for t, n in mutual
        ]
        statements += [re.sub("^CREATE", "ALTER", s) for s in users]
        statements += [
            self._show_create_access_entity(t, n)
            for t in ("QUOTA", "ROW POLICY")
            for n in entities[t]
        ]
        for name in entities["ROLE"] + entities["USER"]:
            grants = self._ch_client.query(SHOW_GRANTS_SQL.format(name=name))
            statements += grants.splitlines()
        return statements

    def drop_local_access_entities(self) -> None:
        """
        Drop local access entities.
        """
        for entity_type, names in self._get_local_access_entities().items():
            for name in names:
                self._ch_client.query(
                    DROP_ACCESS_ENTITY_SQL.format(type=entity_type, name=name)
                )

    def get_access_storage_types(self) -> set[str]:
        """
        Return types of access storages.
        """
        resp = self._ch_client.query(GET_ACCESS_STORAGE_TYPES_SQL)
        return {row["type"] for row in resp["data"]}

    def _get_local_access_entities(self) -> dict[str, list[str]]:
        """
        Return quoted names of local access entities by type.
        """
        entities = {}
        for entity_type, table in ACCESS_ENTITY_TABLES.items():
            query_sql = GET_LOCAL_ACCESS_ENTITIES_SQL.format(
                columns="name", table=table
            )
            rows = self._ch_client.query(query_sql)["data"]
            entities[entity_type] = [_quote_or_any(row["name"]) for row in rows]
        query_sql = GET_LOCAL_ACCESS_ENTITIES_SQL.format(
            columns="short_name, database, table", table="row_policies"
        )
        entities["ROW POLICY"] = [
            f"{_quote_or_any(row['short_name'])} ON "
            f"{_quote_or_any(row['database'])}.{_quote_or_any(row['table'])}"
            for row in self._ch_client.query(query_sql)["data"]
        ]
        return entities

    def _show_create_access_entity(self, entity_type: str, name: str) -> str:
        """
        Return the create statement of an access entity.
        """
        query_sql = SHOW_CREATE_ACCESS_ENTITY_SQL.format(type=entity_type, name=name)
        return self._ch_client.query(query_sql)

    def restore_workload_entity(self, entity_statement):
        """
        Restore workload entity (WORKLOAD or RESOURCE).
        """
        self._ch_client.query(entity_statement, sensitive=True)

    def _execute_ddl(
        self, query: str, *, settings: dict | None = None, **identifiers: str
    ) -> None:
        if identifiers:
            settings = (settings or {}) | {
                f"param_{name}": value for name, value in identifiers.items()
            }
        self._ch_client.query(
            query, settings=settings, should_retry=False, sensitive=True
        )

    def create_table(self, table: Table) -> None:
        """
        Restore table.

        A UNIQUE KEY table needs the experimental setting, which ClickHouse checks
        for CREATE but not for ATTACH. The setting goes per query rather than into
        the session, because builds without the clause do not have it.

        Materialized views relax SELECT validation only after a missing dependency
        error, so valid views work with profiles that prohibit changing the setting.
        """
        settings = (
            {"allow_experimental_unique_key": 1} if table.has_unique_key() else {}
        )
        statement = table.create_statement
        # Before 26.6 a view parameter disables substitution in the whole CREATE.
        if (
            table.engine == "View"
            and has_query_parameters(statement)
            and not self.ch_version_ge("26.6")
        ) or (table.engine == "WindowView" and not self.ch_version_ge("23.8")):
            self._execute_ddl(
                replace_ddl_target(statement, table.qualified_name), settings=settings
            )
            return

        query = replace_ddl_target(
            statement, "{db_name:Identifier}.{table_name:Identifier}"
        )
        identifiers = {"db_name": table.database, "table_name": table.name}
        try:
            self._execute_ddl(query, settings=settings, **identifiers)
            return
        except ClickhouseError as error:
            if not (
                table.is_materialized_view()
                and self.ch_version_ge("24.9")
                and error.has_error_name("UNKNOWN_TABLE", "UNKNOWN_IDENTIFIER")
            ):
                raise

        # Valid views must not require permission to relax SELECT validation.
        try:
            self._execute_ddl(
                query,
                settings={**settings, "allow_materialized_view_with_bad_select": 1},
                **identifiers,
            )
        except ClickhouseError as error:
            if not error.has_error_name("SETTING_CONSTRAINT_VIOLATION"):
                raise
            message = (
                "Restoring a materialized view with missing source tables or "
                "columns requires allow_materialized_view_with_bad_select=1, "
                "which is prohibited by ClickHouse settings constraints"
            )
            logging.error(message)
            raise ClickhouseBackupError(message) from error

    def restore_replica(self, table: Table) -> None:
        """
        Call SYSTEM RESTORE REPLICA for table.
        """
        assert table.is_replicated()
        self._ch_client.query(
            RESTORE_REPLICA_SQL.format(
                db_name=escape(table.database), table_name=escape(table.name)
            ),
            timeout=self._restore_replica_timeout,
            should_retry=False,
        )

    def _get_refreshable_materialized_views(
        self, running_only: bool = False
    ) -> list[tuple[str, str]]:
        if not self.ch_version_ge("23.12"):
            return []

        return [
            (row["database"], row["view"])
            for row in self._ch_client.query(
                GET_REFRESHABLE_MATERIALIZED_VIEWS_SQL.format(
                    status_condition="WHERE status = 'Running'" if running_only else ""
                )
            )["data"]
        ]

    def _set_refreshable_materialized_views_running(self, running: bool) -> None:
        query = SYSTEM_START_VIEW_SQL if running else SYSTEM_STOP_VIEW_SQL
        for database, view in self._get_refreshable_materialized_views():
            self._ch_client.query(
                query.format(db_name=escape(database), view_name=escape(view))
            )

    def _wait_for_refreshable_materialized_views_to_stop(self) -> None:
        deadline = time.monotonic() + self._refreshable_views_stop_timeout
        while running_views := self._get_refreshable_materialized_views(
            running_only=True
        ):
            if time.monotonic() >= deadline:
                views = ", ".join(
                    f"{database}.{view}" for database, view in running_views
                )
                raise ClickhouseBackupError(
                    f"Timed out waiting for refreshable materialized views to stop: {views}"
                )
            time.sleep(1)

    @contextmanager
    def stop_refreshable_materialized_views_for_restore(
        self, databases: Sequence[str]
    ) -> Generator[None, None, None]:
        """Pause refreshable views while table restore is in progress."""
        if not databases or not self.ch_version_ge("23.12"):
            yield
            return

        try:
            self._set_refreshable_materialized_views_running(False)
            self._wait_for_refreshable_materialized_views_to_stop()
            yield
        except BaseException:
            try:
                self._set_refreshable_materialized_views_running(True)
            except Exception:
                logging.error(
                    "Failed to start refreshable materialized views while restore was failing",
                    exc_info=True,
                )
            raise
        self._set_refreshable_materialized_views_running(True)

    def get_parts_of_other_replicas(
        self, table: Table, zk_ctl: ZookeeperCTL
    ) -> set[str]:
        """
        Get names of the active parts that every other replica of the table has in ZooKeeper.
        """
        replica = self.get_replicas(table.database, [table.name])[0]
        replicas_path = os.path.join(replica["zookeeper_path"], "replicas")
        with zk_ctl.zk_client:
            other_replicas = set(zk_ctl.get_children(replicas_path)) - {
                replica["replica_name"]
            }
            parts = [
                _active_parts(
                    set(zk_ctl.get_children(os.path.join(replicas_path, name, "parts")))
                )
                for name in other_replicas
            ]
        return set.intersection(*parts) if parts else set()

    def drop_table_if_exists(self, table: Table) -> None:
        """
        Drop table. If the specified table doesn't exist, do nothing.
        """
        with self._force_drop_table():
            self._execute_ddl(
                DROP_TABLE_IF_EXISTS_SQL, db_name=table.database, table_name=table.name
            )

    def drop_dictionary_if_exists(self, table: Table) -> None:
        """
        Drop dictionary. If the specified dictionary doesn't exist, do nothing.
        """
        self._execute_ddl(
            DROP_DICTIONARY_IF_EXISTS_SQL, db_name=table.database, table_name=table.name
        )

    def drop_database_if_exists(self, db_name: str) -> None:
        """
        Drop database. If the specified database doesn't exist, do nothing.
        """
        with self._force_drop_table():
            self._execute_ddl(DROP_DATABASE_IF_EXISTS_SQL, db_name=db_name)

    def drop_udf(self, udf_name: str) -> None:
        """
        Drop user defined function.
        """
        self._ch_client.query(DROP_UDF_SQL.format(udf_name=escape(udf_name)))

    def drop_named_collection(self, nc_name: str) -> None:
        """
        Drop named collection.
        """
        self._ch_client.query(DROP_NAMED_COLLECTION_SQL.format(nc_name=escape(nc_name)))

    def system_drop_replica(self, replica: str, zookeeper_path: str) -> None:
        """
        System drop replica query.
        """
        self._ch_client.query(
            DROP_REPLICA_BY_ZK_PATH_SQL.format(
                replica_name=replica, zk_path=zookeeper_path
            ),
            timeout=self._drop_replica_timeout,
        )

    def system_drop_database_replica(self, replica: str, zookeeper_path: str) -> None:
        """
        System drop database replica query.
        """
        self._ch_client.query(
            DROP_DATABASE_REPLICA_BY_ZK_PATH_SQL.format(
                replica_name=replica, zk_path=zookeeper_path
            ),
            timeout=self._drop_replica_timeout,
        )

    def get_ddl_queue_unfinished_status(self, db_name: str) -> list[dict]:
        """
        Get pending DDL entries from system.distributed_ddl_queue for a replicated database.
        Returns entry names, statuses and exception codes.
        An empty list means all DDL entries have been processed (sync is complete).
        """
        try:
            result = self._ch_client.query(
                GET_DDL_QUEUE_STATUS_SQL.format(db_name=sql_string_literal(db_name))
            )
            return result.get("data", [])
        except Exception as e:
            logging.warning(
                f"Failed to query system.distributed_ddl_queue for database {db_name}: {e}"
            )
            return []

    def get_database_metadata_path(self, database: str) -> str:
        """
        Get filesystem absolute path to database metadata.
        """
        data = self._ch_client.query(
            GET_DATABASE_METADATA_PATH.format(db_name=sql_string_literal(database))
        )["data"]
        assert len(data) == 1
        return data[0]["metadata_path"]

    def get_detached_part_path(
        self, table: Table, disk_name: str, part_name: str
    ) -> str:
        """
        Get filesystem absolute path to detached data part.
        """
        if (
            part_name in {"", ".", "..", LOCAL_RESTORE_DIR}
            or os.path.basename(part_name) != part_name
        ):
            raise ClickhouseBackupError(
                f'Invalid detached part directory name: "{part_name}"'
            )
        return os.path.join(self._get_table_detached_path(table, disk_name), part_name)

    @staticmethod
    def detached_part_matches(
        part: DetachedPartMetadata, part_path: str, *, strict: bool = False
    ) -> bool:
        """Return whether an existing directory matches backed-up part metadata."""
        try:
            files = list(scan_dir_files(Path(part_path)))
            if sorted(files) != sorted(part.files):
                return False
            abs_paths = [Path(part_path) / file for file in files]
            if calc_aligned_files_size(abs_paths, alignment=BLOCKSIZE) != part.size:
                return False
            if not part.checksum:
                return True
            if not part.object_storage and "checksums.txt" not in files:
                return False
            checksum = (
                _get_cloud_part_checksum_and_size(part_path, files)[0]
                if part.object_storage
                else _get_part_checksum(part_path)
            )
            return checksum == part.checksum
        except OSError:
            if strict:
                raise
            return False

    def scan_detached_parts(
        self,
        table: Table,
        disk_names: Sequence[str] = None,
        reasons: Sequence[str] = None,
    ) -> Iterable[DetachedPart]:
        """Yield detached parts found in the selected disks' directories.

        The filesystem is the source of truth. Known ClickHouse detach reason
        prefixes take precedence over parsing the whole directory name as a
        MergeTree part; a valid part name without such a prefix has no reason.
        """
        reason_filter = set(reasons or [])

        selected: list[tuple[str, Disk, str]] = []
        if disk_names:
            for disk_name in dict.fromkeys(disk_names):
                disk = self._disks.get(disk_name)
                if disk is None:
                    if disk_name not in self._missing_detached_disks_warned:
                        logging.warning(
                            'Detached-parts disk "{}" is not reported by system.disks; skipping it',
                            disk_name,
                        )
                        self._missing_detached_disks_warned.add(disk_name)
                    continue
                selected.extend(
                    (disk_name, disk, data_path)
                    for data_path, table_disk in table.paths_with_disks
                    if table_disk.path == disk.path
                )
        else:
            selected.extend(
                (disk.name, disk, data_path)
                for data_path, disk in table.paths_with_disks
            )

        scanned_paths: set[str] = set()
        for disk_name, disk, data_path in selected:
            detached_path = os.path.join(data_path, "detached")
            if detached_path in scanned_paths:
                continue
            scanned_paths.add(detached_path)

            try:
                entries = sorted(
                    os.scandir(detached_path), key=lambda entry: entry.name
                )
            except (FileNotFoundError, NotADirectoryError):
                continue
            except OSError as e:
                logging.warning(
                    'Detached directory is not accessible and will be skipped: "{}": {}',
                    detached_path,
                    e,
                )
                continue

            for entry in entries:
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue

                    part_path = Path(entry.path)
                    reason = _get_detached_part_reason(entry.name)
                    if (reason_filter and reason not in reason_filter) or (
                        is_local_restore_workspace(part_path)
                    ):
                        continue

                    rel_paths = list(scan_dir_files(part_path))

                    # Detached object-storage parts contain local metadata files.
                    # Those files are what the backup archives, so their aligned
                    # size (not the size of referenced bucket objects) is recorded.
                    size = calc_aligned_files_size(
                        [part_path / file for file in rel_paths],
                        alignment=BLOCKSIZE,
                    )

                    yield DetachedPart(
                        database=table.database,
                        table=table.name,
                        name=entry.name,
                        reason=reason,
                        disk_name=disk_name,
                        path=entry.path,
                        checksum=_get_detached_part_checksum(
                            entry.path, rel_paths, disk
                        ),
                        size=size,
                        files=rel_paths,
                        object_storage=disk.type == "s3",
                    )
                except FileNotFoundError:
                    logging.warning(
                        'Detached part directory disappeared while scanning: "{}"',
                        entry.path,
                    )
                except OSError as e:
                    logging.warning(
                        'Detached part directory is not accessible and will be skipped: "{}": {}',
                        entry.path,
                        e,
                    )

    def get_version(self) -> str:
        """
        Get ClickHouse version.
        """
        return self._ch_version

    def get_access_control_objects(self) -> Sequence[dict[str, Any]]:
        """
        Returns all access control objects.
        """
        result: list[dict[str, Any]] = []

        for obj_type, obj_char in ACCESS_ENTITY_CHAR.items():
            ch_resp = self._ch_client.query(
                GET_ACCESS_CONTROL_OBJECTS_SQL.format(type=obj_type)
            )
            obj_result = ch_resp.get("data", [])
            for row in obj_result:
                row.update({"char": obj_char})
            result.extend(obj_result)

        return result

    def get_zookeeper_admin_id(self) -> str:
        """
        Returns linked admin's UUID from zookeeper.
        """
        result = self._ch_client.query(GET_ZOOKEEPER_ADMIN_USER).get("data", [])
        assert len(result) == 1
        return result[0]["value"]

    def get_zookeeper_admin_uuid(self) -> dict[str, str]:
        """
        Returns all UUIDs associated with admin user.
        """
        result = self._ch_client.query(GET_ZOOKEEPER_ADMIN_UUID).get("data", [])
        return {item["name"]: item["value"] for item in result}

    def check_zookeeper_available(self) -> None:
        """
        Check that ClickHouse can access its configured ZooKeeper or Keeper.
        """
        self._ch_client.query(_CHECK_ZOOKEEPER_SQL)

    @staticmethod
    def scan_frozen_parts(
        table: Table,
        disk: Disk,
        data_path: str,
        backup_name: str,
        copy_data: bool = False,
        fail_on_unparsable_metadata: bool = False,
        on_error: Callable[[str, Exception], object] | None = None,
    ) -> Iterable[FrozenPart]:
        """
        Yield frozen parts from specific disk and path.

        A part that cannot be read is passed to on_error and skipped, if given.
        """
        table_relative_path = os.path.relpath(data_path, disk.path)
        path = os.path.join(disk.path, "shadow", backup_name, table_relative_path)

        if not os.path.exists(path):
            logging.debug("Shadow path {} is empty", path)
            return

        for dir_entry in os.scandir(path):
            part = dir_entry.name
            part_path = dir_entry.path
            try:
                rel_paths = list_dir_files(part_path)
                if copy_data and disk.keeps_object_metadata:
                    checksum, size = _get_cloud_part_checksum_and_size(
                        part_path, rel_paths, fail_on_unparsable_metadata
                    )
                else:
                    checksum = _get_part_checksum(part_path)
                    abs_paths = [Path(part_path) / file for file in rel_paths]
                    size = calc_aligned_files_size(abs_paths, alignment=BLOCKSIZE)
            except Exception as e:
                if on_error is None:
                    raise
                on_error(part, e)
                continue
            logging.debug(
                f"scan_freezed_parts: {table.name} -> {escape(table.name)} \n {part}"
            )

            yield FrozenPart(
                table.database,
                table.name,
                part,
                disk.name,
                part_path,
                checksum,
                size,
                rel_paths,
            )

    def _get_table_detached_path(self, table: Table, disk_name: str) -> str:
        for data_path, disk in table.paths_with_disks:
            if disk.name == disk_name:
                return os.path.join(data_path, "detached")

        requested_disk = self._disks.get(disk_name)
        if requested_disk is not None:
            for data_path, disk in table.paths_with_disks:
                if disk.path == requested_disk.path:
                    return os.path.join(data_path, "detached")
        raise RuntimeError(f"Disk not found: {disk_name}")

    def chown_dir(self, dir_path: str) -> None:
        """
        Change owner and group for all files in folder.
        """
        need_recursion = not self._main_config["drop_privileges"]
        chown_dir_contents(
            self._ch_ctl_config["user"],
            self._ch_ctl_config["group"],
            dir_path,
            need_recursion,
        )

    def create_shadow_increment(self) -> None:
        """
        Create shadow/increment.txt to fix race condition with parallel freeze.
        Must be used before freezing more than one table at once.
        https://github.com/ClickHouse/ClickHouse/blob/597a72fd9afd88984abc10b284624c6b4d08368b/src/Common/Increment.h#L20
        """
        default_shadow_path = Path(self._root_data_path) / "shadow"
        increment_path = default_shadow_path / "increment.txt"
        if os.path.exists(increment_path):
            return
        if not os.path.exists(default_shadow_path):
            os.mkdir(default_shadow_path)
            self.chown_dir(str(default_shadow_path))
        with open(increment_path, "w", encoding="utf-8") as file:
            file.write("0")
            chown_file(
                self._ch_ctl_config["user"],
                self._ch_ctl_config["group"],
                str(increment_path),
            )

    @retry(OSError)
    def _remove_shadow_data(self, path: str) -> None:
        if path.find("/shadow") == -1:
            raise ClickhouseBackupError(
                f"Path '{path}' is incompatible for shadow data"
            )

        if os.path.exists(path):
            logging.debug(f"Path {path} exists. Trying to remove it.")

            # Handle the case when shadow is cleaned in parallel
            # For example ClickHouse UNFREEZE
            def _onerror(_func, path, exc_info):
                """Ignore FileNotFoundError during rmtree."""
                if not issubclass(exc_info[0], FileNotFoundError):
                    raise  # pylint: disable=misplaced-bare-raise
                logging.debug(
                    f"Ignoring FileNotFoundError for {path} during removing shadow"
                )

            shutil.rmtree(path, onerror=_onerror)  # pylint: disable=W4903

            msg = "shutil.rmtree has done working"
            if os.path.exists(path):
                msg += ", but path still exists"
            logging.debug(msg)
        else:
            logging.debug(f"Path {path} does not exist. There is nothing to remove.")

    def ch_version_ge(self, comparing_version: str) -> bool:
        """
        Returns True if ClickHouse version >= comparing_version.
        """
        return _parse_version(self.get_version()) >= _parse_version(comparing_version)

    def get_macros(self) -> dict:
        """
        Get ClickHouse macros.
        """
        ch_resp = self._ch_client.query(GET_MACROS_SQL)
        return {row["macro"]: row["substitution"] for row in ch_resp.get("data", [])}

    def get_udf_query(self) -> dict[str, str]:
        """
        Get udf query from system table.
        """
        resp = self._ch_client.query(GET_UDF_QUERY_SQL)
        return {row["name"]: row["create_query"] for row in resp.get("data", [])}

    def get_http_handlers_create_queries(
        self, names: Sequence[str] | None = None
    ) -> dict[str, str]:
        """Read selected handlers, or all handlers when names is None, with secrets."""
        if names is not None and not names:
            return {}
        condition = ""
        if names is not None:
            # Hex encoding preserves quotes and backslashes in handler names.
            values = ", ".join(
                f"unhex('{name.encode('utf-8').hex()}')" for name in names
            )
            condition = f"WHERE name IN ({values})"
        # Request JSON via HTTP because CHECK GRANT rejects a SQL FORMAT clause.
        grant = self._ch_client.query(
            "CHECK GRANT SHOW HANDLERS ON *.*", settings={"default_format": "JSON"}
        )
        if not grant["data"][0]["result"]:
            raise ClickhouseBackupError(
                "HTTP handler backup/restore requires SHOW HANDLERS"
            )
        response = self._ch_client.query(
            "SELECT name, create_query FROM system.handlers "  # noqa: S608 - names are hex-encoded
            f"{condition} ORDER BY name FORMAT JSON",
            settings={"format_display_secrets_in_show_and_select": 1},
            sensitive=True,
        )
        handlers = {row["name"]: row["create_query"] for row in response["data"]}
        if any("[HIDDEN]" in statement for statement in handlers.values()):
            # Later permission/configuration checks cannot establish whether this
            # read hid secrets. Reject even a literal marker rather than guessing.
            raise ClickhouseBackupError(
                "HTTP handler definitions may contain hidden secrets: enable "
                "display_secrets_in_show_and_select and grant "
                "displaySecretsInShowAndSelect to the ch-backup user. "
                "Literal [HIDDEN] markers are also unsupported"
            )
        return handlers

    def get_named_collections_query(self) -> list[str]:
        """
        Get named collections query from system table.
        """
        resp = self._ch_client.query(GET_NAMED_COLLECTIONS_QUERY_SQL)
        return [row["name"] for row in resp.get("data", [])]

    def get_named_collections_create_queries(self) -> dict[str, str]:
        """
        Return create statements of named collections created by SQL, shown since 25.5.
        """
        resp = self._ch_client.query(GET_SQL_NAMED_COLLECTIONS_CREATE_QUERY_SQL)
        return {row["name"]: row["create_query"] for row in resp["data"]}

    def get_workload_entities(self) -> dict[str, tuple[WorkloadEntityType, str]]:
        """
        Get workload entity names, types and live create queries from system tables.
        """
        resp = self._ch_client.query(GET_WORKLOAD_ENTITIES_QUERY_SQL)
        return {
            row["name"]: (WorkloadEntityType(row["type"]), row["create_query"])
            for row in resp.get("data", [])
        }

    def format_query(self, query: str) -> str:
        """
        Canonicalize SQL using the server parser without changing literal values.
        """
        # Hex encoding preserves quotes, backslashes and whitespace in the input.
        query_hex = query.encode("utf-8").hex()
        resp = self._ch_client.query(
            f"SELECT formatQuerySingleLine(unhex('{query_hex}')) AS query FORMAT JSON",
            sensitive=True,
        )
        return resp["data"][0]["query"]

    def decrypt_aes_ctr(
        self, data_hex: str, key_hex: str, key_size: int, iv_hex: str
    ) -> str:
        """
        Decode data with aes ctr algorithm.

        Provided :key_size: should be one of:
            - 128
            - 192
            - 256
        """
        resp = self._ch_client.query(
            DECRYPT_AES_CTR_QUERY_SQL.format(
                key_size=key_size,
                data_hex=data_hex,
                key_hex=key_hex,
                iv_hex=iv_hex,
            ),
            sensitive=True,
        )

        first_row = resp.get("data")[0]

        assert first_row, "could not decrypt data"

        return first_row.get("data")

    def get_disk(self, disk_name: str) -> Disk:
        """
        Get disk by name.
        """
        if self.ch_version_ge("24.3"):
            resp = resp = self._ch_client.query(
                GET_DISK_SQL_24_3.format(disk_name=sql_string_literal(disk_name))
            ).get("data")
        else:
            resp = self._ch_client.query(
                GET_DISK_SQL.format(disk_name=sql_string_literal(disk_name))
            ).get("data")

        assert resp, f"disk '{disk_name}' not found"
        resp = resp[0]
        return Disk(
            resp.get("name"),
            resp.get("path"),
            resp.get("type"),
            resp.get("object_storage_type"),
            resp.get("metadata_type"),
            resp.get("cache_path"),
        )

    def get_disks(self) -> dict[str, Disk]:
        """
        Get all configured disks.
        """
        if self.ch_version_ge("24.3"):
            disks_resp = self._ch_client.query(GET_DISKS_SQL_24_3)
            return {
                row["name"]: Disk(
                    row["name"],
                    row["path"],
                    row["type"],
                    row["object_storage_type"],
                    row["metadata_type"],
                    row["cache_path"],
                )
                for row in disks_resp.get("data", [])
            }
        if self.ch_version_ge("22.8"):
            disks_resp = self._ch_client.query(GET_DISKS_SQL_22_8)
            return {
                row["name"]: Disk(
                    row["name"], row["path"], row["type"], cache_path=row["cache_path"]
                )
                for row in disks_resp.get("data", [])
            }
        disks_resp = self._ch_client.query(GET_DISKS_SQL)
        return {
            row["name"]: Disk(row["name"], row["path"], row["type"])
            for row in disks_resp.get("data", [])
        }

    def get_storage_policies(self) -> dict[str, StoragePolicy]:
        """Snapshot policies in volume priority and disk order."""
        # Read effective server policies, including implicit defaults absent from
        # XML. Their order defines the fallback disk for restored local parts.
        rows = self._ch_client.query(
            "SELECT policy_name, volume_name, disks FROM system.storage_policies "
            "ORDER BY policy_name, volume_priority, volume_name FORMAT JSON"
        ).get("data", [])
        disks = self.get_disks()
        volumes_by_policy: dict[str, list[str]] = {}
        disks_by_policy: dict[str, list[str]] = {}
        for row in rows:
            name = row["policy_name"]
            volumes_by_policy.setdefault(name, []).append(row["volume_name"])
            disks_by_policy.setdefault(name, []).extend(row["disks"])
        # All policy disks/volumes are valid TTL destinations. Part remapping uses
        # only local disks; remove duplicates while preserving the server's order.
        return {
            name: StoragePolicy(
                name,
                tuple(volumes),
                tuple(dict.fromkeys(disks_by_policy[name])),
                tuple(
                    dict.fromkeys(
                        disk
                        for disk in disks_by_policy[name]
                        if disk in disks and disks[disk].type == "local"
                    )
                ),
            )
            for name, volumes in volumes_by_policy.items()
        }

    def _make_table(self, record: dict) -> Table:
        engine = record["engine"]
        if engine == "TableProxy":
            # A paths query can load the table after its engine column was read.
            # Use the stored engine definition, also available without loading.
            match = re.match(r"[A-Za-z_][A-Za-z0-9_]*", record.get("engine_full") or "")
            if not match:
                raise ClickhouseBackupError(
                    f"Cannot determine engine of lazy table {record['database']}.{record['name']}"
                )
            engine = match.group()

        return Table(
            database=record["database"],
            name=record["name"],
            engine=engine,
            disks=list(self._disks.values()),
            data_paths=(record.get("data_paths", []) if "MergeTree" in engine else []),
            metadata_path=self._get_metadata_path(record),
            create_statement=record["create_table_query"],
            uuid=record.get("uuid", None),
        )

    def _get_metadata_path(self, record: dict) -> str:
        metadata_path = record.get("metadata_path", None)
        if metadata_path is None:
            return ""

        if not self.ch_version_ge("25.1"):
            return metadata_path

        default_disk = self._disks.get("default")

        if default_disk is not None:
            metadata_path = default_disk.path + metadata_path

        return metadata_path

    def read_s3_disk_revision(self, disk_name: str, backup_name: str) -> int | None:
        """
        Reads S3 disk revision counter.
        """
        file_path = os.path.join(
            self._disks[disk_name].path, "shadow", backup_name, "revision.txt"
        )
        if not os.path.exists(file_path):
            return None

        with open(file_path, "r", encoding="utf-8") as file:
            return int(file.read().strip())

    def reload_config(self):
        """
        Reload ClickHouse configuration query.
        """
        self._ch_client.query(RELOAD_CONFIG_SQL, timeout=self._timeout)

    def reload_users(self) -> None:
        """
        Reload ClickHouse access control entities.
        """
        self._ch_client.query(RELOAD_USERS_SQL, timeout=self._timeout)

    def create_deduplication_table(self):
        """
        Create ClickHouse table for deduplication info
        """
        self._ch_client.query(
            CREATE_IF_NOT_EXISTS_SYSTEM_DB_SQL.format(
                system_db=escape(self._backup_config["system_database"])
            )
        )
        self._ch_client.query(
            DROP_TABLE_IF_EXISTS_SQL,
            settings={
                "param_db_name": self._backup_config["system_database"],
                "param_table_name": "_deduplication_info",
            },
        )
        self._ch_client.query(
            CREATE_IF_NOT_EXISTS_DEDUP_TABLE_SQL.format(
                system_db=escape(self._backup_config["system_database"])
            )
        )

    def insert_deduplication_info(self, batch: list[str]) -> None:
        """
        Insert deduplication info in batch
        """
        self._ch_client.query(
            INSERT_DEDUP_INFO_BATCH_SQL.format(
                system_db=escape(self._backup_config["system_database"]),
                table="_deduplication_info",
                batch=",".join(batch),
            ),
        )

    def get_deduplication_info(
        self, database: str, table: str, frozen_parts: dict[str, FrozenPart]
    ) -> list[dict]:
        """
        Get deduplication info for given frozen parts of a table
        """
        self._ch_client.query(
            TRUNCATE_TABLE_IF_EXISTS_SQL.format(
                db_name=escape(self._backup_config["system_database"]),
                table_name="_deduplication_info_current",
            )
        )
        self._ch_client.query(
            CREATE_IF_NOT_EXISTS_DEDUP_TABLE_CURRENT_SQL.format(
                system_db=escape(self._backup_config["system_database"])
            )
        )

        batch = [
            f"({sql_string_literal(part.name)},{sql_string_literal(part.checksum)})"
            for part in frozen_parts.values()
        ]
        self._ch_client.query(
            INSERT_DEDUP_INFO_BATCH_SQL.format(
                system_db=escape(self._backup_config["system_database"]),
                table="_deduplication_info_current",
                batch=",".join(batch),
            ),
        )
        result_json = self._ch_client.query(
            GET_DEDUPLICATED_PARTS_SQL.format(
                system_db=escape(self._backup_config["system_database"]),
                database=sql_string_literal(database),
                table=sql_string_literal(table),
            )
        )

        return result_json["data"]

    @staticmethod
    @contextmanager
    def _force_drop_table():
        """
        Set and clear on exit force_drop_table flag.

        If it has been set before then don't touch it.
        This flag allows to overcome TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT ClickHouse error.
        """
        flag_path = Path("/var/lib/clickhouse/flags/force_drop_table")

        flag_path.touch()
        try:
            flag_path.chmod(0o666)
            yield
        finally:
            with suppress(FileNotFoundError):
                flag_path.unlink()

    def rename_table(self, table: Table, new_table_name: str) -> None:
        """
        Rename clickhouse table.
        """
        self._execute_ddl(
            RENAME_TABLE_SQL,
            db_name=table.database,
            old_table_name=table.name,
            new_table_name=new_table_name,
        )


def _get_part_checksum(part_path: str) -> str:
    """
    Calculate checksum of a part stored on a local disk.
    """
    with open(os.path.join(part_path, "checksums.txt"), "rb") as f:
        return md5(f.read()).hexdigest()  # nosec


def _get_detached_part_reason(part_name: str) -> str:
    """Parse a detached directory name in the same order as ClickHouse."""
    name_to_parse = part_name
    try_suffix_pos = part_name.rfind("_try")
    try_suffix = part_name[try_suffix_pos + 4 :]
    if try_suffix_pos != -1 and try_suffix.isascii() and try_suffix.isdigit():
        name_to_parse = part_name[:try_suffix_pos]

    prefix, separator, _ = name_to_parse.partition("_")
    if separator and prefix in DETACH_REASONS:
        return prefix
    try:
        split_part_name(name_to_parse)
        return ""
    except ValueError:
        return prefix if separator else name_to_parse


def _get_detached_part_checksum(
    part_path: str, rel_paths: Sequence[str], disk: Disk
) -> str:
    """Calculate a detached part checksum according to its disk format."""
    try:
        if disk.keeps_object_metadata:
            checksum, _ = _get_cloud_part_checksum_and_size(part_path, rel_paths)
            return checksum
        return _get_part_checksum(part_path)
    except OSError:
        # Broken detached parts are precisely one of the things this feature must
        # preserve, and they may have no checksums.txt.
        return ""


def _get_cloud_part_checksum_and_size(
    part_path: str, rel_paths: Sequence[str], fail_on_unparsable: bool = False
) -> tuple[str, int]:
    """
    Calculate checksum and size of a part stored on an object storage disk.

    Files of such a part are metadata referring to objects with random keys.
    ClickHouse rewrites the metadata on every freeze, so the keys are what
    identifies the data of the part. Freezing a replicated table also leaves a
    file describing the replica, which refers to no object at all.

    The size is that of the objects: what a copy of the part weighs in the
    backup, unlike its metadata.

    Metadata that cannot be parsed leaves the part described by its files, as
    it was before the keys were read: such a checksum changes on every freeze,
    so the part is never deduplicated. With fail_on_unparsable such metadata
    fails the backup instead. An unreadable file is left to fail.
    """
    checksum = md5()  # nosec
    size = 0
    try:
        for rel_path in sorted(rel_paths):
            if rel_path in CLOUD_STORAGE_EXCLUDE_FILE_NAMES:
                continue
            checksum.update(rel_path.encode())
            for object_key, object_size in _read_objects(
                os.path.join(part_path, rel_path)
            ):
                checksum.update(object_key.encode())
                size += object_size
    except (ClickhouseBackupError, ValueError):
        if fail_on_unparsable:
            raise
        logging.warning(
            "Failed to parse object storage metadata of part {}, describing it by"
            " its metadata files",
            part_path,
            exc_info=True,
        )
        abs_paths = [Path(part_path) / rel_path for rel_path in rel_paths]
        return (
            _get_part_checksum(part_path),
            calc_aligned_files_size(abs_paths, alignment=BLOCKSIZE),
        )

    return checksum.hexdigest(), size


def _read_objects(metadata_path: str) -> list[tuple[str, int]]:
    """
    Read keys and sizes of the objects a disk metadata file refers to.
    """
    with open(metadata_path, encoding="utf-8") as f:
        version = f.readline().strip()
        try:
            objects_count = int(f.readline().split("\t")[0])
            objects = (f.readline().split("\t") for _ in range(objects_count))
            return [(obj[1].strip(), int(obj[0])) for obj in objects]
        except (IndexError, ValueError) as e:
            raise ClickhouseBackupError(
                f"Failed to read objects of {metadata_path},"
                f" metadata version {version}"
            ) from e


def _active_parts(names: set[str]) -> set[str]:
    """
    Drop the parts covered by another part of the set, as ZooKeeper keeps merged parts
    for old_parts_lifetime. A set with an unparsable name is kept as is.
    """
    try:
        parts = sorted(
            ((name, split_part_name(name)) for name in names),
            key=lambda item: (
                item[1].partition_id,
                item[1].min_block_num,
                -item[1].max_block_num,
                -item[1].level,
                -item[1].mutation,
            ),
        )
    except ValueError:
        return names
    active: set[str] = set()
    covering = None
    for name, part in parts:
        if (
            covering
            and covering.partition_id == part.partition_id
            and covering.max_block_num >= part.max_block_num
        ):
            continue
        active.add(name)
        covering = part
    return active


def _quote_or_any(name: str) -> str:
    """
    Quote an identifier, or return * for an empty one, as a row policy table can be.
    """
    return f"`{escape(name)}`" if name else "*"


def _format_string_array(value: Sequence[str]) -> str:
    return "[" + ",".join(sql_string_literal(v) for v in value) + "]"


def _parse_version(version: str) -> list[int]:
    stripped_version = re.sub(r"^(\d+(?:\.\d+)*).*$", r"\1", version.strip())
    return [int(x) for x in stripped_version.split(".")]
