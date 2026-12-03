# pylint: disable=too-many-lines

import errno
from hashlib import md5
from pathlib import Path
from tarfile import BLOCKSIZE
from typing import Callable
from unittest import mock

import pytest
import requests

from ch_backup.backup.metadata import DetachedPartMetadata
from ch_backup.clickhouse.client import (
    ClickhouseClient,
    ClickhouseError,
    ClickhouseErrorNotRetriable,
)
from ch_backup.clickhouse.control import (
    ClickhouseCTL,
    _format_string_array,
    _get_cloud_part_checksum_and_size,
    _parse_version,
)
from ch_backup.clickhouse.models import DETACH_REASONS, Disk, Table
from ch_backup.config import DEFAULT_CONFIG
from ch_backup.exceptions import ClickhouseBackupError
from tests.unit.utils import parametrize


@pytest.fixture(name="cold_table_record")
def fixture_cold_table_record() -> dict:
    """The first paths query can still report TableProxy for loaded storage."""
    return {
        "database": "db1",
        "name": "table1",
        "uuid": "12345678-1234-1234-1234-123456789012",
        "engine": "TableProxy",
        "engine_full": "ReplicatedMergeTree('/tables/table1', 'r1') ORDER BY id",
        "create_table_query": "CREATE TABLE db1.table1 (id UInt64) ENGINE = ReplicatedMergeTree('/tables/table1', 'r1') ORDER BY id",
        "data_paths": ["/var/lib/clickhouse/store/123/table1/"],
        "metadata_path": "metadata/db1/table1.sql",
    }


@pytest.mark.parametrize("short_query", [False, True])
def test_first_discovery_uses_declared_engine_for_lazy_table(
    cold_table_record: dict, short_query: bool
) -> None:
    ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    ctl._disks = {  # pylint: disable=protected-access
        "default": Disk("default", "/var/lib/clickhouse/", "local")
    }
    if short_query:
        cold_table_record.pop("data_paths")
        cold_table_record.pop("metadata_path")
    client.query.return_value = {"data": [cold_table_record]}

    table = ctl.get_table("db1", "table1", short_query=short_query)

    assert table is not None
    assert table.engine == "ReplicatedMergeTree"
    assert table.is_merge_tree()
    assert table.is_replicated()
    assert bool(table.paths_with_disks) is (not short_query)


@pytest.mark.parametrize("engine", ["MergeTree", "StorageProxy", "PostgreSQL"])
def test_discovery_preserves_other_runtime_engines(
    cold_table_record: dict,
    engine: str,
) -> None:
    ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    cold_table_record["engine"] = engine
    ctl._disks = {  # pylint: disable=protected-access
        "default": Disk("default", "/var/lib/clickhouse/", "local")
    }
    client.query.return_value = {"data": [cold_table_record]}

    table = ctl.get_table("db1", "table1")

    assert table is not None
    assert table.engine == engine
    assert bool(table.paths_with_disks) is (engine == "MergeTree")


@pytest.mark.parametrize("engine_full", [None, "(missing engine)"])
def test_lazy_table_with_unknown_declared_engine_fails_discovery(
    cold_table_record: dict,
    engine_full: str | None,
) -> None:
    ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    cold_table_record["engine_full"] = engine_full
    client.query.return_value = {"data": [cold_table_record]}

    with pytest.raises(ClickhouseBackupError, match="db1.table1"):
        ctl.get_table("db1", "table1")


@parametrize(
    {
        "id": "empty list",
        "args": {
            "value": [],
            "result": "[]",
        },
    },
    {
        "id": "single-item list",
        "args": {
            "value": ["value"],
            "result": "['value']",
        },
    },
    {
        "id": "multi-item list",
        "args": {
            "value": ["value1", "value2"],
            "result": "['value1','value2']",
        },
    },
    {
        "id": "escaping",
        "args": {
            "value": ["`for`.bar"],
            "result": "['`for`.bar']",
        },
    },
    {
        "id": "apostrophes and backslashes",
        "args": {
            "value": ["report'view%'", "a\\n", "a\\"],
            "result": r"['report\'view%\'','a\\n','a\\']",
        },
    },
    {
        "id": "unicode and empty string",
        "args": {
            "value": ["表", "ТАБЛИЦА", ""],
            "result": "['表','ТАБЛИЦА','']",
        },
    },
)
def test_format_string_array(value, result):
    assert _format_string_array(value) == result


@pytest.mark.parametrize(
    "version,expected",
    [
        ("25.10", [25, 10]),
        ("25.10.2.65", [25, 10, 2, 65]),
        ("25.10.2.65.dev", [25, 10, 2, 65]),
        ("25.10.2.65-dev.1", [25, 10, 2, 65]),
    ],
)
def test_parse_version(version: str, expected: list[int]) -> None:
    assert _parse_version(version) == expected


def _make_cloud_part(path, object_keys, ref_count=0):
    """Helper: create disk metadata files of a part on an object storage disk."""
    path.mkdir(parents=True)
    for file_name, keys in object_keys.items():
        objects = "".join(f"370\t{key}\n" for key in keys)
        (path / file_name).write_text(
            f"5\n{len(keys)}\t370\n{objects}{ref_count}\n0\n", encoding="utf-8"
        )
    return _get_cloud_part_checksum_and_size(str(path), list(object_keys))[0]


def test_cloud_part_checksum_ignores_rewritten_metadata(tmp_path):
    keys = {"checksums.txt": ["abc/defg"], "count.txt": ["hij/klmn"]}

    first = _make_cloud_part(tmp_path / "first", keys, ref_count=1)
    second = _make_cloud_part(tmp_path / "second", keys, ref_count=2)

    assert first == second


def test_cloud_part_checksum_differs_for_other_objects(tmp_path):
    first = _make_cloud_part(tmp_path / "first", {"checksums.txt": ["abc/defg"]})
    second = _make_cloud_part(tmp_path / "second", {"checksums.txt": ["abc/defh"]})

    assert first != second


def test_cloud_part_checksum_differs_for_other_files(tmp_path):
    first = _make_cloud_part(tmp_path / "first", {"checksums.txt": ["abc/defg"]})
    second = _make_cloud_part(tmp_path / "second", {"count.txt": ["abc/defg"]})

    assert first != second


def test_cloud_part_checksum_of_an_empty_file(tmp_path):
    checksum = _make_cloud_part(tmp_path / "part", {"checksums.txt": []})

    assert checksum


def test_cloud_part_checksum_ignores_the_metadata_of_a_freeze(tmp_path):
    """
    Freezing a replicated table leaves a file naming the replica, which is not
    disk metadata and has no object keys in it.
    """
    path = tmp_path / "part"
    checksum = _make_cloud_part(path, {"checksums.txt": ["abc/defg"]})
    (path / "frozen_metadata.txt").write_text("1\nclickhouse01\n", encoding="utf-8")

    assert (
        _get_cloud_part_checksum_and_size(
            str(path), ["checksums.txt", "frozen_metadata.txt"]
        )[0]
        == checksum
    )


def test_cloud_part_size_is_the_size_of_its_objects(tmp_path):
    path = tmp_path / "part"
    _make_cloud_part(
        path, {"checksums.txt": ["abc/defg"], "count.txt": ["hij/klmn", "opq/rstu"]}
    )
    (path / "frozen_metadata.txt").write_text("1\nclickhouse01\n", encoding="utf-8")

    _, size = _get_cloud_part_checksum_and_size(
        str(path), ["checksums.txt", "count.txt", "frozen_metadata.txt"]
    )

    assert size == 3 * 370


def test_cloud_part_of_unknown_metadata_format_is_described_by_its_files(tmp_path):
    """Such a part must not fail the backup."""
    path = tmp_path / "part"
    path.mkdir()
    (path / "checksums.txt").write_text("6\nabc/defg\n", encoding="utf-8")

    checksum, size = _get_cloud_part_checksum_and_size(str(path), ["checksums.txt"])

    assert checksum == md5((path / "checksums.txt").read_bytes()).hexdigest()
    assert size == BLOCKSIZE


def test_cloud_part_of_unknown_metadata_format_fails_when_asked(tmp_path):
    """The fallback is a default, not the only option."""
    path = tmp_path / "part"
    path.mkdir()
    (path / "checksums.txt").write_text("6\nabc/defg\n", encoding="utf-8")

    with pytest.raises(ClickhouseBackupError):
        _get_cloud_part_checksum_and_size(str(path), ["checksums.txt"], True)


def test_cloud_part_with_metadata_broken_beyond_text_is_described_by_its_files(
    tmp_path,
):
    """Invalid UTF-8 fails the read, not the parsing, and one broken file is enough."""
    path = tmp_path / "part"
    path.mkdir()
    (path / "checksums.txt").write_bytes(b"\x80\x81")
    (path / "count.txt").write_text(
        "5\n1\t370\n370\tabc/defg\n0\n0\n", encoding="utf-8"
    )

    checksum, size = _get_cloud_part_checksum_and_size(
        str(path), ["checksums.txt", "count.txt"]
    )

    assert checksum == md5((path / "checksums.txt").read_bytes()).hexdigest()
    assert size == 2 * BLOCKSIZE


def test_cloud_part_with_an_unreadable_metadata_file_fails(tmp_path):
    """The fallback reads the same files, so hiding the error would only delay it."""
    path = tmp_path / "part"
    (path / "checksums.txt").mkdir(parents=True)

    with pytest.raises(OSError):
        _get_cloud_part_checksum_and_size(str(path), ["checksums.txt"])


def test_cloud_part_without_copy_is_described_by_its_files(tmp_path):
    """Object keys matter only for a copy of the data, so they are not read."""
    disk = Disk("s3", f"{tmp_path}/", "ObjectStorage", "S3", "Local")
    table = Table("db1", "table1", "MergeTree", [], [], "", "", None)
    path = tmp_path / "shadow" / "backup1" / "store" / "all_1_1_0"
    path.mkdir(parents=True)
    (path / "checksums.txt").write_text("6\nabc/defg\n", encoding="utf-8")

    (part,) = ClickhouseCTL.scan_frozen_parts(
        table, disk, str(tmp_path / "store"), "backup1", False, True
    )

    assert part.checksum == md5((path / "checksums.txt").read_bytes()).hexdigest()
    assert part.size == BLOCKSIZE


@pytest.mark.parametrize(
    "disk,expected",
    [
        (Disk("s3", "/s3/", "ObjectStorage", "S3", "Local"), True),
        (Disk("s3", "/s3/", "s3"), True),
        (Disk("s3", "/s3/", "ObjectStorage", "S3", "Plain"), False),
        (Disk("s3", "/s3/", "ObjectStorage", "S3", "PlainRewritable"), False),
        (Disk("web", "/web/", "ObjectStorage", "Web", "StaticWeb"), False),
        (Disk("s3", "/s3/", "ObjectStorage", "S3", "Local", "/cache/"), False),
        (Disk("default", "/var/lib/clickhouse/", "Local"), False),
    ],
)
def test_only_disks_with_local_metadata_describe_objects(disk, expected):
    """
    Files of a plain disk are the data itself, so reading them as metadata of
    objects would break a backup that used to work.
    """
    assert disk.keeps_object_metadata is expected


class TestCreateTable:
    """
    Tests for the settings sent along with a create statement on restore.
    """

    _PLAIN_STATEMENT = (
        "CREATE TABLE db1.table1 (id UInt64) ENGINE = MergeTree ORDER BY id"
    )

    @staticmethod
    def _make_ctl(version: str = "26.5.1.1") -> tuple[ClickhouseCTL, mock.Mock]:
        """Helper: build a control object with ClickHouse mocked."""
        config = {
            "data_path": "/tmp",
            "timeout": 10,
            "freeze_timeout": 10,
            "unfreeze_timeout": 10,
            "restore_replica_timeout": 10,
            "refreshable_views_stop_timeout": 10,
            "drop_replica_timeout": 10,
        }
        with (
            mock.patch("ch_backup.clickhouse.control.ClickhouseClient") as client_cls,
            mock.patch.object(ClickhouseCTL, "get_disks", return_value={}),
        ):
            client = client_cls.return_value
            client.query.return_value = version
            ch_ctl = ClickhouseCTL(config, {}, {})

        client.query.reset_mock()
        return ch_ctl, client

    @staticmethod
    def _table(create_statement: str, engine: str = "MergeTree") -> Table:
        return Table("db1", "table1", engine, [], [], "", create_statement, None)

    @staticmethod
    def _bound_create_call(statement, settings):
        return mock.call(
            statement.replace(
                "db1.table1", "{db_name:Identifier}.{table_name:Identifier}"
            ),
            settings={"param_db_name": "db1", "param_table_name": "table1", **settings},
            should_retry=False,
            sensitive=True,
        )

    @pytest.mark.parametrize(
        "clause,settings",
        [
            (" UNIQUE KEY id", {"allow_experimental_unique_key": 1}),
            ("", {}),
        ],
        ids=["unique key table", "plain table"],
    )
    def test_experimental_setting_is_sent_only_for_a_unique_key_table(
        self, clause: str, settings: dict
    ) -> None:
        """
        ClickHouse gates the clause on CREATE, which is how tables of a replicated
        database are restored. Other tables must not get the setting, as builds
        without the clause do not have it.
        """
        ch_ctl, client = self._make_ctl()
        statement = f"{self._PLAIN_STATEMENT}{clause}"

        ch_ctl.create_table(self._table(statement))

        assert client.query.call_args_list == [
            self._bound_create_call(statement, settings)
        ]

    @pytest.mark.parametrize(
        "version,kind,body,bind",
        [
            ("23.3", "WINDOW VIEW", " AS SELECT 1", False),
            ("23.8", "WINDOW VIEW", " AS SELECT 1", True),
            ("25.8", "VIEW", " AS SELECT '{literal}' /* {comment} */", True),
            ("25.8", "VIEW", " AS SELECT {db_name:UInt32} AS n", False),
            ("26.6", "VIEW", " AS SELECT {db_name:UInt32} AS n", True),
        ],
    )
    def test_view_identifiers(self, version, kind, body, bind):
        ctl, client = self._make_ctl(version)
        engine = "WindowView" if kind == "WINDOW VIEW" else "View"
        ctl.create_table(self._table(f"CREATE {kind} _{body}", engine))
        name = (
            "{db_name:Identifier}.{table_name:Identifier}" if bind else "`db1`.`table1`"
        )
        assert client.query.call_args.args == (f"CREATE {kind} {name}{body}",)

    @pytest.mark.parametrize("method", ["CREATE", "ATTACH"])
    @pytest.mark.parametrize("source_missing", [False, True])
    @pytest.mark.parametrize(
        "version,settings",
        [
            ("23.3.22.3", None),
            ("24.8.14.39", None),
            ("24.9.1.3278", {"allow_materialized_view_with_bad_select": 1}),
            ("26.3.72.8", {"allow_materialized_view_with_bad_select": 1}),
            ("26.11.5.8", {"allow_materialized_view_with_bad_select": 1}),
        ],
    )
    def test_restore_materialized_view_with_missing_source(
        self, method: str, source_missing: bool, version: str, settings: dict | None
    ) -> None:
        """Allow missing sources only on versions that support the setting."""
        ch_ctl, client = self._make_ctl(version)
        statement = (
            f"{method} MATERIALIZED VIEW db1.table1 (id UInt64) "
            "ENGINE = MergeTree ORDER BY id AS SELECT id FROM db1.missing"
        )
        error = ClickhouseError("Code: 60. DB::Exception: ... (UNKNOWN_TABLE)")
        if source_missing:
            client.query.side_effect = [error, None]

        if source_missing and settings is None:
            with pytest.raises(ClickhouseError) as raised:
                ch_ctl.create_table(self._table(statement, "MaterializedView"))
            assert raised.value is error
        else:
            ch_ctl.create_table(self._table(statement, "MaterializedView"))

        expected = [self._bound_create_call(statement, {})]
        if source_missing and settings:
            expected.append(self._bound_create_call(statement, settings))
        assert client.query.call_args_list == expected

    @pytest.mark.parametrize(
        "source_error,setting_error,expected_error",
        [
            ("UNKNOWN_IDENTIFIER", None, None),
            ("UNKNOWN_TABLE", None, None),
            ("UNKNOWN_IDENTIFIER", "SETTING_CONSTRAINT_VIOLATION", "prohibited"),
            ("UNKNOWN_TABLE", "SETTING_CONSTRAINT_VIOLATION", "prohibited"),
            ("MEMORY_LIMIT_EXCEEDED", None, "MEMORY_LIMIT_EXCEEDED"),
            ("SETTING_CONSTRAINT_VIOLATION", None, "SETTING_CONSTRAINT_VIOLATION"),
            ("UNKNOWN_TABLE", "MEMORY_LIMIT_EXCEEDED", "MEMORY_LIMIT_EXCEEDED"),
        ],
    )
    @pytest.mark.parametrize("engine", ["MaterializedView", "MergeTree"])
    @mock.patch("ch_backup.clickhouse.control.logging.error")
    def test_materialized_view_fallback_errors(
        self,
        log_error: mock.Mock,
        engine: str,
        source_error: str,
        setting_error: str | None,
        expected_error: str | None,
    ) -> None:
        """Only missing dependencies trigger fallback; policy errors stay explicit."""
        ch_ctl, client = self._make_ctl()
        statement = "ATTACH MATERIALIZED VIEW db1.table1"
        client.query.side_effect = [
            ClickhouseError(f"DB::Exception: ... ({source_error})"),
            (
                ClickhouseError(f"Sensitive constraint details ({setting_error})")
                if setting_error
                else None
            ),
        ]
        fallback = engine == "MaterializedView" and source_error in (
            "UNKNOWN_TABLE",
            "UNKNOWN_IDENTIFIER",
        )
        if not fallback:
            expected_error = source_error
        if expected_error:
            with pytest.raises(
                (ClickhouseError, ClickhouseBackupError), match=expected_error
            ) as raised:
                ch_ctl.create_table(self._table(statement, engine))
            if fallback and setting_error == "SETTING_CONSTRAINT_VIOLATION":
                assert "allow_materialized_view_with_bad_select=1" in str(raised.value)
                assert "Sensitive" not in str(raised.value)
                log_error.assert_called_once_with(str(raised.value))
        else:
            ch_ctl.create_table(self._table(statement, engine))
        if not (fallback and setting_error == "SETTING_CONSTRAINT_VIOLATION"):
            log_error.assert_not_called()
        assert client.query.call_count == (2 if fallback else 1)


def _make_clickhouse_ctl(version: str = "23.12.1") -> ClickhouseCTL:
    ctl = ClickhouseCTL.__new__(ClickhouseCTL)
    ctl._ch_version = version  # pylint: disable=protected-access
    ctl._timeout = 42  # pylint: disable=protected-access
    ctl._refreshable_views_stop_timeout = 42  # pylint: disable=protected-access
    ctl._ch_client = mock.Mock()  # pylint: disable=protected-access
    ctl._ch_client.settings = {}  # pylint: disable=protected-access
    return ctl


@pytest.mark.parametrize("query_id", [None, "attempt"])
def test_attach_part_retries_connect_timeout_and_stops_on_lost_response(query_id):
    ctl = _make_clickhouse_ctl()
    # pylint: disable=protected-access
    ctl._ch_client = ClickhouseClient(DEFAULT_CONFIG["clickhouse"])
    with mock.patch.object(
        requests.Session,
        "post",
        side_effect=[requests.ConnectTimeout(), requests.ReadTimeout()],
    ) as post:
        with pytest.raises(ClickhouseErrorNotRetriable, match="outcome is unknown"):
            ctl.attach_part(Table.make_dummy("db", "t"), "all_1_1_0", query_id)
    assert post.call_count == 2
    for call in post.call_args_list:
        params = call.kwargs["params"]
        assert (params["param_db_name"], params["param_table_name"]) == ("db", "t")
        if query_id:
            assert params["query_id"] == query_id and params["wait_end_of_query"] == 1
            assert call.kwargs["allow_redirects"] is False


def _events(events=(), queries=(), node="node"):
    """Build the aggregate row returned even for an empty ClickHouse system table."""
    return {"data": [{"node": node, "events": list(events), "queries": list(queries)}]}


_ATTACH = "ALTER TABLE db.tbl ATTACH PART 'all_1_1_0'"


@pytest.mark.parametrize("recorded", [True, False])
def test_probe_requires_its_completion_on_the_issuing_node(recorded):
    """A readable but stale query_log cannot pass the preflight probe."""
    # pylint: disable=protected-access
    ctl = _make_clickhouse_ctl()
    ctl._timeout = 0
    command = f"SELECT {ctl._restore_node_sql()} FORMAT TSVRaw"
    ctl._ch_client.query.side_effect = [
        "host/id",
        (
            _events(["QueryFinish"], [command], "host/id")
            if recorded
            else _events(node="host/id")
        ),
    ]
    if recorded:
        ctl.check_attach_log("host/id")
    else:
        with pytest.raises(ClickhouseBackupError, match="Cannot verify query logging"):
            ctl.check_attach_log("host/id")
    probe, lookup = ctl._ch_client.query.call_args_list
    assert probe.kwargs["settings"]["log_queries_probability"] == 1
    assert (
        lookup.kwargs["settings"]["param_attempt"]
        == probe.kwargs["settings"]["query_id"]
    )


@pytest.mark.parametrize(
    "event,query,node",
    [
        ("ExceptionWhileProcessing", _ATTACH, "node"),
        ("ExceptionBeforeStart", _ATTACH, "node"),
        ("QueryStart", _ATTACH, "node"),
        ("QueryFinish", "SELECT 1", "node"),
        ("QueryFinish", _ATTACH.replace("db.tbl", "db.other"), "node"),
        ("QueryFinish", _ATTACH, "other"),
        (None, None, "node"),
        (None, None, None),
    ],
)
def test_attach_rejects_uncertain_log(event, query, node):
    """Require a matching completion record on the issuing node."""
    # pylint: disable=protected-access
    ctl = _make_clickhouse_ctl("19.1")
    ctl._timeout = 0
    log = _events([event], [query], node) if event else _events()
    ctl._ch_client.query.side_effect = [
        _events(),
        log if node else PermissionError("query log forbidden"),
    ]
    table = Table.make_dummy("db", "tbl", "uuid")
    if node is None:
        with pytest.raises(PermissionError, match="query log forbidden"):
            ctl.attach_succeeded(table, "all_1_1_0", "attempt", "node")
    else:
        assert not ctl.attach_succeeded(table, "all_1_1_0", "attempt", "node")


@pytest.mark.parametrize(
    "database,table_name,logged_target",
    [
        ("db", "tbl", "`db`.`tbl`"),
        ("db", "tbl", "db.tbl"),
        ("db.with.dot", "table`name", r"`db.with.dot`.`table\`name`"),
    ],
)
def test_wait_for_running_attach_and_check_exact_query(
    database, table_name, logged_target
):
    """The running request must finish before its terminal event can be used."""
    # pylint: disable=protected-access
    ctl = _make_clickhouse_ctl()
    table = Table.make_dummy(database, table_name, "uuid")
    command = f"ALTER TABLE {logged_target} ATTACH PART 'all_1_1_0'"
    ctl._ch_client.query.side_effect = [
        _events(["Running"], [command]),
        _events(),
        _events(["QueryFinish"], [command]),
    ]
    with mock.patch("ch_backup.clickhouse.control.time.sleep") as poll:
        assert ctl.attach_succeeded(table, "all_1_1_0", "attempt", "node")
    poll.assert_called_once()
    queries = ctl._ch_client.query.call_args_list
    assert all(
        call.kwargs["settings"] == {"param_attempt": "attempt"} for call in queries
    )
    assert ["system.processes" in call.args[0] for call in queries] == [
        True,
        True,
        False,
    ]


def test_refreshable_views_are_resumed_after_restore() -> None:
    ctl = _make_clickhouse_ctl()
    ctl._ch_client.query.side_effect = [  # pylint: disable=protected-access
        {"data": [{"database": "analytics", "view": "mv"}]},
        None,
        {"data": []},
        {"data": [{"database": "analytics", "view": "restored_mv"}]},
        None,
    ]

    with ctl.stop_refreshable_materialized_views_for_restore(["db"]):
        pass

    query_mock = ctl._ch_client.query  # pylint: disable=protected-access
    assert query_mock.call_count == 5
    stop_query = query_mock.call_args_list[1].args[0]
    wait_query = query_mock.call_args_list[2].args[0]
    start_query = query_mock.call_args_list[4].args[0]
    assert stop_query == "SYSTEM STOP VIEW `analytics`.`mv`"
    assert "FROM system.view_refreshes" in wait_query
    assert "status = 'Running'" in wait_query
    assert start_query == "SYSTEM START VIEW `analytics`.`restored_mv`"


def test_restore_failure_is_preserved_when_starting_views_fails() -> None:
    ctl = _make_clickhouse_ctl()
    ctl._ch_client.query.side_effect = [  # pylint: disable=protected-access
        {"data": [{"database": "db", "view": "mv"}]},
        None,
        {"data": []},
        {"data": [{"database": "db", "view": "mv"}]},
        RuntimeError("start views failed"),
    ]

    with mock.patch("ch_backup.clickhouse.control.logging.error") as log:
        with pytest.raises(RuntimeError, match="restore failed"):
            with ctl.stop_refreshable_materialized_views_for_restore(["db"]):
                raise RuntimeError("restore failed")

    query_mock = ctl._ch_client.query  # pylint: disable=protected-access
    assert query_mock.call_args_list[1].args[0] == "SYSTEM STOP VIEW `db`.`mv`"
    assert query_mock.call_args_list[-1].args[0] == "SYSTEM START VIEW `db`.`mv`"
    log.assert_called_once_with(
        "Failed to start refreshable materialized views while restore was failing",
        exc_info=True,
    )


class TestGetPartsOfOtherReplicas:
    """
    Tests for picking the parts that every other replica of a table has.
    """

    @staticmethod
    def _parts(zookeeper: dict[str, list[str]]) -> set[str]:
        """Helper: run the lookup against the given ZooKeeper children."""
        ch_ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
        client.query.return_value = {
            "data": [{"zookeeper_path": "/zk/t1", "replica_name": "new"}]
        }
        zk_ctl = mock.MagicMock()
        zk_ctl.get_children.side_effect = lambda path: zookeeper.get(path, [])
        table = Table("db1", "table1", "ReplicatedMergeTree", [], [], "", "", None)
        return ch_ctl.get_parts_of_other_replicas(table, zk_ctl)

    def test_parts_are_intersected_over_other_replicas(self) -> None:
        """
        The own replica is ignored, a lagging replica narrows the result.
        """
        assert self._parts(
            {
                "/zk/t1/replicas": ["new", "r1", "r2"],
                "/zk/t1/replicas/new/parts": ["all_9_9_0"],
                "/zk/t1/replicas/r1/parts": ["all_1_1_0", "all_2_2_0", "all_3_3_0"],
                "/zk/t1/replicas/r2/parts": ["all_2_2_0", "all_3_3_0", "all_4_4_0"],
            }
        ) == {"all_2_2_0", "all_3_3_0"}

    def test_covered_parts_are_dropped_before_intersection(self) -> None:
        """
        ZooKeeper keeps merged parts for a while, the clone takes only active ones.
        """
        assert self._parts(
            {
                "/zk/t1/replicas": ["new", "r1", "r2"],
                "/zk/t1/replicas/r1/parts": [
                    "1_0_9_1",
                    "all_0_0_0",
                    "all_1_1_0",
                    "all_0_1_1",
                    "all_2_2_0",
                    "all_2_2_0_3",
                ],
                "/zk/t1/replicas/r2/parts": [
                    "1_0_9_1",
                    "all_0_0_0",
                    "all_1_1_0",
                    "all_2_2_0_3",
                ],
            }
        ) == {"1_0_9_1", "all_2_2_0_3"}

    def test_mutated_date_partition_covers_unmutated_part(self) -> None:
        """A modern date-like partition must keep its identity after mutation."""
        original = "20230101_20230122_20230123_0"
        mutated = original + "_20538"
        assert self._parts(
            {
                "/zk/t1/replicas": ["new", "r1"],
                "/zk/t1/replicas/r1/parts": [original, mutated],
            }
        ) == {mutated}

    def test_parts_are_kept_if_a_name_does_not_parse(self) -> None:
        """
        The filter only saves downloads, so it must not fail the restore.
        """
        assert self._parts(
            {
                "/zk/t1/replicas": ["new", "r1"],
                "/zk/t1/replicas/r1/parts": ["all_0_0_0", "all_0_1_1", "bad"],
            }
        ) == {"all_0_0_0", "all_0_1_1", "bad"}

    def test_no_parts_without_other_replicas(self) -> None:
        """
        The first replica gets nothing, as ClickHouse attaches all of detached/ then.
        """
        assert not self._parts({"/zk/t1/replicas": ["new"]})


class TestScanFrozenParts:
    """
    Tests for ClickhouseCTL.scan_frozen_parts.
    """

    _BACKUP_NAME = "backup1"

    @classmethod
    def _scan(
        cls, root: Path, on_error: Callable[[str, Exception], None] | None = None
    ) -> list[str]:
        """Helper: scan a shadow directory with a readable and a broken part."""
        disk = Disk("default", f"{root}/", "Local")
        shadow = root / "shadow" / cls._BACKUP_NAME / "data" / "db1" / "table1"
        (shadow / "all_1_1_0").mkdir(parents=True)
        (shadow / "all_1_1_0" / "checksums.txt").write_bytes(b"checksums")
        (shadow / "all_2_2_0").mkdir()
        table = Table("db1", "table1", "MergeTree", [disk], [], "", "", None)

        parts = ClickhouseCTL.scan_frozen_parts(
            table,
            disk,
            str(root / "data" / "db1" / "table1"),
            cls._BACKUP_NAME,
            on_error=on_error,
        )
        return [part.name for part in parts]

    def test_unreadable_part_fails_the_scan_by_default(self, tmp_path: Path) -> None:
        """Without a handler a broken part is not silently left out."""
        with pytest.raises(FileNotFoundError):
            self._scan(tmp_path)

    def test_unreadable_part_is_passed_to_the_handler(self, tmp_path: Path) -> None:
        """With a handler the remaining parts are still scanned."""
        errors: list[str] = []

        names = self._scan(tmp_path, on_error=lambda name, _e: errors.append(name))

        assert names == ["all_1_1_0"]
        assert errors == ["all_2_2_0"]


class TestGetLocalAccessStatements:
    """
    Tests for reading access entities of local storages of a replica.
    """

    @staticmethod
    def _ctl() -> tuple[ClickhouseCTL, mock.Mock]:
        """Helper: a control object over a replica with one entity of each type."""
        ch_ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
        names = {
            "system.roles": ["r`1"],
            "system.settings_profiles": ["p1"],
            "system.users": ["u1"],
            "system.quotas": [],
        }

        def query(sql: str) -> dict | str:
            """Answer the access queries of a replica."""
            for table, entities in names.items():
                if f"FROM {table} " in sql:
                    return {"data": [{"name": name} for name in entities]}
            if "FROM system.row_policies" in sql:
                return {
                    "data": [
                        {"short_name": "rp1", "database": "db1", "table": "t1"},
                        {"short_name": "rp2", "database": "db1", "table": ""},
                    ]
                }
            if sql.startswith("SHOW GRANTS"):
                return (
                    "GRANT SELECT ON db1.* TO u1\nGRANT r1 TO u1" if "u1" in sql else ""
                )
            if sql.startswith("SHOW CREATE"):
                return sql.split(" FORMAT")[0].replace("SHOW CREATE", "CREATE") + " X"
            return ""

        client.query.side_effect = query
        return ch_ctl, client

    def test_bare_roles_and_profiles_go_first_and_are_altered_after_users(self) -> None:
        """
        Roles and users may refer to profiles and profiles to roles and users, and users
        may refer to each other through GRANTEES.
        """
        ch_ctl, _ = self._ctl()

        assert ch_ctl.get_local_access_statements() == [
            "CREATE ROLE `r\\`1`",
            "CREATE SETTINGS PROFILE `p1`",
            "CREATE USER IF NOT EXISTS `u1` X",
            "ALTER ROLE `r\\`1` X",
            "ALTER SETTINGS PROFILE `p1` X",
            "ALTER USER `u1` X",
            "CREATE ROW POLICY `rp1` ON `db1`.`t1` X",
            "CREATE ROW POLICY `rp2` ON `db1`.* X",
            "GRANT SELECT ON db1.* TO u1",
            "GRANT r1 TO u1",
        ]

    def test_only_local_storages_are_read_and_dropped(self) -> None:
        """
        Entities from users.xml or shared through ZooKeeper must stay as they are.
        """
        ch_ctl, client = self._ctl()

        ch_ctl.drop_local_access_entities()

        queries = [call.args[0] for call in client.query.call_args_list]
        assert all(
            "WHERE storage IN (SELECT name FROM system.user_directories "
            "WHERE type = 'local_directory')" in sql
            for sql in queries
            if sql.startswith("SELECT")
        )
        assert [sql for sql in queries if sql.startswith("DROP")] == [
            "DROP ROLE IF EXISTS `r\\`1`",
            "DROP SETTINGS PROFILE IF EXISTS `p1`",
            "DROP USER IF EXISTS `u1`",
            "DROP ROW POLICY IF EXISTS `rp1` ON `db1`.`t1`",
            "DROP ROW POLICY IF EXISTS `rp2` ON `db1`.*",
        ]


def test_only_named_collections_created_by_sql_are_read() -> None:
    """
    A collection from the server config created by SQL elsewhere would clash with the
    config of that host.
    """
    ch_ctl, client = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    client.query.return_value = {
        "data": [{"name": "nc1", "create_query": "CREATE ..."}]
    }

    assert ch_ctl.get_named_collections_create_queries() == {"nc1": "CREATE ..."}
    assert "WHERE source = 'SQL'" in client.query.call_args.args[0]


def test_scan_detached_parts_reads_reason_from_directory_name(
    tmp_path: Path,
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    disk = Disk("default", str(tmp_path), "Local")
    ch_ctl._disks = {disk.name: disk}  # pylint: disable=protected-access
    table_path = tmp_path / "store" / "table"
    detached_path = table_path / "detached"
    normal_part = detached_path / "all_1_1_0"
    broken_part = detached_path / "broken-on-start_all_2_2_0"
    normal_part.mkdir(parents=True)
    broken_part.mkdir()
    (normal_part / "data.bin").write_bytes(b"data")
    (broken_part / "data.bin").write_bytes(b"broken")
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [disk],
        [str(table_path)],
        "",
        "",
        None,
    )

    with mock.patch("ch_backup.clickhouse.control.logging.warning") as warning:
        parts = list(
            ch_ctl.scan_detached_parts(
                table,
                disk_names=["object_storage_cache", "default"],
                reasons=[""],
            )
        )

    assert len(parts) == 1
    warning.assert_called_once_with(
        'Detached-parts disk "{}" is not reported by system.disks; skipping it',
        "object_storage_cache",
    )
    assert parts[0].name == "all_1_1_0"
    assert parts[0].reason == ""
    assert parts[0].disk_name == "default"
    assert parts[0].checksum == ""

    broken_parts = list(
        ch_ctl.scan_detached_parts(
            table, disk_names=["default"], reasons=["broken-on-start"]
        )
    )
    assert [(part.name, part.reason) for part in broken_parts] == [
        ("broken-on-start_all_2_2_0", "broken-on-start")
    ]


@pytest.mark.parametrize("reason", ["", *sorted(DETACH_REASONS)])
@pytest.mark.parametrize(
    "partition_id", ["all", "202401", "20240101", "1", "1-2", "-1"]
)
@pytest.mark.parametrize(
    "suffix",
    ["", "_5", "_try1", "_5_try12"],
    ids=["regular", "mutated", "try-suffix", "mutated-try-suffix"],
)
def test_scan_detached_parts_recognizes_clickhouse_reasons(
    tmp_path: Path, reason: str, partition_id: str, suffix: str
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    disk = Disk("default", str(tmp_path), "Local")
    ch_ctl._disks = {disk.name: disk}  # pylint: disable=protected-access
    table_path = tmp_path / "store" / "table"
    part_name = f"{partition_id}_1_1_0{suffix}"
    if reason:
        part_name = f"{reason}_{part_name}"
    part_path = table_path / "detached" / part_name
    part_path.mkdir(parents=True)
    (part_path / "data.bin").write_bytes(b"data")
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [disk],
        [str(table_path)],
        "",
        "",
        None,
    )

    parts = list(
        ch_ctl.scan_detached_parts(table, disk_names=["default"], reasons=[reason])
    )

    assert [(part.name, part.reason) for part in parts] == [(part_name, reason)]


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(PermissionError("permission denied"), id="permission"),
        pytest.param(OSError(errno.EIO, "I/O error"), id="io-error"),
    ],
)
def test_scan_detached_parts_skips_inaccessible_detached_directory(
    tmp_path: Path, error: OSError
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    disk = Disk("default", str(tmp_path), "Local")
    ch_ctl._disks = {disk.name: disk}  # pylint: disable=protected-access
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [disk],
        [str(tmp_path / "store" / "table")],
        "",
        "",
        None,
    )

    with (
        mock.patch(
            "ch_backup.clickhouse.control.os.scandir",
            side_effect=error,
        ),
        mock.patch("ch_backup.clickhouse.control.logging.warning") as warning,
    ):
        assert not list(ch_ctl.scan_detached_parts(table, disk_names=["default"]))

    warning.assert_called_once()
    assert "not accessible" in warning.call_args.args[0]


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(PermissionError("permission denied"), id="permission"),
        pytest.param(OSError(errno.EIO, "I/O error"), id="io-error"),
    ],
)
def test_scan_detached_parts_skips_inaccessible_part_directory(
    tmp_path: Path, error: OSError
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    disk = Disk("default", str(tmp_path), "Local")
    ch_ctl._disks = {disk.name: disk}  # pylint: disable=protected-access
    table_path = tmp_path / "store" / "table"
    (table_path / "detached" / "all_1_1_0").mkdir(parents=True)
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [disk],
        [str(table_path)],
        "",
        "",
        None,
    )

    with (
        mock.patch(
            "ch_backup.clickhouse.control.scan_dir_files",
            side_effect=error,
        ),
        mock.patch("ch_backup.clickhouse.control.logging.warning") as warning,
    ):
        assert not list(ch_ctl.scan_detached_parts(table, disk_names=["default"]))

    warning.assert_called_once()
    assert "not accessible" in warning.call_args.args[0]


def test_scan_detached_parts_uses_selected_backing_disk_directory(
    tmp_path: Path,
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    storage_disk = Disk("object_storage", str(tmp_path), "ObjectStorage", "S3")
    cache_disk = Disk(
        "object_storage_cache",
        str(tmp_path),
        "ObjectStorage",
        "S3",
        cache_path=str(tmp_path / "cache"),
    )
    ch_ctl._disks = {  # pylint: disable=protected-access
        storage_disk.name: storage_disk,
        cache_disk.name: cache_disk,
    }
    table_path = tmp_path / "store" / "table"
    part_path = table_path / "detached" / "all_1_1_0"
    expected_checksum = _make_cloud_part(
        part_path, {"checksums.txt": ["store/object-key"]}
    )
    (part_path.parent / ".ch-backup-restore" / part_path.name).mkdir(parents=True)
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [cache_disk],
        [str(table_path)],
        "",
        "",
        None,
    )

    (part,) = ch_ctl.scan_detached_parts(table, disk_names=["object_storage"])

    assert part.disk_name == "object_storage"
    assert part.object_storage is True
    assert part.path == str(part_path)
    assert part.checksum == expected_checksum
    assert part.size == BLOCKSIZE


def test_detached_part_matches_local_backup_metadata(tmp_path: Path) -> None:
    part_path = tmp_path / "all_1_1_0"
    part_path.mkdir()
    checksums = part_path / "checksums.txt"
    checksums.write_bytes(b"checksums")
    part = DetachedPartMetadata(
        "db",
        "table",
        part_path.name,
        "",
        md5(checksums.read_bytes()).hexdigest(),  # nosec
        BLOCKSIZE,
        [checksums.name],
        True,
        "default",
    )

    assert ClickhouseCTL.detached_part_matches(part, str(part_path))

    checksums.write_bytes(b"changed")
    assert not ClickhouseCTL.detached_part_matches(part, str(part_path))

    part.raw_metadata.checksum = ""
    with mock.patch(
        "ch_backup.clickhouse.control._get_part_checksum",
        side_effect=AssertionError("No checksum is required"),
    ):
        assert ClickhouseCTL.detached_part_matches(part, str(part_path))


def test_detached_part_matches_object_storage_metadata(tmp_path: Path) -> None:
    part_path = tmp_path / "all_1_1_0"
    checksum = _make_cloud_part(part_path, {"checksums.txt": ["store/object-key"]})
    part = DetachedPartMetadata(
        "db",
        "table",
        part_path.name,
        "",
        checksum,
        BLOCKSIZE,
        ["checksums.txt"],
        True,
        "object_storage",
        object_storage=True,
    )

    assert ClickhouseCTL.detached_part_matches(part, str(part_path))

    (part_path / "checksums.txt").write_text(
        "5\n1\t370\n370\tstore/other-key\n0\n0\n", encoding="utf-8"
    )
    assert not ClickhouseCTL.detached_part_matches(part, str(part_path))

    part.raw_metadata.checksum = ""
    with mock.patch(
        "ch_backup.clickhouse.control._get_cloud_part_checksum_and_size",
        side_effect=AssertionError("No checksum is required"),
    ):
        assert ClickhouseCTL.detached_part_matches(part, str(part_path))


def test_detached_path_is_direct_child_on_table_disk_with_same_storage_path(
    tmp_path: Path,
) -> None:
    ch_ctl, _ = TestCreateTable._make_ctl()  # pylint: disable=protected-access
    backing_disk = Disk("object_storage", str(tmp_path), "ObjectStorage", "S3")
    cache_disk = Disk(
        "object_storage_cache",
        str(tmp_path),
        "ObjectStorage",
        "S3",
        cache_path=str(tmp_path / "cache"),
    )
    # pylint: disable=protected-access
    ch_ctl._disks = {backing_disk.name: backing_disk}
    table_path = tmp_path / "store" / "table"
    table = Table(
        "db",
        "table",
        "MergeTree",
        [cache_disk],
        [str(table_path)],
        "",
        "",
        None,
    )

    assert ch_ctl.get_detached_part_path(table, backing_disk.name, "all_1_1_0") == str(
        table_path / "detached" / "all_1_1_0"
    )
    for name in ("../all_1_1_0", str(table_path / "all_1_1_0")):
        with pytest.raises(ClickhouseBackupError, match="Invalid detached part"):
            ch_ctl.get_detached_part_path(table, backing_disk.name, name)
