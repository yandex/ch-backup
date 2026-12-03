"""
Unit tests disks module.
"""

# Both disk managers of the module are covered here.
# pylint: disable=too-many-lines

import copy
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Iterator, Sequence

import pytest
import xmltodict

from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import BackupMetadata, PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState
from ch_backup.backup.sources import BackupSources
from ch_backup.backup_context import BackupContext
from ch_backup.ch_backup import ClickhouseBackup
from ch_backup.clickhouse.client import ClickhouseConnectTimeout
from ch_backup.clickhouse.config import ClickhouseConfig
from ch_backup.clickhouse.disks import (
    CH_DISK_CONFIG_PATH,
    ClickHouseBackupDisks,
    ClickHouseDiskManager,
    ClickHouseDisksException,
    ClickHouseTemporaryDisks,
    _ch_disks_remove,
    _exec,
    _get_tmp_disk_name,
    _open_config_file,
    _render_disks_config,
)
from ch_backup.clickhouse.models import Disk, FrozenPart, Table
from ch_backup.config import DEFAULT_CONFIG, Config
from ch_backup.encryption import get_cloud_storage_data_encryption_metadata
from ch_backup.logic.table import TableBackup
from tests.unit.utils import assert_equal, parametrize


def test_temporary_disk_names_accept_distinct_owner_names_without_collisions():
    owners = [
        "owner.with.dots",
        "owner_with_dots",
        "backup-a",
        "backup_a",
        "a" * 200,
    ]
    names = [_get_tmp_disk_name("s3", owner) for owner in owners]
    assert all(re.fullmatch(r"[A-Za-z0-9_]+", name) for name in names)
    assert len(set(names)) == len(owners)
    assert all(len(name) < 100 for name in names)


@pytest.mark.parametrize(
    "exitcode,stderr",
    [
        (0, "The specified key does not exist\n"),
        (0, "Error: Code: 499. DB::Exception: The specified key does not exist\n"),
        (1, ""),
    ],
    ids=["unprefixed-error-24.8", "prefixed-error-25.8", "nonzero-exit"],
)
def test_disk_command_rejects_errors_even_with_zero_exit_code(exitcode, stderr):
    script = f"import sys; sys.stderr.write({stderr!r}); sys.exit({exitcode})"
    with pytest.raises(ClickHouseDisksException, match="call failed with exitcode"):
        _exec("part", sys.executable, ["-c", script])


@pytest.mark.parametrize("stderr", ["", " \n\t\n"])
def test_disk_command_returns_stdout_without_errors(stderr):
    script = f"import sys; sys.stderr.write({stderr!r}); print('result')"
    assert _exec("part", sys.executable, ["-c", script]) == ["result\n"]


@pytest.mark.parametrize("error_type", [FileNotFoundError, PermissionError])
def test_disk_command_wraps_launch_errors(tmp_path, error_type):
    executable = tmp_path / "command"
    if error_type is PermissionError:
        executable.write_text("#!/bin/sh\nexit 0\n")
    with pytest.raises(ClickHouseDisksException) as error:
        _exec("part", str(executable), [])
    assert isinstance(error.value.__cause__, error_type)
    assert str(error.value.__cause__) in str(error.value)


def test_disk_command_preserves_literal_arguments():
    arguments = ["", "path with spaces\t\n", "'\"\\ $HOME $(printf expanded); * ?"]
    script = "import json, sys; print(json.dumps(sys.argv[1:]))"
    result = _exec("part", sys.executable, ["-c", script, *arguments])
    assert json.loads("".join(result)) == arguments


@parametrize(
    {
        "id": "No timeout",
        "args": {
            "clickhouse_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                    </object_storage>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
            "disk_name": "object_storage",
            "source": {
                "endpoint": "localhost",
                "bucket": "test-bucket",
                "path": "cluster1/shard1/",
            },
            "temp_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage_source>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                      <request_timeout_ms>3600000</request_timeout_ms>
                      <skip_access_check>true</skip_access_check>
                    </object_storage_source>
                    <object_storage>
                      <request_timeout_ms replace="replace">3600000</request_timeout_ms>
                    </object_storage>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
        },
    },
    {
        "id": "Small timeout",
        "args": {
            "clickhouse_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                      <request_timeout_ms>30000</request_timeout_ms>
                    </object_storage>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
            "disk_name": "object_storage",
            "source": {
                "endpoint": "localhost",
                "bucket": "test-bucket",
                "path": "cluster1/shard1/",
            },
            "temp_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage_source>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                      <request_timeout_ms>3600000</request_timeout_ms>
                      <skip_access_check>true</skip_access_check>
                    </object_storage_source>
                    <object_storage>
                      <request_timeout_ms replace="replace">3600000</request_timeout_ms>
                    </object_storage>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
        },
    },
    {
        "id": "Large timeout",
        "args": {
            "clickhouse_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                      <request_timeout_ms>7200000</request_timeout_ms>
                    </object_storage>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
            "disk_name": "object_storage",
            "source": {
                "endpoint": "localhost",
                "bucket": "test-bucket",
                "path": "cluster1/shard1/",
            },
            "temp_config": """
              <clickhouse>
                <storage_configuration>
                  <disks>
                    <object_storage_source>
                      <type>s3</type>
                      <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                      <access_key_id>AKIAACCESSKEY</access_key_id>
                      <secret_access_key>SecretAccesskey</secret_access_key>
                      <request_timeout_ms>7200000</request_timeout_ms>
                      <skip_access_check>true</skip_access_check>
                    </object_storage_source>
                  </disks>
                </storage_configuration>
              </clickhouse>
              """,
        },
    },
)
def test_temporary_disk(clickhouse_config, disk_name, source, temp_config):
    context = BackupContext(DEFAULT_CONFIG)  # type: ignore[arg-type]
    context.ch_ctl = unittest.mock.MagicMock()
    context.backup_layout = unittest.mock.MagicMock()
    context.backup_meta = unittest.mock.MagicMock()
    context.backup_meta.cloud_storage.data_copied = False
    context.backup_meta.cloud_storage.data_encryption = None
    with unittest.mock.patch(
        "builtins.open",
        new=unittest.mock.mock_open(read_data=clickhouse_config),
        create=True,
    ):
        with unittest.mock.patch("yaml.load", return_value=""):
            context.ch_config = ClickhouseConfig(Config("foo"))
        context.ch_config.load()
    disk = ClickHouseTemporaryDisks(
        context.ch_ctl,
        context.backup_layout,
        context.config_root,
        context.backup_meta,
        source["bucket"],
        source["path"],
        source["endpoint"],
        context.ch_config,
    )

    with _capture_config_files() as (written, _):
        # pylint: disable=protected-access
        # Initialise _disks the same way __enter__ does
        disk._disks = (context.ch_config.config.get("storage_configuration") or {}).get(
            "disks"
        ) or {}
        disk._create_temporary_disk(
            context.backup_meta,
            disk_name,
        )

    config_path = (
        f"/etc/clickhouse-server/config.d/cloud_storage_tmp_disk_{disk_name}_source.xml"
    )
    expected_content = xmltodict.parse(temp_config, disable_entities=False)
    actual_content = xmltodict.parse(written[config_path], disable_entities=False)
    assert_equal(actual_content, expected_content)


BACKUP_STORAGE_CREDENTIALS = {
    "endpoint_url": "https://minio:9000/",
    "access_key_id": "BackupAccessKey",
    "secret_access_key": "BackupSecretKey",
    "bucket": "backup-bucket",
}


def _make_backup_storage_config() -> dict:
    """Helper: build a config with credentials of the backup storage."""
    config: dict = copy.deepcopy(DEFAULT_CONFIG)
    config["backup"]["path_root"] = "ch_backup/"
    config["storage"]["credentials"] = copy.deepcopy(BACKUP_STORAGE_CREDENTIALS)
    return config


def _make_backup_layout(config: dict) -> unittest.mock.MagicMock:
    """Helper: mock a BackupLayout that still builds real backup paths."""
    with unittest.mock.patch("ch_backup.backup.layout.StorageLoader"):
        real_layout = BackupLayout(config)  # type: ignore[arg-type]

    layout = unittest.mock.MagicMock()
    layout.get_cloud_storage_backup.return_value = None
    layout.get_cloud_storage_data_path.side_effect = (
        real_layout.get_cloud_storage_data_path
    )
    return layout


def _make_context(config: dict, clickhouse_config_xml: str) -> BackupContext:
    """Helper: build a BackupContext with a loaded ClickHouse configuration."""
    context = BackupContext(config)  # type: ignore[arg-type]
    context.ch_ctl = unittest.mock.MagicMock()
    context.backup_meta = unittest.mock.MagicMock()
    context.backup_meta.name = "20260101T000000"
    context.backup_meta.get_sanitized_name.return_value = "20260101T000000"
    with unittest.mock.patch(
        "builtins.open",
        new=unittest.mock.mock_open(read_data=clickhouse_config_xml),
        create=True,
    ):
        with unittest.mock.patch("yaml.load", return_value=""):
            context.ch_config = ClickhouseConfig(Config("foo"))
        context.ch_config.load()
    return context


def _make_linked_backup_meta(backup_name: str) -> unittest.mock.MagicMock:
    """Helper: mock metadata of a backup holding data of deduplicated parts."""
    backup_meta = unittest.mock.MagicMock()
    backup_meta.name = backup_name
    backup_meta.get_sanitized_name.return_value = backup_name
    backup_meta.cloud_storage.source = None
    backup_meta.cloud_storage.data_copied = True
    backup_meta.cloud_storage.data_encryption = None
    return backup_meta


# pylint: disable=too-many-positional-arguments
def _make_temporary_disks(
    clickhouse_config_xml: str,
    cloud_storage_disks: list[str] | None = None,
    data_copied: bool = False,
    source_bucket: str | None = "test-bucket",
    parts: Sequence[PartMetadata] = (),
    skip_cloud_storage: bool = False,
) -> ClickHouseTemporaryDisks:
    """Helper: build ClickHouseTemporaryDisks with mocked dependencies."""
    context = _make_temporary_context(
        clickhouse_config_xml, cloud_storage_disks, data_copied, parts
    )

    return ClickHouseTemporaryDisks(
        context.ch_ctl,
        context.backup_layout,
        context.config_root,
        context.backup_meta,
        source_bucket,
        None,
        None,
        context.ch_config,
        skip_cloud_storage=skip_cloud_storage,
    )


def test_skip_cloud_storage_does_not_require_bucket_or_create_temporary_disk():
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        source_bucket=None,
        skip_cloud_storage=True,
    )

    with (
        unittest.mock.patch.object(
            disk_manager, "_create_temporary_disk"
        ) as create_disk,
        _capture_config_files(),
    ):
        with disk_manager:
            pass

    create_disk.assert_not_called()


def test_enter_without_storage_configuration():
    """
    __enter__ must not raise KeyError when the ClickHouse config has no
    storage_configuration section (valid CH config that uses the default disk).
    """
    clickhouse_config_xml = """
        <clickhouse>
            <logger>
                <level>trace</level>
            </logger>
        </clickhouse>
    """
    disk_manager = _make_temporary_disks(clickhouse_config_xml, cloud_storage_disks=[])

    with _capture_config_files() as (written, _):
        with disk_manager:
            # pylint: disable=protected-access
            assert disk_manager._disks == {}

    actual_content = xmltodict.parse(
        written[CH_DISK_CONFIG_PATH], disable_entities=False
    )
    assert_equal(
        actual_content["clickhouse"]["history-file"],
        "/tmp/.disks-file-history",
    )


def test_create_temporary_disk_missing_disk_raises():
    """
    _create_temporary_disk must raise ClickHouseDisksException with a descriptive
    message when disk_name is present in backup cloud storage metadata but absent
    from the ClickHouse storage_configuration.
    """
    clickhouse_config_xml = """
        <clickhouse>
            <storage_configuration>
                <disks>
                    <other_disk>
                        <type>s3</type>
                        <endpoint>https://localhost/bucket/path/</endpoint>
                    </other_disk>
                </disks>
            </storage_configuration>
        </clickhouse>
    """
    disk_manager = _make_temporary_disks(
        clickhouse_config_xml, cloud_storage_disks=["missing_disk"]
    )

    with unittest.mock.patch("builtins.open", new=unittest.mock.mock_open()):
        # Manually initialise _disks as __enter__ would
        # pylint: disable=protected-access
        disk_manager._disks = (
            disk_manager._ch_config.config.get("storage_configuration") or {}
        ).get("disks") or {}  # fmt: skip

        try:
            disk_manager._create_temporary_disk(
                disk_manager._backup_meta,
                "missing_disk",
            )
            assert False, "Expected ClickHouseDisksException was not raised"
        except ClickHouseDisksException as exc:
            assert "missing_disk" in str(exc)
            assert "storage_configuration" in str(exc)


BACKUP_DISK_CLICKHOUSE_CONFIG = """
    <clickhouse>
        <storage_configuration>
            <disks>
                <object_storage>
                    <type>s3</type>
                    <endpoint>https://localhost/test-bucket/cluster1/shard1/</endpoint>
                    <access_key_id>AKIAACCESSKEY</access_key_id>
                    <secret_access_key>SecretAccesskey</secret_access_key>
                </object_storage>
            </disks>
        </storage_configuration>
    </clickhouse>
"""

BACKUP_DISK_PATH = "/var/lib/clickhouse/disks/object_storage_backup/"
BACKUP_DISK_CONFIG_PATH = (
    "/etc/clickhouse-server/config.d/cloud_storage_tmp_disk_object_storage_backup.xml"
)


def _make_backup_disks(
    clickhouse_config_xml: str,
    storage_config: dict | None = None,
    clickhouse_disks_config: dict | None = None,
) -> tuple[ClickHouseBackupDisks, unittest.mock.MagicMock]:
    """Helper: build ClickHouseBackupDisks with mocked dependencies."""
    config = _make_backup_storage_config()
    config["storage"].update(storage_config or {})
    config["clickhouse_disks"].update(clickhouse_disks_config or {})
    context = _make_context(config, clickhouse_config_xml)
    context.ch_ctl.get_disk.return_value = Disk(  # type: ignore[attr-defined]
        "object_storage_backup", BACKUP_DISK_PATH, "s3"
    )
    disks = ClickHouseBackupDisks(
        context.ch_ctl,
        _make_backup_layout(config),
        context.config_root,
        context.backup_meta,
        context.ch_config,
    )
    return disks, context.ch_ctl  # type: ignore[return-value]


@contextmanager
def _capture_config_files() -> Iterator[tuple[dict[str, str], unittest.mock.MagicMock]]:
    """
    Helper: collect content of rendered config files and calls removing them.

    Keeps unit tests off the filesystem, which the disks module writes to directly.
    """
    written: dict[str, str] = {}

    @contextmanager
    def collect(path: str) -> Iterator[IO[str]]:
        buffer = io.StringIO()
        yield buffer
        written[path] = buffer.getvalue()

    with unittest.mock.patch(
        "ch_backup.clickhouse.disks._open_config_file", new=collect
    ):
        with unittest.mock.patch("os.remove") as remove_mock:
            yield written, remove_mock


def test_backup_disk_config():
    """
    create_disk() must point the temporary disk to the backup bucket and use
    the credentials of the backup storage, not the ones of the source disk.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    expected_config = """
        <clickhouse>
            <storage_configuration>
                <disks>
                    <object_storage_backup>
                        <type>s3</type>
                        <endpoint>https://minio:9000/backup-bucket/ch_backup/20260101T000000/cloud_storage/object_storage/</endpoint>
                        <access_key_id>BackupAccessKey</access_key_id>
                        <secret_access_key>BackupSecretKey</secret_access_key>
                        <skip_access_check>true</skip_access_check>
                        <request_timeout_ms>3600000</request_timeout_ms>
                    </object_storage_backup>
                    <object_storage>
                        <request_timeout_ms replace="replace">3600000</request_timeout_ms>
                    </object_storage>
                </disks>
            </storage_configuration>
        </clickhouse>
    """

    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    assert_equal(
        xmltodict.parse(written[BACKUP_DISK_CONFIG_PATH], disable_entities=False),
        xmltodict.parse(expected_config, disable_entities=False),
    )


def _created_disk_config(
    storage_config: dict,
) -> dict:
    """Helper: build a backup disk and return its rendered configuration."""
    disk_manager, _ = _make_backup_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG, storage_config=storage_config
    )
    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    return xmltodict.parse(written[BACKUP_DISK_CONFIG_PATH], disable_entities=False)[
        "clickhouse"
    ]["storage_configuration"]["disks"]["object_storage_backup"]


def test_backup_disk_gets_its_own_metadata_path():
    """
    A temporary disk sharing the metadata path of the disk it is built from
    would have its cleanup remove the frozen data of that disk.
    """
    clickhouse_config_xml = BACKUP_DISK_CLICKHOUSE_CONFIG.replace(
        "<type>s3</type>",
        "<type>s3</type><metadata_path>/var/lib/clickhouse/disks/object_storage/</metadata_path>",
    )
    disk_manager, _ = _make_backup_disks(clickhouse_config_xml)

    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    disk_config = xmltodict.parse(
        written[BACKUP_DISK_CONFIG_PATH], disable_entities=False
    )["clickhouse"]["storage_configuration"]["disks"]["object_storage_backup"]
    assert "metadata_path" not in disk_config


def test_backup_disk_endpoint_follows_virtual_addressing_style():
    """
    With virtual addressing the bucket is a part of the host name, addressing it
    as a path would not resolve.
    """
    disk_config = _created_disk_config(
        {"boto_config": {"addressing_style": "virtual", "region_name": "us-east-1"}}
    )

    assert_equal(
        disk_config["endpoint"],
        "https://backup-bucket.minio:9000/ch_backup/20260101T000000/cloud_storage/object_storage/",
    )


def test_backup_disk_uses_the_proxy_resolver_of_the_backup_storage():
    """
    ClickHouse must reach the backup storage the same way ch-backup does.

    The resolver is passed on instead of a host resolved once, so that
    ClickHouse picks a proxy per request and drops one that fails.
    """
    disk_config = _created_disk_config(
        {"proxy_resolver": {"uri": "http://resolver/hostname", "proxy_port": 8080}}
    )

    assert_equal(
        disk_config["proxy"],
        {
            "resolver": {
                "endpoint": "http://resolver/hostname",
                "proxy_scheme": "http",
                "proxy_port": "8080",
            }
        },
    )


def test_backup_disk_proxy_resolver_endpoint_always_has_a_path():
    """
    ClickHouse builds the resolver request line out of the endpoint path
    alone, so an empty path makes every resolve request malformed.
    """
    disk_config = _created_disk_config(
        {"proxy_resolver": {"uri": "http://resolver:8080", "proxy_port": 4080}}
    )

    assert_equal(disk_config["proxy"]["resolver"]["endpoint"], "http://resolver:8080/")


def test_backup_disk_has_no_proxy_without_a_resolver():
    """
    Proxy is optional, an unset resolver must not end up in the configuration.
    """
    assert "proxy" not in _created_disk_config({})


def test_backup_disk_keeps_a_larger_request_timeout():
    """
    A timeout configured by the user must not be lowered.
    """
    clickhouse_config = BACKUP_DISK_CLICKHOUSE_CONFIG.replace(
        "</object_storage>",
        "<request_timeout_ms>7200000</request_timeout_ms></object_storage>",
    )
    disk_manager, _ = _make_backup_disks(clickhouse_config)

    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    disks = xmltodict.parse(written[BACKUP_DISK_CONFIG_PATH], disable_entities=False)[
        "clickhouse"
    ]["storage_configuration"]["disks"]

    assert_equal(disks["object_storage_backup"]["request_timeout_ms"], "7200000")
    assert "object_storage" not in disks


def test_backup_disk_is_added_to_clickhouse_disks_config():
    """
    The clickhouse-disks utility gets its own config, so it must list both the
    source disk and the created one, otherwise the copy command cannot run.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    disks = xmltodict.parse(
        written["/tmp/clickhouse-disks-config.xml"], disable_entities=False
    )["clickhouse"]["storage_configuration"]["disks"]

    assert sorted(disks) == ["object_storage", "object_storage_backup"]


@pytest.mark.parametrize("version_supported", [False, True])
def test_clickhouse_disks_s3_retries_are_added_since_clickhouse_25_9(
    version_supported: bool,
) -> None:
    """Unsupported clickhouse-disks versions must not receive unknown settings."""
    retry_config = {
        "s3_retry_attempts": 60,
        "s3_retry_initial_delay_ms": 25,
        "s3_retry_max_delay_ms": 5000,
        "s3_slow_all_threads_after_network_error": False,
    }
    disk_manager, ch_ctl = _make_backup_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        clickhouse_disks_config=retry_config,
    )
    ch_ctl.ch_version_ge.return_value = version_supported

    with _capture_config_files() as (written, _):
        with disk_manager:
            disk_manager.create_disk("object_storage")

    disks = xmltodict.parse(written[CH_DISK_CONFIG_PATH], disable_entities=False)[
        "clickhouse"
    ]["storage_configuration"]["disks"]
    for disk_name in ("object_storage", "object_storage_backup"):
        for key, value in retry_config.items():
            if version_supported:
                assert_equal(disks[disk_name][key], str(value).lower())
            else:
                assert key not in disks[disk_name]

    ch_ctl.ch_version_ge.assert_any_call("25.9")


def test_backup_disk_source_disk_is_not_modified():
    """
    create_disk() must not touch the configuration of the source disk.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files():
        with disk_manager:
            disk_manager.create_disk("object_storage")
            # pylint: disable=protected-access
            source_config = disk_manager._disks["object_storage"]

    assert_equal(
        source_config["endpoint"], "https://localhost/test-bucket/cluster1/shard1/"
    )
    assert_equal(source_config["access_key_id"], "AKIAACCESSKEY")


def test_backup_disk_is_created_once():
    """
    Repeated calls must reuse the disk instead of reloading the configuration.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files():
        with disk_manager:
            first = disk_manager.create_disk("object_storage")
            second = disk_manager.create_disk("object_storage")
            assert ch_ctl.reload_config.call_count == 1

    assert first is second


def test_backup_disk_is_created_once_from_several_threads():
    """
    Tables are copied in parallel, so a disk shared by them must be registered
    in ClickHouse once.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    ch_ctl.reload_config.side_effect = lambda: time.sleep(0.05)
    created: list[Disk] = []

    def create_disk() -> None:
        created.append(disk_manager.create_disk("object_storage"))

    with _capture_config_files():
        with disk_manager:
            threads = [threading.Thread(target=create_disk) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            assert ch_ctl.reload_config.call_count == 1

    assert created[0] is created[1]


def test_config_file_is_replaced_atomically():
    """
    Config files are read while further disks are being added, so a file must
    never be seen half-written.
    """
    with tempfile.TemporaryDirectory() as config_dir:
        path = os.path.join(config_dir, "disks.xml")
        _render_disks_config(path, {"object_storage": {"type": "s3"}})

        with _open_config_file(path) as f:
            f.write("<clickhouse/>")
            assert "object_storage" in Path(path).read_text(encoding="utf-8")

        assert Path(path).read_text(encoding="utf-8") == "<clickhouse/>"
        assert os.listdir(config_dir) == ["disks.xml"]


def test_backup_disk_missing_disk_raises():
    """
    create_disk() must raise ClickHouseDisksException when the disk is absent
    from the ClickHouse storage_configuration.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files():
        with disk_manager:
            try:
                disk_manager.create_disk("missing_disk")
                assert False, "Expected ClickHouseDisksException was not raised"
            except ClickHouseDisksException as exc:
                assert "missing_disk" in str(exc)
                assert "storage_configuration" in str(exc)


def test_backup_disk_is_cleaned_up_on_exit():
    """
    Leaving the context must remove the generated config files, tell ClickHouse
    to forget the disk and drop the local metadata written while copying.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files() as (_, remove_mock):
        with unittest.mock.patch("shutil.rmtree") as rmtree_mock:
            with disk_manager:
                disk_manager.create_disk("object_storage")

    assert_equal(
        [call.args[0] for call in remove_mock.call_args_list],
        [BACKUP_DISK_CONFIG_PATH, CH_DISK_CONFIG_PATH],
    )
    rmtree_mock.assert_called_once_with(os.path.join(BACKUP_DISK_PATH, "shadow"))
    assert ch_ctl.reload_config.call_count == 2
    # pylint: disable=protected-access
    assert "object_storage_backup" not in disk_manager._disks


def test_backup_disk_cleanup_on_error_keeps_local_data_only():
    """
    Disk configurations hold credentials of the backup storage and are removed
    even after an error, while local data is kept for investigation.

    ClickHouse is not asked to reload its configuration, since it may well be
    the reason for the error.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with _capture_config_files() as (_, remove_mock):
        with unittest.mock.patch("shutil.rmtree") as rmtree_mock:
            with pytest.raises(ValueError):
                with disk_manager:
                    disk_manager.create_disk("object_storage")
                    raise ValueError("copy failed")

    removed = [call.args[0] for call in remove_mock.call_args_list]
    assert removed == [BACKUP_DISK_CONFIG_PATH, CH_DISK_CONFIG_PATH]
    rmtree_mock.assert_not_called()
    ch_ctl.reload_config.assert_called_once()


@pytest.mark.parametrize("modern_copy", [False, True], ids=["pre-23.7", "23.7+"])
def test_copy_table_data_copies_frozen_shadow_directory(modern_copy):
    """
    Data must be copied from the shadow directory of the source disk to the
    same path on the backup disk, so that uploaded metadata keeps its layout.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    ch_ctl.ch_version_ge.return_value = modern_copy
    source_disk = Disk("object_storage", "/var/lib/clickhouse/disks/s3/", "s3")
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [source_disk],
        ["/var/lib/clickhouse/disks/s3/store/abc/abcdef"],
        "",
        "",
        "some-uuid",
    )

    with _capture_config_files():
        with unittest.mock.patch("ch_backup.clickhouse.disks._exec") as exec_mock:
            with unittest.mock.patch("os.makedirs") as makedirs_mock:
                with unittest.mock.patch("shutil.rmtree"):
                    with disk_manager:
                        disk = disk_manager.copy_table_data("object_storage", table)

    assert disk.name == "object_storage_backup"
    command_args = exec_mock.call_args.kwargs["command_args"]
    assert "object_storage" in command_args
    assert "object_storage_backup" in command_args
    shadow_path = "shadow/20260101T000000/store/abc/abcdef/"
    target_path = (
        shadow_path if modern_copy else os.path.dirname(shadow_path.rstrip("/"))
    )
    assert command_args[command_args.index(shadow_path) + 1] == target_path
    # The last directory is left to clickhouse-disks, see copy_table_data
    makedirs_mock.assert_called_once_with(
        os.path.join(BACKUP_DISK_PATH, "shadow/20260101T000000/store/abc"),
        exist_ok=True,
    )


FROZEN_TABLE_RELPATH = "shadow/20260101T000000/store/abc/abcdef"


def _freeze_parts(
    tmp_path: Path, *part_names: str
) -> tuple[dict[str, Disk], list[FrozenPart]]:
    """Helper: create frozen data of a table on a disk rooted at tmp_path."""
    parts = []
    for name in part_names:
        part_path = tmp_path / FROZEN_TABLE_RELPATH / name
        part_path.mkdir(parents=True)
        parts.append(
            FrozenPart(
                "db1",
                "table1",
                name,
                "object_storage",
                str(part_path),
                "checksum",
                1024,
                [],
            )
        )

    return {"object_storage": Disk("object_storage", str(tmp_path), "s3")}, parts


def test_excluded_frozen_parts_leave_the_data_of_the_table(tmp_path):
    """
    A deduplicated part has to leave the data of its table, since that data is
    copied into the backup as a whole.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    disks, parts = _freeze_parts(tmp_path, "all_1_1_0", "all_2_2_0")
    table_path = tmp_path / FROZEN_TABLE_RELPATH

    disk_manager.exclude_frozen_parts(disks, parts[1:])

    assert os.listdir(table_path) == ["all_1_1_0"]
    assert os.listdir(f"{table_path}_deduplicated") == ["all_2_2_0"]


def test_excluded_frozen_parts_share_a_directory_of_the_clickhouse_user(tmp_path):
    """
    SYSTEM UNFREEZE removes the excluded parts on behalf of the server, so it
    has to be able to write to the directory holding them.
    """
    disk_manager, ch_ctl = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    disks, parts = _freeze_parts(tmp_path, "all_1_1_0", "all_2_2_0")
    excluded_path = f"{tmp_path / FROZEN_TABLE_RELPATH}_deduplicated"

    disk_manager.exclude_frozen_parts(disks, parts)

    assert sorted(os.listdir(excluded_path)) == ["all_1_1_0", "all_2_2_0"]
    ch_ctl.chown_dir.assert_called_once_with(excluded_path)


def test_excluded_frozen_part_outside_shadow_raises(tmp_path):
    """
    Moving data of a live table out of it would lose that data.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    part_path = tmp_path / "store/abc/abcdef/all_1_1_0"
    part_path.mkdir(parents=True)
    part = FrozenPart(
        "db1",
        "table1",
        "all_1_1_0",
        "object_storage",
        str(part_path),
        "checksum",
        1024,
        [],
    )

    with pytest.raises(ClickHouseDisksException):
        disk_manager.exclude_frozen_parts(
            {"object_storage": Disk("object_storage", str(tmp_path), "s3")}, [part]
        )


def test_restore_requires_source_bucket_when_data_is_not_copied():
    """
    A backup that only references the source bucket cannot be restored without it.
    """
    try:
        _make_temporary_disks(
            BACKUP_DISK_CLICKHOUSE_CONFIG,
            cloud_storage_disks=["object_storage"],
            source_bucket=None,
        )
        assert False, "Expected RuntimeError was not raised"
    except RuntimeError as exc:
        assert "cloud-storage-source-bucket" in str(exc)


def test_restore_reads_copied_data_from_the_backup_bucket():
    """
    When data is copied into the backup, the temporary disk must point to the
    backup bucket and use the credentials of the backup storage.
    """
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
    )

    expected_config = """
        <clickhouse>
            <storage_configuration>
                <disks>
                    <object_storage_source>
                        <type>s3</type>
                        <endpoint>https://minio:9000/backup-bucket/ch_backup/20260101T000000/cloud_storage/object_storage/</endpoint>
                        <access_key_id>BackupAccessKey</access_key_id>
                        <secret_access_key>BackupSecretKey</secret_access_key>
                        <request_timeout_ms>3600000</request_timeout_ms>
                        <skip_access_check>true</skip_access_check>
                    </object_storage_source>
                    <object_storage>
                        <request_timeout_ms replace="replace">3600000</request_timeout_ms>
                    </object_storage>
                </disks>
            </storage_configuration>
        </clickhouse>
    """

    with _capture_config_files() as (written, _):
        with disk_manager:
            pass

    config_path = "/etc/clickhouse-server/config.d/cloud_storage_tmp_disk_object_storage_source.xml"
    assert_equal(
        xmltodict.parse(written[config_path], disable_entities=False),
        xmltodict.parse(expected_config, disable_entities=False),
    )


def test_restore_failure_cleans_decryption_staging():
    # pylint: disable=protected-access
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
    )
    disk_manager._backup_meta.cloud_storage.data_encryption = {"type": "nacl"}
    decryption = unittest.mock.MagicMock()
    disk_manager._decryption = decryption

    error = RuntimeError("restore failed")
    with unittest.mock.patch.object(ClickHouseDiskManager, "_cleanup"):
        disk_manager._cleanup(RuntimeError, error)
    decryption.cleanup.assert_called_once_with()


LINKED_BACKUP_NAME = "20251231T000000"
LINKED_BACKUP_DISK_NAME = _get_tmp_disk_name("object_storage", LINKED_BACKUP_NAME)


def _make_linked_part(
    name: str = "all_1_1_0", link_part_name: str | None = None
) -> PartMetadata:
    """Helper: build metadata of a deduplicated part on a cloud storage disk."""
    return PartMetadata(
        database="db1",
        table="table1",
        name=name,
        checksum="checksum",
        size=1024,
        files=["checksums.txt"],
        tarball=True,
        link=LINKED_BACKUP_NAME,
        link_part_name=link_part_name,
        disk_name="object_storage",
    )


def test_restore_creates_a_disk_per_backup_holding_data():
    """
    Data of a deduplicated part is left in the backup it was copied into, so
    it is read through a temporary disk of that backup.
    """
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
        parts=[_make_linked_part()],
    )

    with _capture_config_files() as (written, _):
        with disk_manager:
            pass

    config_path = (
        "/etc/clickhouse-server/config.d/"
        f"cloud_storage_tmp_disk_{LINKED_BACKUP_DISK_NAME}.xml"
    )
    disks = xmltodict.parse(written[config_path], disable_entities=False)["clickhouse"][
        "storage_configuration"
    ]["disks"]
    assert_equal(
        disks[LINKED_BACKUP_DISK_NAME]["endpoint"],
        f"https://minio:9000/backup-bucket/ch_backup/{LINKED_BACKUP_NAME}"
        "/cloud_storage/object_storage/",
    )


def test_restore_downloads_metadata_of_the_backup_holding_data():
    """
    Metadata of a deduplicated part is stored in the backup its data was
    copied into, together with the keys of the objects.
    """
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
        parts=[_make_linked_part()],
    )

    with _capture_config_files():
        with disk_manager:
            pass

    # pylint: disable=protected-access
    download = disk_manager._backup_layout.download_cloud_storage_metadata
    downloaded_backups = [call.args[0].name for call in download.call_args_list]  # type: ignore[attr-defined]
    assert LINKED_BACKUP_NAME in downloaded_backups


@pytest.mark.parametrize(
    "part",
    [
        _make_linked_part(),
        _make_linked_part(name="all_1_1_0_2", link_part_name="all_1_1_0"),
    ],
    ids=["same name", "renamed by a mutation"],
)
def test_restore_copies_a_deduplicated_part_from_its_own_backup(part, tmp_path):
    """
    A part is copied from the temporary disk of the backup holding its data,
    under the name it has there: a mutation renames a part, but its data stays
    stored under the old name.
    """
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
        parts=[part],
    )
    target_disk = Disk("object_storage", str(tmp_path / "target"), "s3")
    source_disk_name = LINKED_BACKUP_DISK_NAME
    # pylint: disable=protected-access
    disk_manager._ch_availible_disks = {
        "object_storage": target_disk,
        source_disk_name: Disk(source_disk_name, BACKUP_DISK_PATH, "s3"),
    }
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [target_disk],
        [os.path.join(target_disk.path, "store/abc/abcdef")],
        "",
        "",
        None,
    )

    with unittest.mock.patch(
        "ch_backup.clickhouse.disks._ch_disks_copy"
    ) as copy_command:
        disk_manager._run_copy_command(disk_manager._backup_meta, table, part)

    _, from_disk, from_path, _, _, _ = copy_command.call_args.args
    assert_equal(from_disk, source_disk_name)
    assert_equal(from_path, f"shadow/{LINKED_BACKUP_NAME}/store/abc/abcdef/all_1_1_0/")


@pytest.fixture(name="part_copy")
def fixture_part_copy(tmp_path):
    part = _make_linked_part(name="all_1_1_0_2", link_part_name="all_1_1_0")
    manager = _make_temporary_disks(BACKUP_DISK_CLICKHOUSE_CONFIG, parts=[part])
    target_disk = Disk("object_storage", str(tmp_path / "target"), "s3")
    source_name = LINKED_BACKUP_DISK_NAME
    source_disk = Disk(source_name, str(tmp_path / "source"), "s3")
    # pylint: disable=protected-access
    manager._ch_availible_disks = {
        target_disk.name: target_disk,
        source_name: source_disk,
    }
    manager._ch_ctl.get_disk.side_effect = manager._ch_availible_disks.__getitem__  # type: ignore[attr-defined]
    table = Table(
        "db1",
        "table1",
        "MergeTree",
        [target_disk],
        [os.path.join(target_disk.path, "store/abc/abcdef")],
        "",
        "",
        None,
    )
    source = (
        Path(source_disk.path)
        / "shadow"
        / LINKED_BACKUP_NAME
        / "store/abc/abcdef"
        / part.deduplicated_part_name
    )
    source.mkdir(parents=True)
    (source / "id.bin").write_text("complete part")
    detached = Path(target_disk.path) / "store/abc/abcdef/detached"
    detached.mkdir(parents=True)
    (detached / "all_2_2_0").mkdir()
    manager._ch_ctl.get_detached_part_path.side_effect = (  # type: ignore[attr-defined]
        lambda _table, _disk, name: str(detached / name)
    )
    return manager, table, part, source, detached


@pytest.mark.parametrize("version", ["23.3", "23.9", "24.7"])
@pytest.mark.parametrize("inplace", [False, True])
@pytest.mark.parametrize("previous_mode", ["copy", "inplace", None, "incomplete"])
def test_restore_replaces_incomplete_part_without_nesting(
    part_copy, version, inplace, previous_mode
):
    manager, table, part, source, detached = part_copy
    # pylint: disable=protected-access
    manager._ch_ctl.ch_version_ge.side_effect = lambda minimum: version >= minimum
    manager._use_local_copy = inplace
    target = detached / (
        part.name if version >= "23.7" else part.deduplicated_part_name
    )
    # Include a nested directory left by a retry before MDB-51258 was fixed.
    (target / part.deduplicated_part_name).mkdir(parents=True)
    (target / "stale.bin").write_text("incomplete part")
    mode_file = target.with_name(f".{target.name}.ch-backup-copy-mode")
    if previous_mode is not None:
        mode_file.write_text(previous_mode)

    def remove_objects(_ctl, disk, path, _tag):
        shutil.rmtree(Path(manager._ch_availible_disks[disk].path) / path)

    # pylint: disable=too-many-positional-arguments
    def copy_objects(_ctl, _from_disk, _from_path, to_disk, to_path, _tag):
        # Match clickhouse-disks: an existing destination gets a child directory.
        destination = Path(manager._ch_availible_disks[to_disk].path) / to_path
        if destination.exists():
            destination /= source.name
        shutil.copytree(source, destination)

    def os_copy(_tag, exe, common_args):
        """Copy like GNU cp, which ignores a trailing slash of the source unlike BSD cp."""
        assert exe == "/bin/cp"
        _, from_path, to_path = common_args
        destination = Path(to_path)
        if destination.exists():
            destination /= Path(from_path).name
        shutil.copytree(from_path, destination)

    with (
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_remove", side_effect=remove_objects
        ) as remove,
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy", side_effect=copy_objects
        ) as copy_command,
        unittest.mock.patch("ch_backup.clickhouse.disks._exec", side_effect=os_copy),
    ):
        manager._run_copy_command(manager._backup_meta, table, part)

    assert (target / "id.bin").read_text() == "complete part"
    assert sorted(path.name for path in target.iterdir()) == ["id.bin"]
    assert (detached / "all_2_2_0").is_dir()
    assert (source / "id.bin").read_text() == "complete part"
    assert remove.call_count == (1 if previous_mode == "copy" else 0)
    assert copy_command.call_count == (0 if inplace else 1)
    assert mode_file.read_text() == ("inplace" if inplace else "copy")
    manager.remove_part_copy_marker(table, part)
    assert not mode_file.exists()


@pytest.mark.parametrize("inplace", [False, True])
def test_restore_records_copy_mode_before_writing_a_part_and_keeps_it_on_failure(
    part_copy, inplace
):
    manager, table, part, _, detached = part_copy
    target = detached / part.name
    mode_file = detached / f".{part.name}.ch-backup-copy-mode"
    # pylint: disable=protected-access
    manager._use_local_copy = inplace

    def interrupted_copy(*_args):
        assert mode_file.read_text() == ("inplace" if inplace else "copy")
        target.mkdir()
        (target / "id.bin").write_text("partial metadata")
        raise ClickHouseDisksException("interrupted copy")

    with unittest.mock.patch.object(manager, "_copy_dir", side_effect=interrupted_copy):
        with pytest.raises(ClickHouseDisksException, match="interrupted copy"):
            manager._run_copy_command(manager._backup_meta, table, part)

    assert mode_file.read_text() == ("inplace" if inplace else "copy")


def test_restore_does_not_copy_or_mark_downloaded_when_cleanup_fails(part_copy):
    manager, table, part, _, detached = part_copy
    (detached / part.name).mkdir()
    mode_file = detached / f".{part.name}.ch-backup-copy-mode"
    mode_file.write_text("copy")
    callback = unittest.mock.Mock()
    with (
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_remove",
            side_effect=ClickHouseDisksException("cleanup failed"),
        ),
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy"
        ) as copy_command,
    ):
        # pylint: disable=protected-access
        with pytest.raises(ClickHouseDisksException, match="cleanup failed"):
            manager.copy_parts(
                manager._backup_meta, [(table, part)], 1, False, callback
            )

    copy_command.assert_not_called()
    callback.assert_not_called()
    assert mode_file.read_text() == "copy"


@pytest.mark.parametrize("inplace", [False, True])
@pytest.mark.parametrize("cleanup_fails", [False, True])
# pylint: disable=protected-access,too-many-locals,too-many-statements
def test_restore_keeps_copy_ownership_until_attach_succeeds(
    part_copy, tmp_path, inplace, cleanup_fails
):
    manager, table, part, source, detached = part_copy
    manager._use_local_copy = inplace
    manager._backup_meta.cloud_storage.disks = [part.disk_name]
    manager._ch_ctl.get_table.return_value = table
    target = detached / part.name
    mode_file = detached / f".{part.name}.ch-backup-copy-mode"
    config = _make_backup_storage_config()
    config["backup"]["restore_context_path"] = str(tmp_path / "restore-state.json")
    config["multiprocessing"]["cloud_storage_restore_workers"] = 1
    context = BackupContext(config)  # type: ignore[arg-type]
    context.ch_ctl = manager._ch_ctl
    context.backup_meta = manager._backup_meta
    context.backup_layout = unittest.mock.Mock()
    table_meta = TableMetadata(part.database, part.table, "MergeTree", None)
    table_meta.add_part(part)

    def copy_objects(*_args):
        shutil.copytree(source, target)

    def remove_objects(*_args):
        shutil.rmtree(target)

    def attach(_table, _name, _query_id):
        if manager._ch_ctl.attach_part.call_count == 1:
            raise ClickhouseConnectTimeout("injected ATTACH failure")
        target.rename(tmp_path / "active-part")

    manager._ch_ctl.attach_part.side_effect = attach
    journal = context.restore_context
    journal.scope, journal.node = "source", "target"
    metadata = tmp_path / "table.sql"
    metadata.touch()
    table.metadata_path = str(metadata)

    with (
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy", side_effect=copy_objects
        ),
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_remove", side_effect=remove_objects
        ) as remove,
    ):
        with (
            pytest.raises(InterruptedError, match="after cloud copy"),
            journal.open(),
            unittest.mock.patch.object(
                context.backup_layout,
                "wait",
                side_effect=InterruptedError("after cloud copy"),
            ),
        ):
            TableBackup._restore_data(context, [table_meta], manager, False, False)
        assert (target / "id.bin").read_text() == "complete part"
        assert mode_file.read_text() == ("inplace" if inplace else "copy")
        manager._ch_ctl.attach_part.assert_not_called()
        (target / "id.bin").write_text("stale after interruption")
        with journal.open():
            TableBackup._restore_data(context, [table_meta], manager, False, False)
            assert context.restore_context.has_failed_parts()
            progress = journal.progress(part.database, part.table)[
                part.name, part.checksum
            ]
            assert progress.state == PartState.INVALID
            assert (target / "id.bin").read_text() == "complete part"
            assert mode_file.read_text() == ("inplace" if inplace else "copy")
        if cleanup_fails:
            with (
                journal.open(),
                unittest.mock.patch.object(
                    manager,
                    "remove_part_copy_marker",
                    side_effect=OSError("cleanup failed"),
                ),
            ):
                with pytest.raises(OSError, match="cleanup failed"):
                    TableBackup._restore_data(
                        context, [table_meta], manager, False, False
                    )
            with journal.open():
                progress = journal.progress(part.database, part.table)[
                    part.name, part.checksum
                ]
                assert progress.state == PartState.RESTORED
            assert not context.restore_context.has_failed_parts()
            assert mode_file.exists()
        local = Disk("unused", str(tmp_path / "unused"), "local")
        table.paths_with_disks.append((local.path, local))
        staged = Path(".ch-backup-restore") / part.name
        local_detached = Path(local.path) / "detached"
        for directory in (local_detached, detached):
            (directory / staged).mkdir(parents=True)
        with journal.open():
            TableBackup._restore_data(context, [table_meta], manager, False, False)

    assert not (local_detached / staged.parent).exists()
    assert (detached / staged).is_dir()
    assert remove.call_count == (0 if inplace else 2)
    assert manager._ch_ctl.attach_part.call_count == 2
    with journal.open():
        progress = journal.progress(part.database, part.table)[part.name, part.checksum]
        assert progress.state == PartState.RESTORED
    assert not context.restore_context.has_failed_parts()
    assert (tmp_path / "active-part/id.bin").read_text() == "complete part"
    assert (source / "id.bin").read_text() == "complete part"
    assert not mode_file.exists()


@pytest.mark.parametrize("modern_cli", [False, True])
def test_remove_part_uses_disk_and_version_specific_cli(modern_cli):
    ch_ctl = unittest.mock.Mock()
    ch_ctl.ch_version_ge.return_value = modern_cli
    with unittest.mock.patch("ch_backup.clickhouse.disks._exec") as execute:
        _ch_disks_remove(ch_ctl, "s3", "store/table/detached/all_1_1_0/", "part")

    common_args = ["--config", CH_DISK_CONFIG_PATH, "--disk", "s3"]
    path = "store/table/detached/all_1_1_0/"
    execute.assert_called_once_with(
        "part",
        exe="/usr/bin/clickhouse-disks",
        common_args=common_args,
        command="remove",
        command_args=["--recursive", path] if modern_cli else [path],
        query=modern_cli,
    )


def test_restore_fails_when_the_backup_holding_data_is_gone():
    """
    A missing backup must be reported instead of silently restoring a table
    without parts of it.
    """
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
        parts=[_make_linked_part()],
    )
    # pylint: disable=protected-access
    disk_manager._backup_layout.get_backup.side_effect = None  # type: ignore[attr-defined]
    disk_manager._backup_layout.get_backup.return_value = None  # type: ignore[attr-defined]

    with _capture_config_files():
        try:
            with disk_manager:
                pass
            assert False, "Expected ClickHouseDisksException was not raised"
        except ClickHouseDisksException as exc:
            assert LINKED_BACKUP_NAME in str(exc)


@pytest.mark.parametrize(
    "trusted,override,has_current_parts",
    [
        (False, None, True),
        (True, None, True),
        (False, "https://replacement.example", True),
        (True, None, False),
    ],
)
def test_restore_linked_external_part_uses_its_owners_location(
    trusted, override, has_current_parts
):
    """
    A linked part can belong to a different endpoint and prefix from the
    requested backup. Resolve its owner's location, and reject an untrusted
    endpoint before decryption or unsafe disk configuration.
    An all-linked backup needs no source location of its own.
    """
    parts = [_make_linked_part()]
    if has_current_parts:
        parts.append(
            PartMetadata(
                "db1",
                "table1",
                "all_2_2_0",
                "other",
                1,
                [],
                False,
                disk_name="object_storage",
            )
        )
    context = _make_temporary_context(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=False,
        parts=parts,
    )
    owner = _make_linked_backup_meta(LINKED_BACKUP_NAME)
    owner.cloud_storage.data_copied = False
    owner.cloud_storage.source = {
        "endpoint_url": "https://owner.example.test:9000",
        "bucket": "owner-bucket",
        "path": "copies/owner",
    }
    if trusted:
        context.config_root["storage"]["credentials"]["endpoint_url"] = (
            owner.cloud_storage.source["endpoint_url"]
        )
    layout = _make_backup_layout(_make_backup_storage_config())
    layout.get_backup.return_value = owner
    disk_manager = ClickHouseTemporaryDisks(
        context.ch_ctl,
        layout,
        context.config_root,
        context.backup_meta,
        "current-bucket" if has_current_parts else None,
        "copies/current" if has_current_parts else None,
        override,
        context.ch_config,
    )

    if not trusted and not override:
        with (
            _capture_config_files() as (written, _removed),
            unittest.mock.patch(
                "ch_backup.clickhouse.disks.CloudStorageDecryption"
            ) as decrypt,
        ):
            with pytest.raises(ClickHouseDisksException, match="endpoint"):
                with disk_manager:
                    pass
        decrypt.assert_not_called()
        assert all("owner.example.test" not in content for content in written.values())
        return

    with _capture_config_files() as (written, _removed):
        with disk_manager:
            pass

    disks = xmltodict.parse(written[CH_DISK_CONFIG_PATH], disable_entities=False)[
        "clickhouse"
    ]["storage_configuration"]["disks"]
    if has_current_parts:
        assert disks["object_storage_source"]["endpoint"] == (
            f"{override or 'https://localhost'}/current-bucket/copies/current/"
        )
    else:
        assert "object_storage_source" not in disks
    assert (
        disks[LINKED_BACKUP_DISK_NAME]["endpoint"]
        == f"{override or 'https://owner.example.test:9000'}/owner-bucket/copies/owner/"
    )


def _make_temporary_context(
    clickhouse_config_xml: str,
    cloud_storage_disks: list[str] | None,
    data_copied: bool,
    parts: Sequence[PartMetadata],
) -> BackupContext:
    context = _make_context(_make_backup_storage_config(), clickhouse_config_xml)
    context.backup_layout = _make_backup_layout(_make_backup_storage_config())
    context.backup_layout.get_backup.side_effect = lambda name, **_: (
        _make_linked_backup_meta(name)
    )
    context.backup_meta.cloud_storage.disks = cloud_storage_disks or []  # type: ignore[misc]
    context.backup_meta.cloud_storage.enabled = bool(cloud_storage_disks)  # type: ignore[misc]
    context.backup_meta.cloud_storage.data_copied = data_copied  # type: ignore[misc]
    context.backup_meta.cloud_storage.source = None
    context.backup_meta.cloud_storage.data_encryption = None  # type: ignore[misc]
    context.backup_meta.cloud_storage.requires_source_bucket = (  # type: ignore[misc]
        bool(cloud_storage_disks) and not data_copied
    )

    context.backup_meta.get_parts.return_value = list(parts)  # type: ignore[attr-defined]
    context.backup_meta.select_disks_with_stored_cloud_parts.side_effect = (  # type: ignore[attr-defined]
        lambda: BackupMetadata.select_disks_with_stored_cloud_parts(context.backup_meta)
    )

    table = unittest.mock.MagicMock()
    table.database = "db1"
    table.name = "table1"
    table.get_parts.return_value = list(parts)
    context.backup_meta.get_databases.return_value = ["db1"]  # type: ignore[attr-defined]
    context.backup_meta.get_tables.return_value = [table]  # type: ignore[attr-defined]

    return context


@pytest.mark.parametrize(
    "mismatch", ["owner", "configured_key", "staging", "source_overlap"]
)
def test_restore_validates_owners_before_creating_disks(mismatch):
    """Shared roots work; incompatible keys or source overlap fail before disk creation."""
    # pylint: disable=protected-access
    parts = [_make_linked_part(), _make_linked_part(name="all_2_2_0")]
    parts[1].raw_metadata.link = "another_owner"
    context = _make_temporary_context(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], True, parts
    )
    context.config_root["encryption"]["key"] = "a" * 32
    encryption = get_cloud_storage_data_encryption_metadata(
        context.config_root["encryption"]
    )
    context.backup_meta.cloud_storage.data_encryption = encryption
    owners = {}
    for part in parts:
        assert part.link is not None
        owner = _make_linked_backup_meta(part.link)
        owner.cloud_storage.data_encryption = dict(encryption)
        owners[part.link] = owner
    if mismatch == "owner":
        owners["another_owner"].cloud_storage.data_encryption["key_id"] = "different"
    elif mismatch == "configured_key":
        context.config_root["encryption"]["key"] = "b" * 32
    elif mismatch == "source_overlap":
        staging = context.config_root["restore"]["cloud_storage"]["decryption_staging"]
        staging.update(
            endpoint_url="https://minio:9000/",
            bucket="backup-bucket",
            access_key_id="key",
            secret_access_key="secret",
        )
        owners["another_owner"].cloud_storage.data_copied = False
        owners["another_owner"].cloud_storage.source = {
            "endpoint_url": "https://minio:9000/",
            "bucket": "backup-bucket",
            "path": f"ch_backup/{LINKED_BACKUP_NAME}/cloud_storage/object_storage_decrypted",
        }
    else:
        context.config_root["restore"]["cloud_storage"]["decryption_staging"][
            "path"
        ] = "shared-staging"
    context.backup_layout.get_backup.side_effect = lambda name, **_: owners[name]  # type: ignore[attr-defined]
    manager = ClickHouseTemporaryDisks(
        context.ch_ctl,
        context.backup_layout,
        context.config_root,
        context.backup_meta,
        None,
        None,
        None,
        context.ch_config,
    )
    with (
        _capture_config_files() as (written, _removed),
        unittest.mock.patch.object(
            manager, "_create_temporary_disk", wraps=manager._create_temporary_disk
        ) as create,
        unittest.mock.patch(
            "ch_backup.clickhouse.disks.CloudStorageDecryption"
        ) as decrypt,
    ):
        if mismatch == "staging":
            with manager:
                pass
            assert create.call_count == 2
            locations = [
                call.args[3] for call in decrypt.return_value.decrypt.call_args_list
            ]
            assert len({location.staging_path for location in locations}) == 2
            for location in locations:
                assert location.staging_path.startswith("shared-staging/")
                assert any(location.staging_path in text for text in written.values())
            assert decrypt.return_value.rewrite_metadata.call_count == 2
            decrypt.return_value.cleanup.assert_called_once()
        else:
            with pytest.raises(Exception, match="encryption|staging"):
                with manager:
                    pass
            create.assert_not_called()
            decrypt.assert_not_called()


def test_untrusted_owner_precedes_database_restore():
    # pylint: disable=protected-access
    context = _make_temporary_context(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], False, [_make_linked_part()]
    )
    owner = _make_linked_backup_meta(LINKED_BACKUP_NAME)
    owner.cloud_storage.data_copied = False
    owner.cloud_storage.source = {
        "endpoint_url": "https://unconfigured.example",
        "bucket": "source",
        "path": "owner",
    }
    layout = unittest.mock.MagicMock()
    layout.get_backup.return_value = owner
    context.backup_layout = layout
    backup = object.__new__(ClickhouseBackup)
    backup._context = context
    backup._database_backup_manager = unittest.mock.MagicMock()
    backup._table_backup_manager = unittest.mock.MagicMock()
    backup._table_backup_manager.prepare_restore.return_value.tables_meta = (
        context.backup_meta.get_tables()
    )
    with (
        _capture_config_files(),
        pytest.raises(ClickHouseDisksException, match="endpoint"),
    ):
        backup._restore(BackupSources.for_restore(data=True), ["db1"], [])
    backup._database_backup_manager.restore.assert_not_called()


def test_named_owner_uses_explicit_restore_location():
    # pylint: disable=protected-access
    context = _make_temporary_context(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], False, [_make_linked_part()]
    )
    owner = _make_linked_backup_meta(LINKED_BACKUP_NAME)
    owner.name = context.backup_meta.name
    owner.cloud_storage.data_copied = False
    owner.cloud_storage.source = {
        "endpoint_url": "https://localhost",
        "bucket": "old-bucket",
        "path": "old/path",
    }
    manager = ClickHouseTemporaryDisks(
        context.ch_ctl,
        context.backup_layout,
        context.config_root,
        context.backup_meta,
        "migrated",
        "restored/path",
        None,
        context.ch_config,
    )
    manager._read_configured_disks()
    assert manager._source_disk_config(owner, "object_storage")["endpoint"] == (
        "https://localhost/migrated/restored/path/"
    )
