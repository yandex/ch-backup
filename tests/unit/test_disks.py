"""
Unit tests disks module.
"""

# Both disk managers of the module are covered here.
# pylint: disable=too-many-lines

import copy
import json
import os
import re
import shutil
import sys
import unittest
import unittest.mock
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import Sequence

import pytest
import xmltodict
from botocore.exceptions import CredentialRetrievalError

from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import BackupMetadata, PartMetadata, TableMetadata
from ch_backup.backup.restore_context import PartState, RestoreContext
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
    _get_backup_disk_name,
    _get_tmp_disk_name,
)
from ch_backup.clickhouse.models import Disk, FrozenPart, Table
from ch_backup.config import DEFAULT_CONFIG, Config
from ch_backup.encryption import build_data_encryption_identity
from ch_backup.exceptions import ConfigurationError
from ch_backup.logic.table import TableBackup
from ch_backup.storage.object_copy import validate_aws_config
from tests.unit.utils import assert_equal

SOURCE_DISK_NAME = _get_tmp_disk_name("object_storage")
BACKUP_DISK_NAME = _get_backup_disk_name("object_storage")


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


@pytest.mark.parametrize(
    "command,reason", [("copy", "AccessDenied"), ("remove", "NoSuchKey")]
)
def test_disk_command_passes_config_privately(messages, command, reason):
    """A diagnostic can contain credentials even if the command exits successfully."""
    script = "import sys; sys.stderr.write(sys.stdin.read())"
    diagnostic = f"Error: Code: 499. DB::Exception: {reason} secret-value".encode()
    with pytest.raises(ClickHouseDisksException) as error:
        _exec("part", sys.executable, ["-c", script], command, config_xml=diagnostic)
    assert "Code: 499" in str(error.value)
    assert reason in str(error.value)
    assert "secret-value" not in str(error.value)
    assert "secret-value" not in str(messages)


@pytest.fixture(autouse=True)
def local_disk_paths(monkeypatch, tmp_path):
    """Use a private directory for local disk metadata in each test."""
    monkeypatch.setitem(DEFAULT_CONFIG["clickhouse"], "tmp_path", str(tmp_path))
    monkeypatch.setitem(DEFAULT_CONFIG["clickhouse"], "config_dir", str(tmp_path))


def _disk_configs(manager: ClickHouseDiskManager) -> dict:
    """Read the config that clickhouse-disks gets on stdin."""
    # pylint: disable=protected-access
    config = xmltodict.parse(manager._disk_config(*manager._disks))["clickhouse"]
    return config["storage_configuration"]["disks"]


@pytest.mark.parametrize("timeout", [None, 30000, 7200000])
def test_temporary_disk(timeout, tmp_path):
    """Use the disk credentials and preserve longer timeouts on both disks."""
    # pylint: disable=protected-access
    manager = _make_temporary_disks(BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"])
    old = "object_storage_source"
    manager._ch_ctl.get_disks.return_value[old] = Disk(old, "/old/", "s3")  # type: ignore[attr-defined]
    live = manager._ch_config.config["storage_configuration"]["disks"]["object_storage"]
    live["send_metadata"] = "true"
    if timeout:
        live["request_timeout_ms"] = str(timeout)
    with manager:
        disks = _disk_configs(manager)
        source = disks[SOURCE_DISK_NAME]
        assert source["endpoint"] == "https://localhost/test-bucket/"
        assert source["access_key_id"] == "AKIAACCESSKEY"
        assert source["secret_access_key"] == "SecretAccesskey"
        assert source["skip_access_check"] == "true"
        for disk in disks.values():
            assert disk["request_timeout_ms"] == str(max(3600000, timeout or 0))
        assert "send_metadata" not in source
        assert disks["object_storage"]["send_metadata"] == "true"
        disk = manager._backup_layout.download_cloud_storage_metadata.call_args.args[1]  # type: ignore[attr-defined]
        assert source["metadata_path"] == disk.path
        assert Path(disk.path).is_relative_to(tmp_path)
        assert not list(tmp_path.rglob("*.xml"))
        assert live.get("request_timeout_ms") == (str(timeout) if timeout else None)
    assert not Path(disk.path).exists()
    manager._ch_ctl.reload_config.assert_not_called()  # type: ignore[attr-defined]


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
    context.ch_ctl.get_disks.return_value = {  # type: ignore[attr-defined]
        "object_storage": Disk("object_storage", "/custom/disk/", "s3")
    }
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

    # pylint: disable=protected-access
    cloud = disk_manager._config["restore"]["cloud_storage"]
    cloud["source"]["aws_config_file"] = "/missing"
    with disk_manager:
        disk_manager._backup_layout.download_cloud_storage_metadata.assert_not_called()  # type: ignore[attr-defined]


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

    with disk_manager:
        # pylint: disable=protected-access
        assert disk_manager._disks == {}


def test_source_disk_config_missing_disk_raises():
    """
    _source_disk_config must raise ClickHouseDisksException with a descriptive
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
            disk_manager._source_disk_config(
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
    disks = ClickHouseBackupDisks(
        context.ch_ctl,
        _make_backup_layout(config),
        context.config_root,
        context.backup_meta,
        context.ch_config,
    )
    return disks, context.ch_ctl  # type: ignore[return-value]


def _assert_backup_disk_config(disk: dict) -> None:
    """Check the disk settings shared by backup and restore."""
    assert disk["endpoint"] == (
        "https://minio:9000/backup-bucket/ch_backup/20260101T000000/cloud_storage/object_storage/"
    )
    assert disk["access_key_id"] == "BackupAccessKey"
    assert disk["secret_access_key"] == "BackupSecretKey"
    assert disk["skip_access_check"] == "true"
    assert disk["request_timeout_ms"] == "3600000"


def _created_disk_config(
    storage_config: dict,
) -> dict:
    """Helper: build a backup disk and return its rendered configuration."""
    disk_manager, _ = _make_backup_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG, storage_config=storage_config
    )
    with disk_manager:
        return _disk_configs(disk_manager)[BACKUP_DISK_NAME]


def test_backup_disk_gets_its_own_metadata_path(tmp_path):
    """
    A temporary disk sharing the metadata path of the disk it is built from
    would have its cleanup remove the frozen data of that disk.
    """
    clickhouse_config_xml = BACKUP_DISK_CLICKHOUSE_CONFIG.replace(
        "<type>s3</type>",
        "<type>s3</type><metadata_path>/var/lib/clickhouse/disks/object_storage/</metadata_path>",
    )
    first, ch_ctl = _make_backup_disks(clickhouse_config_xml)
    old = "object_storage_backup"
    ch_ctl.get_disks.return_value[old] = Disk(old, "/old/", "s3")
    second, _ = _make_backup_disks(clickhouse_config_xml)
    with pytest.raises(ValueError, match="copy failed"), first:
        disks = _disk_configs(first)
        assert disks["object_storage"]["metadata_path"] == "/custom/disk/"
        path = Path(disks[BACKUP_DISK_NAME]["metadata_path"])
        assert path.is_relative_to(tmp_path)
        (path / "metadata").touch()
        with second:
            other = Path(_disk_configs(second)[BACKUP_DISK_NAME]["metadata_path"])
            assert other.is_relative_to(tmp_path)
            assert path != other
            assert not list(tmp_path.rglob("*.xml"))
            (other / "metadata").touch()
        assert not other.exists()
        raise ValueError("copy failed")

    assert not path.exists()
    assert not list(tmp_path.rglob("*.xml"))
    ch_ctl.reload_config.assert_not_called()
    ch_ctl.get_disk.assert_not_called()


def test_temporary_disk_name_cannot_shadow_a_server_disk(tmp_path):
    """A collision on the second disk must release the first directory."""
    manager, ch_ctl = _make_backup_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG.replace(
            "</disks>", "<second><type>s3</type></second></disks>"
        )
    )
    ch_ctl.get_disks.return_value["second"] = Disk("second", "/second/", "s3")
    name = _get_backup_disk_name("second")
    ch_ctl.get_disks.return_value[name] = Disk(name, "/live/", "local")
    with (
        pytest.raises(ClickHouseDisksException, match=f"{name}.*already exists"),
        manager,
    ):
        pass
    assert not list(tmp_path.glob("disks_tmp_*"))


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

    with disk_manager:
        disks = _disk_configs(disk_manager)

    assert_equal(disks[BACKUP_DISK_NAME]["request_timeout_ms"], "7200000")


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

    with disk_manager:
        disks = _disk_configs(disk_manager)
    for disk_name in ("object_storage", BACKUP_DISK_NAME):
        for key, value in retry_config.items():
            if version_supported:
                assert_equal(disks[disk_name][key], str(value).lower())
            else:
                assert key not in disks[disk_name]

    ch_ctl.ch_version_ge.assert_any_call("25.9")


def test_backup_disk_source_disk_is_not_modified():
    """
    Keep the original disk endpoint and credentials when creating a backup disk.
    """
    disk_manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)

    with disk_manager:
        source_config = _disk_configs(disk_manager)["object_storage"]

    assert_equal(
        source_config["endpoint"], "https://localhost/test-bucket/cluster1/shard1/"
    )
    assert_equal(source_config["access_key_id"], "AKIAACCESSKEY")


def test_backup_disk_missing_disk_raises():
    """Reject a disk that has no backup target."""
    manager, _ = _make_backup_disks(BACKUP_DISK_CLICKHOUSE_CONFIG)
    with manager, pytest.raises(ClickHouseDisksException, match="missing_disk"):
        manager.copy_table_data("missing_disk", unittest.mock.MagicMock())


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

    with (
        disk_manager,
        unittest.mock.patch("ch_backup.clickhouse.disks._exec") as execute,
    ):
        disk = disk_manager.copy_table_data("object_storage", table)
        path = Path(disk.path) / FROZEN_TABLE_RELPATH
        assert path.parent.is_dir()
        assert not path.exists()

    assert disk.name == BACKUP_DISK_NAME
    args = execute.call_args.kwargs
    assert args["common_args"] == ["--config", "/dev/stdin"]
    config = xmltodict.parse(args["config_xml"])["clickhouse"]
    assert config["history-file"] == "/tmp/.disks-file-history"
    disks = config["storage_configuration"]["disks"]
    assert sorted(disks) == ["object_storage", BACKUP_DISK_NAME]
    assert disks["object_storage"]["access_key_id"] == "AKIAACCESSKEY"
    _assert_backup_disk_config(disks[disk.name])
    assert disks[disk.name]["metadata_path"] == disk.path
    command_args = args["command_args"]
    assert "object_storage" in command_args
    assert BACKUP_DISK_NAME in command_args
    shadow_path = "shadow/20260101T000000/store/abc/abcdef/"
    target_path = (
        shadow_path if modern_copy else os.path.dirname(shadow_path.rstrip("/"))
    )
    assert command_args[command_args.index(shadow_path) + 1] == target_path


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

    with disk_manager:
        _assert_backup_disk_config(_disk_configs(disk_manager)[SOURCE_DISK_NAME])


@pytest.mark.parametrize(
    "version,copied,method,token,error",
    [
        ("23.8", False, "profile", None, None),
        ("23.8", False, "profile", "token", "session_token"),
        ("24.3", True, "inherited", "token", "session_token"),
        ("24.8", True, "inherited", "token", None),
        ("24.8", False, "profile", None, "same endpoint"),
        ("25.1", False, "profile", "token", None),
        ("25.1", True, "profile", "token", None),
        ("25.1", False, "static", None, None),
        ("25.1", True, "static", None, None),
    ],
)
def test_restore_source_credentials(version, copied, method, token, error, aws_profile):
    """Check both owners before downloads and keep the live disk credentials intact."""
    # pylint: disable=protected-access
    current = _make_linked_part("all_2_2_0")
    current.raw_metadata.link = None
    manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        ["object_storage"],
        copied,
        parts=[current, _make_linked_part()],
    )
    manager._ch_ctl.ch_version_ge.side_effect = lambda minimum: version >= minimum  # type: ignore[attr-defined]
    live = manager._ch_config.config["storage_configuration"]["disks"]["object_storage"]
    live.update(session_token="live", use_environment_credentials="true")
    live["server_side_encryption_customer_key_base64"] = "disk-key"
    expected = live.copy()
    cloud = manager._config["restore"]["cloud_storage"]
    cloud["decryption_staging"]["aws_config_file"] = "/unused"
    if method == "static":
        cloud["source"].update(
            access_key_id="source", secret_access_key="source-secret"
        )
    elif method == "inherited":
        storage = manager._config["storage"]
        keys = storage["credentials"]
        del keys["access_key_id"], keys["secret_access_key"]
        keys["aws_config_file"] = aws_profile("source", token)
        validate_aws_config(storage)
    else:
        cloud["source"]["aws_config_file"] = aws_profile("source", token)

    if error:
        with pytest.raises(ConfigurationError, match=error), manager:
            pass
        manager._backup_layout.download_cloud_storage_metadata.assert_not_called()  # type: ignore[attr-defined]
        return
    with manager:
        disks = _disk_configs(manager)
        assert expected.items() <= disks.pop("object_storage").items()
        assert set(disks) == {SOURCE_DISK_NAME, LINKED_BACKUP_DISK_NAME}
        assert disks[SOURCE_DISK_NAME].get(
            "server_side_encryption_customer_key_base64"
        ) == (None if copied else "disk-key")
        assert (
            "server_side_encryption_customer_key_base64"
            not in disks[LINKED_BACKUP_DISK_NAME]
        )
        for disk in disks.values():
            assert disk["access_key_id"] == "source"
            assert disk["secret_access_key"] == "source-secret"
            assert disk.get("session_token") == token
            assert "use_environment_credentials" not in disk
            assert "aws_config_file" not in disk
            assert disk.get("s3_allow_native_copy") == (
                "false" if version == "25.1" else None
            )


@pytest.mark.parametrize(
    "version,profile,explicit_source,fail",
    [
        ("24.8", False, False, False),
        ("24.8", False, True, False),
        ("24.8", True, False, True),
        ("25.1", False, False, False),
        ("25.1", True, True, False),
    ],
)
def test_restore_staging_credentials(
    aws_profile, version, profile, explicit_source, fail
):
    """Check all utility credentials before writing plaintext or restoring tables."""
    # pylint: disable=protected-access
    manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], True
    )
    manager._ch_ctl.ch_version_ge.side_effect = lambda minimum: version >= minimum  # type: ignore[attr-defined]
    manager._config["encryption"]["key"] = "a" * 32
    manager._backup_meta.cloud_storage.data_encryption = build_data_encryption_identity(
        manager._config["encryption"]
    )
    cloud = manager._config["restore"]["cloud_storage"]
    if explicit_source:
        cloud["source"].update(access_key_id="encrypted", secret_access_key="key")
    staging = cloud["decryption_staging"]
    staging["bucket"] = "stage"
    if profile:
        staging["aws_config_file"] = aws_profile("stage", "token")
    else:
        staging.update(access_key_id="stage", secret_access_key="stage-secret")
    with unittest.mock.patch(
        "ch_backup.clickhouse.disks.CloudStorageDecryption"
    ) as decrypt:
        if fail:
            with pytest.raises(ConfigurationError, match="same endpoint"), manager:
                pass
            decrypt.assert_not_called()
            return
        with manager:
            source = _disk_configs(manager)[SOURCE_DISK_NAME]
        location = decrypt.return_value.decrypt.call_args.args[3]
        assert location.source_storage["credentials"]["access_key_id"] == (
            "encrypted" if explicit_source else "BackupAccessKey"
        )
        keys = location.staging_storage["credentials"]
        assert keys.get("aws_config_file") == staging["aws_config_file"]
        assert source["access_key_id"] == "stage"
        assert source.get("session_token") == ("token" if profile else None)
        assert source.get("s3_allow_native_copy") == (
            "false" if version == "25.1" else None
        )
        assert source["endpoint"].startswith("https://localhost/stage/")
    decrypt.return_value.cleanup.assert_called_once()


@pytest.mark.parametrize("wait_fails", [False, True])
def test_restore_failure_cleans_decryption_staging(wait_fails):
    """Remove local metadata only after the remaining writers finish."""
    # pylint: disable=protected-access
    disk_manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG,
        cloud_storage_disks=["object_storage"],
        data_copied=True,
        source_bucket=None,
    )
    decryption = unittest.mock.MagicMock()
    with (
        unittest.mock.patch.object(disk_manager._backup_layout, "wait") as wait,
        pytest.raises(RuntimeError, match="restore failed"),
        disk_manager,
    ):
        disk_manager._decryption = decryption
        path = Path(_disk_configs(disk_manager)[SOURCE_DISK_NAME]["metadata_path"])
        (path / "part").touch()
        wait.side_effect = (
            OSError("wait failed")
            if wait_fails
            else lambda **_: (path / "part").unlink()
        )
        raise RuntimeError("restore failed")
    wait.assert_called_with(keep_going=True)
    assert path.exists() == wait_fails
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

    with disk_manager:
        disks = _disk_configs(disk_manager)
    assert_equal(
        disks[LINKED_BACKUP_DISK_NAME]["endpoint"],
        f"https://minio:9000/backup-bucket/ch_backup/{LINKED_BACKUP_NAME}"
        "/cloud_storage/object_storage/",
    )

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
def test_restore_copies_a_deduplicated_part_from_its_own_backup(
    part, tmp_path, aws_profile, messages
):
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
    # pylint: disable=protected-access
    disk_manager._ch_ctl.get_disks.return_value = {target_disk.name: target_disk}  # type: ignore[attr-defined]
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

    context = RestoreContext(
        {
            "restore_context_path": str(tmp_path / "restore.json"),
            "restore_context_sync_threshold_ops": 100,
        }
    )
    context.set_cloud_restore_mode(False)
    profile = Path(aws_profile("first", "first-token", expires=True))
    response = profile.with_suffix(".json")
    disk_manager._config["restore"]["cloud_storage"]["source"]["aws_config_file"] = str(
        profile
    )
    with (
        disk_manager,
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy"
        ) as copy_command,
    ):
        command = disk_manager._prepare_copy_command(
            disk_manager._backup_meta, table, part, context
        )
        profile.unlink()
        for key in ("first", "second"):
            if key == "second":
                response.write_bytes(response.read_bytes().replace(b"first", b"second"))
            command()
            _, from_disk, from_path, _, _, _, xml = copy_command.call_args.args
            disks = xmltodict.parse(xml)["clickhouse"]["storage_configuration"]["disks"]
            assert set(disks) == {LINKED_BACKUP_DISK_NAME, target_disk.name}
            assert disks[from_disk]["access_key_id"] == key
            assert disks[from_disk]["secret_access_key"] == key + "-secret"
            assert disks[from_disk]["session_token"] == key + "-token"

        response.write_bytes(b"invalid-secret")
        with pytest.raises(
            CredentialRetrievalError, match="credential_process failed"
        ) as error:
            command()
        assert copy_command.call_count == 2
        assert "invalid-secret" not in str(error.value)
        assert "invalid-secret" not in str(messages)

    assert_equal(from_disk, LINKED_BACKUP_DISK_NAME)
    assert_equal(from_path, f"shadow/{LINKED_BACKUP_NAME}/store/abc/abcdef/all_1_1_0/")


@pytest.fixture(name="part_copy")
def fixture_part_copy(tmp_path):
    part = _make_linked_part(name="all_1_1_0_2", link_part_name="all_1_1_0")
    manager = _make_temporary_disks(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], parts=[part]
    )
    target_disk = Disk("object_storage", str(tmp_path / "target"), "s3")
    # pylint: disable=protected-access
    manager._ch_ctl.get_disks.return_value = {target_disk.name: target_disk}  # type: ignore[attr-defined]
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
    detached = Path(target_disk.path) / "store/abc/abcdef/detached"
    detached.mkdir(parents=True)
    (detached / "all_2_2_0").mkdir()
    manager._ch_ctl.get_detached_part_path.side_effect = (  # type: ignore[attr-defined]
        lambda _table, _disk, name: str(detached / name)
    )
    with manager:
        source_disk = manager._ch_availible_disks[LINKED_BACKUP_DISK_NAME]
        source = (
            Path(source_disk.path)
            / "shadow"
            / LINKED_BACKUP_NAME
            / "store/abc/abcdef"
            / part.deduplicated_part_name
        )
        source.mkdir(parents=True)
        (source / "id.bin").write_text("complete part")
        yield manager, table, part, source, detached


def _remove_objects(_ctl, disk, path, _tag, xml):
    """Remove only objects on the target disk."""
    disks = xmltodict.parse(xml)["clickhouse"]["storage_configuration"]["disks"]
    assert list(disks) == [disk]
    assert "request_timeout_ms" not in disks[disk]
    shutil.rmtree(Path(disks[disk]["metadata_path"]) / path)


@pytest.mark.parametrize(
    "version,inplace,ownership",
    [
        ("23.3", False, "owned"),
        ("23.3", True, "unowned"),
        ("24.7", False, "owned"),
        ("24.7", True, "unowned"),
        ("24.7", False, "legacy"),
        ("24.7", False, "missing"),
    ],
)
def test_restore_replaces_incomplete_part_without_nesting(
    part_copy, tmp_path, version, inplace, ownership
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
    config: dict = {
        "restore_context_path": str(tmp_path / "restore.json"),
        "restore_context_sync_threshold_ops": 1,
    }
    context = RestoreContext(config)
    if ownership != "missing":
        context.set_cloud_restore_mode(inplace)
        if ownership in ("owned", "legacy"):
            context.change_part_state(PartState.COPYING, part)
            context.dump_state()
        if ownership == "legacy":
            state = json.loads(
                Path(config["restore_context_path"]).read_text(encoding="utf-8")
            )
            del state["use_inplace_cloud_restore"]
            Path(config["restore_context_path"]).write_text(
                json.dumps(state), encoding="utf-8"
            )
    context = RestoreContext(config)
    context.set_cloud_restore_mode(inplace)

    # pylint: disable=too-many-positional-arguments
    def copy_objects(_ctl, _from_disk, _from_path, to_disk, to_path, _tag, _xml):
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
            "ch_backup.clickhouse.disks._ch_disks_remove", side_effect=_remove_objects
        ) as remove,
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy", side_effect=copy_objects
        ) as copy_command,
        unittest.mock.patch("ch_backup.clickhouse.disks._exec", side_effect=os_copy),
    ):
        manager.copy_parts(
            manager._backup_meta,
            [(table, part)],
            1,
            False,
            unittest.mock.Mock(),
            restore_context=context,
        )

    assert (target / "id.bin").read_text() == "complete part"
    assert sorted(path.name for path in target.iterdir()) == ["id.bin"]
    assert (detached / "all_2_2_0").is_dir()
    assert (source / "id.bin").read_text() == "complete part"
    assert remove.call_count == (1 if ownership == "owned" and not inplace else 0)
    assert copy_command.call_count == (0 if inplace else 1)


@pytest.mark.parametrize("owned", [False, True])
def test_restore_does_not_copy_or_mark_downloaded_when_cleanup_fails(
    part_copy, tmp_path, owned
):
    manager, table, part, _, detached = part_copy
    (detached / part.name).mkdir()
    config = {
        "restore_context_path": str(tmp_path / "restore.json"),
        "restore_context_sync_threshold_ops": 1,
    }
    context = RestoreContext(config)
    context.set_cloud_restore_mode(False)
    if owned:
        context.change_part_state(PartState.COPYING, part)
        context.dump_state()
    callback = unittest.mock.Mock()
    with (
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_remove",
            side_effect=ClickHouseDisksException("cleanup failed"),
        ),
        unittest.mock.patch(
            "ch_backup.clickhouse.disks.shutil.rmtree",
            side_effect=ClickHouseDisksException("cleanup failed"),
        ),
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy"
        ) as copy_command,
    ):
        # pylint: disable=protected-access
        with pytest.raises(ClickHouseDisksException, match="cleanup failed"):
            manager.copy_parts(
                manager._backup_meta,
                [(table, part)],
                1,
                False,
                callback,
                restore_context=context,
            )

    copy_command.assert_not_called()
    callback.assert_not_called()
    assert RestoreContext(config).owns_cloud_part(part) is owned


@pytest.mark.parametrize("inplace", [False, True])
# pylint: disable=protected-access,too-many-locals,too-many-statements
def test_restore_keeps_copy_ownership_until_attach_succeeds(
    part_copy, tmp_path, inplace
):
    manager, table, part, source, detached = part_copy
    manager._use_local_copy = inplace
    manager._backup_meta.cloud_storage.disks = [part.disk_name]
    manager._ch_ctl.get_table.return_value = table
    target = detached / part.name
    config = _make_backup_storage_config()
    config["backup"]["restore_context_path"] = str(tmp_path / "restore-state.json")
    config["multiprocessing"]["cloud_storage_restore_workers"] = 1
    context = BackupContext(config)  # type: ignore[arg-type]
    context.restore_context.set_cloud_restore_mode(inplace)
    context.ch_ctl = manager._ch_ctl
    context.backup_meta = manager._backup_meta
    context.backup_layout = unittest.mock.Mock()
    table_meta = TableMetadata(part.database, part.table, "MergeTree", None)
    table_meta.add_part(part)

    def copy_objects(*_args):
        """Copy the part into detached."""
        shutil.copytree(source, target)

    def attach(_table, _name, query_id):
        """Fail before sending the first request and interrupt after the second."""
        assert RestoreContext(config["backup"]).pending_attach(part) == query_id
        if manager._ch_ctl.attach_part.call_count == 1:
            raise ClickhouseConnectTimeout("injected ATTACH failure")
        target.rename(tmp_path / "active-part")
        raise SystemExit("interrupted after ATTACH")

    manager._ch_ctl.attach_part.side_effect = attach
    with (
        unittest.mock.patch.object(manager, "_copy_dir", side_effect=copy_objects),
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_remove", side_effect=_remove_objects
        ) as remove,
    ):
        TableBackup._restore_data(context, [table_meta], manager, False, False)
        assert context.restore_context.has_failed_parts()
        assert (target / "id.bin").read_text() == "complete part"

        context.restore_context = RestoreContext(config["backup"])
        assert context.restore_context.owns_cloud_part(part) is (not inplace)
        with pytest.raises(SystemExit, match="interrupted after ATTACH"):
            TableBackup._restore_data(context, [table_meta], manager, False, False)

        context.restore_context = RestoreContext(config["backup"])
        query_id = manager._ch_ctl.attach_part.call_args.args[2]
        manager._ch_ctl.attach_succeeded.return_value = True
        TableBackup._restore_data(context, [table_meta], manager, False, False)

    manager._ch_ctl.attach_succeeded.assert_called_once_with(query_id)
    assert remove.call_count == (0 if inplace else 1)
    assert manager._ch_ctl.attach_part.call_count == 2
    assert context.restore_context.part_restored(part)
    assert not context.restore_context.has_failed_parts()
    assert (tmp_path / "active-part/id.bin").read_text() == "complete part"
    assert (source / "id.bin").read_text() == "complete part"


@pytest.mark.parametrize("checkpoint_fails", [False, True])
def test_restore_checkpoints_all_clean_destinations_before_copying(
    part_copy, tmp_path, checkpoint_fails
):
    manager, table, first, _, detached = part_copy
    parts = [first, _make_linked_part(name="all_3_3_0")]
    config = {
        "restore_context_path": str(tmp_path / "restore.json"),
        "restore_context_sync_threshold_ops": 1,
    }
    context = RestoreContext(config)
    context.set_cloud_restore_mode(False)
    for part in parts:
        (detached / part.name).mkdir()
        # Looking up a new part creates NOT_DOWNLOADED, which proves nothing.
        assert not context.part_restored(part)
        assert not context.owns_cloud_part(part)

    def copy_objects(*_args):
        assert all(not (detached / part.name).exists() for part in parts)
        saved = RestoreContext(config)
        assert all(saved.owns_cloud_part(part) for part in parts)

    with (
        unittest.mock.patch(
            "ch_backup.clickhouse.disks._ch_disks_copy", side_effect=copy_objects
        ) as copy_command,
        unittest.mock.patch.object(
            context, "dump_state", wraps=context.dump_state
        ) as checkpoint,
    ):
        expectation: AbstractContextManager = nullcontext()
        if checkpoint_fails:
            checkpoint.side_effect = OSError("checkpoint failed")
            expectation = pytest.raises(OSError, match="checkpoint failed")
        with expectation:
            # pylint: disable=protected-access
            manager.copy_parts(
                manager._backup_meta,
                [(table, part) for part in parts],
                2,
                False,
                unittest.mock.Mock(),
                restore_context=context,
            )
    assert copy_command.call_count == (0 if checkpoint_fails else len(parts))
    checkpoint.assert_called_once()


@pytest.mark.parametrize("modern_cli", [False, True])
def test_remove_part_uses_disk_and_version_specific_cli(modern_cli):
    ch_ctl = unittest.mock.Mock()
    ch_ctl.ch_version_ge.return_value = modern_cli
    with unittest.mock.patch("ch_backup.clickhouse.disks._exec") as execute:
        _ch_disks_remove(
            ch_ctl, "s3", "store/table/detached/all_1_1_0/", "part", b"<config/>"
        )

    common_args = ["--config", CH_DISK_CONFIG_PATH, "--disk", "s3"]
    path = "store/table/detached/all_1_1_0/"
    execute.assert_called_once_with(
        "part",
        exe="/usr/bin/clickhouse-disks",
        common_args=common_args,
        command="remove",
        command_args=["--recursive", path] if modern_cli else [path],
        query=modern_cli,
        config_xml=b"<config/>",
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

    with pytest.raises(ClickHouseDisksException, match=LINKED_BACKUP_NAME):
        with disk_manager:
            pass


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
    live = context.ch_config.config["storage_configuration"]["disks"]["object_storage"]
    live["server_side_encryption_customer_key_base64"] = "disk-key"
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
        with unittest.mock.patch(
            "ch_backup.clickhouse.disks.CloudStorageDecryption"
        ) as decrypt:
            with pytest.raises(ClickHouseDisksException, match="endpoint"):
                with disk_manager:
                    pass
        decrypt.assert_not_called()
        layout.download_cloud_storage_metadata.assert_not_called()
        return

    with disk_manager:
        disks = _disk_configs(disk_manager)
    assert (
        "server_side_encryption_customer_key_base64"
        not in disks[LINKED_BACKUP_DISK_NAME]
    )
    if has_current_parts:
        assert (
            "server_side_encryption_customer_key_base64" not in disks[SOURCE_DISK_NAME]
        )
        assert disks[SOURCE_DISK_NAME]["endpoint"] == (
            f"{override or 'https://localhost'}/current-bucket/copies/current/"
        )
    else:
        assert SOURCE_DISK_NAME not in disks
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
    "mismatch", ["owner", "configured_key", "staging", "source_overlap", "substitution"]
)
def test_restore_validates_owners_before_creating_disks(mismatch):
    """Isolate shared roots and reject unsafe sources before creating disks."""
    # pylint: disable=protected-access
    parts = [_make_linked_part(), _make_linked_part(name="all_2_2_0")]
    parts[0].raw_metadata.link = "another-owner"
    parts[1].raw_metadata.link = "another_owner"
    if mismatch == "substitution":
        parts[1].raw_metadata.link = (
            "${storage_configuration.disks.object_storage.secret_access_key}"
        )
    context = _make_temporary_context(
        BACKUP_DISK_CLICKHOUSE_CONFIG, ["object_storage"], True, parts
    )
    context.config_root["encryption"]["key"] = "a" * 32
    encryption = build_data_encryption_identity(context.config_root["encryption"])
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
            "path": "ch_backup/another-owner/cloud_storage/object_storage_decrypted",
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
        unittest.mock.patch.object(
            manager, "_create_temporary_disk", wraps=manager._create_temporary_disk
        ) as create,
        unittest.mock.patch(
            "ch_backup.clickhouse.disks.CloudStorageDecryption"
        ) as decrypt,
    ):
        if mismatch == "staging":
            with manager:
                disks = _disk_configs(manager)
            assert create.call_count == 2
            disks.pop("object_storage")
            assert len({disk["metadata_path"] for disk in disks.values()}) == 2
            locations = [
                call.args[3] for call in decrypt.return_value.decrypt.call_args_list
            ]
            assert len({location.staging_path for location in locations}) == 2
            for location in locations:
                assert location.staging_path.startswith("shared-staging/")
                assert any(
                    location.staging_path in disk["endpoint"] for disk in disks.values()
                )
            assert decrypt.return_value.rewrite_metadata.call_count == 2
            decrypt.return_value.cleanup.assert_called_once()
        else:
            with pytest.raises(
                (ConfigurationError, ClickHouseDisksException),
                match="encryption|staging|Invalid S3",
            ):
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
    with pytest.raises(ClickHouseDisksException, match="endpoint"):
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
