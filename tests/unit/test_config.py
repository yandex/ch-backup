"""
Unit tests for config module.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from ch_backup.backup.copy_deduplication import copy_deduplication_cutoff
from ch_backup.ch_backup import ClickhouseBackup
from ch_backup.config import Config, as_datetime
from ch_backup.exceptions import ConfigurationError


@pytest.mark.parametrize(
    "name,value",
    [
        ("encryption_queue_size", 0),
        ("filesystem_queue_size", -1),
        ("filesystem_queue_size", True),
        ("decrypt_threads", 0),
        ("decrypt_threads", 1.5),
        ("download_range_size", -1),
        ("download_range_size", "32 MiB"),
        ("direct_chunks", "true"),
        ("direct_write", 1),
    ],
)
def test_restore_pipeline_options_rejected_before_context(tmp_path, name, value):
    """Reject unsafe pipeline limits before any restore can change live tables."""
    path = tmp_path / "config.yaml"
    path.write_text("")
    config = Config(str(path))
    config["restore"]["local_data"][name] = value
    with (
        patch("ch_backup.ch_backup.BackupContext") as context,
        pytest.raises(ConfigurationError, match=f"restore.local_data.{name}"),
    ):
        ClickhouseBackup(config)
    context.assert_not_called()


@pytest.mark.parametrize(
    "value",
    [
        None,
        False,
        "false",
        7,
        [],
        {"months": 1},
        {"days": -1},
        {"days": True},
        {"days": "7"},
        {"days": float("inf")},
        {"seconds": float("nan")},
        {"days": 10**1000},
        {"days": 999999999},
    ],
)
def test_invalid_copy_deduplication_window(value):
    with pytest.raises(ConfigurationError, match="copy.deduplication_age_limit"):
        copy_deduplication_cutoff(
            {"deduplication_age_limit": value},
            datetime(2026, 10, 22, tzinfo=timezone.utc),
        )


@pytest.mark.parametrize(
    "value,age",
    [
        ({}, None),
        ({"days": 0}, None),
        ({"days": 7}, timedelta(days=7)),
        ({"hours": 1.5, "seconds": 2}, timedelta(hours=1.5, seconds=2)),
    ],
)
def test_copy_deduplication_window(value, age):
    now = datetime(2026, 10, 22, tzinfo=timezone.utc)
    expected = now - age if age is not None else None
    assert (
        copy_deduplication_cutoff({"deduplication_age_limit": value}, now) == expected
    )


def test_copy_window_config_precedence(tmp_path):
    main = tmp_path / "main.yaml"
    target = tmp_path / "target.yaml"
    main.write_text("copy:\n  deduplication_age_limit: {days: 7}\n")
    target.write_text("copy:\n  deduplication_age_limit: {days: 30}\n")
    config = Config(str(main))
    derived = config.derive(
        str(target), {"copy": {"deduplication_age_limit": {"days": 90}}}
    )
    assert config["copy"]["deduplication_age_limit"] == {"days": 7}
    assert derived["copy"]["deduplication_age_limit"] == {"days": 90}
    assert config.derive(str(target))["copy"]["deduplication_age_limit"] == {"days": 30}


def test_as_datetime():
    assert as_datetime(None) is None
    for value in [
        "2026-10-14T00:00:00Z",
        "2026-10-14T03:00:00+03:00",
        "2026-10-13T19:00:00-05:00",
        datetime(2026, 10, 14, 3, tzinfo=timezone(timedelta(hours=3))),
    ]:
        parsed = as_datetime(value)
        assert parsed == datetime(2026, 10, 14, tzinfo=timezone.utc), value
        assert parsed.tzinfo is timezone.utc

    for value in [
        "not-a-timestamp",
        "2026-02-30T00:00:00Z",
        "2026-10-14T00:00:00",
        "2026-10-14",
        datetime(2026, 10, 14),
        date(2026, 10, 14),
        "",
        123,
        False,
        [],
    ]:
        with pytest.raises(ValueError, match="ISO 8601 timestamp with a timezone"):
            as_datetime(value)


def test_derive(tmp_path: Path) -> None:
    main_config = tmp_path / "main.yaml"
    main_config.write_text(
        """
storage:
    credentials:
        endpoint_url: https://s3.test
        bucket: backups
backup:
    path_root: ch_backup
encryption:
    key: secret
"""
    )
    target_config = tmp_path / "target.yaml"
    target_config.write_text(
        """
storage:
    credentials:
        bucket: backups-copy
"""
    )
    config = Config(str(main_config))

    derived = config.derive(
        str(target_config), {"backup": {"path_root": "ch_backup_copy"}}
    )

    assert derived["storage"]["credentials"] == {
        "endpoint_url": "https://s3.test",
        "access_key_id": None,
        "secret_access_key": None,
        "aws_config_file": None,
        "bucket": "backups-copy",
    }
    assert derived["backup"]["path_root"] == "ch_backup_copy"
    assert derived["encryption"]["key"] == "secret"
    # The original config is not changed.
    assert config["storage"]["credentials"]["bucket"] == "backups"
    assert config["backup"]["path_root"] == "ch_backup"


STATIC_KEYS = {"access_key_id": "id", "secret_access_key": "key"}
CLOUD_SECTIONS = [
    ("copy", "source"),
    ("copy", "target"),
    ("restore", "source"),
    ("restore", "decryption_staging"),
]


@pytest.mark.parametrize("operation,section", CLOUD_SECTIONS)
def test_derive_cloud_credentials(operation, section, tmp_path):
    """Replace the inherited method while preserving the bucket."""
    config = Config("/dev/null")
    original = config[operation]["cloud_storage"][section]
    original.update(STATIC_KEYS)
    if "bucket" in original:
        original["bucket"] = "payload"

    profile = {"aws_config_file": "new.aws"}
    overrides = {operation: {"cloud_storage": {section: profile}}}
    derived = config.derive(patch=overrides)
    assert derived[operation]["cloud_storage"][section] == dict(
        original, **profile, access_key_id=None, secret_access_key=None
    )
    restored = derived.derive(
        patch={operation: {"cloud_storage": {section: STATIC_KEYS}}}
    )
    assert restored[operation]["cloud_storage"][section] == original
    config.merge(overrides)
    assert config[operation] == derived[operation]

    target = tmp_path / "target.yaml"
    target.write_text(
        f"{operation}:\n  cloud_storage:\n    {section}: {{access_key_id: old, secret_access_key: secret}}"
    )
    override = {operation: {"cloud_storage": {section: {"access_key_id": "new"}}}}
    with pytest.raises(ConfigurationError, match="must be set together"):
        ClickhouseBackup(config.derive(str(target), override))


@pytest.mark.parametrize("operation,section", CLOUD_SECTIONS)
@pytest.mark.parametrize(
    "credentials,error",
    [
        (dict(STATIC_KEYS, aws_config_file="file"), "mutually exclusive"),
        ({"access_key_id": "key"}, "must be set together"),
        ({"secret_access_key": "secret"}, "must be set together"),
        ({"aws_config_file": False}, "path string"),
        ({"access_key_id": False}, "must be strings"),
    ],
)
def test_invalid_cloud_credentials(operation, section, credentials, error):
    """Reject ambiguous credentials before contacting ClickHouse or S3."""
    config = Config("/dev/null")
    config[operation]["cloud_storage"][section].update(STATIC_KEYS)
    config.merge({operation: {"cloud_storage": {section: credentials}}})
    with pytest.raises(ConfigurationError, match=error):
        ClickhouseBackup(config)


def test_derive_without_changes(tmp_path: Path) -> None:
    main_config = tmp_path / "main.yaml"
    main_config.write_text("backup:\n    path_root: ch_backup\n")
    config = Config(str(main_config))

    derived = config.derive()
    derived["backup"]["path_root"] = "changed"

    assert config["backup"]["path_root"] == "ch_backup"


@pytest.mark.parametrize(
    "key,value",
    [
        ("deduplication_age_limit", {"days": -1}),
        ("server_side_copy_mode", None),
        ("server_side_copy_mode", "enabled"),
    ],
)
def test_invalid_copy_config_rejected_before_context_or_locks(tmp_path, key, value):
    path = tmp_path / "config.yaml"
    path.write_text("")
    config = Config(str(path))
    backup = ClickhouseBackup(config)
    invalid = config.derive(patch={"copy": {key: value}})
    with (
        patch("ch_backup.ch_backup.BackupContext") as context,
        patch("ch_backup.ch_backup.BackupLayout") as layout,
        patch("ch_backup.ch_backup.storage_locks") as locks,
    ):
        with pytest.raises(ConfigurationError, match=f"copy.{key}"):
            ClickhouseBackup(invalid)
        with pytest.raises(ConfigurationError, match=f"copy.{key}"):
            backup.reload_config(invalid)
        with pytest.raises(ConfigurationError, match=f"copy.{key}"):
            backup.copy(invalid, ["new"])
        context.assert_not_called()
        layout.assert_not_called()
        locks.assert_not_called()
        assert backup.config is config
