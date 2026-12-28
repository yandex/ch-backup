import copy
from unittest.mock import MagicMock, call, patch

import pytest

from ch_backup.backup.cloud_storage_decryption import (
    CloudStorageDecryption,
    resolve_decryption_staging,
    resolve_restore_decryption_locations,
)
from ch_backup.backup.metadata import BackupMetadata
from ch_backup.config import DEFAULT_CONFIG
from ch_backup.encryption import build_data_encryption_identity
from ch_backup.exceptions import ConfigurationError
from ch_backup.storage.object_copy import make_storage_config
from tests.unit.test_backup_copy import _object_storage_metadata


def test_decryption_keep_going_and_drain() -> None:
    # pylint: disable=protected-access
    with patch(
        "ch_backup.backup.cloud_storage_decryption.StorageLoader"
    ) as loader_class:
        decryption = CloudStorageDecryption(DEFAULT_CONFIG, MagicMock())
        loader = loader_class.return_value

        def fail_async(_entry, *, on_error, **_kwargs):
            on_error(RuntimeError("failed"))

        loader.copy_object.side_effect = fail_async
        decryption._decrypt_entries({"object": MagicMock()}, "s3", keep_going=True)
        loader.wait.assert_called_once_with(keep_going=True)

        loader.reset_mock()
        loader.copy_object.side_effect = [None, RuntimeError("submission failed")]
        with pytest.raises(RuntimeError, match="submission failed"):
            decryption._decrypt_entries(
                {"first": MagicMock(), "second": MagicMock()},
                "s3",
                keep_going=False,
            )
        assert loader.wait.call_args_list == [call(keep_going=True)]


@pytest.mark.parametrize(
    "staging_path", ["copies", "copies/backup", "copies/backup/plaintext"]
)
def test_decryption_staging_rejects_overlapping_prefix(staging_path: str) -> None:
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["restore"]["cloud_storage"]["decryption_staging"]["path"] = staging_path
    source = make_storage_config(
        config["storage"], "https://s3.example", "bucket", "access", "secret"
    )
    disk = {
        "endpoint": "https://s3.example/bucket/copies/backup/",
        "access_key_id": "access",
        "secret_access_key": "secret",
    }

    with pytest.raises(ConfigurationError, match="must not overlap"):
        resolve_decryption_staging(config, source, "copies/backup", disk)


@pytest.mark.parametrize(
    "staging, message",
    [
        ({"access_key_id": "access"}, "must be set together"),
        ({"secret_access_key": "secret"}, "must be set together"),
        ({"bucket": "other"}, "credentials are required"),
    ],
)
def test_decryption_staging_validates_credentials(staging: dict, message: str) -> None:
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["restore"]["cloud_storage"]["decryption_staging"].update(staging)
    source = make_storage_config(
        config["storage"], "https://s3.example", "bucket", "access", "secret"
    )
    disk = {
        "endpoint": "https://s3.example/bucket/source/",
        "access_key_id": "access",
        "secret_access_key": "secret",
    }

    with pytest.raises(ConfigurationError, match=message):
        resolve_decryption_staging(config, source, "source", disk)


def test_aws_default_endpoint_cannot_hide_staging_source_overlap():
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["restore"]["cloud_storage"]["decryption_staging"]["path"] = "copies/backup"
    source = make_storage_config(config["storage"], None, "bucket", "access", "secret")
    disk = {
        "endpoint": "https://s3.amazonaws.com/bucket/data/",
        "access_key_id": "access",
        "secret_access_key": "secret",
    }
    with pytest.raises(ConfigurationError, match="must not overlap"):
        resolve_decryption_staging(config, source, "copies/backup", disk)


@pytest.mark.parametrize(
    "location,allowed,expected_key",
    [
        (None, None, "backup"),
        ("https://s3.example/backups", None, "backup"),
        ("https://S3.EXAMPLE:443/backups", "copies/", "backup"),
        ("https://s3.example/backups", "copies/export", "backup"),
        ("https://s3.example/backups", "copies/exp", None),
        ("https://s3.example/backups", "copies/export/child", None),
        ("https://s3.example/backups", "/", None),
        ("http://s3.example:443/backups", None, "disk"),
        ("https://s3.example:444/backups", None, "disk"),
        ("https://s3.example/external", "other", "disk"),
        ("https://other.example/backups", "other", "disk"),
    ],
)
@pytest.mark.parametrize("override", [False, True])
def test_decryption_credentials(location, allowed, expected_key, override, aws_profile):
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["restore"]["cloud_storage"]["allowed_backup_prefix"] = allowed
    profile = aws_profile("source") if override else None
    if profile:
        cloud = config["restore"]["cloud_storage"]
        cloud["source"]["aws_config_file"] = profile
        cloud["decryption_staging"].update(access_key_id="stage", secret_access_key="k")
    endpoint = "https://s3.example/" if location else None
    config["storage"] = make_storage_config(
        config["storage"], endpoint, "backups", "backup", "secret"
    )
    config["encryption"]["key"] = "a" * 32
    owner = BackupMetadata("export", "2", "26.3", "%Y-%m-%d")
    owner.cloud_storage.data_encryption = build_data_encryption_identity(
        config["encryption"]
    )
    disk = {
        "endpoint": "https://s3.example/live/data",
        "access_key_id": "disk",
        "secret_access_key": "secret",
    }
    layout = MagicMock()
    layout.get_cloud_storage_data_path.return_value = "copies/export"
    owner.cloud_storage.data_copied = location is None
    source = dict(disk, endpoint=f"{location}/copies/export/") if location else {}
    disks = [(owner, "s3", source, disk)]
    if expected_key is None:
        with pytest.raises(ConfigurationError, match="allowed_backup_prefix"):
            resolve_restore_decryption_locations(config, layout, owner, disks)
        return
    locations = resolve_restore_decryption_locations(config, layout, owner, disks)
    result = locations[owner.name, "s3"]
    if location is None:
        assert result.source_storage["credentials"]["endpoint_url"] is None
    if profile:
        assert result.source_storage["_aws_config"].path == profile
        assert "_aws_config" not in result.staging_storage
        expected_key = None
    assert result.source_storage["credentials"]["access_key_id"] == expected_key
    assert result.source_path == result.staging_path == "copies/export"
    assert result.staging_storage["credentials"]["bucket"] == "live"
    stage_key = "stage" if override else "disk"
    assert result.staging_storage["credentials"]["access_key_id"] == stage_key


@pytest.mark.parametrize("mode", ["unique", "shared", "configured"])
def test_decryption_separates_owners_and_disks_and_cleans_only_allocations(mode):
    """Equal relative keys must coexist; cleanup must leave the staging root's other data."""
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["encryption"]["key"] = "a" * 32
    root = "restore-temp" if mode == "configured" else None
    config["restore"]["cloud_storage"]["decryption_staging"]["path"] = root
    sources = []
    for name, disk_name in [
        ("owner/a", "s3"),
        ("owner_a", "s3"),
        ("owner/a", "s3-other"),
    ]:
        owner = BackupMetadata(name, "2", "26.3", "%Y-%m-%d")
        owner.cloud_storage.data_encryption = build_data_encryption_identity(
            config["encryption"]
        )
        source_path = "same" if mode == "shared" else f"{name}/{disk_name}"
        sources.append(
            (
                owner,
                disk_name,
                {"endpoint": f"https://s3.example/staging/{source_path}/"},
                {
                    "endpoint": "https://s3.example/staging/data/",
                    "access_key_id": disk_name,
                    "secret_access_key": "secret",
                },
            )
        )
    locations = resolve_restore_decryption_locations(
        config, MagicMock(), sources[0][0], sources
    )
    assert len({location.staging_path for location in locations.values()}) == 3
    assert locations == resolve_restore_decryption_locations(
        config, MagicMock(), sources[0][0], sources
    )
    for location in locations.values():
        if mode == "unique":
            assert location.staging_path == location.source_path + "_decrypted"
        else:
            assert location.staging_path.startswith((root or "same_decrypted") + "/")

    objects = {f"{root or 'same_decrypted'}/unrelated": b"keep"}
    untouched = dict(objects)
    layout = MagicMock()
    layout.list_restore_metadata_archives.return_value = ["archive"]
    layout.read_cloud_storage_metadata_archive.return_value = [
        ("all_1_1_0/data.bin", _object_storage_metadata(("object", 1)))
    ]
    engine = MagicMock()
    engine.list_dir.side_effect = lambda prefix, **_: [
        key for key in objects if key.startswith(prefix + "/")
    ]
    engine.delete_files.side_effect = lambda keys: [objects.pop(key) for key in keys]
    with (
        patch("ch_backup.backup.cloud_storage_decryption.StorageLoader") as loader,
        patch(
            "ch_backup.backup.cloud_storage_decryption.get_storage_engine",
            return_value=engine,
        ) as engines,
    ):
        loader.return_value.copy_object.side_effect = lambda entry, **_: objects.update(
            {entry.dst_path: entry.src_path.encode()}
        )
        decryption = CloudStorageDecryption(config, layout)
        expected = dict(untouched)
        for owner, disk_name, _, _ in sources:
            location = locations[owner.name, disk_name]
            expected[f"{location.staging_path}/object"] = (
                f"{location.source_path}/object".encode()
            )
            if mode == "unique":
                objects[f"{location.staging_path}/old-plaintext"] = b"stale"
            decryption.decrypt(
                owner,
                disk_name,
                "all",
                location,
            )
            assert objects == expected
        decryption.cleanup()
        assert objects == untouched

        assert {
            (listing.args[0], client.args[0]["credentials"]["access_key_id"])
            for client, listing in zip(
                engines.call_args_list, engine.list_dir.call_args_list, strict=True
            )
        } == {(loc.staging_path, disk) for (_, disk), loc in locations.items()}
