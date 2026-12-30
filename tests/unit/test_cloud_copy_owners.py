"""Cloud copies must preserve the representation used by their children."""

import copy
import gzip
from concurrent.futures import BrokenExecutor
from datetime import datetime, timedelta, timezone

# These tests adapt in-memory transport and exercise the public copy flows.
# pylint: disable=protected-access
from unittest.mock import patch

import pytest

from ch_backup.backup.copier import BackupCopier, _cloud_part_reuse_key
from ch_backup.backup.copy_context import JournalWriter
from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import BackupState, CopyScope, CopyScopeStatus
from ch_backup.calculators import calc_tarball_size
from ch_backup.ch_backup import _CloudCleanupPlan
from ch_backup.encryption import (
    build_data_encryption_identity,
    calc_encrypted_size_from_config,
)
from ch_backup.exceptions import ClickhouseBackupError, StorageError
from tests.unit.test_backup_copy import (
    FakeEngine,
    UnavailableLayout,
    _backup,
    _cloud_storage_context,
    _linked_cloud_copy_context,
    _object_storage_metadata,
    _part,
    _with_files,
)
from tests.unit.test_ch_backup import _backup_with_context


def _owner_context():
    ctx = _cloud_storage_context("owner")
    ctx.target_layout.store = ctx.store
    table = ctx.layout.backups["owner"].get_table("db1", "t1")
    table.raw_metadata["parts"].update(
        {"all_1_1_0": {**_part(), "disk_name": "s3", "tarball": False}}
    )
    ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = (
        ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"][:2]
    )
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": 7}
    return ctx


@pytest.fixture(autouse=True)
def command_clock(monkeypatch):
    now = datetime(2026, 1, 8, tzinfo=timezone.utc)
    monkeypatch.setattr("ch_backup.backup.copier.utcnow", lambda: now)


@pytest.mark.parametrize(
    "window,age,state,expected_link",
    [
        (0, 0, BackupState.CREATED, None),
        (7, 7, BackupState.CREATED, "owner"),
        (7, 8, BackupState.CREATED, None),
        (7, -1, BackupState.CREATED, None),
        (7, 1, BackupState.PARTIALLY_DELETED, "owner"),
        (7, 8, BackupState.PARTIALLY_DELETED, None),
    ],
)
def test_independent_cloud_owner_window(window, age, state, expected_link):
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    owner = ctx.target_layout.backups["owner"]
    owner.start_time += timedelta(days=7 - age)
    owner.state = state
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": window}
    with patch.object(
        ctx.target_layout, "get_backup", wraps=ctx.target_layout.get_backup
    ) as reads:
        ctx.copy(["child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link == expected_link
    full_reads = [
        c
        for c in reads.call_args_list
        if c.args == ("owner",) and not c.kwargs.get("use_light_meta")
    ]
    assert len([read for read in full_reads if read.kwargs.get("allow_pending")]) == 1
    assert len(full_reads) == 1 + int(window > 0 and 0 <= age <= window)


@pytest.mark.parametrize("completed", [True, False])
def test_cloud_copy_after_owner_deletion(completed):
    ctx = _owner_context()
    _add_same_source(ctx, "third")
    ctx.copy(["owner"])
    if completed:
        _add_same_source(ctx, "second")
        ctx.copy(["second"])
        assert ctx.target_layout.backups["second"].get_parts()[0].link == "owner"
    owner = ctx.target_layout.backups["owner"]
    owner.state = BackupState.PARTIALLY_DELETED
    if not completed:
        owner.copy_scopes[CopyScope.CLOUD_STORAGE] = CopyScopeStatus.FAILED

    ctx.copy(["third"], scopes=["files"])
    ctx.target_layout.copied.clear()
    ctx.copy(["third"], scopes=["cloud_storage"])
    assert ctx.target_layout.backups["third"].get_parts()[0].link == (
        "owner" if completed else None
    )
    transferred = any(
        entry.dst_path.startswith("copies/third/") for entry in ctx.target_layout.copied
    )
    assert transferred == (not completed)


@pytest.mark.parametrize("scopes", [None, {}, {"cloud_storage": "future"}])
def test_partial_owner_requires_explicit_cloud_completion(scopes):
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    owner = ctx.target_layout.backups["owner"]
    owner.state = BackupState.PARTIALLY_DELETED
    data = owner.dump()
    if scopes is None:
        del data["meta"]["copy"]["scopes"]
    else:
        data["meta"]["copy"]["scopes"] = scopes
    ctx.target_layout.backups["owner"] = type(owner).load(data)
    ctx.copy(["child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link is None


def test_failed_light_only_delete_excludes_stale_cloud_owner(monkeypatch):
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    ctx.target_layout.backups["owner"].state = BackupState.PARTIALLY_DELETED
    get_backup = ctx.target_layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        backup = get_backup(name, use_light_meta=use_light_meta, **kwargs)
        if name == "owner" and use_light_meta:
            backup.state = BackupState.FAILED
        return backup

    monkeypatch.setattr(ctx.target_layout, "get_backup", read)
    ctx.target_layout.copied.clear()
    ctx.copy(["child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link is None
    assert "data/xyz/bbb" in ctx.copied_paths()


@pytest.mark.parametrize("window", [0, 1])
def test_existing_cloud_link_survives_outside_discovery_window(window):
    ctx = _linked_cloud_copy_context()
    ctx.target_layout.backups["owner"] = copy.deepcopy(ctx.layout.backups["owner"])
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": window}
    ctx.copy(["child"])
    part = ctx.target_layout.backups["child"].get_parts()[0]
    assert (part.link, part.link_part_name) == ("owner", "all_1_1_0")


@pytest.mark.parametrize("broken_executor", [False, True])
def test_optional_cloud_candidate_error(broken_executor, monkeypatch):
    ctx = _owner_context()
    ctx.copy(["owner"])
    _add_same_source(ctx, "child")
    failure = StorageError("candidate unavailable")
    if broken_executor:
        failure.__cause__ = BrokenExecutor("pool unavailable")
    original = BackupCopier._remember_cloud_storage_parts

    def index(self, backup):
        if backup.name == "owner":
            raise failure
        original(self, backup)

    monkeypatch.setattr(BackupCopier, "_remember_cloud_storage_parts", index)
    if broken_executor:
        with pytest.raises(StorageError, match="candidate unavailable"):
            ctx.copy(["child"])
    else:
        ctx.copy(["child"])
        assert ctx.target_layout.backups["child"].get_parts()[0].link is None


def test_completed_owner_keeps_original_objects_and_encryption_on_restart():
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner", "child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link == "owner"
    original = ctx.target_layout.backups["owner"].dump()
    ctx.target_layout.copied.clear()
    ctx.target_config["cloud_storage"]["data_encryption"]["key"] = "b" * 32
    ctx.target_config["copy"]["resume"] = False
    ctx.target_config["copy"]["cloud_storage"]["target"]["bucket"] = None
    assert ctx.copy(["owner"]) == ([], ["owner"])
    assert ctx.target_layout.backups["owner"].dump() == original
    assert not ctx.target_layout.copied


@pytest.mark.parametrize(
    "state", [BackupState.PARTIALLY_DELETED, BackupState.DELETING, BackupState.FAILED]
)
def test_restart_preserves_published_owner_during_deletion(state):
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner", "child"])
    ctx.target_layout.backups["owner"].state = state
    ctx.target_layout.copied.clear()
    ctx.target_config["copy"]["resume"] = False
    with pytest.raises(ClickhouseBackupError, match="deletion"):
        ctx.copy(["owner"])
    assert not ctx.target_layout.copied
    assert ctx.target_layout.backups["child"].get_parts()[0].link == "owner"


def test_lost_publication_response_preserves_completed_cloud_backup():
    ctx = _owner_context()
    upload = ctx.target_layout.upload_backup_metadata

    def lose_response(backup):
        upload(backup)
        if backup.state == BackupState.CREATED:
            raise StorageError("response lost")

    with patch.object(
        ctx.target_layout, "upload_backup_metadata", side_effect=lose_response
    ):
        with pytest.raises(StorageError, match="response lost"):
            ctx.copy(["owner"])
    assert ctx.target_layout.backups["owner"].state == BackupState.CREATED
    assert ctx.copy(["owner"]) == ([], ["owner"])


def _add_same_source(ctx, name):

    backup = copy.deepcopy(ctx.layout.backups["owner"])
    backup.name = name
    ctx.layout.backups[name] = backup
    ctx.layout.cloud_storage_files[f"ch_backup/{name}/disks/s3/db1/t1.tar.gz"] = list(
        ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"]
    )
    _with_files(ctx, name, {"disks/s3/db1/t1.tar.gz": 50})


@pytest.mark.parametrize("difference", [None, "key", "chunk_size", "plaintext"])
def test_reuse_requires_requested_encryption_representation(difference):
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    if difference == "key":
        ctx.target_config["cloud_storage"]["data_encryption"]["key"] = "b" * 32
    elif difference == "chunk_size":
        ctx.target_config["cloud_storage"]["data_encryption"]["chunk_size"] = 128
    elif difference == "plaintext":
        ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = False
    ctx.target_layout.copied.clear()
    ctx.copy(["child"])
    child = ctx.target_layout.backups["child"]
    assert child.get_parts()[0].link == (None if difference else "owner")
    payload = [
        entry
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert bool(payload) == bool(difference)


def test_full_cloud_copy_rejects_inconsistent_owner_encryption():
    ctx = _linked_cloud_copy_context()
    child = ctx.layout.backups["child"]
    owner = ctx.layout.backups["owner"]
    child.cloud_storage.data_copied = owner.cloud_storage.data_copied = True
    owner.cloud_storage.source = None
    owner.cloud_storage.data_encryption = build_data_encryption_identity(
        ctx.config["encryption"]
    )
    with pytest.raises(Exception, match="encryption metadata differ"):
        ctx.copy(["child"])
    assert not ctx.target_layout.copied


@pytest.mark.parametrize("encrypted_source", [False, True])
def test_staged_owner_payload_is_forwarded_unchanged(
    encrypted_source: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stage shared payload once and preserve its bytes across metadata batches.

    Force separate batches for two files referencing the same object. The files
    scope must deduplicate those references without encrypting staged payload;
    the later cloud scope applies the requested encryption exactly once.
    """
    monkeypatch.setattr(
        "ch_backup.storage.metadata_archive.METADATA_ARCHIVE_BATCH_BYTES", 1
    )
    ctx = _linked_cloud_copy_context()
    owner = ctx.layout.backups["owner"]
    child = ctx.layout.backups["child"]
    owner.cloud_storage.data_copied = True
    owner.cloud_storage.source = None
    if encrypted_source:
        encryption = build_data_encryption_identity(ctx.config["encryption"])
        owner.cloud_storage.data_encryption = encryption
        child.cloud_storage.data_encryption = encryption
        ctx.target_config["cloud_storage"]["data_encryption"]["key"] = None
    else:
        ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True
    prefix = "ch_backup/owner/cloud_storage/s3"
    ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = [
        (
            "store/abc/uuid/all_1_1_0/" + name,
            _object_storage_metadata((prefix + "/xyz/data", 100), version=5),
        )
        for name in ("data.bin", "checksums.txt")
    ]
    _with_files(
        ctx,
        "owner",
        {
            "disks/s3/db1/t1.tar.gz": 50,
            "cloud_storage/s3/xyz/data": 140 if encrypted_source else 100,
        },
    )
    ctx.copy(["child"], scopes=["files"])
    staged = [
        entry
        for entry in ctx.target_layout.copied
        if entry.src_path == prefix + "/xyz/data"
    ]
    assert len(staged) == 1
    assert not staged[0].encrypt
    assert staged[0].dst_size == (140 if encrypted_source else 100)
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    ctx.target_layout.copied.clear()
    ctx.copy(["child"], scopes=["cloud_storage"])
    payload = [
        entry
        for entry in ctx.target_layout.copied
        if entry.src_path == staged[0].dst_path
    ]
    assert len(payload) == 1
    assert payload[0].encrypt is not encrypted_source
    assert payload[0].dst_size == 140


def test_interrupted_copy_cleanup_uses_planned_keys_before_archives_exist():
    """
    Copy can fail after writing payload but before publishing disk archives.
    Cleanup needs the copy manifest at that point, including planned keys whose
    writes did not complete.
    """
    ctx = _owner_context()
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": 0}
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("interrupted")
    with pytest.raises(StorageError, match="interrupted"):
        ctx.copy(["owner"])
    pending = ctx.target_layout.backups["owner"]
    assert pending.state == BackupState.FAILED
    prefix = "copies/owner"
    assert not any(
        pending.name in path for path in ctx.target_layout.cloud_storage_files
    )
    manifest = BackupLayout.read_cloud_copy_manifest(ctx.target_layout, pending.name)
    assert len(manifest) == 1
    location, keys = manifest[0]
    assert (location["bucket"], location["path"]) == ("disk-copy", prefix)
    assert list(keys) == [prefix + "/xyz/aaa", prefix + "/xyz/bbb"]
    objects = ctx.store.bucket("disk-copy")
    assert prefix + "/xyz/aaa" in objects
    assert prefix + "/xyz/bbb" not in objects


@pytest.mark.parametrize(
    "field,value,equal",
    [
        ("name", "all_1_1_0_7", True),
        ("database", "other", False),
        ("table", "other", False),
        ("disk_name", "other", False),
        ("name", "all_1_2_0", False),
        ("name", "all_1_1_1", False),
        ("encrypted", False, False),
    ],
)
def test_cloud_reuse_requires_part_address_and_format(field, value, equal):
    """
    Equal object fingerprints do not make parts from different tables, block
    ranges or storage formats interchangeable. Mutation-only renaming remains
    eligible for reuse.
    """
    part = _owner_context().layout.backups["owner"].get_parts()[0]
    original = _cloud_part_reuse_key(part, "uuid", "fingerprint", None)
    if field in ("name", "database", "table"):
        setattr(part, field, value)
    else:
        setattr(part.raw_metadata, field, value)
    assert (
        _cloud_part_reuse_key(part, "uuid", "fingerprint", None) == original
    ) is equal


@pytest.mark.parametrize("field", ["version", "type", "key_id", "chunk_size"])
def test_cloud_reuse_requires_complete_encryption_descriptor(field):
    """
    A reference to ciphertext is useful only with a compatible representation.
    Comparing every descriptor field and rejecting missing fields prevents an
    unknown representation from being treated as compatible.
    """
    ctx = _owner_context()
    part = ctx.layout.backups["owner"].get_parts()[0]
    representation = build_data_encryption_identity(ctx.config["encryption"])
    original = _cloud_part_reuse_key(part, None, "f", representation)
    different = {**representation, field: "different"}
    assert _cloud_part_reuse_key(part, None, "f", different) != original
    del different[field]
    with pytest.raises(ClickhouseBackupError, match="Incomplete"):
        _cloud_part_reuse_key(part, None, "f", different)


def test_unparseable_target_candidate_cannot_authorize_cloud_reuse():
    """
    A stored candidate with an unparsable name cannot establish mutation
    equivalence. Copy must materialize a complete replacement instead of linking
    to that candidate or publishing a reference without payload.
    """
    ctx = _owner_context()
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    owner = ctx.target_layout.backups["owner"]
    parts = owner.get_table("db1", "t1").raw_metadata["parts"]
    parts["broken"] = parts.pop("all_1_1_0")
    ctx.target_layout.copied.clear()
    assert ctx.copy(["child"]) == (["child"], [])
    child = ctx.target_layout.backups["child"]
    assert child.state == BackupState.CREATED
    replacement = child
    assert child.get_parts()[0].resolve_stored_reference("child") == (
        replacement.name,
        "db1",
        "t1",
        "all_1_1_0",
    )
    assert replacement.get_parts()[0].link is None
    assert {
        (entry.src_path, entry.dst_path)
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    } == {
        ("data/xyz/aaa", f"copies/{replacement.name}/xyz/aaa"),
        ("data/xyz/bbb", f"copies/{replacement.name}/xyz/bbb"),
    }
    assert {
        path
        for path in ctx.store.bucket("disk-copy")
        if path.startswith(f"copies/{replacement.name}/")
    } == {
        f"copies/{replacement.name}/xyz/aaa",
        f"copies/{replacement.name}/xyz/bbb",
    }


@pytest.mark.parametrize(
    "difference",
    [
        None,
        "size",
        "inline",
        "filename",
        "endpoint",
        "override",
        "duplicate",
        "empty_duplicate",
    ],
)
def test_cloud_fingerprint_tracks_objects_instead_of_archive_encoding(difference):
    """
    Archive encoding and entry order can change without changing the files.
    Reuse should survive those changes but stop when file content or source
    provenance changes, including an explicit override of a saved fingerprint.
    """
    ctx = _owner_context()
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = False
    _add_same_source(ctx, "child")
    ctx.copy(["owner"])
    owner = "owner"
    archive = "ch_backup/child/disks/s3/db1/t1.tar.gz"
    files = [
        (
            "store/abc/uuid/all_1_1_0/checksums.txt",
            _object_storage_metadata(("data/xyz/bbb", 10), version=5),
        ),
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(
                ("data/xyz/aaa", 999 if difference == "size" else 1000), version=5
            ),
        ),
    ]
    if difference == "inline":
        files[1] = (files[1][0], files[1][1][:-1] + b"inline\n")
    elif difference == "duplicate":
        files.append(files[0])
    elif difference == "empty_duplicate":
        files.insert(0, (files[0][0], b""))
    elif difference == "filename":
        files[1] = (files[1][0].replace("data.bin", "other.bin"), files[1][1])
    elif difference == "endpoint":
        ctx.ch_config.config["storage_configuration"]["disks"]["s3"][
            "endpoint"
        ] = "http://another:9000/cloud-storage/data/"
    elif difference == "override":
        raw = (
            ctx.layout.backups["child"]
            .get_table("db1", "t1")
            .raw_metadata["parts"]["all_1_1_0"]
        )
        raw["cloud_storage_fingerprint"] = (
            ctx.target_layout.backups[owner]
            .get_table("db1", "t1")
            .raw_metadata["parts"]["all_1_1_0"]["cloud_storage_fingerprint"]
        )
        ctx.target_config["copy"]["cloud_storage"]["source"]["path"] = "other"
    ctx.layout.cloud_storage_files[archive] = files
    ctx.target_layout.copied.clear()
    ctx.copy(["child"])
    child = ctx.target_layout.backups["child"]
    assert child.get_parts()[0].link == (None if difference else owner)
    payload = [
        entry
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert bool(payload) is bool(difference)
    if difference in ("duplicate", "empty_duplicate", "inline"):
        assert child.get_parts()[0].cloud_storage_fingerprint is None
    if difference == "override":
        assert {entry.src_path for entry in payload} == {
            "other/xyz/aaa",
            "other/xyz/bbb",
        }


def test_retry_that_links_to_another_owner_keeps_abandoned_upload_for_explicit_cleanup():
    ctx = _owner_context()
    _add_same_source(ctx, "B")
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("interrupted")
    with pytest.raises(StorageError, match="interrupted"):
        ctx.copy(["owner"])
    ctx.target_layout.object_errors.clear()
    ctx.copy(["B"])
    objects = ctx.store.bucket("disk-copy")
    assert "copies/owner/xyz/aaa" in objects
    assert "copies/B/xyz/aaa" in objects
    with patch.object(
        FakeEngine, "delete_files", side_effect=AssertionError("unexpected delete")
    ):
        ctx.copy(["owner"])

    assert ctx.target_layout.backups["owner"].get_parts()[0].link == "B"
    assert "copies/owner/xyz/aaa" in objects
    assert {"copies/B/xyz/aaa", "copies/B/xyz/bbb"} <= objects.keys()
    manifests = ctx.target_layout.read_cloud_copy_manifest("owner")
    assert len(manifests) == 1
    location, keys = manifests[0]
    assert location["path"] == "copies/owner"
    assert set(keys) == {"copies/owner/xyz/aaa", "copies/owner/xyz/bbb"}


def test_retry_merges_planned_keys_by_destination_before_transfer():
    ctx = _owner_context()
    archive = "ch_backup/owner/disks/s3/db1/t1.tar.gz"
    _with_files(ctx, "owner", {"metadata/incomplete.sql": 1})
    ctx.target_layout.object_errors["ch_backup/owner/metadata/incomplete.sql"] = (
        StorageError("interrupted")
    )
    target = ctx.target_config["copy"]["cloud_storage"]["target"]
    for path, key in [("original", "first"), ("second", "other"), ("original", "last")]:
        target["path"] = path
        ctx.layout.cloud_storage_files[archive] = [
            ("all_1_1_0/data.bin", _object_storage_metadata((f"xyz/{key}", 100))),
        ]
        ctx.target_layout.object_errors[f"data/xyz/{key}"] = StorageError("interrupted")
        with pytest.raises(ClickhouseBackupError, match="Copy failed"):
            ctx.copy(["owner"], keep_going=True)
    groups = ctx.target_layout.read_cloud_copy_manifest("owner")
    assert len(groups) == 2
    assert {location["path"]: set(keys) for location, keys in groups} == {
        "original/owner": {"original/owner/xyz/first", "original/owner/xyz/last"},
        "second/owner": {"second/owner/xyz/other"},
    }


@pytest.mark.parametrize("lost_ack", [False, True])
def test_retry_after_cleanup_location_publication_failure(lost_ack):
    ctx = _owner_context()
    upload = FakeEngine.upload_data

    def fail_location(engine, data, path):
        if path.endswith("/cleanup/locations.json"):
            if lost_ack:
                upload(engine, data, path)
            raise StorageError("location write failed")
        return upload(engine, data, path)

    with patch.object(FakeEngine, "upload_data", fail_location):
        with pytest.raises(StorageError, match="location write failed"):
            ctx.copy(["owner"])
    assert not ctx.store.bucket("disk-copy")
    ctx.copy(["owner"])
    manifests = ctx.target_layout.read_cloud_copy_manifest("owner")
    assert len(manifests) == 1
    location, keys = manifests[0]
    assert location["path"] == "copies/owner"
    assert set(keys) == {"copies/owner/xyz/aaa", "copies/owner/xyz/bbb"}


def _two_part_owner():
    ctx = _owner_context()
    owner = ctx.layout.backups["owner"]
    owner.get_table("db1", "t1").raw_metadata["parts"]["all_2_2_0"] = {
        **_part(),
        "disk_name": "s3",
        "tarball": False,
    }
    ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"].extend(
        [
            (
                "store/abc/uuid/all_2_2_0/data.bin",
                _object_storage_metadata(("xyz/aaa", 1000)),
            ),
            (
                "store/abc/uuid/all_2_2_0/checksums.txt",
                _object_storage_metadata(("xyz/ccc", 10)),
            ),
        ]
    )
    _add_same_source(ctx, "child")
    return ctx


def _interrupted_owner():
    ctx = _two_part_owner()
    ctx.target_layout.object_errors["data/xyz/ccc"] = StorageError("interrupted")
    with pytest.raises(StorageError, match="interrupted"):
        ctx.copy(["owner"])
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    return ctx


@pytest.mark.parametrize("resume", [False, True])
def test_unfinished_owner_only_publishes_complete_parts(resume):
    ctx = _interrupted_owner()
    owner = ctx.target_layout.backups["owner"]
    assert owner.state == BackupState.FAILED
    ctx.target_layout.backups["owner"] = type(owner).load(owner.dump())
    ctx.copy(["child"])
    child = ctx.target_layout.backups["child"]
    assert child.find_part("db1", "t1", "all_1_1_0").link == "owner"
    assert child.find_part("db1", "t1", "all_2_2_0").link is None
    assert "data/xyz/bbb" not in ctx.copied_paths()
    assert "data/xyz/ccc" in ctx.copied_paths()
    assert owner.cloud_storage.source is None
    physical = owner.as_cloud_owner()
    assert physical.cloud_storage.source["path"] == "copies/owner"
    assert physical.cloud_storage.data_encryption == child.cloud_storage.data_encryption

    ctx.target_layout.copied.clear()
    ctx.target_config["copy"]["resume"] = resume
    ctx.copy(["owner"])
    assert "data/xyz/aaa" not in ctx.copied_paths()
    assert ctx.target_layout.backups["owner"].cloud_part_journal is None
    assert ctx.target_layout.backups["owner"].state == BackupState.CREATED
    assert (
        ctx.target_layout.backups["owner"].find_part("db1", "t1", "all_1_1_0").link
        is None
    )
    assert "data/xyz/bbb" not in ctx.copied_paths()


def test_retry_cannot_change_published_encryption():
    ctx = _interrupted_owner()
    ctx.copy(["child"])
    ctx.target_config["cloud_storage"]["data_encryption"]["key"] = "b" * 32
    ctx.target_layout.copied.clear()
    with pytest.raises(ClickhouseBackupError, match="published cloud"):
        ctx.copy(["owner"])
    assert not ctx.target_layout.copied


def test_crash_before_scope_completion_leaves_only_flushed_parts():
    ctx = _two_part_owner()
    # Bypass the exception handler and its final journal flush.
    ctx.target_layout.object_errors["data/xyz/ccc"] = SystemExit()
    with patch(
        "ch_backup.backup.cloud_part_publication.JournalWriter",
        side_effect=lambda engine, path: JournalWriter(engine, path, flush_size=1),
    ):
        with pytest.raises(SystemExit):
            ctx.copy(["owner"])
    owner = ctx.target_layout.backups["owner"]
    assert owner.state == BackupState.CREATING
    assert not owner.files_copied()
    ctx.target_layout.object_errors.clear()
    ctx.copy(["child"])
    assert [part.link for part in ctx.target_layout.backups["child"].get_parts()] == [
        "owner",
        None,
    ]


def test_missing_commit_cannot_release_an_existing_reference():
    ctx = _interrupted_owner()
    ctx.copy(["child"])
    batch = next(path for path in ctx.dst_objects if "/copy_context/parts/" in path)
    del ctx.dst_objects[batch]
    ctx.target_layout.copied.clear()
    with pytest.raises(ClickhouseBackupError, match="Missing published cloud part"):
        ctx.copy(["owner"])
    assert not ctx.target_layout.copied


def test_unreadable_part_batch_prevents_reuse_and_owner_overwrite():
    ctx = _interrupted_owner()
    batch = next(path for path in ctx.dst_objects if "/copy_context/parts/" in path)
    FakeEngine(ctx.store, ctx.target_config["storage"]).upload_data(b"broken", batch)
    ctx.copy(["child"])
    assert all(not part.link for part in ctx.target_layout.backups["child"].get_parts())
    ctx.target_layout.copied.clear()
    with pytest.raises(gzip.BadGzipFile):
        ctx.copy(["owner"])
    assert not ctx.target_layout.copied


def test_missing_cloud_member_does_not_publish_a_part():
    ctx = _two_part_owner()
    del ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"][1]
    ctx.target_layout.object_errors["data/xyz/ccc"] = StorageError("interrupted")
    with pytest.raises(StorageError, match="interrupted"):
        ctx.copy(["owner"])
    assert not any("/copy_context/parts/" in path for path in ctx.dst_objects)


def test_failed_archive_cannot_publish_cloud_parts():
    ctx = _two_part_owner()
    ctx.target_layout.metadata_errors["t1.tar.gz"] = StorageError("no metadata")
    with pytest.raises(StorageError, match="no metadata"):
        ctx.copy(["owner"])
    assert not any("/copy_context/parts/" in path for path in ctx.dst_objects)
    assert not ctx.store.bucket("disk-copy")


def test_keep_going_indexes_committed_parts_in_the_same_run():
    ctx = _two_part_owner()
    child = ctx.layout.backups["child"]
    table = child.get_table("db1", "t1")
    child.remove_parts(table, [child.find_part("db1", "t1", "all_2_2_0")])
    del ctx.layout.cloud_storage_files["ch_backup/child/disks/s3/db1/t1.tar.gz"][2:]
    ctx.target_layout.object_errors["data/xyz/ccc"] = StorageError("interrupted")
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["owner", "child"], keep_going=True)
    copied = ctx.target_layout.backups["child"]
    assert copied.state == BackupState.CREATED
    assert copied.get_parts()[0].link == "owner"
    assert "copies/child/xyz/bbb" not in ctx.store.bucket("disk-copy")
    assert "copies/owner/xyz/bbb" in ctx.store.bucket("disk-copy")


def test_files_only_retry_after_failure_before_cloud_transfer():
    ctx = _owner_context()
    ctx.target_layout.copy_error = StorageError("files unavailable")
    with pytest.raises(StorageError, match="files unavailable"):
        ctx.copy(["owner"])
    ctx.target_layout.copy_error = None
    ctx.copy(["owner"], scopes=["files"])
    assert ctx.target_layout.backups["owner"].files_copied()


def _two_table_owner():
    ctx = _owner_context()
    owner = ctx.layout.backups["owner"]
    data = owner.dump()
    tables = data["databases"]["db1"]["tables"]
    tables["t2"] = copy.deepcopy(tables["t1"])
    ctx.layout.backups["owner"] = type(owner).load(data)
    for table in ("t1", "t2"):
        path = f"disks/s3/db1/{table}.tar.gz"
        _with_files(ctx, "owner", {path: 50})
        ctx.layout.cloud_storage_files[f"ch_backup/owner/{path}"] = [
            (
                f"store/abc/{table}/all_1_1_0/{name}",
                _object_storage_metadata((f"data/{table}/{name}", 100), version=5),
            )
            for name in ("data.bin", "checksums.txt")
        ]
    return ctx


def _failed_table_copy():
    ctx = _two_table_owner()
    ctx.target_layout.object_errors["data/t1/data.bin"] = StorageError("interrupted")
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["owner"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    ctx.target_layout.uploaded.clear()
    return ctx


@pytest.mark.parametrize("resume", [False, True])
def test_retry_removes_obsolete_archive_and_keeps_confirmed_archive(resume):
    ctx = _failed_table_copy()
    _add_same_source(ctx, "child")
    path = "disks/s3/db1/t2.tar.gz"
    _with_files(ctx, "child", {path: 50})
    ctx.layout.cloud_storage_files[f"ch_backup/child/{path}"] = (
        ctx.layout.cloud_storage_files[f"ch_backup/owner/{path}"]
    )
    ctx.copy(["child"])
    child = ctx.target_layout.backups["child"]
    assert child.find_part("db1", "t2", "all_1_1_0").link == "owner"
    prefix = "ch_backup_copy/owner/disks/s3/db1"
    assert f"{prefix}/t1.tar.gz" in ctx.dst_objects
    ctx.target_config["copy"]["resume"] = resume
    with patch.object(
        FakeEngine, "delete_file", side_effect=StorageError("cannot prune")
    ):
        with pytest.raises(StorageError, match="cannot prune"):
            ctx.copy(["owner"])
    assert ctx.target_layout.backups["owner"].state == BackupState.FAILED
    ctx.copy(["owner"])
    owner = ctx.target_layout.backups["owner"]
    assert owner.state == BackupState.CREATED
    assert owner.find_part("db1", "t1", "all_1_1_0").link == "child"
    assert f"{prefix}/t1.tar.gz" not in ctx.dst_objects
    assert f"{prefix}/t2.tar.gz" in ctx.dst_objects


def test_final_prune_write_failure_blocks_copy_retry():
    ctx = _interrupted_owner()
    ctx.copy(["child"])
    layout = ctx.target_layout
    manager, context = _backup_with_context()

    def upload(backup, **_kwargs):
        if backup.state == BackupState.PARTIALLY_DELETED:
            raise StorageError("last write failed")
        layout.upload_backup_metadata(backup)

    context.backup_layout.upload_backup_metadata.side_effect = upload
    with pytest.raises(StorageError, match="last write failed"):
        manager._execute_backup_deletion(
            layout.get_backup("owner"),
            {"db1": {"t1": {"all_1_1_0"}}},
            False,
            _CloudCleanupPlan(keep_frozen_data=True),
        )
    owner = layout.backups["owner"]
    assert owner.state == BackupState.DELETING
    assert len(owner.get_parts()) == 1
    with pytest.raises(ClickhouseBackupError, match="pending deletion"):
        ctx.copy(["owner"], scopes=["cloud_storage"])


def test_failed_delete_blocks_cloud_stage_of_export():
    """Metadata reduced by a failed delete must not be published by a cloud retry."""
    ctx = _cloud_storage_context()
    ctx.layout.backups["b1"] = _backup(
        "b1",
        cloud_storage_disks=["s3"],
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}, "all_2_2_0": _part()},
    )
    local = ctx.layout.backups["b1"].find_part("db1", "t1", "all_2_2_0")
    assert local is not None
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        (f"data/db1/t1/all_1_1_0/{name}", _object_storage_metadata(("xyz/aaa", 1000)))
        for name in ("data.bin", "checksums.txt")
    ]
    ctx.target_layout.store = ctx.store
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(
        ctx,
        "b1",
        {
            "metadata/databases.tar": 100,
            "metadata/db1.tar": 100,
            "data/db1/t1/all_2_2_0/all_2_2_0.tar": calc_encrypted_size_from_config(
                ctx.config["encryption"], calc_tarball_size(local.files, local.size)
            ),
        },
    )
    ctx.copy(["b1"], scopes=["files"])
    layout = ctx.target_layout
    manager, context = _backup_with_context()
    context.backup_layout.upload_backup_metadata.side_effect = (
        lambda backup, **_: layout.upload_backup_metadata(backup)
    )
    context.backup_layout.wait.side_effect = StorageError("deletion failed")
    with pytest.raises(StorageError, match="deletion failed"):
        manager._execute_backup_deletion(
            layout.get_backup("b1"),
            {"db1": {"t1": {local.name}}},
            False,
            _CloudCleanupPlan(),
        )
    assert [part.name for part in layout.backups["b1"].get_parts()] == [local.name]
    with pytest.raises(ClickhouseBackupError, match="pending deletion"):
        ctx.copy(["b1"], scopes=["cloud_storage"])
    assert layout.backups["b1"].state == BackupState.DELETING


def test_keep_going_copies_payload_without_publishing_after_archive_failure():
    ctx = _two_table_owner()
    ctx.target_layout.metadata_errors["t1.tar.gz"] = StorageError("no metadata")
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["owner"], keep_going=True)
    assert "copies/owner/t2/data.bin" in ctx.store.bucket("disk-copy")
    assert not any("/copy_context/parts/" in path for path in ctx.dst_objects)
    assert ctx.target_layout.backups["owner"].state == BackupState.FAILED
    ctx.target_layout.copied.clear()
    # Resume can confirm payloads before archive upload. Even a final flush
    # must not publish these buffered records while metadata is incomplete.
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["owner"], keep_going=True)
    assert not any("/copy_context/parts/" in path for path in ctx.dst_objects)
    ctx.target_layout.metadata_errors.clear()
    ctx.copy(["owner"])
    assert "data/t2/data.bin" not in ctx.copied_paths()
    assert ctx.target_layout.backups["owner"].state == BackupState.CREATED


@pytest.mark.parametrize("broken_executor", [False, True])
def test_existing_link_to_unreadable_journal(broken_executor):
    ctx = _linked_cloud_copy_context()
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": 0}
    ctx.target_layout.backups["owner"] = _interrupted_owner().target_layout.backups[
        "owner"
    ]
    error = StorageError("unreadable journal")
    if broken_executor:
        error.__cause__ = BrokenExecutor("pool unavailable")
    with patch.object(BackupCopier, "_read_cloud_commits", side_effect=error):
        if broken_executor:
            with pytest.raises(StorageError, match="unreadable journal"):
                ctx.copy(["child"])
            return
        ctx.copy(["child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link is None
    assert "copies/owner/xyz/data" in ctx.copied_paths()


def test_files_only_retry_explains_how_to_preserve_published_parts():
    ctx = _owner_context()
    ctx.target_layout.object_errors["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = (
        StorageError("files error")
    )
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["owner"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    with pytest.raises(
        ClickhouseBackupError, match="Retry files and cloud_storage scopes together"
    ):
        ctx.copy(["owner"], scopes=["files"])
    ctx.copy(["owner"])
    assert ctx.target_layout.backups["owner"].state == BackupState.CREATED


def test_retry_rejects_changed_destination_keys_before_writing():
    ctx = _failed_table_copy()
    # Full source keys stay the same, but the new prefix changes their relative keys.
    ctx.ch_config.config["storage_configuration"]["disks"]["s3"][
        "endpoint"
    ] = "http://minio:9000/cloud-storage/"
    with pytest.raises(
        ClickhouseBackupError, match="Retry would change published cloud parts"
    ):
        ctx.copy(["owner"])
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied
