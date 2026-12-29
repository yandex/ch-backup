"""
Unit tests for copying of backups between storages.
"""

# pylint: disable=too-many-lines

import copy
import gzip
import json
import os
from concurrent.futures import BrokenExecutor
from functools import partial
from pathlib import Path
from typing import Any, Callable
from unittest.mock import MagicMock, call, patch

import pytest

from ch_backup import logging as ch_logging
from ch_backup.backup.copier import BackupCopier, _RewrittenTarball, _ScopePlan
from ch_backup.backup.copy_context import CopyContext
from ch_backup.backup.copy_index import CopyEntries
from ch_backup.backup.copy_report import CopyReport, print_copy_report
from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import (
    BackupMetadata,
    BackupState,
    CopyScope,
    CopyScopeStatus,
    DetachedPartMetadata,
    PartMetadata,
)
from ch_backup.backup.metadata.cloud_storage_metadata import (
    CloudStorageBackup,
    CloudStorageSource,
)
from ch_backup.calculators import calc_tarball_size
from ch_backup.config import DEFAULT_CONFIG
from ch_backup.encryption import (
    build_data_encryption_identity,
    get_encryption_class,
)
from ch_backup.exceptions import (
    BackupMetadataDecryptionError,
    ClickhouseBackupError,
    ConfigurationError,
    InvalidBackupStruct,
    StorageError,
    TerminatingSignal,
)
from ch_backup.storage.engine.base import PipeLineCompatibleStorageEngine
from ch_backup.storage.engine.s3.s3_client_factory import S3ClientFactory
from ch_backup.storage.metadata_archive import (
    MetadataFiles,
    TemporaryMetadataArchive,
    spool_metadata,
)
from ch_backup.storage.object_copy import CopyEntry, storage_id, validate_aws_config
from ch_backup.util import now

TIME_FORMAT = "%Y-%m-%d %H:%M:%S %z"
SRC_BUCKET = "backups"
DST_BUCKET = "backups-copy"
ENDPOINT = "http://s3.test:9000"


class FakeEngine:
    """
    Storage engine keeping objects in memory.
    """

    def __init__(self, store: "FakeStore", storage: dict) -> None:
        self._store = store
        self._id = storage_id(storage)
        self._objects = store.buckets.setdefault(self._id, {})

    def list_dir_with_sizes(self, remote_path: str) -> dict[str, int]:
        """Collect all pages for callers that need a complete fixture listing."""
        result: dict[str, int] = {}
        continuation = None
        while True:
            page, continuation = self.read_listing_page(remote_path, continuation)
            result.update(page)
            if continuation is None:
                return result

    def read_listing_page(
        self, remote_path: str, continuation: str | None = None
    ) -> tuple[list[tuple[str, int]], str | None]:
        """Read at most 128 fixture objects after the continuation key."""
        prefix = remote_path.strip("/") + "/"
        if prefix in self._store.list_errors:
            raise StorageError(f"Failed to list {prefix}")
        entries = sorted(
            (k, v)
            for k, v in self._objects.items()
            if k.startswith(prefix) and (continuation is None or k > continuation)
        )
        page = entries[:128]
        return page, page[-1][0] if len(entries) > 128 else None

    prefix_has_files = PipeLineCompatibleStorageEngine.prefix_has_files

    def download_file(self, remote_path, local_path):
        """Save an object to the requested scratch file."""
        with open(local_path, "wb") as output:
            output.write(self.download_data(remote_path))

    def upload_data(self, data: bytes, remote_path: str) -> str:
        self._objects[remote_path] = len(data)
        self._store.data[(self._id, remote_path)] = data
        return remote_path

    def upload_file(self, local_path: str, remote_path: str) -> str:
        with open(local_path, "rb") as file:
            return self.upload_data(file.read(), remote_path)

    def download_data(self, remote_path: str) -> bytes:
        return self._store.data[(self._id, remote_path)]

    def path_exists(self, remote_path: str) -> bool:
        return remote_path in self._objects

    def delete_files(self, remote_paths):
        for path in remote_paths:
            self.delete_file(path)

    def delete_file(self, remote_path: str) -> None:
        self._objects.pop(remote_path, None)
        self._store.data.pop((self._id, remote_path), None)

    def try_copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> bool:
        self._store.probes.append((source_bucket, source_path, remote_path))
        return self._store.server_side_copy_available


class FakeStore:
    """
    Objects of all buckets.
    """

    def __init__(self) -> None:
        self.buckets: dict[tuple, dict[str, int]] = {}
        self.probes: list[tuple] = []
        self.server_side_copy_available = True
        self.data: dict[tuple, bytes] = {}
        self.list_errors: set[str] = set()

    def engine(self, storage: dict) -> FakeEngine:
        return FakeEngine(self, storage)

    def bucket(self, bucket: str, endpoint: str = ENDPOINT) -> dict[str, int]:
        return self.buckets.setdefault(("s3", endpoint, bucket), {})


# pylint: disable=unused-argument
# pylint: disable=too-many-instance-attributes
class FakeLayout:
    """
    Backup layout keeping backup metadata in memory.
    """

    def __init__(
        self,
        path_root: str,
        backups: list[BackupMetadata],
        store: FakeStore,
        config: dict,
    ) -> None:
        self.path_root = path_root
        self.backups = {b.name: b for b in backups}
        self.pending: set[str] = set()
        self.descriptors: dict[str, CloudStorageBackup] = {}
        self.uploaded: list[tuple[str, BackupState]] = []
        self.copied: list[CopyEntry] = []
        self.cloud_storage_files: dict[str, list[tuple[str, bytes]]] = {}
        self.copy_error: Exception | None = None
        self.object_errors: dict[str, BaseException] = {}
        self.metadata_errors: dict[str, Exception] = {}
        self._storage_loader = store.engine(config["storage"])
        self._encryption_chunk_size = config["encryption"]["chunk_size"]
        self._encryption_metadata_size = get_encryption_class(
            config["encryption"]["type"]
        ).metadata_size()
        self.store: FakeStore | None = None
        self.source: FakeLayout | None = None
        self.copied_files: dict[str, list[tuple[str, bytes]]] = {}

    def get_delete_pending(self, backup_name: str) -> dict | None:
        """Return deletion intents independently of the fake manifests."""
        return {"backup_name": backup_name} if backup_name in self.pending else None

    def get_cloud_storage_backup(self, backup_name: str) -> CloudStorageBackup | None:
        """Read the independently stored cloud restore settings."""
        return self.descriptors.get(backup_name)

    def get_backup_names(self):
        return list(dict.fromkeys([*self.backups, *sorted(self.pending)]))

    write_legacy_cloud_owner = BackupLayout.write_legacy_cloud_owner
    read_cloud_copy_manifest = BackupLayout.read_cloud_copy_manifest
    get_table_data_files = BackupLayout.get_table_data_files
    check_data_part_files = BackupLayout.check_data_part_files
    matches_legacy_tar_size = BackupLayout.matches_legacy_tar_size
    export_is_published = BackupLayout.export_is_published
    export_matches_publication = BackupLayout.export_matches_publication
    # Reuse the production tar/encryption size check with the in-memory storage.
    # pylint: disable=protected-access
    _target_part_size = BackupLayout._target_part_size
    # pylint: enable=protected-access

    def get_backup_path(self, backup_name: str) -> str:
        return os.path.join(self.path_root, backup_name)

    def get_cloud_storage_data_path(self, backup_name: str, disk_name: str) -> str:
        return os.path.join(
            self.get_backup_path(backup_name), "cloud_storage", disk_name
        )

    def get_backup(
        self,
        backup_name,
        use_light_meta=False,
        *,
        allow_pending=False,
        fallback_to_full=True,
    ):
        if backup_name in self.pending and not allow_pending:
            raise StorageError(f"Backup {backup_name} is pending deletion")
        backup = self.backups.get(backup_name)
        return copy.deepcopy(backup) if backup else None

    def get_backups(
        self, use_light_meta=False, *, strict_inventory=False, pending=None
    ):
        if pending is not None:
            pending.update({name: {"backup_name": name} for name in self.pending})
        return sorted(
            (copy.deepcopy(b) for b in self.backups.values()),
            key=lambda b: b.start_time,
            reverse=True,
        )

    def upload_backup_metadata(self, backup: BackupMetadata) -> None:
        self.uploaded.append((backup.name, backup.state))
        self.backups[backup.name] = copy.deepcopy(backup)

    def copy_objects(
        self,
        entries,
        *,
        keep_going=False,
        callback=None,
        on_error=None,
        source_encryption=None,
    ):
        for entry in entries:
            error = self.copy_error or self.object_errors.get(entry.src_path)
            if error:
                if on_error:
                    on_error(entry, error)
                if not keep_going:
                    raise error
            else:
                self.copied.append(entry)
                self._copy_content(entry)
                if self.store:
                    source_key = (storage_id(entry.src_storage), entry.src_path)
                    if source_key in self.store.data:
                        self.store.data[
                            (storage_id(entry.dst_storage), entry.dst_path)
                        ] = self.store.data[source_key]
                    self.store.buckets.setdefault(storage_id(entry.dst_storage), {})[
                        entry.dst_path
                    ] = entry.dst_size
                if callback:
                    callback(entry)

    def wait(self, keep_going=False):
        pass

    def _copy_content(self, entry: CopyEntry) -> None:
        """Keep contents of copied disk metadata readable."""
        for layout in (self, self.source):
            if layout and entry.src_path in layout.metadata_files():
                self.copied_files[entry.dst_path] = list(
                    layout.metadata_files()[entry.src_path]
                )

    def list_cloud_storage_metadata_archives(
        self,
        backup_name,
        disk_name,
        compression,
        desired_tables,
        *,
        mixed_format="prefer_disk",
    ):
        metadata_directory = os.path.join(
            self.get_backup_path(backup_name), "disks", disk_name
        )
        return sorted(
            archive_path
            for archive_path in self.metadata_files()
            if archive_path.startswith(metadata_directory)
        )

    def download_cloud_storage_metadata_archive(self, backup_meta, remote_path):
        return spool_metadata(self.metadata_files()[remote_path])

    def metadata_files(self) -> dict[str, list[tuple[str, bytes]]]:
        return {**self.copied_files, **self.cloud_storage_files}

    def upload_cloud_storage_metadata_files(
        self,
        backup_meta: BackupMetadata,
        remote_path: str,
        files: MetadataFiles,
        callback: Callable[[], None] | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        error = next(
            (
                error
                for suffix, error in self.metadata_errors.items()
                if remote_path.endswith(suffix)
            ),
            None,
        )
        if error:
            if on_error:
                on_error(error)
            raise error
        if isinstance(files, TemporaryMetadataArchive):
            materialized = []
            continuation = None
            while True:
                batch, continuation = files.read_batch(continuation)
                materialized.extend(batch)
                if continuation is None:
                    break
        else:
            materialized = list(files)
        self.cloud_storage_files[remote_path] = materialized
        if self.store:
            self.store.buckets.setdefault(("s3", ENDPOINT, DST_BUCKET), {})[
                remote_path
            ] = sum(len(data) for _, data in materialized)
        if callback:
            callback()


def _config(bucket: str, path_root: str) -> dict:
    config: dict[str, Any] = copy.deepcopy(DEFAULT_CONFIG)
    config["storage"]["credentials"] = {
        "endpoint_url": ENDPOINT,
        "access_key_id": "key",
        "secret_access_key": "secret",
        "bucket": bucket,
    }
    config["backup"]["path_root"] = path_root
    config["encryption"]["key"] = "k" * 32
    return config


def _part(
    checksum: str = "checksum1",
    link: str | None = None,
    link_part_name: str | None = None,
    size: int = 100,
) -> dict:
    return {
        "checksum": checksum,
        "bytes": size,
        "files": ["data.bin", "checksums.txt"],
        "tarball": True,
        "link": link,
        "link_part_name": link_part_name,
        "disk_name": "default",
        "encrypted": True,
    }


def _backup(
    name: str,
    *,
    state: BackupState = BackupState.CREATED,
    start_time: str = "2026-01-01 00:00:00 +0000",
    hostname: str = "host1",
    parts: dict | None = None,
    database: str = "db1",
    table_uuid: str | None = None,
    cloud_storage_disks: list[str] | None = None,
    local_key: str | None = "k" * 32,
) -> BackupMetadata:
    parts = parts or {}
    size = sum(p["bytes"] for p in parts.values())
    real_size = sum(p["bytes"] for p in parts.values() if not p["link"])
    return BackupMetadata.load(
        {
            "meta": {
                "name": name,
                "path": f"ch_backup/{name}",
                "hostname": hostname,
                "state": state.value,
                "start_time": start_time,
                "end_time": start_time,
                "time_format": TIME_FORMAT,
                "bytes": size,
                "real_bytes": real_size,
                "labels": {},
                **(
                    {
                        "local_data_encryption": build_data_encryption_identity(
                            {**DEFAULT_CONFIG["encryption"], "key": local_key}
                        )
                    }
                    if local_key is not None
                    else {}
                ),
                "version": "1.0.0",
                "ch_version": "25.3.1.1",
            },
            "databases": {
                database: {
                    "engine": "Atomic",
                    "tables": {
                        "t1": {
                            "engine": "MergeTree",
                            "uuid": table_uuid,
                            "parts": parts,
                        }
                    },
                }
            },
            "cloud_storage": {
                "encryption": True,
                "compression": True,
                "disks": cloud_storage_disks or [],
            },
        }
    )


class CopyTestContext:
    """
    Source and target storages with copier between them.
    """

    def __init__(
        self,
        source_backups: list[BackupMetadata],
        target_backups: list[BackupMetadata] | None = None,
        target_bucket: str = DST_BUCKET,
    ) -> None:
        self.store = FakeStore()
        self.config = _config(SRC_BUCKET, "ch_backup")
        self.target_config = _config(target_bucket, "ch_backup_copy")
        self.target_config["copy"]["only_with_data"] = False
        self.layout = FakeLayout("ch_backup", source_backups, self.store, self.config)
        self.target_layout = FakeLayout(
            "ch_backup_copy", target_backups or [], self.store, self.target_config
        )
        self.target_layout.source = self.layout
        self.ch_config = MagicMock()
        self.ch_config.config = {"storage_configuration": {"disks": {}}}

    @property
    def src_objects(self) -> dict[str, int]:
        return self.store.bucket(SRC_BUCKET)

    @property
    def dst_objects(self) -> dict[str, int]:
        return self.store.bucket(self.target_config["storage"]["credentials"]["bucket"])

    def copy(
        self,
        backup_names: list[str] | None = None,
        *,
        keep_going: bool = False,
        report: CopyReport | None = None,
        scopes: list[str] | None = None,
    ) -> tuple[list[str], list[str]]:
        """Copy test backups with scopes supplied through the target config."""
        self.target_config["copy"]["scopes"] = list(
            scopes if scopes is not None else DEFAULT_CONFIG["copy"]["scopes"]
        )
        for name in self.layout.backups:
            self.src_objects.setdefault(f"ch_backup/{name}/backup_struct.json", 100)
        copier = self.make_copier()
        with patch(
            "ch_backup.backup.copier.get_storage_engine", side_effect=self.store.engine
        ):
            return copier.copy(
                backup_names,
                keep_going=keep_going,
                report=report,
            )

    def make_copier(self) -> BackupCopier:
        return BackupCopier(
            self.config,  # type: ignore[arg-type]
            self.target_config,  # type: ignore[arg-type]
            self.layout,  # type: ignore[arg-type]
            self.target_layout,  # type: ignore[arg-type]
            self.ch_config,
        )

    def copied_paths(self) -> dict[str, str]:
        return {e.src_path: e.dst_path for e in self.target_layout.copied}


def _with_files(ctx: CopyTestContext, backup_name: str, files: dict[str, int]) -> None:
    for path, size in files.items():
        ctx.src_objects[f"ch_backup/{backup_name}/{path}"] = size


_LINKED_PART = "all_1_1_0"
_LINKED_TAR = f"data/db1/t1/{_LINKED_PART}/{_LINKED_PART}.tar"


def _linked_retry(*, listed=True):
    """Make a failed owner with one child pointing at the physical archive."""
    parts = {_LINKED_PART: _part()} if listed else {}
    previous = _backup("a", state=BackupState.FAILED, parts=copy.deepcopy(parts))
    if listed:
        previous.copy_scopes[CopyScope.FILES] = CopyScopeStatus.FAILED
    child = _backup("child", parts={_LINKED_PART: _part(link="a")})
    return CopyTestContext([_backup("a", parts=parts)], [previous, child])


@pytest.mark.parametrize(
    ("listed", "source_bytes", "journaled"),
    [
        (True, b"old", False),
        (True, b"new", False),
        (False, b"new", False),
        (True, b"new", True),
    ],
    ids=["identical-legacy", "changed-legacy", "orphan-data", "changed-after-journal"],
)
def test_retry_preserves_referenced_legacy_archive(listed, source_bytes, journaled):
    """A live reference protects the stored bytes even if its owner omits the part."""
    ctx = _linked_retry(listed=listed)
    if listed:
        ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.target_layout.store = ctx.store
    src, dst = ctx.config["storage"], ctx.target_config["storage"]
    source_path, target_path = (
        f"ch_backup/a/{_LINKED_TAR}",
        f"ch_backup_copy/a/{_LINKED_TAR}",
    )
    target = ctx.store.engine(dst)
    ctx.store.engine(src).upload_data(source_bytes, source_path)
    if journaled:
        target.upload_data(source_bytes, target_path)
        journal = CopyContext(target, "ch_backup_copy/a", ctx.layout.backups["a"])
        size = len(source_bytes)
        journal.record(CopyEntry(src, dst, source_path, target_path, size, size))
        journal.flush(force=True)
    target.upload_data(b"old", target_path)
    with pytest.raises(
        ClickhouseBackupError, match="backup child references a local part"
    ):
        ctx.copy(["a"], scopes=["files"])
    assert not ctx.target_layout.uploaded and not ctx.target_layout.copied
    assert ctx.target_layout.backups["child"].get_parts()[0].link == "a"
    assert target.download_data(target_path) == b"old"


def test_retry_preserves_the_published_owner_after_cloud_failure():
    """Keep local data and ownership when a cloud retry disables resume and enables deduplication."""
    ctx = _scoped_context()
    owner = ctx.layout.backups["b1"]
    raw = {**_part(), "encrypted": False}
    part = PartMetadata.load("db1", "t1", _LINKED_PART, raw)
    owner.add_part(part)
    size = calc_tarball_size(part.files, part.size)
    source = ctx.store.engine(ctx.config["storage"])
    target = ctx.store.engine(ctx.target_config["storage"])
    source_path = f"ch_backup/b1/{_LINKED_TAR}"
    target_path = f"ch_backup_copy/b1/{_LINKED_TAR}"
    source.upload_data(b"a" * size, source_path)
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["b1"], keep_going=True)
    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "completed",
        "cloud_storage": "failed",
    }

    ctx.target_layout.backups["other"] = _backup("other", parts={_LINKED_PART: raw})
    target.upload_data(b"a" * size, f"ch_backup_copy/other/{_LINKED_TAR}")
    source.upload_data(b"b" * size, source_path)
    ctx.target_config["copy"].update(resume=False, deduplication_age_limit={"days": 7})
    ctx.target_layout.copied.clear()
    ctx.target_layout.object_errors.clear()
    with patch("ch_backup.backup.copier.utcnow", return_value=owner.start_time):
        ctx.copy(["b1"])
    published = ctx.target_layout.backups["b1"]
    assert published.state == BackupState.CREATED
    assert published.get_parts()[0].link is None
    assert target.download_data(target_path) == b"a" * size
    assert target_path not in ctx.copied_paths().values()


def test_retry_stops_on_unreadable_retained_metadata():
    """Stop a legacy files retry when a retained backup cannot be read."""
    source = _backup("a", parts={_LINKED_PART: _part()})
    ctx = CopyTestContext(
        [source], [_backup("a", state=BackupState.FAILED), _backup("other")]
    )
    read = ctx.target_layout.get_backup

    def read_backup(name, use_light_meta=False, **kwargs):
        """Keep the neighbor's header available and its full metadata unreadable."""
        if name == "other" and not use_light_meta:
            raise StorageError("unreadable full metadata")
        return read(name, use_light_meta, **kwargs)

    with (
        patch.object(ctx.target_layout, "get_backup", side_effect=read_backup),
        pytest.raises(StorageError, match="unreadable full metadata"),
    ):
        ctx.copy(["a"], scopes=["files"])
    assert not ctx.target_layout.uploaded and not ctx.target_layout.copied


@pytest.mark.parametrize("orphan_prefix", [False, True])
def test_retry_blocks_referenced_owner_without_metadata(orphan_prefix):
    """An orphaned target prefix with live references cannot be claimed by a new copy."""
    ctx = _linked_retry()
    del ctx.target_layout.backups["a"]
    _with_files(ctx, "a", {_LINKED_TAR: 3})
    target = ctx.store.engine(ctx.target_config["storage"])
    if orphan_prefix:
        target.upload_data(b"old", f"ch_backup_copy/a/{_LINKED_TAR}")
    names = ["a", "child"] if orphan_prefix else ["child"]
    with (
        patch.object(ctx.target_layout, "get_backup_names", return_value=names),
        pytest.raises(
            ClickhouseBackupError,
            match=(
                "already contains data"
                if orphan_prefix
                else "backup child references a local part"
            ),
        ),
    ):
        ctx.copy(["a"], scopes=["files"])
    if orphan_prefix:
        assert target.download_data(f"ch_backup_copy/a/{_LINKED_TAR}") == b"old"
    else:
        assert not target.path_exists(f"ch_backup_copy/a/{_LINKED_TAR}")
    assert not ctx.target_layout.uploaded


def test_export_fork_preserves_source_detached_part_encryption() -> None:
    source = _backup("b1")
    source.add_detached_part(
        DetachedPartMetadata(
            "db1",
            "t1",
            "all_1_1_0",
            "",
            "checksum",
            100,
            ["data.bin"],
            True,
            "default",
            encrypted=False,
        )
    )
    target = source.fork_for_copy()
    target.mark_export_encrypted()
    assert target.get_detached_parts()[0].encrypted
    assert not source.get_detached_parts()[0].encrypted


def test_copy_backup_with_detached_object_storage_metadata() -> None:
    backup = _backup("b1")
    backup.add_detached_part(
        DetachedPartMetadata(
            database="db1",
            table="t1",
            name="all_1_1_0",
            reason="",
            checksum="checksum",
            size=100,
            files=["checksums.txt"],
            tarball=True,
            disk_name="object_storage",
            object_storage=True,
        )
    )
    ctx = CopyTestContext([backup])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx,
        "b1",
        {
            "backup_struct.json": 10,
            "backup_light_struct.json": 10,
            "detached/db1/t1/object_storage/all_1_1_0/all_1_1_0.tar": 100,
        },
    )

    assert ctx.copy() == (["b1"], [])
    assert (
        "ch_backup/b1/detached/db1/t1/object_storage/all_1_1_0/all_1_1_0.tar"
        in ctx.copied_paths()
    )


def test_copy_backup() -> None:
    ctx = CopyTestContext([_backup("b1", parts={"all_1_1_0": _part()})])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx,
        "b1",
        {
            "backup_struct.json": 10,
            "backup_light_struct.json": 10,
            "metadata/databases.tar": 20,
            "data/db1/t1/all_1_1_0/all_1_1_0.tar": 100,
        },
    )

    assert ctx.copy(["b1"]) == (["b1"], [])

    assert ctx.copied_paths() == {
        "ch_backup/b1/metadata/databases.tar": "ch_backup_copy/b1/metadata/databases.tar",
        "ch_backup/b1/data/db1/t1/all_1_1_0/all_1_1_0.tar": "ch_backup_copy/b1/data/db1/t1/all_1_1_0/all_1_1_0.tar",
    }
    assert all(not e.server_side for e in ctx.target_layout.copied)
    assert ctx.target_layout.uploaded == [
        ("b1", BackupState.CREATING),
        ("b1", BackupState.CREATED),
    ]
    target_backup = ctx.target_layout.backups["b1"]
    assert target_backup.path == "ch_backup_copy/b1"
    assert target_backup.copied_from == {
        "endpoint_url": ENDPOINT,
        "bucket": SRC_BUCKET,
        "path_root": "ch_backup",
    }
    assert target_backup.start_time == ctx.layout.backups["b1"].start_time
    assert target_backup.hostname == ctx.layout.backups["b1"].hostname


@pytest.mark.parametrize("server_side", [False, True])
def test_copy_skips_prefix_folder_marker(server_side: bool) -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["server_side_copy_mode"] = (
        "auto" if server_side else "disabled"
    )
    _with_files(ctx, "b1", {"": 0, "metadata/a.tar": 10, "metadata/empty": 0})

    assert ctx.copy(["b1"]) == (["b1"], [])

    copied = ctx.copied_paths()
    copied.update((src, dst) for _, src, dst in ctx.store.probes)
    assert copied == {
        "ch_backup/b1/metadata/a.tar": "ch_backup_copy/b1/metadata/a.tar",
        "ch_backup/b1/metadata/empty": "ch_backup_copy/b1/metadata/empty",
    }
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_copy_backup_with_server_side_copy() -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})

    ctx.copy(["b1"])

    # The first object is copied when probing server-side copy.
    assert ctx.store.probes == [
        (SRC_BUCKET, "ch_backup/b1/metadata/a.tar", "ch_backup_copy/b1/metadata/a.tar")
    ]
    assert [(e.dst_path, e.server_side) for e in ctx.target_layout.copied] == [
        ("ch_backup_copy/b1/metadata/b.tar", True)
    ]


def test_copy_backup_with_unavailable_server_side_copy() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.store.server_side_copy_available = False
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})

    ctx.copy(["b1"])

    assert len(ctx.store.probes) == 1
    assert [(e.dst_path, e.server_side) for e in ctx.target_layout.copied] == [
        ("ch_backup_copy/b1/metadata/a.tar", False),
        ("ch_backup_copy/b1/metadata/b.tar", False),
    ]


def test_no_server_side_copy_with_different_credentials() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["storage"]["credentials"]["access_key_id"] = "other"
    _with_files(ctx, "b1", {"metadata/a.tar": 1})

    ctx.copy(["b1"])

    assert not ctx.store.probes
    assert [e.server_side for e in ctx.target_layout.copied] == [False]


def _assert_signing_key(storage: dict, key: str) -> None:
    """Check which access key signs the request without contacting S3."""
    client = S3ClientFactory(storage).create_s3_client()
    request = client.generate_presigned_url("list_buckets")
    assert f"={key}" in request


@pytest.mark.parametrize(
    "profiles", [(), ("source",), ("target",), ("source", "target")]
)
def test_server_side_copy_cache_respects_credentials(aws_profile, profiles):
    """Use distinct disk credentials even when the backup buckets support native copy."""
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["server_side_copy_mode"] = "auto"
    ctx.target_config["copy"]["cloud_storage"]["target"]["bucket"] = DST_BUCKET
    ctx.ch_config.config["storage_configuration"]["disks"]["s3"][
        "endpoint"
    ] = f"{ENDPOINT}/{SRC_BUCKET}/data/"
    _with_files(ctx, "b1", {"metadata/databases.tar": 100})
    cloud = ctx.target_config["copy"]["cloud_storage"]
    for side in ("source", "target"):
        if side in profiles:
            cloud[side]["aws_config_file"] = aws_profile(side)
        elif profiles:
            cloud[side].update(access_key_id=side, secret_access_key=side + "-secret")

    assert ctx.copy(["b1"]) == (["b1"], [])

    entries = [e for e in ctx.target_layout.copied if e.dst_path.startswith("copies/")]
    assert len(entries) == 2
    assert all(not entry.server_side for entry in entries)
    for side in profiles:
        Path(cloud[side]["aws_config_file"]).unlink()
    _assert_signing_key(entries[0].src_storage, "source" if profiles else "disk_key")
    _assert_signing_key(entries[0].dst_storage, "target" if profiles else "key")
    assert ctx.copy(["b1"]) == ([], ["b1"])


@pytest.mark.parametrize("credential", ["access_key_id", "secret_access_key"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("second_mode", ["ineligible", "unavailable", "available"])
def test_copy_mode_cache_isolates_credentials(
    credential: str, reverse: bool, second_mode: str
) -> None:
    ctx = CopyTestContext([])
    second_source = copy.deepcopy(ctx.config["storage"])
    second_target = copy.deepcopy(ctx.target_config["storage"])
    second_source["credentials"][credential] = "different-credential"
    if second_mode != "ineligible":
        second_target["credentials"][credential] = "different-credential"
    entries = [
        CopyEntry(source, target, f"{group}/{name}", f"copy/{group}/{name}", 1, 1)
        for group, source, target in (
            ("a", ctx.config["storage"], ctx.target_config["storage"]),
            ("b", second_source, second_target),
        )
        for name in ("first", "second")
    ]
    if reverse:
        entries = entries[2:] + entries[:2]
    engines = []

    def make_engine(storage: dict) -> MagicMock:
        engine = MagicMock()
        engine.try_copy_object.return_value = (
            storage["credentials"][credential] != "different-credential"
            or second_mode == "available"
        )
        engines.append(engine)
        return engine

    with (
        patch("ch_backup.backup.copier.get_storage_engine", side_effect=make_engine),
        patch("ch_backup.backup.copier.logging") as logging,
    ):
        # pylint: disable-next=protected-access
        copied = list(ctx.make_copier()._resolve_copy_mode(CopyEntries(entries)))

    expected = {"copy/a/second": True, "copy/b/second": second_mode == "available"}
    if second_mode != "available":
        expected["copy/b/first"] = False
    assert {e.dst_path: e.server_side for e in copied} == expected
    assert len(engines) == (1 if second_mode == "ineligible" else 2)
    assert all(engine.try_copy_object.call_count == 1 for engine in engines)
    assert "different-credential" not in str(logging.mock_calls)


def test_copy_all_backups_oldest_first() -> None:
    ctx = CopyTestContext(
        [
            _backup("b2", start_time="2026-01-02 00:00:00 +0000"),
            _backup("b1", start_time="2026-01-01 00:00:00 +0000"),
            _backup("b3", state=BackupState.FAILED),
        ]
    )

    assert ctx.copy() == (["b1", "b2"], [])


def test_skip_already_copied_backup() -> None:
    backup = _backup("b1")
    ctx = CopyTestContext([backup], [copy.deepcopy(backup)])
    _with_files(ctx, "b1", {"metadata/a.tar": 1})

    assert ctx.copy(["b1"]) == ([], ["b1"])
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


def test_copy_skips_created_backup_with_different_data_encryption(
    capsys: pytest.CaptureFixture,
) -> None:
    ctx = _cloud_storage_context()
    target = copy.deepcopy(ctx.layout.backups["b1"])
    target.cloud_storage.data_encryption = build_data_encryption_identity(
        {
            "type": "nacl",
            "key": "x" * 32,
            "chunk_size": 8 * 1024 * 1024,
        }
    )
    ctx.target_layout.backups["b1"] = target
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True

    report = CopyReport()
    assert ctx.copy(["b1"], report=report) == ([], ["b1"])
    assert report.backups[0].skip_reason == (
        "already present in target storage with different cloud storage data encryption"
    )
    print_copy_report(report, None)
    assert report.backups[0].skip_reason in capsys.readouterr().out

    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


@pytest.mark.parametrize("state", [None, BackupState.CREATING, BackupState.FAILED])
@pytest.mark.parametrize("server_side", [False, True])
def test_retry_recopies_existing_objects(
    state: BackupState | None, server_side: bool
) -> None:
    backup = _backup("b1")
    target_backup = copy.deepcopy(backup)
    if state:
        target_backup.state = state
    ctx = CopyTestContext([backup], [target_backup] if state else [])
    ctx.target_config["copy"]["server_side_copy_mode"] = (
        "auto" if server_side else "disabled"
    )
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    # Same size does not establish that these are the source object's contents.
    ctx.dst_objects["ch_backup_copy/b1/metadata/a.tar"] = 1
    # Partially copied object
    ctx.dst_objects["ch_backup_copy/b1/metadata/b.tar"] = 1

    if state is None:
        before = ctx.dst_objects.copy()
        with pytest.raises(ClickhouseBackupError, match="already contains data"):
            ctx.copy(["b1"])
        assert ctx.dst_objects == before
        assert not ctx.target_layout.uploaded
        return

    assert ctx.copy(["b1"]) == (["b1"], [])
    copied = {e.dst_path for e in ctx.target_layout.copied}
    copied.update(dst for _, _, dst in ctx.store.probes)
    assert copied == {
        "ch_backup_copy/b1/metadata/a.tar",
        "ch_backup_copy/b1/metadata/b.tar",
    }


def test_backup_name_conflict() -> None:
    ctx = CopyTestContext([_backup("b1")], [_backup("b1", hostname="host2")])

    with pytest.raises(ClickhouseBackupError, match="is not a copy"):
        ctx.copy(["b1"])
    assert not ctx.target_layout.uploaded


def test_backup_in_invalid_state() -> None:
    ctx = CopyTestContext([_backup("b1", state=BackupState.PARTIALLY_DELETED)])

    with pytest.raises(ClickhouseBackupError, match='in the state "partially_deleted"'):
        ctx.copy(["b1"])


def test_failed_copying() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_layout.copy_error = RuntimeError("network error")
    _with_files(ctx, "b1", {"metadata/a.tar": 1})
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"

    with pytest.raises(RuntimeError):
        ctx.copy(["b1"])

    assert ctx.target_layout.uploaded == [
        ("b1", BackupState.CREATING),
        ("b1", BackupState.FAILED),
    ]
    assert ctx.target_layout.backups["b1"].exception == "RuntimeError: network error"


@pytest.mark.parametrize("fail_metadata_upload", [False, True])
def test_submission_failure_drains_pending_writes(fail_metadata_upload: bool) -> None:
    ctx = _cloud_storage_context()
    if fail_metadata_upload:
        tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
        ctx.layout.cloud_storage_files[tarball] = [
            (
                "part/data.bin",
                _object_storage_metadata(("data/xyz/aaa", 1000), version=5),
            )
        ]
    else:
        ctx.target_layout.copy_error = RuntimeError("submission failed")

    def drained(keep_going: bool = False) -> None:
        # FAILED must only become visible once all writes have settled.
        assert ctx.target_layout.backups["b1"].state == BackupState.CREATING

    with patch.object(ctx.target_layout, "wait", side_effect=drained) as wait:
        with patch.object(
            ctx.target_layout,
            "upload_cloud_storage_metadata_files",
            side_effect=RuntimeError("submission failed"),
        ):
            with pytest.raises(RuntimeError, match="submission failed"):
                ctx.copy(["b1"])
    assert wait.call_args_list[-1] == call(keep_going=True)
    assert wait.call_args_list.count(call(keep_going=True)) == 1
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED


def test_async_copy_failure_does_not_publish_created() -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1})
    with patch.object(
        ctx.target_layout, "wait", side_effect=RuntimeError("upload failed")
    ):
        with pytest.raises(RuntimeError, match="upload failed"):
            ctx.copy(["b1"])
    assert ctx.target_layout.uploaded == [
        ("b1", BackupState.CREATING),
        ("b1", BackupState.FAILED),
    ]


@pytest.mark.parametrize(
    ["section", "key", "value"],
    [
        ("encryption", "key", "x" * 32),
        ("encryption", "chunk_size", 1024),
        ("encryption", "type", "noop"),
        ("compression", "type", "lz4"),
    ],
)
def test_incompatible_target_config(section: str, key: str, value: Any) -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config[section][key] = value

    with pytest.raises(ConfigurationError, match=f"{section}.{key}"):
        ctx.copy(["b1"])


def test_same_storage() -> None:
    ctx = CopyTestContext([_backup("b1")], target_bucket=SRC_BUCKET)
    ctx.target_config["backup"]["path_root"] = "ch_backup/"

    with pytest.raises(ConfigurationError, match="are the same"):
        ctx.copy(["b1"])


def test_same_bucket_different_path_root() -> None:
    ctx = CopyTestContext([_backup("b1")], target_bucket=SRC_BUCKET)
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(ctx, "b1", {"metadata/a.tar": 1})

    assert ctx.copy(["b1"]) == (["b1"], [])
    assert ctx.copied_paths() == {
        "ch_backup/b1/metadata/a.tar": "ch_backup_copy/b1/metadata/a.tar"
    }


@pytest.mark.parametrize(
    ["database", "stored_database", "target_database"],
    [
        pytest.param("db1", "db1", "db1", id="escaped path"),
        pytest.param("my-db", "my-db", "my%2Ddb", id="legacy unescaped path"),
        pytest.param(
            "my-db", "my%2Ddb", "my%2Ddb", id="escaped path with special chars"
        ),
    ],
)
def test_linked_parts_are_copied_into_backup(
    database: str, stored_database: str, target_database: str
) -> None:
    b1 = _backup("b1", database=database, parts={"all_1_1_0": _part()})
    b2 = _backup(
        "b2",
        database=database,
        start_time="2026-01-02 00:00:00 +0000",
        parts={
            "all_1_1_0": _part(link="ch_backup/b1"),
            "all_2_2_0_3": _part(link="b1", link_part_name="all_2_2_0"),
            "all_3_3_0": _part(checksum="checksum3"),
        },
    )
    ctx = CopyTestContext([b1, b2])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    data_dir = f"data/{stored_database}/t1"
    target_data_dir = f"data/{target_database}/t1"
    _with_files(
        ctx,
        "b1",
        {
            f"{data_dir}/all_1_1_0/all_1_1_0.tar": 101,
            f"{data_dir}/all_2_2_0/all_2_2_0.tar": 102,
        },
    )
    _with_files(ctx, "b2", {f"{data_dir}/all_3_3_0/all_3_3_0.tar": 103})

    assert ctx.copy(["b2"]) == (["b2"], [])

    assert {(e.src_path, e.dst_path, e.size) for e in ctx.target_layout.copied} == {
        (
            f"ch_backup/b2/{data_dir}/all_3_3_0/all_3_3_0.tar",
            f"ch_backup_copy/b2/{data_dir}/all_3_3_0/all_3_3_0.tar",
            103,
        ),
        (
            f"ch_backup/b1/{data_dir}/all_1_1_0/all_1_1_0.tar",
            f"ch_backup_copy/b2/{target_data_dir}/all_1_1_0/all_1_1_0.tar",
            101,
        ),
        (
            f"ch_backup/b1/{data_dir}/all_2_2_0/all_2_2_0.tar",
            f"ch_backup_copy/b2/{target_data_dir}/all_2_2_0_3/all_2_2_0_3.tar",
            102,
        ),
    }
    target_backup = ctx.target_layout.backups["b2"]
    assert all(not part.link for part in target_backup.get_parts())
    assert all(not part.link_part_name for part in target_backup.get_parts())
    assert target_backup.real_size == target_backup.size == 300


def test_links_to_copied_backups_are_kept() -> None:
    b1 = _backup("b1", parts={"all_1_1_0": _part(), "all_2_2_0": _part()})
    b2 = _backup(
        "b2",
        start_time="2026-01-02 00:00:00 +0000",
        parts={
            "all_1_1_0": _part(link="b1"),
            "all_2_2_0_3": _part(link="b1", link_part_name="all_2_2_0"),
        },
    )
    ctx = CopyTestContext([b1, b2])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx,
        "b1",
        {
            "data/db1/t1/all_1_1_0/all_1_1_0.tar": 101,
            "data/db1/t1/all_2_2_0/all_2_2_0.tar": 102,
        },
    )

    assert ctx.copy() == (["b1", "b2"], [])

    assert {e.dst_path for e in ctx.target_layout.copied} == {
        "ch_backup_copy/b1/data/db1/t1/all_1_1_0/all_1_1_0.tar",
        "ch_backup_copy/b1/data/db1/t1/all_2_2_0/all_2_2_0.tar",
    }
    target_backup = ctx.target_layout.backups["b2"]
    assert [(p.link, p.link_part_name) for p in target_backup.get_parts()] == [
        ("b1", None),
        ("b1", "all_2_2_0"),
    ]
    assert target_backup.real_size == 0


def test_links_are_not_kept_if_part_differs_in_target() -> None:
    b1 = _backup("b1", parts={"all_1_1_0": _part()})
    b2 = _backup(
        "b2",
        start_time="2026-01-02 00:00:00 +0000",
        parts={"all_1_1_0": _part(link="b1")},
    )
    target_b1 = _backup("b1", parts={"all_1_1_0": _part(checksum="other")})
    ctx = CopyTestContext([b1, b2], [target_b1])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(ctx, "b1", {"data/db1/t1/all_1_1_0/all_1_1_0.tar": 101})

    ctx.copy(["b2"])

    assert [e.dst_path for e in ctx.target_layout.copied] == [
        "ch_backup_copy/b2/data/db1/t1/all_1_1_0/all_1_1_0.tar"
    ]
    assert not ctx.target_layout.backups["b2"].get_parts()[0].link


def test_missing_linked_part() -> None:
    b2 = _backup("b2", parts={"all_1_1_0": _part(link="b1")})
    ctx = CopyTestContext([b2])

    with pytest.raises(ClickhouseBackupError, match="is not found in source storage"):
        ctx.copy(["b2"])
    assert not ctx.target_layout.uploaded


@pytest.mark.parametrize("stored_database", ["my-db", "my%2Ddb"])
@pytest.mark.parametrize("keep_going", [False, True])
def test_copy_partial_linked_part_files_and_retry(
    stored_database: str, keep_going: bool
) -> None:
    part = {
        **_part(link="owner", link_part_name="all_1_1_0"),
        "tarball": False,
        "files": ["checksums.txt", "data.bin", "columns.txt"],
    }
    ctx = CopyTestContext(
        [_backup("child", database="my-db", parts={"all_1_1_0_2": part})]
    )
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    part_dir = f"data/{stored_database}/t1/all_1_1_0"
    _with_files(ctx, "owner", {f"{part_dir}/data.bin": 100})
    report = CopyReport()

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=keep_going, report=report)
    if keep_going:
        result = report.backups[0]
        assert (result.objects_total, result.objects_copied) == (1, 1)
        assert result.known_bytes_copied == 100
        assert [e["source"] for e in result.errors] == [
            f"owner/{part_dir}/checksums.txt",
            f"owner/{part_dir}/columns.txt",
        ]
        assert ctx.copied_paths() == {
            f"ch_backup/owner/{part_dir}/data.bin": (
                "ch_backup_copy/child/data/my%2Ddb/t1/all_1_1_0_2/data.bin"
            )
        }
        failed = ctx.target_layout.backups["child"]
        assert failed.state == BackupState.FAILED
        assert failed.get_parts()[0].link == "owner"
    else:
        assert not ctx.target_layout.uploaded
        assert not ctx.target_layout.copied
        assert len(report.backups[0].errors) == 1

    # Repair the other source layout: the retry must reuse the same target path
    # so a partial escaped directory cannot shadow a complete legacy directory.
    retry_database = "my-db" if stored_database == "my%2Ddb" else "my%2Ddb"
    retry_part_dir = f"data/{retry_database}/t1/all_1_1_0"
    _with_files(
        ctx,
        "owner",
        {
            f"{retry_part_dir}/data.bin": 100,
            f"{retry_part_dir}/checksums.txt": 1,
            f"{retry_part_dir}/columns.txt": 2,
        },
    )
    assert ctx.copy(keep_going=keep_going, report=report) == (["child"], [])
    target = ctx.target_layout.backups["child"]
    assert target.state == BackupState.CREATED
    assert target.get_parts()[0].link is None
    assert target.get_parts()[0].link_part_name is None
    assert report.backups[0].objects_copied == 3
    assert report.backups[0].known_bytes_copied == 103
    assert not report.backups[0].errors
    assert all("/my%2Ddb/" in path for path in ctx.copied_paths().values())


def test_copy_linked_part_prefers_complete_legacy_directory() -> None:
    part = {**_part(link="owner"), "tarball": False}
    ctx = CopyTestContext(
        [_backup("child", database="my-db", parts={"all_1_1_0": part})]
    )
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx,
        "owner",
        {
            "data/my%2Ddb/t1/all_1_1_0/data.bin": 99,
            "data/my-db/t1/all_1_1_0/data.bin": 100,
            "data/my-db/t1/all_1_1_0/checksums.txt": 1,
        },
    )
    assert ctx.copy(keep_going=True) == (["child"], [])
    assert len(ctx.target_layout.copied) == 2
    assert all("/my-db/" in path for path in ctx.copied_paths())
    assert all("/my%2Ddb/" in path for path in ctx.copied_paths().values())


def _object_storage_metadata(*objects: tuple[str, int], version: int = 3) -> bytes:
    lines = [str(version), f"{len(objects)}\t{sum(size for _, size in objects)}"]
    lines.extend(f"{size}\t{key}" for key, size in objects)
    lines.extend(["1", "0", ""])
    if version >= 4:
        lines.append("")
    return "\n".join(lines).encode()


def _cloud_storage_context(backup_name: str = "b1") -> CopyTestContext:
    ctx = CopyTestContext([_backup(backup_name, cloud_storage_disks=["s3"])])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.target_config["copy"]["cloud_storage"]["target"]["bucket"] = "disk-copy"
    ctx.target_config["copy"]["cloud_storage"]["target"]["path"] = "copies/"
    ctx.ch_config.config = {
        "storage_configuration": {
            "disks": {
                "s3": {
                    "type": "s3",
                    "endpoint": "http://minio:9000/cloud-storage/data/",
                    "access_key_id": "disk_key",
                    "secret_access_key": "disk_secret",
                }
            }
        }
    }
    tarball = f"ch_backup/{backup_name}/disks/s3/db1/t1.tar.gz"
    _with_files(ctx, backup_name, {"disks/s3/db1/t1.tar.gz": 50})
    ctx.layout.cloud_storage_files[tarball] = [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(("xyz/aaa", 1000)),
        ),
        (
            "store/abc/uuid/all_1_1_0/checksums.txt",
            _object_storage_metadata(("xyz/bbb", 10)),
        ),
        # Hardlinked file of a mutated part references the same object.
        (
            "store/abc/uuid/all_1_1_0_2/data.bin",
            _object_storage_metadata(("xyz/aaa", 1000)),
        ),
        ("store/abc/uuid/all_1_1_0/frozen_metadata.txt", b"garbage"),
    ]
    return ctx


@pytest.mark.parametrize("backup_name", ["b1", "backup-1"])
def test_cloud_storage(backup_name: str) -> None:
    ctx = _cloud_storage_context(backup_name)

    assert ctx.copy([backup_name]) == ([backup_name], [])

    disk_entries = {
        (
            e.src_storage["credentials"]["bucket"],
            e.src_storage["credentials"]["endpoint_url"],
            e.src_storage["credentials"]["access_key_id"],
            e.src_path,
            e.dst_storage["credentials"]["bucket"],
            e.dst_storage["credentials"]["endpoint_url"],
            e.dst_path,
            e.size,
        )
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    }
    assert disk_entries == {
        (
            "cloud-storage",
            "http://minio:9000",
            "disk_key",
            "data/xyz/aaa",
            "disk-copy",
            ENDPOINT,
            f"copies/{backup_name}/xyz/aaa",
            1000,
        ),
        (
            "cloud-storage",
            "http://minio:9000",
            "disk_key",
            "data/xyz/bbb",
            "disk-copy",
            ENDPOINT,
            f"copies/{backup_name}/xyz/bbb",
            10,
        ),
    }
    # Tarballs with cloud storage metadata are copied too.
    assert (
        f"{ctx.target_layout.get_backup_path(backup_name)}/disks/s3/db1/t1.tar.gz"
        in ctx.copied_paths().values()
    )
    assert ctx.target_layout.backups[backup_name].cloud_storage.source == {
        "endpoint_url": ENDPOINT,
        "bucket": "disk-copy",
        "path": f"copies/{backup_name}",
    }


@pytest.mark.parametrize("side", ["source", "target"])
def test_cloud_copy_validates_profiles_only_for_used_scopes(tmp_path, side):
    """A bad cloud profile must not prevent independent work."""
    ctx = _cloud_storage_context()
    profile = tmp_path / "invalid"
    profile.write_text("[default]\nregion=us-east-1\n")
    ctx.target_config["copy"]["cloud_storage"][side]["aws_config_file"] = str(profile)
    with pytest.raises(ConfigurationError, match="credential_process"):
        ctx.copy()
    assert not ctx.target_layout.uploaded and not ctx.target_layout.copied

    ctx.layout.backups["local"] = _backup("local")
    _with_files(ctx, "local", {"metadata/a.tar": 1})
    with pytest.raises(ClickhouseBackupError, match="Copy failed for 1 backup.*b1"):
        ctx.copy(keep_going=True)
    assert set(ctx.target_layout.backups) == {"local"}
    assert set(ctx.copied_paths()) == {"ch_backup/local/metadata/a.tar"}
    assert ctx.copy(["b1"], scopes=["files"]) == (["b1"], [])


def test_cloud_storage_data_encryption_requires_key() -> None:
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True
    ctx.config["encryption"]["key"] = None
    ctx.target_config["encryption"]["key"] = None

    with pytest.raises(ConfigurationError, match="data_encryption.key"):
        ctx.copy(["b1"])

    assert not ctx.target_layout.uploaded


def test_copy_preserves_encrypted_cloud_storage_object_size() -> None:
    ctx = _cloud_storage_context()
    data_encryption = {
        "version": 1,
        "type": "nacl",
        "chunk_size": 8 * 1024 * 1024,
        "key_id": "source-key",
    }
    ctx.layout.backups["b1"].cloud_storage.data_encryption = data_encryption
    ctx.config["encryption"]["key"] = None
    ctx.target_config["encryption"]["key"] = None

    ctx.copy(["b1"])

    disk_entries = [
        entry
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert disk_entries
    assert all(not entry.encrypt for entry in disk_entries)
    assert {(entry.size, entry.dst_size) for entry in disk_entries} == {
        (10, 50),
        (1000, 1040),
    }
    assert (
        ctx.target_layout.backups["b1"].cloud_storage.data_encryption == data_encryption
    )


def test_copy_skips_disk_prefix_folder_marker() -> None:
    ctx = _cloud_storage_context("backup-1")
    _with_files(ctx, "backup-1", {"disks/": 0})

    assert ctx.copy(["backup-1"]) == (["backup-1"], [])

    copied = ctx.copied_paths()
    assert "ch_backup/backup-1/disks/" not in copied
    assert "ch_backup_copy/backup-1/disks/s3/db1/t1.tar.gz" in copied.values()


def test_cloud_storage_source_override() -> None:
    ctx = _cloud_storage_context()
    source_conf = ctx.target_config["copy"]["cloud_storage"]["source"]
    source_conf["bucket"] = "other-bucket"
    source_conf["path"] = "other/path"

    ctx.copy(["b1"])

    assert {
        (
            e.src_storage["credentials"]["endpoint_url"],
            e.src_storage["credentials"]["bucket"],
            e.src_path,
        )
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    } == {
        ("http://minio:9000", "other-bucket", "other/path/xyz/aaa"),
        ("http://minio:9000", "other-bucket", "other/path/xyz/bbb"),
    }


@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize("virtual_host", [False, True])
@pytest.mark.parametrize("stored_source", [False, True])
@pytest.mark.parametrize(
    "overrides",
    [
        {},
        {"path": "other/path"},
        {"bucket": "other-bucket"},
        {"bucket": "other-bucket", "path": "other/path"},
        {"path": ""},
        {"bucket": "other-bucket", "path": ""},
        {"endpoint_url": "http://override:9000"},
    ],
)
def test_cloud_source_overrides_are_independent(
    version: int, virtual_host: bool, stored_source: bool, overrides: dict
) -> None:
    ctx = _cloud_storage_context()
    base: CloudStorageSource = {
        "endpoint_url": "http://minio:9000",
        "bucket": "cloud-storage",
        "path": "data",
    }
    if virtual_host:
        ctx.ch_config.config["storage_configuration"]["disks"]["s3"][
            "endpoint"
        ] = "https://cloud-storage.s3.mds.yandex.net/data/"
        base["endpoint_url"] = "https://s3.mds.yandex.net"
    if stored_source:
        base = {
            "endpoint_url": base["endpoint_url"],
            "bucket": "previous",
            "path": "previous/b1",
        }
        ctx.layout.backups["b1"].cloud_storage.source = base
    if version == 5:
        ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
            (
                "part/data.bin",
                _object_storage_metadata(
                    (base["path"] + "/xyz/aaa", 1000),
                    (base["path"] + "/xyz/bbb", 10),
                    version=5,
                ),
            )
        ]
    ctx.target_config["copy"]["cloud_storage"]["source"].update(overrides)
    expected = {**base, **overrides}

    ctx.copy(["b1"])

    entries = [
        e
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert {e.src_path for e in entries} == {
        os.path.join(expected["path"], key) for key in ("xyz/aaa", "xyz/bbb")
    }
    assert {e.dst_path for e in entries} == {
        "copies/b1/xyz/aaa",
        "copies/b1/xyz/bbb",
    }
    for entry in entries:
        credentials = entry.src_storage["credentials"]
        assert credentials["endpoint_url"] == expected["endpoint_url"]
        assert credentials["bucket"] == expected["bucket"]
    if version == 5:
        assert ctx.target_layout.cloud_storage_files[
            "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
        ] == [
            (
                "part/data.bin",
                _object_storage_metadata(
                    ("copies/b1/xyz/aaa", 1000),
                    ("copies/b1/xyz/bbb", 10),
                    version=5,
                ),
            )
        ]


@pytest.mark.parametrize("stored_source", [False, True])
@pytest.mark.parametrize("override", ["other/path", ""])
def test_full_key_source_path_override_from_bucket_root(
    stored_source: bool, override: str
) -> None:
    ctx = _cloud_storage_context()
    if stored_source:
        ctx.layout.backups["b1"].cloud_storage.source = {
            "endpoint_url": ENDPOINT,
            "bucket": "source",
            "path": "",
        }
    else:
        ctx.ch_config.config["storage_configuration"]["disks"]["s3"][
            "endpoint"
        ] = f"{ENDPOINT}/source/"
    ctx.target_config["copy"]["cloud_storage"]["source"]["path"] = override
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        ("part/data.bin", _object_storage_metadata(("xyz/aaa", 1000), version=5))
    ]

    ctx.copy(["b1"])

    assert [
        (e.src_path, e.dst_path)
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    ] == [(os.path.join(override, "xyz/aaa"), "copies/b1/xyz/aaa")]


@pytest.mark.parametrize("override", ["other/path", ""])
@pytest.mark.parametrize(
    "key,known_prefix,error",
    [
        ("data/xyz/aaa", False, "original source prefix is unknown"),
        ("other/path2/aaa", False, "original source prefix is unknown"),
        ("other/xyz/aaa", True, "outside original source prefix"),
        ("database/xyz/aaa", True, "outside original source prefix"),
        ("data", True, "outside original source prefix"),
    ],
)
def test_unmappable_full_key_override_fails_before_writes(
    override: str, key: str, known_prefix: bool, error: str
) -> None:
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["server_side_copy_mode"] = "auto"
    ctx.target_config["copy"]["cloud_storage"]["source"].update(
        bucket="source", path=override
    )
    if not known_prefix:
        ctx.ch_config.config = {}
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        ("part/data.bin", _object_storage_metadata((key, 1000), version=5))
    ]

    with pytest.raises(ConfigurationError, match=error) as raised:
        ctx.copy(["b1"])

    assert key in str(raised.value)
    assert not ctx.store.probes
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied
    assert not ctx.target_layout.cloud_storage_files


@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize("profiles", [False, True])
def test_explicit_cloud_source_without_disk_configuration(
    version, profiles, aws_profile
):
    ctx = _cloud_storage_context()
    ctx.ch_config.config = {}
    if profiles:
        for side, config in (("source", ctx.config), ("target", ctx.target_config)):
            storage = config["storage"]
            keys = storage["credentials"]
            del keys["access_key_id"], keys["secret_access_key"]
            keys["aws_config_file"] = aws_profile(side)
            validate_aws_config(storage)
            Path(keys["aws_config_file"]).unlink()
            _assert_signing_key(storage, side)
    ctx.target_config["copy"]["cloud_storage"]["source"]["bucket"] = "source"
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        (
            "part/data.bin",
            _object_storage_metadata(
                ("xyz/aaa", 1000), ("xyz/bbb", 10), version=version
            ),
        )
    ]
    assert ctx.copy(["b1"]) == (["b1"], [])
    entries = [
        e
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert {e.src_path for e in entries} == {"xyz/aaa", "xyz/bbb"}
    assert all(
        e.src_storage["credentials"]["endpoint_url"] == ENDPOINT for e in entries
    )
    _assert_signing_key(entries[0].src_storage, "source" if profiles else "key")
    _assert_signing_key(entries[0].dst_storage, "target" if profiles else "key")


def test_copy_rejects_unconfigured_stored_endpoint_before_requests() -> None:
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["server_side_copy_mode"] = "auto"
    # Bucket/path overrides must not authorize the endpoint from metadata.
    ctx.target_config["copy"]["cloud_storage"]["source"].update(
        bucket="source", path="data"
    )
    ctx.layout.backups["b1"].cloud_storage.source = {
        "endpoint_url": "http://127.0.0.1:9000",
        "bucket": "source",
        "path": "data",
    }

    with pytest.raises(
        ConfigurationError, match=r"copy\.cloud_storage\.source\.endpoint_url"
    ):
        ctx.copy(["b1"])

    assert not ctx.store.probes
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


@pytest.mark.parametrize("endpoint_override", [None, "http://other-s3:9000"])
@pytest.mark.parametrize("default_endpoint", [False, True])
@pytest.mark.parametrize("profiles", [False, True])
def test_cloud_storage_of_copied_backup(
    endpoint_override, default_endpoint, profiles, aws_profile, monkeypatch
):
    ctx = _cloud_storage_context()
    ctx.ch_config.config = {}
    configured_endpoint = None if default_endpoint else ENDPOINT
    ctx.config["storage"]["credentials"]["endpoint_url"] = configured_endpoint
    ctx.target_config["storage"]["credentials"]["endpoint_url"] = configured_endpoint
    if default_endpoint:
        ctx.store.buckets[("s3", None, SRC_BUCKET)] = ctx.src_objects
    if profiles:
        cloud = ctx.target_config["copy"]["cloud_storage"]
        for side in ("source", "target"):
            cloud[side]["aws_config_file"] = aws_profile(side)
        ctx.target_config["storage"]["boto_config"]["region_name"] = "eu-central-1"
    source_endpoint = endpoint_override or configured_endpoint
    ctx.layout.backups["b1"].cloud_storage.source = {
        "endpoint_url": (source_endpoint or "https://s3.amazonaws.com") + "/",
        "bucket": "copied-disk-data",
        "path": "prev/b1",
    }
    ctx.target_config["copy"]["cloud_storage"]["source"][
        "endpoint_url"
    ] = endpoint_override

    assert ctx.copy(["b1"]) == (["b1"], [])
    entries = [
        e
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    if default_endpoint and profiles:
        target = entries[0].dst_storage
        assert target["credentials"]["endpoint_url"] is None
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://other.invalid")
        client = S3ClientFactory(target).create_s3_client()
        assert client.meta.endpoint_url == "https://s3.eu-central-1.amazonaws.com"
        assert "target" in client.generate_presigned_url("list_buckets")

    assert {
        (
            e.src_storage["credentials"]["endpoint_url"],
            e.src_storage["credentials"]["bucket"],
            e.src_path,
        )
        for e in entries
    } == {
        (source_endpoint, "copied-disk-data", "prev/b1/xyz/aaa"),
        (source_endpoint, "copied-disk-data", "prev/b1/xyz/bbb"),
    }


def test_cloud_storage_recopies_existing_objects() -> None:
    """An ordinary copy overwrites an existing cold object."""
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    cold = ctx.store.bucket("disk-copy")
    cold["copies/b1/xyz/aaa"] = 999

    ctx.copy(["b1"])

    assert cold["copies/b1/xyz/aaa"] == 1000
    assert "copies/b1/xyz/bbb" in {e.dst_path for e in ctx.target_layout.copied}


@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize(
    "key",
    ["/unrelated", "../unrelated", "data/../../unrelated", "./data", "data/./object"],
)
def test_unsafe_cloud_keys_fail_before_any_writes(version: int, key: str) -> None:
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["server_side_copy_mode"] = "auto"
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        ("part/data.bin", _object_storage_metadata((key, 1000), version=version)),
    ]
    with pytest.raises(ClickhouseBackupError, match="Unsafe copy object key"):
        ctx.copy(["b1"])
    assert not ctx.store.probes
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied
    assert not ctx.target_layout.cloud_storage_files


@pytest.mark.parametrize(
    "key", ["", "/other", "../other", "metadata/../../other", "metadata/./file"]
)
def test_unsafe_backup_file_keys_fail_before_any_writes(key: str) -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {key: 10})
    with pytest.raises(ClickhouseBackupError, match="Unsafe copy object key"):
        ctx.copy(["b1"])
    assert not ctx.store.probes
    assert not ctx.target_layout.uploaded


def test_rewritten_metadata_must_stay_in_target_backup() -> None:
    ctx = _cloud_storage_context()
    ctx.layout.cloud_storage_files = {
        "ch_backup/b1/disks/s3/../../../other-backup/t1.tar.gz": [
            (
                "part/data.bin",
                _object_storage_metadata(("data/xyz/aaa", 1000), version=5),
            ),
        ]
    }
    with pytest.raises(ClickhouseBackupError, match="Unsafe copy object key"):
        ctx.copy(["b1"])
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.cloud_storage_files


@pytest.mark.parametrize(
    "backup_root,payload_root",
    [
        ("backups/", "/backups"),
        ("backups", "backups/cloud"),
        ("backups/metadata", "backups"),
        ("backups", ""),
        ("", "cloud"),
    ],
)
def test_copy_rejects_overlapping_external_cloud_destination(backup_root, payload_root):
    ctx = _cloud_storage_context()
    ctx.target_config["backup"]["path_root"] = ctx.target_layout.path_root = backup_root
    ctx.target_config["copy"]["cloud_storage"]["target"].update(
        bucket=DST_BUCKET, endpoint_url=ENDPOINT + "/", path=payload_root
    )
    with pytest.raises(ConfigurationError, match="overlap"):
        ctx.copy(["b1"])
    assert not ctx.dst_objects
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


@pytest.mark.parametrize(
    "bucket,path", [(DST_BUCKET, "ch_backup_copy2"), ("disk-copy", "ch_backup_copy")]
)
def test_copy_accepts_separate_external_cloud_destination(bucket, path):
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["cloud_storage"]["target"].update(
        bucket=bucket, path=path
    )
    assert ctx.copy(["b1"]) == (["b1"], [])


def test_cloud_storage_without_target_bucket() -> None:
    ctx = _cloud_storage_context()
    ctx.target_config["copy"]["cloud_storage"]["target"]["bucket"] = None

    with pytest.raises(ConfigurationError, match="--target-cloud-storage-bucket"):
        ctx.copy()
    assert not ctx.target_layout.uploaded


def test_cloud_storage_without_disk_config() -> None:
    ctx = _cloud_storage_context()
    ctx.ch_config.config = {}

    with pytest.raises(ConfigurationError, match="--cloud-storage-source-bucket"):
        ctx.copy(["b1"])
    assert not ctx.target_layout.uploaded


@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize(
    "endpoint,service_endpoint,bucket,prefix",
    [
        pytest.param(
            "https://cloud-storage-cluster-id.s3.mds.yandex.net/cloud_storage/cluster-id/shard1/",
            "https://s3.mds.yandex.net",
            "cloud-storage-cluster-id",
            "cloud_storage/cluster-id/shard1",
            id="reviewer-example",
        ),
        pytest.param(
            "https://cloud-storage.s3.us-east-1.amazonaws.com/data/",
            "https://s3.us-east-1.amazonaws.com",
            "cloud-storage",
            "data",
            id="aws-regional",
        ),
        pytest.param(
            "https://cloud-storage.s3-us-west-2.amazonaws.com/data/",
            "https://s3-us-west-2.amazonaws.com",
            "cloud-storage",
            "data",
            id="aws-legacy-regional",
        ),
        pytest.param(
            "https://cloud.storage.s3.mds.yandex.net:9443/data/",
            "https://s3.mds.yandex.net:9443",
            "cloud.storage",
            "data",
            id="dotted-bucket-and-port",
        ),
        pytest.param(
            "https://cloud-storage.s3.amazonaws.com",
            "https://s3.amazonaws.com",
            "cloud-storage",
            "",
            id="virtual-host-no-path",
        ),
        pytest.param(
            "https://cloud-storage.s3.amazonaws.com/",
            "https://s3.amazonaws.com",
            "cloud-storage",
            "",
            id="virtual-host-root",
        ),
        pytest.param(
            "https://s3.us-east-1.amazonaws.com/cloud-storage/data/",
            "https://s3.us-east-1.amazonaws.com",
            "cloud-storage",
            "data",
            id="aws-path-style",
        ),
        pytest.param(
            "http://minio:9000/cloud-storage/data/",
            "http://minio:9000",
            "cloud-storage",
            "data",
            id="path-style-with-port",
        ),
        pytest.param(
            "https://objects.example.net/cloud-storage/",
            "https://objects.example.net",
            "cloud-storage",
            "",
            id="custom-path-style-root",
        ),
        pytest.param(
            "http://192.168.64.6:9000/cloud-storage/data/",
            "http://192.168.64.6:9000",
            "cloud-storage",
            "data",
            id="ip-path-style",
        ),
        pytest.param(
            "https://bucket.vpce-123.s3.us-east-1.vpce.amazonaws.com/cloud-storage/data/",
            "https://bucket.vpce-123.s3.us-east-1.vpce.amazonaws.com",
            "cloud-storage",
            "data",
            id="aws-private-link",
        ),
        pytest.param(
            "https://bucket.vpce-123.s3.us-east-1.vpce.amazonaws.com:443/cloud-storage/data/",
            "https://bucket.vpce-123.s3.us-east-1.vpce.amazonaws.com:443",
            "cloud-storage",
            "data",
            id="aws-private-link-with-port",
        ),
    ],
)
def test_cloud_storage_disk_endpoints(
    version: int, endpoint: str, service_endpoint: str, bucket: str, prefix: str
) -> None:
    ctx = _cloud_storage_context()
    ctx.ch_config.config["storage_configuration"]["disks"]["s3"]["endpoint"] = endpoint
    source_key = os.path.join(prefix, "xyz/aaa")
    metadata_key = source_key if version == 5 else "xyz/aaa"
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    file_name = "store/abc/uuid/all_1_1_0/data.bin"
    ctx.layout.cloud_storage_files[tarball] = [
        (file_name, _object_storage_metadata((metadata_key, 1000), version=version))
    ]

    assert ctx.copy(["b1"]) == (["b1"], [])

    disk_entries = [
        e
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert {
        (
            e.src_storage["credentials"]["endpoint_url"],
            e.src_storage["credentials"]["bucket"],
            e.src_path,
            e.dst_path,
        )
        for e in disk_entries
    } == {
        (
            service_endpoint,
            bucket,
            source_key,
            "copies/b1/xyz/aaa",
        )
    }
    assert disk_entries[0].src_storage["credentials"]["access_key_id"] == "disk_key"
    assert (
        disk_entries[0].src_storage["boto_config"]
        == ctx.config["storage"]["boto_config"]
    )
    target_tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    if version == 5:
        assert target_tarball not in {e.dst_path for e in ctx.target_layout.copied}
        assert ctx.target_layout.cloud_storage_files[target_tarball] == [
            (
                file_name,
                _object_storage_metadata(("copies/b1/xyz/aaa", 1000), version=5),
            )
        ]
    else:
        assert target_tarball in ctx.copied_paths().values()
        assert not ctx.target_layout.cloud_storage_files
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


@pytest.fixture
def sealed_rewritten_archives(monkeypatch: pytest.MonkeyPatch) -> None:
    """Require planners to release archive descriptors before retaining their paths."""

    def retain(path, files):
        """Check the completed archive remains readable after its writer closes."""
        assert isinstance(files, TemporaryMetadataArchive)
        assert Path(files.path()).is_file()
        return _RewrittenTarball(path, files)

    monkeypatch.setattr("ch_backup.backup.copier._RewrittenTarball", retain)


@pytest.mark.usefixtures("sealed_rewritten_archives")
@pytest.mark.parametrize("worker", [False, True])
def test_cloud_storage_full_object_keys(worker: bool) -> None:
    ctx = _cloud_storage_context()
    other_key = "other/xyz/ccc"
    if worker:
        ctx.ch_config.config = {}
        ctx.target_config["copy"]["cloud_storage"]["source"].update(
            bucket="source", path="data/"
        )
        other_key = "data/other/xyz/ccc"
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[tarball] = [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(("data/xyz/aaa", 1000), version=5),
        ),
        (
            "store/abc/uuid/all_1_1_0/count.txt",
            _object_storage_metadata((other_key, 1), version=5),
        ),
        (
            "store/abc/uuid/all_1_1_0/checksums.txt",
            _object_storage_metadata(("xyz/bbb", 10), version=4),
        ),
    ]

    ctx.copy(["b1"])

    assert {
        (e.src_path, e.dst_path)
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    } == {
        ("data/xyz/aaa", "copies/b1/xyz/aaa"),
        (other_key, "copies/b1/other/xyz/ccc"),
        ("data/xyz/bbb", "copies/b1/xyz/bbb"),
    }
    # Tarball is uploaded with rewritten full object keys instead of copying as is.
    target_tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    assert target_tarball not in {e.dst_path for e in ctx.target_layout.copied}
    assert ctx.target_layout.cloud_storage_files[target_tarball] == [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(("copies/b1/xyz/aaa", 1000), version=5),
        ),
        (
            "store/abc/uuid/all_1_1_0/count.txt",
            _object_storage_metadata(("copies/b1/other/xyz/ccc", 1), version=5),
        ),
        (
            "store/abc/uuid/all_1_1_0/checksums.txt",
            _object_storage_metadata(("xyz/bbb", 10), version=4),
        ),
    ]


def test_cloud_storage_unsupported_metadata() -> None:
    ctx = _cloud_storage_context()
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[tarball] = [
        ("store/abc/uuid/all_1_1_0/data.bin", b"1\n1\t10\n10\tdata/xyz\n0\n")
    ]

    with pytest.raises(ClickhouseBackupError, match="version 1 is not supported"):
        ctx.copy(["b1"])
    assert not ctx.target_layout.uploaded


@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize(
    "linked,owner_status",
    [(False, "legacy"), (True, "legacy"), (True, "pending"), (True, "descriptor")],
)
@pytest.mark.usefixtures("sealed_rewritten_archives")
@pytest.mark.parametrize("source_path_override", [None, "other/path"])
def test_full_cloud_storage_copy(
    version: int, linked: bool, owner_status: str, source_path_override: str | None
) -> None:
    part = {
        **_part(
            link="base" if linked else None,
            link_part_name="all_1_1_0" if linked else None,
        ),
        "disk_name": "s3",
    }
    backup = _backup(
        "backup-1", parts={"all_1_1_0_2": part}, cloud_storage_disks=["s3"]
    )
    backup.cloud_storage.data_copied = True
    owner = _backup(
        "base",
        parts={"all_1_1_0": {**part, "link": None, "link_part_name": None}},
        cloud_storage_disks=["s3"],
    )
    owner.cloud_storage.data_copied = True
    # A retained, partially deleted backup is still a valid source for linked data.
    owner.state = BackupState.PARTIALLY_DELETED
    ctx = CopyTestContext([backup, owner])
    if owner_status != "legacy":
        ctx.layout.pending.add("base")
    if owner_status == "descriptor":
        del ctx.layout.backups["base"]
        ctx.layout.descriptors["base"] = CloudStorageBackup("base", owner.cloud_storage)
    ctx.target_config["copy"]["cloud_storage"]["source"]["path"] = source_path_override
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    source_name = "base" if linked else backup.name
    prefix = f"ch_backup/{source_name}/cloud_storage/s3"
    key = f"{prefix}/xyz/data" if version == 5 else "xyz/data"
    tarball = f"ch_backup/{source_name}/disks/s3/db1/t1.tar.gz"
    source_part_name = "all_1_1_0" if linked else "all_1_1_0_2"
    file_name = f"store/abc/uuid/{source_part_name}/data.bin"
    ctx.layout.cloud_storage_files[tarball] = [
        (file_name, _object_storage_metadata((key, 100), version=version))
    ]
    _with_files(
        ctx,
        source_name,
        {"disks/s3/db1/t1.tar.gz": 50, "cloud_storage/s3/xyz/data": 100},
    )

    assert ctx.copy([backup.name]) == ([backup.name], [])

    dst_prefix = "ch_backup_copy/backup-1/cloud_storage/s3"
    assert ctx.copied_paths() == {f"{prefix}/xyz/data": f"{dst_prefix}/xyz/data"}
    target = ctx.target_layout.backups[backup.name]
    assert target.cloud_storage.data_copied
    assert target.cloud_storage.source is None
    assert target.get_parts()[0].link is None
    assert target.get_parts()[0].link_part_name is None
    assert ctx.target_layout.cloud_storage_files[
        "ch_backup_copy/backup-1/disks/s3/db1/t1.tar.gz"
    ] == [
        (
            "store/abc/uuid/all_1_1_0_2/data.bin",
            _object_storage_metadata(
                (f"{dst_prefix}/xyz/data" if version == 5 else "xyz/data", 100),
                version=version,
            ),
        )
    ]


def test_full_cloud_storage_copy_keeps_valid_links() -> None:
    part = {**_part(), "disk_name": "s3"}
    base = _backup("base", parts={"all_1_1_0": part}, cloud_storage_disks=["s3"])
    base.cloud_storage.data_copied = True
    backup = _backup(
        "next",
        parts={"all_1_1_0": {**part, "link": "base"}},
        cloud_storage_disks=["s3"],
    )
    backup.cloud_storage.data_copied = True
    ctx = CopyTestContext([base, backup], [base])

    ctx.copy(["next"])

    assert ctx.target_layout.backups["next"].get_parts()[0].link == base.name
    assert not ctx.target_layout.copied
    assert not ctx.target_layout.cloud_storage_files


def test_full_cloud_storage_copy_rejects_data_encryption() -> None:
    ctx = _cloud_storage_context()
    ctx.layout.backups["b1"].cloud_storage.data_copied = True
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True

    with pytest.raises(ClickhouseBackupError, match="copy_data is not supported"):
        ctx.copy(["b1"])


def test_full_cloud_storage_copy_rejects_missing_linked_metadata() -> None:
    part = {**_part(link="missing"), "disk_name": "s3"}
    backup = _backup("next", parts={"all_1_1_0": part}, cloud_storage_disks=["s3"])
    backup.cloud_storage.data_copied = True
    ctx = CopyTestContext([backup])

    with pytest.raises(
        ClickhouseBackupError, match="holding cloud storage data is missing"
    ):
        ctx.copy(["next"])

    assert not ctx.target_layout.uploaded


def test_full_cloud_storage_copy_separates_disk_prefixes() -> None:
    backup = _backup(
        "b1",
        parts={
            "all_1_1_0": {**_part(), "disk_name": "s3"},
            "all_2_2_0": {**_part(), "disk_name": "s3_other"},
        },
        cloud_storage_disks=["s3", "s3_other"],
    )
    backup.cloud_storage.data_copied = True
    ctx = CopyTestContext([backup])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    for part in backup.get_parts():
        ctx.layout.cloud_storage_files[
            f"ch_backup/b1/disks/{part.disk_name}/db1/t1.tar.gz"
        ] = [
            (
                f"store/abc/uuid/{part.name}/data.bin",
                _object_storage_metadata(("same-key", 100)),
            )
        ]

    ctx.copy(["b1"])

    assert ctx.copied_paths() == {
        f"ch_backup/b1/cloud_storage/{disk}/same-key": f"ch_backup_copy/b1/cloud_storage/{disk}/same-key"
        for disk in backup.cloud_storage.disks
    }


@pytest.mark.parametrize("already_in_target", [False, True])
def test_copy_rejects_conflicting_sanitized_names(already_in_target: bool) -> None:
    backups = [_backup("backup-1"), _backup("backup_1")]
    ctx = CopyTestContext(
        backups[:1] if already_in_target else backups,
        backups[1:] if already_in_target else [],
    )

    with pytest.raises(ClickhouseBackupError, match="their sanitized names are equal"):
        ctx.copy()

    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


@pytest.mark.parametrize("keep_going", [False, True])
def test_copy_reports_partial_results_and_continues(keep_going: bool) -> None:
    ctx = CopyTestContext(
        [
            _backup(f"b{i}", start_time=f"2026-01-0{i} 00:00:00 +0000")
            for i in range(1, 4)
        ]
    )
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    for name in ("b1", "b2", "b3"):
        _with_files(ctx, name, {"metadata/a.tar": 1, "metadata/b.tar": 2})
    ctx.target_layout.object_errors["ch_backup/b2/metadata/a.tar"] = RuntimeError(
        "object unavailable"
    )
    report = CopyReport()

    with pytest.raises(ClickhouseBackupError if keep_going else RuntimeError):
        ctx.copy(keep_going=keep_going, report=report)

    assert [r.status for r in report.backups] == [
        "copied",
        "failed",
        "copied" if keep_going else "not_processed",
    ]
    first, failed, last = report.backups
    assert (first.objects_total, first.objects_copied, first.known_bytes_copied) == (
        2,
        2,
        3,
    )
    assert (failed.objects_total, failed.objects_copied, failed.objects_failed) == (
        2,
        int(keep_going),
        1,
    )
    assert failed.known_bytes_copied == (2 if keep_going else 0)
    assert failed.errors == [
        {
            "stage": "copy",
            "message": "RuntimeError: object unavailable",
            "source": "ch_backup/b2/metadata/a.tar",
            "target": "ch_backup_copy/b2/metadata/a.tar",
        }
    ]
    assert ctx.target_layout.backups["b2"].state == BackupState.FAILED
    assert last.objects_total == (2 if keep_going else None)
    assert report.error

    ctx.target_layout.object_errors.clear()
    assert ctx.copy(keep_going=True, report=report) == (
        ["b2"] if keep_going else ["b2", "b3"],
        ["b1", "b3"] if keep_going else ["b1"],
    )
    assert report.error is None
    assert ctx.target_layout.backups["b2"].state == BackupState.CREATED


def test_copy_keep_going_skips_corrupt_source_metadata() -> None:
    ctx = CopyTestContext([_backup("b1"), _backup("broken"), _backup("b3")])
    report = CopyReport()
    original = ctx.layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        if name == "broken" and use_light_meta:
            raise StorageError("invalid metadata")
        return original(name, use_light_meta)

    with patch.object(ctx.layout, "get_backup", side_effect=read):
        with pytest.raises(ClickhouseBackupError, match="broken"):
            ctx.copy(keep_going=True, report=report)
    assert [(r.name, r.status) for r in report.backups] == [
        ("b1", "copied"),
        ("b3", "copied"),
        ("broken", "failed"),
    ]
    assert report.backups[-1].errors[0]["stage"] == "selection"
    assert report.backups[-1].objects_total is None
    assert "broken" not in ctx.target_layout.backups


@pytest.mark.parametrize("explicit_names", [False, True])
@pytest.mark.parametrize("keep_going", [False, True])
def test_selection_failure_preserves_unprocessed_candidates(
    explicit_names: bool, keep_going: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    names = ["a_good", "b_broken", "c_good"]
    ctx = CopyTestContext([_backup(name) for name in names])
    report = CopyReport()
    failure = StorageError("invalid metadata")
    original = ctx.layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        if name == "b_broken" and use_light_meta:
            raise failure
        return original(name, use_light_meta)

    requested = names + ["a_good"] if explicit_names else None
    with patch.object(ctx.layout, "get_backup", side_effect=read):
        with pytest.raises(
            ClickhouseBackupError if keep_going else StorageError
        ) as raised:
            ctx.copy(requested, keep_going=keep_going, report=report)

    assert len(report.backups) == 3
    assert {r.name: r.status for r in report.backups} == {
        "a_good": "copied" if keep_going else "not_processed",
        "b_broken": "failed",
        "c_good": "copied" if keep_going else "not_processed",
    }
    broken = next(r for r in report.backups if r.name == "b_broken")
    assert broken.errors == [
        {"stage": "selection", "message": "StorageError: invalid metadata"}
    ]
    if not keep_going:
        assert raised.value is failure
        assert not ctx.target_layout.uploaded
        assert not ctx.target_layout.copied
        assert all(r.objects_total is None for r in report.backups)
    print_copy_report(report, None)
    assert f"not_processed: {0 if keep_going else 2}" in capsys.readouterr().out


def test_selection_excludes_known_ineligible_candidates_from_report() -> None:
    ctx = CopyTestContext(
        [
            _backup("failed", state=BackupState.FAILED),
            _backup("healthy"),
            _backup("missing"),
        ]
    )
    report = CopyReport()
    original = ctx.layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        return None if name == "missing" else original(name, use_light_meta)

    with patch.object(ctx.layout, "get_backup", side_effect=read):
        assert ctx.copy(report=report) == (["healthy"], [])
    assert [(r.name, r.status) for r in report.backups] == [("healthy", "copied")]


@pytest.mark.parametrize("explicit_names", [False, True])
def test_selection_rejects_mismatched_metadata_names(explicit_names: bool) -> None:
    ctx = CopyTestContext([_backup("b1"), _backup("b2")])
    report = CopyReport()
    original = ctx.layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        return _backup("different") if name == "b1" else original(name, use_light_meta)

    with patch.object(ctx.layout, "get_backup", side_effect=read):
        with pytest.raises(ClickhouseBackupError, match='name does not match "b1"'):
            ctx.copy(["b1", "b2"] if explicit_names else None, report=report)
    assert [(r.name, r.status) for r in report.backups] == [
        ("b1", "failed"),
        ("b2", "not_processed"),
    ]
    assert not ctx.target_layout.uploaded


@pytest.mark.parametrize("target_inventory", [False, True])
def test_copy_inventory_errors_stop_keep_going(target_inventory: bool) -> None:
    ctx = CopyTestContext([_backup("b1")])
    report = CopyReport()
    layout = ctx.target_layout if target_inventory else ctx.layout
    method = "get_backup_names"
    with patch.object(layout, method, side_effect=StorageError("listing failed")):
        with pytest.raises(StorageError, match="listing failed"):
            ctx.copy(keep_going=True, report=report)
    assert not ctx.target_layout.uploaded
    assert report.error == "StorageError: listing failed"


@pytest.mark.parametrize("already_in_target", [False, True])
def test_copy_keep_going_isolates_name_conflicts(already_in_target: bool) -> None:
    backup = _backup("backup-1")
    conflict = _backup("backup_1")
    ctx = CopyTestContext(
        (
            [backup, _backup("b3")]
            if already_in_target
            else [backup, conflict, _backup("b3")]
        ),
        [conflict] if already_in_target else [],
    )
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=True, report=report)
    expected = (
        {"backup-1": "failed", "b3": "copied"}
        if already_in_target
        else {"backup-1": "copied", "backup_1": "failed", "b3": "copied"}
    )
    assert {r.name: r.status for r in report.backups} == expected
    assert (
        "their sanitized names are equal"
        in next(r for r in report.backups if r.status == "failed").errors[0]["message"]
    )


@pytest.mark.parametrize("keep_going", [False, True])
def test_missing_cloud_target_does_not_block_local_backups(keep_going: bool) -> None:
    ctx = CopyTestContext(
        [_backup("b1"), _backup("cloud", cloud_storage_disks=["s3"]), _backup("b3")]
    )
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=keep_going, report=report)
    assert {r.name: r.status for r in report.backups} == {
        "b1": "copied" if keep_going else "not_processed",
        "cloud": "failed",
        "b3": "copied" if keep_going else "not_processed",
    }
    assert "cloud" not in ctx.target_layout.backups
    if not keep_going:
        assert not ctx.target_layout.uploaded


def test_copy_planning_errors_preserve_independent_work_and_allow_retry() -> None:
    ctx = CopyTestContext(
        [
            _backup(
                "broken",
                parts={
                    "all_1_1_0": _part(link="missing1"),
                    "all_2_2_0": _part(link="missing2"),
                    "all_3_3_0": _part(link="available"),
                },
            ),
            _backup("healthy"),
        ]
    )
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(ctx, "broken", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    _with_files(ctx, "available", {"data/db1/t1/all_3_3_0/all_3_3_0.tar": 100})
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=True, report=report)
    assert ctx.target_layout.backups["broken"].state == BackupState.FAILED
    failed = report.backups[0]
    assert len(failed.errors) == 2
    assert all(e["stage"] == "planning" for e in failed.errors)
    assert [e["source"].split("/", 1)[0] for e in failed.errors] == [
        "missing1",
        "missing2",
    ]
    assert (
        failed.objects_copied,
        failed.objects_failed,
        failed.known_bytes_copied,
    ) == (
        3,
        0,
        103,
    )
    assert [(r.status, r.objects_total) for r in report.backups] == [
        ("failed", 3),
        ("copied", 0),
    ]
    for name, part_name in (("missing1", "all_1_1_0"), ("missing2", "all_2_2_0")):
        _with_files(ctx, name, {f"data/db1/t1/{part_name}/{part_name}.tar": 100})
    assert ctx.copy(keep_going=True, report=report) == (["broken"], ["healthy"])
    assert ctx.target_layout.backups["broken"].state == BackupState.CREATED
    assert all(p.link is None for p in ctx.target_layout.backups["broken"].get_parts())
    assert report.backups[0].objects_total == report.backups[0].objects_copied == 5
    assert not report.backups[0].errors


@pytest.mark.parametrize("keep_going", [False, True])
def test_copy_isolates_corrupt_target_metadata(keep_going: bool) -> None:
    ctx = CopyTestContext(
        [_backup(name) for name in ("a", "b", "c")],
        [_backup("b", state=BackupState.FAILED)],
    )
    original = ctx.target_layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        if name == "b" and use_light_meta:
            raise StorageError("invalid target metadata")
        return original(name, use_light_meta)

    report = CopyReport()
    with patch.object(ctx.target_layout, "get_backup", side_effect=read):
        with pytest.raises(ClickhouseBackupError):
            ctx.copy(keep_going=keep_going, report=report)
    assert {r.name: r.status for r in report.backups} == {
        "a": "copied" if keep_going else "not_processed",
        "b": "failed",
        "c": "copied" if keep_going else "not_processed",
    }
    assert report.backups[1].errors == [
        {
            "stage": "target_selection",
            "message": "StorageError: invalid target metadata",
        }
    ]
    assert ctx.target_layout.backups["b"].state == BackupState.FAILED
    assert not any(name == "b" for name, _ in ctx.target_layout.uploaded)


def test_unreadable_target_reserves_sanitized_name() -> None:
    ctx = CopyTestContext(
        [_backup("backup-1"), _backup("healthy")], [_backup("backup_1")]
    )
    original = ctx.target_layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        if name == "backup_1":
            raise StorageError("invalid target metadata")
        return original(name, use_light_meta)

    report = CopyReport()
    with patch.object(ctx.target_layout, "get_backup", side_effect=read):
        with pytest.raises(ClickhouseBackupError):
            ctx.copy(keep_going=True, report=report)
    assert {r.name: r.status for r in report.backups} == {
        "backup-1": "failed",
        "healthy": "copied",
        "backup_1": "failed",
    }
    assert "their sanitized names are equal" in report.backups[0].errors[0]["message"]
    assert ctx.target_layout.uploaded == [
        ("healthy", BackupState.CREATING),
        ("healthy", BackupState.CREATED),
    ]


@pytest.mark.parametrize("full_cloud", [False, True])
@pytest.mark.parametrize("keep_going", [False, True])
def test_unreadable_target_dependency_uses_source_data(
    full_cloud: bool, keep_going: bool
) -> None:
    disk = "s3" if full_cloud else "default"
    owner = _backup(
        "owner",
        parts={"all_1_1_0": {**_part(), "disk_name": disk}},
        cloud_storage_disks=[disk] if full_cloud else [],
    )
    child = _backup(
        "child",
        parts={"all_1_1_0": {**_part(link="owner"), "disk_name": disk}},
        cloud_storage_disks=[disk] if full_cloud else [],
    )
    owner.cloud_storage.data_copied = child.cloud_storage.data_copied = full_cloud
    ctx = CopyTestContext([owner, child], [owner])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    if full_cloud:
        _with_files(ctx, "owner", {"cloud_storage/s3/xyz/data": 101})
        ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = [
            ("all_1_1_0/data.bin", _object_storage_metadata(("xyz/data", 101))),
        ]
    else:
        _with_files(ctx, "owner", {"data/db1/t1/all_1_1_0/all_1_1_0.tar": 101})
    original = ctx.target_layout.get_backup

    def read(name, use_light_meta=False, **kwargs):
        if name == "owner" and not use_light_meta:
            raise StorageError("invalid target full metadata")
        return original(name, use_light_meta)

    report = CopyReport()
    with patch.object(ctx.target_layout, "get_backup", side_effect=read):
        if not keep_going:
            with pytest.raises(StorageError, match="invalid target full metadata"):
                ctx.copy(["child"], report=report)
            assert not ctx.target_layout.uploaded
            return
        assert ctx.copy(["child"], keep_going=True, report=report) == (["child"], [])
    assert ctx.target_layout.backups["child"].state == BackupState.CREATED
    assert ctx.target_layout.backups["child"].get_parts()[0].link is None
    assert report.backups[0].known_bytes_copied == 101
    assert not report.backups[0].errors


@pytest.mark.parametrize("full_cloud", [False, True])
def test_cloud_planning_continues_after_corrupt_metadata_files(
    full_cloud: bool,
) -> None:
    ctx = _cloud_storage_context()
    backup = _backup(
        "b1",
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}},
        cloud_storage_disks=["s3"],
    )
    ctx.layout.backups["b1"] = backup
    backup.cloud_storage.data_copied = full_cloud
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[tarball] = [
        ("all_1_1_0/data.bin", b"invalid metadata"),
        ("all_1_1_0/checksums.txt", _object_storage_metadata(("xyz/good", 100))),
        ("all_1_1_0/count.txt", b"also invalid"),
    ]
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=True, report=report)
    result = report.backups[0]
    assert len(result.errors) == 2
    assert all(e["stage"] == "planning" for e in result.errors)
    assert result.known_bytes_copied >= 100
    assert any(e.dst_path.endswith("xyz/good") for e in ctx.target_layout.copied)
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED


@pytest.mark.parametrize("full_cloud", [False, True])
@pytest.mark.parametrize("version", [3, 5])
@pytest.mark.parametrize("keep_going", [False, True])
def test_cloud_planning_continues_within_metadata_file_and_retries(
    full_cloud: bool, version: int, keep_going: bool
) -> None:
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    backup = _backup(
        "b1",
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}},
        cloud_storage_disks=["s3"],
    )
    backup.cloud_storage.data_copied = full_cloud
    ctx.layout.backups["b1"] = backup
    src_prefix = "ch_backup/b1/cloud_storage/s3" if full_cloud else "data"
    key = f"{src_prefix}/xyz/good" if version == 5 else "xyz/good"
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    file_name = "all_1_1_0/data.bin"
    data = _object_storage_metadata(
        ("../invalid1", 1), (key, 100), ("../invalid2", 2), version=version
    )
    ctx.layout.cloud_storage_files[tarball] = [(file_name, data)]
    report = CopyReport()

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=keep_going, report=report)
    if keep_going:
        result = report.backups[0]
        assert len(result.errors) == 2
        assert [e["source"] for e in result.errors] == [
            f"{tarball}:{file_name}:../invalid1",
            f"{tarball}:{file_name}:../invalid2",
        ]
        assert result.known_bytes_copied >= 100
        assert f"{src_prefix}/xyz/good" in ctx.copied_paths()
        assert ctx.target_layout.backups["b1"].state == BackupState.FAILED
        assert not any(s == BackupState.CREATED for _, s in ctx.target_layout.uploaded)
        if full_cloud:
            # Incomplete V5 metadata must not be rewritten with a shortened list.
            assert ctx.target_layout.cloud_storage_files[
                "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
            ] == [(file_name, data)]
    else:
        assert not ctx.target_layout.uploaded
        assert not ctx.target_layout.copied
        assert len(report.backups[0].errors) == 1

    ctx.layout.cloud_storage_files[tarball] = [
        (file_name, _object_storage_metadata((key, 100), version=version))
    ]
    if keep_going and not full_cloud:
        with pytest.raises(ClickhouseBackupError, match="Copy failed"):
            ctx.copy(keep_going=True, report=report)
        assert _scopes(ctx.target_layout.backups["b1"]) == {
            "files": "completed",
            "cloud_storage": "failed",
        }
        assert len(report.backups[0].errors) == 2
        assert all("copy_context/" in e["source"] for e in report.backups[0].errors)
        return
    assert ctx.copy(keep_going=keep_going, report=report) == (["b1"], [])
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED
    assert not report.backups[0].errors
    result = report.backups[0]
    assert result.objects_total == result.objects_copied + result.objects_skipped


def test_copy_materializes_links_after_owner_copy_fails() -> None:
    owner = _backup("b1", parts={"all_1_1_0": _part()})
    linked = _backup(
        "b2",
        start_time="2026-01-02 00:00:00 +0000",
        parts={"all_1_1_0": _part(link="b1")},
    )
    ctx = CopyTestContext([owner, linked])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx, "b1", {"metadata/a.tar": 1, "data/db1/t1/all_1_1_0/all_1_1_0.tar": 100}
    )
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = RuntimeError(
        "cannot copy metadata"
    )
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=True)
    target = ctx.target_layout.backups["b2"]
    assert target.state == BackupState.CREATED
    assert target.get_parts()[0].link is None
    assert any(
        e.dst_path == "ch_backup_copy/b2/data/db1/t1/all_1_1_0/all_1_1_0.tar"
        for e in ctx.target_layout.copied
    )


@pytest.mark.parametrize("cloud", [False, True])
@pytest.mark.parametrize("renamed", [False, True])
@pytest.mark.parametrize("materialized_backup_fails", [False, True])
def test_copy_reuses_only_successfully_materialized_parts(
    cloud: bool, renamed: bool, materialized_backup_fails: bool
) -> None:
    names = (
        ["all_1_1_0", "all_1_1_0_2", "all_1_1_0_3"] if renamed else ["all_1_1_0"] * 3
    )
    backups = [
        _backup(
            name,
            start_time=f"2026-01-0{index + 1} 00:00:00 +0000",
            parts={
                names[index]: {
                    **_part(
                        link="a" if index else None,
                        link_part_name=names[0] if index else None,
                    ),
                    "disk_name": "s3" if cloud else "default",
                }
            },
            cloud_storage_disks=["s3"] if cloud else [],
        )
        for index, name in enumerate(("a", "b", "c"))
    ]
    for backup in backups:
        backup.cloud_storage.data_copied = cloud
    ctx = CopyTestContext(backups)
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    part_path = (
        "cloud_storage/s3/data" if cloud else f"data/db1/t1/{names[0]}/{names[0]}.tar"
    )
    _with_files(ctx, "a", {"metadata/a.tar": 1, part_path: 100})
    if cloud:
        ctx.layout.cloud_storage_files["ch_backup/a/disks/s3/db1/t1.tar.gz"] = [
            (f"store/uuid/{names[0]}/data.bin", _object_storage_metadata(("data", 100)))
        ]
    ctx.target_layout.object_errors["ch_backup/a/metadata/a.tar"] = RuntimeError(
        "owner failed"
    )
    upload = ctx.target_layout.upload_backup_metadata

    def fail_publication(backup: BackupMetadata) -> None:
        if (
            materialized_backup_fails
            and backup.name == "b"
            and backup.state == BackupState.CREATED
        ):
            raise RuntimeError("publication failed")
        upload(backup)

    with patch.object(
        ctx.target_layout, "upload_backup_metadata", side_effect=fail_publication
    ):
        with pytest.raises(ClickhouseBackupError):
            ctx.copy(keep_going=True)
    target = ctx.target_layout.backups["c"]
    part = target.get_parts()[0]
    assert target.state == BackupState.CREATED
    assert part.link == (None if materialized_backup_fails else "b")
    assert part.link_part_name == (
        names[1] if renamed and not materialized_backup_fails else None
    )
    assert target.real_size == (100 if materialized_backup_fails else 0)
    copied_to_c = [
        e
        for e in ctx.target_layout.copied
        if e.dst_path.startswith(f"ch_backup_copy/{'c' if cloud else 'c'}/")
    ]
    assert bool(copied_to_c) == materialized_backup_fails


@pytest.mark.parametrize("different_checksum", [False, True])
def test_copy_reuses_materialized_parts_from_skipped_backup(
    different_checksum: bool,
) -> None:
    ctx = CopyTestContext(
        [
            _backup(
                "a", state=BackupState.PARTIALLY_DELETED, parts={"all_1_1_0": _part()}
            ),
            _backup(
                "b", parts={"all_1_1_0_2": _part(link="a", link_part_name="all_1_1_0")}
            ),
            _backup(
                "c",
                start_time="2026-01-02 00:00:00 +0000",
                parts={
                    "all_1_1_0_3": _part(
                        link="a",
                        link_part_name="all_1_1_0",
                        checksum="other" if different_checksum else "checksum1",
                    )
                },
            ),
        ]
    )
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(ctx, "a", {"data/db1/t1/all_1_1_0/all_1_1_0.tar": 100})
    assert ctx.copy(["b"]) == (["b"], [])
    ctx.target_layout.copied.clear()
    assert ctx.copy() == (["c"], ["b"])
    part = ctx.target_layout.backups["c"].get_parts()[0]
    assert part.link == (None if different_checksum else "b")
    assert bool(ctx.target_layout.copied) == different_checksum


@pytest.mark.parametrize("keep_going", [False, True])
def test_copy_probe_failure_can_fall_back_to_streaming(keep_going: bool) -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    report = CopyReport()
    with patch.object(
        FakeEngine, "try_copy_object", side_effect=[RuntimeError("probe failed"), True]
    ) as probe:
        assert ctx.copy(keep_going=keep_going, report=report) == (["b1"], [])
        assert not report.backups[0].errors
        assert report.backups[0].objects_copied == 2
        assert probe.call_count == 2
        assert len(ctx.target_layout.copied) == 1
        assert all(not e.server_side for e in ctx.target_layout.copied)


def test_copy_counts_server_side_probe_once() -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    report = CopyReport()
    ctx.copy(report=report)
    result = report.backups[0]
    assert (result.objects_total, result.objects_copied, result.known_bytes_copied) == (
        2,
        2,
        3,
    )
    assert len(ctx.store.probes) == 1
    assert len(ctx.target_layout.copied) == 1


@pytest.mark.parametrize("metadata_failure", [False, True])
def test_copy_counts_rewritten_metadata(metadata_failure: bool) -> None:
    ctx = _cloud_storage_context()
    src_path = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[src_path] = [
        ("part/data.bin", _object_storage_metadata(("data/xyz/aaa", 1000), version=5))
    ]
    if metadata_failure:
        ctx.target_layout.metadata_errors["disks/s3/db1/t1.tar.gz"] = RuntimeError(
            "metadata upload failed"
        )
    report = CopyReport()
    if metadata_failure:
        with pytest.raises(ClickhouseBackupError):
            ctx.copy(keep_going=True, report=report)
        assert ctx.target_layout.backups["b1"].state == BackupState.FAILED
    else:
        ctx.copy(keep_going=True, report=report)
    result = report.backups[0]
    assert (
        result.objects_total,
        result.objects_copied,
        result.objects_failed,
        result.known_bytes_copied,
    ) == (3, 2 if metadata_failure else 3, int(metadata_failure), 1050)
    if metadata_failure:
        assert result.errors[0]["target"] == "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"


@pytest.mark.parametrize("keep_going", [False, True])
def test_copy_records_synchronous_cloud_metadata_validation_failure(
    keep_going: bool,
) -> None:
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    ctx.layout.backups["b1"].cloud_storage.encrypted = False
    src_path = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    dst_path = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[src_path] = [
        ("part/data.bin", _object_storage_metadata(("data/xyz/aaa", 1000), version=5)),
        ("part/count.txt", b"5\n0\t1\n0\n0\n1\n"),
    ]
    ctx.layout.backups["b2"] = _backup("b2", start_time="2026-01-02 00:00:00 +0000")
    _with_files(ctx, "b2", {"metadata/db.sql": 10})
    with patch("ch_backup.backup.layout.StorageLoader") as loader:
        validating_layout = BackupLayout(ctx.target_config)  # type: ignore[arg-type]
    report = CopyReport()
    with patch.object(
        ctx.target_layout,
        "upload_cloud_storage_metadata_files",
        side_effect=validating_layout.upload_cloud_storage_metadata_files,
    ):
        with pytest.raises(ClickhouseBackupError if keep_going else StorageError):
            ctx.copy(keep_going=keep_going, report=report)

    loader.return_value.upload_data_tarball.assert_not_called()
    assert dst_path not in {entry.dst_path for entry in ctx.target_layout.copied}
    assert dst_path not in ctx.target_layout.cloud_storage_files
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED
    assert [item for item in ctx.target_layout.uploaded if item[0] == "b1"][:2] == [
        ("b1", BackupState.CREATING),
        ("b1", BackupState.FAILED),
    ]
    failed, independent = report.backups
    assert failed.status == "failed"
    assert (failed.objects_total, failed.objects_copied, failed.objects_failed) == (
        3,
        2,
        1,
    )
    assert len(failed.errors) == 1
    assert failed.errors[0]["stage"] == "copy_metadata"
    assert failed.errors[0]["target"] == "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    assert "inline file data" in failed.errors[0]["message"]
    assert independent.status == ("copied" if keep_going else "not_processed")

    ctx.layout.cloud_storage_files[src_path].pop()
    with patch.object(
        ctx.target_layout,
        "upload_cloud_storage_metadata_files",
        side_effect=validating_layout.upload_cloud_storage_metadata_files,
    ):
        with pytest.raises(ClickhouseBackupError if keep_going else StorageError):
            ctx.copy(["b1"], keep_going=keep_going, report=report)
    assert "inline file data" in report.backups[0].errors[0]["message"]
    assert _scopes(ctx.target_layout.backups["b1"])["files"] == "completed"
    assert dst_path not in ctx.target_layout.cloud_storage_files


def test_failed_metadata_save_preserves_copy_error_and_clears_cache() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(ctx, "b1", {"metadata/a.tar": 1})
    ctx.target_layout.copy_error = RuntimeError("primary copy error")
    report = CopyReport()
    copier = ctx.make_copier()
    original = ctx.target_layout.upload_backup_metadata

    def upload(backup):
        if backup.state == BackupState.FAILED:
            try:
                raise OSError("metadata write failed")
            except OSError as error:
                raise StorageError("failed to save FAILED") from error
        original(backup)

    messages: list[str] = []
    sink = ch_logging.logger.add(
        messages.append, format="{message}", diagnose=False, backtrace=False
    )
    try:
        with (
            patch(
                "ch_backup.backup.copier.get_storage_engine",
                side_effect=ctx.store.engine,
            ),
            patch.object(
                ctx.target_layout, "upload_backup_metadata", side_effect=upload
            ),
        ):
            with pytest.raises(RuntimeError, match="primary copy error"):
                copier.copy(report=report)
    finally:
        ch_logging.logger.remove(sink)
    log = "".join(messages)
    assert "OSError: metadata write failed" in log
    assert "StorageError: failed to save FAILED" in log
    assert [e["message"] for e in report.backups[0].errors] == [
        "RuntimeError: primary copy error",
        "StorageError: failed to save FAILED",
    ]
    assert "b1" not in copier._target_backups  # pylint: disable=protected-access


def test_copy_signal_marks_current_backup_and_stops_keep_going() -> None:
    ctx = CopyTestContext([_backup("b1"), _backup("b2")])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    report = CopyReport()
    with patch.object(
        ctx.target_layout, "copy_objects", side_effect=TerminatingSignal("interrupted")
    ):
        with pytest.raises(TerminatingSignal):
            ctx.copy(keep_going=True, report=report)
    assert [r.status for r in report.backups] == ["failed", "not_processed"]
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED
    assert report.error == "TerminatingSignal: interrupted"


def test_copy_broken_executor_stops_keep_going() -> None:
    ctx = CopyTestContext([_backup("b1"), _backup("b2")])
    report = CopyReport()
    failure = StorageError("wrapped executor failure")
    failure.__cause__ = BrokenExecutor("workers unavailable")
    with patch.object(ctx.target_layout, "wait", side_effect=failure):
        with pytest.raises(StorageError, match="wrapped executor failure"):
            ctx.copy(keep_going=True, report=report)
    assert [r.status for r in report.backups] == ["failed", "not_processed"]
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED


def test_copy_broken_executor_during_drain_preserves_primary_error() -> None:
    ctx = CopyTestContext([_backup("b1"), _backup("b2")])
    report = CopyReport()
    failure = RuntimeError("submission failed")
    drain_error = StorageError("drain failed")
    drain_error.__cause__ = BrokenExecutor("workers unavailable")
    with patch.object(ctx.target_layout, "copy_objects", side_effect=failure):
        with patch.object(ctx.target_layout, "wait", side_effect=drain_error):
            with pytest.raises(RuntimeError, match="submission failed") as raised:
                ctx.copy(keep_going=True, report=report)
    assert raised.value is failure
    assert [r.status for r in report.backups] == ["failed", "not_processed"]
    assert [e["message"] for e in report.backups[0].errors] == [
        "RuntimeError: submission failed",
        "StorageError: drain failed",
    ]


@pytest.mark.parametrize("failed_state", [BackupState.CREATING, BackupState.CREATED])
def test_copy_metadata_publication_failure_is_reported(
    failed_state: BackupState,
) -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1})
    report = CopyReport()
    original = ctx.target_layout.upload_backup_metadata

    def upload(backup):
        if backup.state == failed_state:
            raise StorageError("publication failed")
        original(backup)

    with patch.object(ctx.target_layout, "upload_backup_metadata", side_effect=upload):
        with pytest.raises(StorageError, match="publication failed"):
            ctx.copy(report=report)
    result = report.backups[0]
    assert result.status == "failed"
    assert result.objects_total == 1
    assert result.objects_copied == int(failed_state == BackupState.CREATED)
    assert result.errors[0]["stage"] == "metadata"
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED
    if failed_state == BackupState.CREATING:
        assert not ctx.target_layout.copied
        assert not ctx.store.probes


def test_copy_continues_other_rewritten_metadata_uploads() -> None:
    ctx = _cloud_storage_context()
    for table, key in (("t1", "aaa"), ("t2", "bbb")):
        src_path = f"ch_backup/b1/disks/s3/db1/{table}.tar.gz"
        _with_files(ctx, "b1", {f"disks/s3/db1/{table}.tar.gz": 50})
        ctx.layout.cloud_storage_files[src_path] = [
            (
                "part/data.bin",
                _object_storage_metadata((f"data/xyz/{key}", 1000), version=5),
            )
        ]
    ctx.target_layout.metadata_errors["disks/s3/db1/t1.tar.gz"] = RuntimeError(
        "one archive failed"
    )
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(keep_going=True, report=report)
    assert (
        "ch_backup_copy/b1/disks/s3/db1/t2.tar.gz"
        in ctx.target_layout.cloud_storage_files
    )
    result = report.backups[0]
    assert (result.objects_total, result.objects_copied, result.objects_failed) == (
        6,
        5,
        1,
    )
    assert result.known_bytes_copied == 2100


def _interrupted_copy(
    error: BaseException = StorageError("network error"), keep_going: bool = False
) -> CopyTestContext:
    """Copy one object of two before the other one fails."""
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.target_layout.store = ctx.store
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    ctx.target_layout.object_errors["ch_backup/b1/metadata/b.tar"] = error
    with pytest.raises((type(error), ClickhouseBackupError)):
        ctx.copy(["b1"], keep_going=keep_going)
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    return ctx


@pytest.mark.parametrize(
    "error,keep_going",
    [
        (StorageError("network error"), False),
        (StorageError("network error"), True),
        (TerminatingSignal("interrupted"), False),
    ],
)
def test_resume_skips_confirmed_objects(error: BaseException, keep_going: bool) -> None:
    ctx = _interrupted_copy(error, keep_going)
    assert ctx.target_layout.backups["b1"].state == BackupState.FAILED

    report = CopyReport()
    assert ctx.copy(["b1"], report=report) == (["b1"], [])

    assert set(ctx.copied_paths()) == {"ch_backup/b1/metadata/b.tar"}
    result = report.backups[0]
    assert (result.objects_total, result.objects_copied, result.objects_skipped) == (
        2,
        1,
        1,
    )
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_resume_after_kill_uses_periodic_saves() -> None:
    flush = CopyContext.flush
    with (
        patch(
            "ch_backup.backup.copier.CopyContext", partial(CopyContext, flush_size=1)
        ),
        patch.object(
            CopyContext, "flush", lambda self, force=False: force or flush(self)
        ),
    ):
        ctx = _interrupted_copy()

    ctx.copy(["b1"])

    assert set(ctx.copied_paths()) == {"ch_backup/b1/metadata/b.tar"}


@pytest.mark.parametrize("size", [None, 2])
@pytest.mark.parametrize("state", [BackupState.FAILED, BackupState.PARTIALLY_DELETED])
def test_resume_recopies_objects_missing_in_target(
    size: int | None, state: BackupState
) -> None:
    ctx = _interrupted_copy()
    ctx.target_layout.backups["b1"].state = state
    if size is None:
        del ctx.dst_objects["ch_backup_copy/b1/metadata/a.tar"]
    else:
        ctx.dst_objects["ch_backup_copy/b1/metadata/a.tar"] = size

    ctx.copy(["b1"])

    assert set(ctx.copied_paths()) == {
        "ch_backup/b1/metadata/a.tar",
        "ch_backup/b1/metadata/b.tar",
    }


def test_resume_without_target_metadata_preserves_existing_files() -> None:
    """An old copy journal cannot establish the identity of the target backup."""
    ctx = _interrupted_copy()
    del ctx.target_layout.backups["b1"]
    before = ctx.dst_objects.copy()

    with pytest.raises(ClickhouseBackupError, match="already contains data"):
        ctx.copy(["b1"])

    assert ctx.dst_objects == before
    assert "b1" not in ctx.target_layout.backups


def test_resume_recopies_objects_if_target_listing_fails() -> None:
    ctx = _interrupted_copy()
    ctx.store.list_errors.add("ch_backup_copy/b1/")

    ctx.copy(["b1"])

    assert len(ctx.copied_paths()) == 2


def test_copy_without_resume_recopies_confirmed_objects() -> None:
    ctx = _interrupted_copy()
    ctx.target_config["copy"]["resume"] = False
    report = CopyReport()

    ctx.copy(["b1"], report=report)

    assert len(ctx.copied_paths()) == 2
    assert report.backups[0].objects_skipped == 0
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_resume_skips_object_copied_by_server_side_probe() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_layout.store = ctx.store
    _with_files(ctx, "b1", {"metadata/a.tar": 1, "metadata/b.tar": 2})
    ctx.target_layout.object_errors["ch_backup/b1/metadata/b.tar"] = StorageError(
        "network error"
    )
    with pytest.raises(StorageError):
        ctx.copy(["b1"])
    assert ctx.store.probes == [
        (SRC_BUCKET, "ch_backup/b1/metadata/a.tar", "ch_backup_copy/b1/metadata/a.tar")
    ]
    ctx.dst_objects["ch_backup_copy/b1/metadata/a.tar"] = 1
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    ctx.store.probes.clear()

    ctx.copy(["b1"])

    copied = {dst for _, _, dst in ctx.store.probes}
    copied.update(e.dst_path for e in ctx.target_layout.copied)
    assert copied == {"ch_backup_copy/b1/metadata/b.tar"}


def test_resume_skips_confirmed_cloud_storage_objects() -> None:
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(StorageError):
        ctx.copy(["b1"])
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()

    ctx.copy(["b1"])

    assert {e.dst_path for e in ctx.target_layout.copied} == {"copies/b1/xyz/bbb"}


def test_resume_recopies_cloud_storage_objects_when_encryption_changes() -> None:
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(StorageError):
        ctx.copy(["b1"])
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True

    ctx.copy(["b1"])

    disk_entries = [
        entry
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert {entry.dst_path for entry in disk_entries} == {
        "copies/b1/xyz/aaa",
        "copies/b1/xyz/bbb",
    }
    assert all(entry.encrypt for entry in disk_entries)


def test_copy_does_not_copy_copy_context_of_source() -> None:
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    _with_files(
        ctx,
        "b1",
        {"metadata/a.tar": 1, "copy_context/0123456789abcdef/x.jsonl.gz": 10},
    )

    ctx.copy(["b1"])

    assert set(ctx.copied_paths()) == {"ch_backup/b1/metadata/a.tar"}


@pytest.mark.parametrize("only_with_data", [None, True, False])
def test_select_all_only_with_data(only_with_data):
    """Filter empty backups for --all while retaining deduplicated data."""
    data = _backup("data", parts={"all_1_1_0": _part(link="older")})
    schema = _backup("schema")
    schema.schema_only = True
    ctx = CopyTestContext([_backup("empty"), schema, data])
    configured = (
        DEFAULT_CONFIG["copy"]["only_with_data"]
        if only_with_data is None
        else only_with_data
    )
    assert DEFAULT_CONFIG["copy"]["only_with_data"] is True
    ctx.target_config["copy"]["only_with_data"] = configured
    copier = ctx.make_copier()
    with patch.object(copier, "_copy_backup", return_value=True):
        copied, skipped = copier.copy()
        assert set(copied) == ({"data"} if configured else {"empty", "schema", "data"})
        assert not skipped
        assert copier.copy(["schema"]) == (["schema"], [])


@pytest.mark.parametrize(
    "value", [None, [], {}, "files", ["data"], ["files", "data"], [None], [1], [[]]]
)
@pytest.mark.parametrize("names", [None, ["b1"], ["LAST"]])
def test_copy_api_rejects_invalid_scopes(value, names):
    """Reject invalid configured scopes before selecting backups."""
    ctx = CopyTestContext([])
    ctx.target_config["copy"]["scopes"] = value
    copier = ctx.make_copier()
    with patch.object(copier, "_select_backups") as select:
        with pytest.raises(ConfigurationError, match="copy.scopes"):
            copier.copy(names)
        select.assert_not_called()


@pytest.mark.parametrize("value", ["false", "true", 0, 1, None, [], {}])
def test_copy_api_rejects_non_boolean_only_with_data(value):
    """Validate filter types for callers that bypass the CLI."""
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["only_with_data"] = value
    with pytest.raises(
        ConfigurationError, match="copy.only_with_data must be a boolean"
    ):
        ctx.copy()
    assert not ctx.target_layout.uploaded
    assert not ctx.target_layout.copied


def _scoped_context(version: int = 3) -> CopyTestContext:
    """Backup with data of object storage disks copied into target storage tracked by the store."""
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    _with_files(ctx, "b1", {"metadata/a.tar": 1})
    if version >= 5:
        ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
            (
                "part/data.bin",
                _object_storage_metadata(("data/xyz/aaa", 1000), version=version),
            )
        ]
    return ctx


def _scopes(backup: BackupMetadata) -> dict[str, str]:
    """Return statuses of scopes saved in metadata of the copy."""
    return {scope.value: status.value for scope, status in backup.copy_scopes.items()}


def _disk_objects(ctx: CopyTestContext) -> set[str]:
    """Return target keys of copied objects of object storage disks."""
    return {
        e.dst_path
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "disk-copy"
    }


@pytest.mark.parametrize("after_manifest", [False, True])
def test_interrupted_files_retry_blocks_cloud_storage(after_manifest: bool) -> None:
    """Do not publish a copy after a retry stops between metadata and manifest writes."""
    ctx = _scoped_context()
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = StorageError(
        "SlowDown"
    )
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], scopes=["files"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    upload_data = FakeEngine.upload_data
    upload_metadata = ctx.target_layout.upload_backup_metadata

    def save_manifest(engine: FakeEngine, data: bytes, remote_path: str) -> str:
        """Stop immediately after the new manifest reaches storage."""
        result = upload_data(engine, data, remote_path)
        if remote_path.endswith("/manifest/files.jsonl.gz"):
            raise KeyboardInterrupt()
        return result

    def save_metadata(backup: BackupMetadata) -> None:
        """Stop immediately after the first metadata write reaches storage."""
        upload_metadata(backup)
        raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        if after_manifest:
            with patch.object(FakeEngine, "upload_data", save_manifest):
                ctx.copy(["b1"], scopes=["files"])
        else:
            with patch.object(
                ctx.target_layout, "upload_backup_metadata", side_effect=save_metadata
            ):
                ctx.copy(["b1"], scopes=["files"])

    with pytest.raises(
        ClickhouseBackupError, match='scope "files" must be copied first'
    ):
        ctx.copy(["b1"], scopes=["cloud_storage"])

    assert ctx.target_layout.backups["b1"].state != BackupState.CREATED
    assert not _disk_objects(ctx)


def test_cloud_storage_scope_rejects_stale_light_completed_status() -> None:
    """Use full metadata when a stopped files retry leaves light metadata completed."""
    ctx = _scoped_context()
    ctx.copy(["b1"], scopes=["files"])
    light = copy.deepcopy(ctx.target_layout.backups["b1"])
    ctx.target_layout.backups["b1"].copy_scopes[
        CopyScope.FILES
    ] = CopyScopeStatus.FAILED

    get_backup = ctx.target_layout.get_backup

    def read_metadata(
        backup_name: str, use_light_meta: bool = False
    ) -> BackupMetadata | None:
        """Return the old light metadata or the current full metadata."""
        if backup_name == "b1" and use_light_meta:
            return copy.deepcopy(light)
        return get_backup(backup_name, use_light_meta=use_light_meta)

    with patch.object(ctx.target_layout, "get_backup", side_effect=read_metadata):
        with pytest.raises(
            ClickhouseBackupError, match='scope "files" must be copied first'
        ):
            ctx.copy(["b1"], scopes=["cloud_storage"])

    assert ctx.target_layout.backups["b1"].state != BackupState.CREATED
    assert not _disk_objects(ctx)


def test_files_retry_manifest_keeps_confirmed_objects() -> None:
    """Keep previously copied files in the manifest used to detect missing objects."""
    ctx = _scoped_context()
    ctx.copy(["b1"], scopes=["files"])
    ctx.copy(["b1"], scopes=["files"])
    del ctx.dst_objects["ch_backup_copy/b1/metadata/a.tar"]

    with pytest.raises(ClickhouseBackupError, match="incomplete"):
        ctx.copy(["b1"], scopes=["cloud_storage"])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATING
    assert _scopes(target)["files"] == "completed"


@pytest.mark.parametrize("encrypt", [False, True])
def test_copy_scopes_separately(encrypt: bool) -> None:
    ctx = _scoped_context()
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = encrypt
    report = CopyReport()

    assert ctx.copy(["b1"], scopes=["files"], report=report) == (["b1"], [])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATING
    assert target.cloud_storage.data_encryption is None
    assert _scopes(target) == {"files": "completed", "cloud_storage": "pending"}
    assert report.backups[0].scopes == _scopes(target)
    assert report.backups[0].status == "partial"
    assert report.backups[0].backup_state == "creating"
    light = BackupMetadata.load_json(target.dump_json(light=True))
    assert light.copy_updated_at and light.copy_updated_at <= now()
    assert not _disk_objects(ctx)
    ctx.target_layout.copied.clear()

    assert ctx.copy(["b1"], scopes=["cloud_storage"]) == (["b1"], [])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATED
    assert (target.cloud_storage.data_encryption is not None) == encrypt
    assert _scopes(target) == {"files": "completed", "cloud_storage": "completed"}
    assert set(ctx.copied_paths().values()) == _disk_objects(ctx) | {
        "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    }
    assert _disk_objects(ctx) == {
        "copies/b1/xyz/aaa",
        "copies/b1/xyz/bbb",
    }
    if encrypt:
        assert ctx.copy(["b1"], scopes=["cloud_storage"]) == ([], ["b1"])


def test_report_of_partial_copy(capsys: pytest.CaptureFixture) -> None:
    ctx = _scoped_context()
    report = CopyReport()
    ctx.copy(["b1"], scopes=["files"], report=report)

    print_copy_report(report, None)

    out = capsys.readouterr().out
    assert "b1: partial, the copy is creating in target storage" in out
    assert "scopes: files completed, cloud_storage pending" in out
    assert "Copy summary: copied: 0, partial: 1," in out
    report = CopyReport()

    ctx.copy(["b1"], scopes=["cloud_storage"], report=report)

    assert (report.backups[0].status, report.backups[0].backup_state) == (
        "copied",
        "created",
    )


def test_copy_scopes_of_backup_without_cloud_storage() -> None:
    ctx = CopyTestContext([_backup("b1")])
    _with_files(ctx, "b1", {"metadata/a.tar": 1})

    ctx.copy(["b1"], scopes=["files"])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATED
    assert _scopes(target) == {"files": "completed", "cloud_storage": "completed"}


def test_cloud_storage_scope_lists_failed_objects() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    report = CopyReport()

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True, report=report)

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.FAILED
    assert _scopes(target) == {"files": "completed", "cloud_storage": "failed"}
    data = _failed_objects(ctx)
    assert data is not None
    failed = [json.loads(line) for line in gzip.decompress(data).decode().splitlines()]
    assert failed == [
        {
            "src": "data/xyz/bbb",
            "dst": "copies/b1/xyz/bbb",
            "size": 10,
            "error": "StorageError: SlowDown",
        }
    ]
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    report = CopyReport()

    ctx.copy(["b1"], scopes=["cloud_storage"], report=report)

    assert set(ctx.copied_paths().values()) == {"copies/b1/xyz/bbb"}
    assert report.backups[0].objects_skipped == 2
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED
    assert _failed_objects(ctx) is None


def _failed_objects(ctx: CopyTestContext, scope: str = "cloud_storage") -> bytes | None:
    """Return the saved list of objects of the scope that failed to copy."""
    return next(
        (
            data
            for (_, path), data in ctx.store.data.items()
            if path.endswith(f"/failed/{scope}.jsonl.gz")
        ),
        None,
    )


def test_files_scope_lists_failed_objects() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = StorageError(
        "SlowDown"
    )

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)

    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "failed",
        "cloud_storage": "completed",
    }
    data = _failed_objects(ctx, "files")
    assert data is not None
    assert [json.loads(line)["src"] for line in gzip.decompress(data).splitlines()] == [
        "ch_backup/b1/metadata/a.tar"
    ]
    assert _failed_objects(ctx) is None


def test_resume_rechecks_objects_after_stale_failure() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)
    failed = {
        key: data
        for key, data in ctx.store.data.items()
        if key[1].endswith("/failed/cloud_storage.jsonl.gz")
    }
    target = ctx.target_layout.backups["b1"]
    ctx.target_layout.object_errors.clear()
    ctx.copy(["b1"], scopes=["cloud_storage"])
    ctx.store.data.update(failed)
    ctx.target_layout.backups["b1"] = target
    ctx.target_layout.copied.clear()

    ctx.copy(["b1"], scopes=["cloud_storage"])

    assert not ctx.target_layout.copied
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED
    assert _failed_objects(ctx) is None


def test_completed_files_stay_closed_after_an_object_is_deleted() -> None:
    """Reject each retry until all objects in the published files manifest exist."""
    ctx = _scoped_context()
    path = "ch_backup_copy/b1/metadata/a.tar"
    ctx.copy(["b1"], scopes=["files"])
    del ctx.dst_objects[path]
    ctx.target_layout.copied.clear()
    ctx.target_layout.uploaded.clear()
    ctx.target_config["copy"]["resume"] = False
    for scopes in (["cloud_storage"], ["files"], None):
        with pytest.raises(ClickhouseBackupError, match="incomplete"):
            ctx.copy(["b1"], scopes=scopes)
        assert _scopes(ctx.target_layout.backups["b1"]) == {
            "files": "completed",
            "cloud_storage": "pending",
        }
        assert path not in ctx.dst_objects
        assert not ctx.target_layout.copied and not ctx.target_layout.uploaded


@pytest.mark.parametrize("replaced", [False, True])
def test_completed_scope_with_changed_rewritten_metadata_is_copied_again(
    replaced: bool,
) -> None:
    ctx = _scoped_context(version=5)
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = StorageError(
        "SlowDown"
    )
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["b1"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    uploaded = ctx.target_layout.cloud_storage_files.pop(tarball)
    size = ctx.dst_objects.pop(tarball)
    if replaced:
        ctx.dst_objects[tarball] = size - 1

    ctx.copy(["b1"], scopes=["files"])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATING
    assert _scopes(target) == {"files": "completed", "cloud_storage": "pending"}
    ctx.target_layout.copied.clear()

    ctx.copy(["b1"], scopes=["cloud_storage"])

    assert not ctx.target_layout.copied
    assert ctx.target_layout.cloud_storage_files[tarball] == uploaded
    assert ctx.dst_objects[tarball] == size
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_resume_skips_confirmed_rewritten_metadata() -> None:
    ctx = _scoped_context(version=5)
    ctx.target_layout.object_errors["data/xyz/aaa"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)
    tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    assert tarball in ctx.target_layout.cloud_storage_files
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    del ctx.target_layout.cloud_storage_files[tarball]
    report = CopyReport()

    ctx.copy(["b1"], scopes=["cloud_storage"], report=report)

    assert tarball not in ctx.target_layout.cloud_storage_files
    assert set(ctx.copied_paths().values()) == {"copies/b1/xyz/aaa"}
    assert report.backups[0].objects_skipped == 1
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_failed_cloud_storage_planning_keeps_rewritten_metadata() -> None:
    ctx = _scoped_context(version=5)
    tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    disks = ctx.ch_config.config
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = StorageError(
        "SlowDown"
    )
    with pytest.raises(ClickhouseBackupError, match="Copy failed"):
        ctx.copy(["b1"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    ctx.ch_config.config = {"storage_configuration": {"disks": {}}}
    ctx.target_layout.copied.clear()

    ctx.copy(["b1"], scopes=["files"])

    assert tarball not in ctx.copied_paths().values()
    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "completed",
        "cloud_storage": "pending",
    }
    ctx.ch_config.config = disks

    ctx.copy(["b1"], scopes=["cloud_storage"])

    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_files_scope_does_not_depend_on_cloud_storage_planning() -> None:
    ctx = _scoped_context()
    disks = ctx.ch_config.config
    ctx.ch_config.config = {"storage_configuration": {"disks": {}}}
    ctx.copy(["b1"], scopes=["files"])
    ctx.ch_config.config = disks

    ctx.copy(["b1"], scopes=["cloud_storage"])

    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_files_scope_needs_no_settings_of_object_storage() -> None:
    ctx = _scoped_context()
    target = ctx.target_config["copy"]["cloud_storage"]["target"]
    report = CopyReport()

    with patch.object(
        ctx.layout,
        "download_cloud_storage_metadata_archive",
        wraps=ctx.layout.download_cloud_storage_metadata_archive,
    ) as download:
        ctx.copy(["b1"], scopes=["files"])
        bucket, target["bucket"] = target["bucket"], None
        ctx.copy(["b1"], scopes=["files"], report=report)

    download.assert_not_called()
    assert report.backups[0].objects_skipped == 2
    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "completed",
        "cloud_storage": "pending",
    }
    target["bucket"] = bucket

    ctx.copy(["b1"], scopes=["cloud_storage"])

    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


class UnavailableLayout:
    """
    Layout of a source storage that must not be accessed.
    """

    backups: dict = {}

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"Source storage is accessed: {name}")


@pytest.mark.parametrize("version", [3, 5])
def test_cloud_storage_scope_without_source_storage(version: int) -> None:
    ctx = _scoped_context(version=version)
    ctx.copy(["b1"], scopes=["files"])
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    engine = ctx.store.engine

    def target_only(storage: dict) -> FakeEngine:
        assert storage["credentials"]["bucket"] != SRC_BUCKET
        return engine(storage)

    ctx.store.engine = target_only  # type: ignore[method-assign]

    assert ctx.copy(["b1"], scopes=["cloud_storage"]) == (["b1"], [])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATED
    assert _scopes(target) == {"files": "completed", "cloud_storage": "completed"}
    tarball = "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz"
    if version == 5:
        assert _disk_objects(ctx) == {"copies/b1/xyz/aaa"}
        assert tarball in ctx.target_layout.cloud_storage_files
    else:
        assert _disk_objects(ctx) == {
            "copies/b1/xyz/aaa",
            "copies/b1/xyz/bbb",
        }
        assert tarball in ctx.copied_paths().values()


def test_cloud_storage_scope_requires_files_scope() -> None:
    ctx = _scoped_context()

    with pytest.raises(
        ClickhouseBackupError, match='scope "files" must be copied first'
    ):
        ctx.copy(["b1"], scopes=["cloud_storage"])

    assert not ctx.target_layout.uploaded


def test_cloud_storage_scope_selects_copies_in_target() -> None:
    ctx = _scoped_context()
    ctx.layout.backups["b2"] = _backup(
        "b2", start_time="2026-01-02 00:00:00 +0000", cloud_storage_disks=["s3"]
    )
    _with_files(ctx, "b2", {"metadata/a.tar": 1, "disks/s3/db1/t1.tar.gz": 50})
    ctx.layout.cloud_storage_files["ch_backup/b2/disks/s3/db1/t1.tar.gz"] = list(
        ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"]
    )
    ctx.copy(scopes=["files"])

    assert ctx.copy(["LAST"], scopes=["cloud_storage"]) == (["b2"], [])
    assert ctx.copy(scopes=["cloud_storage"]) == (["b1"], [])

    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED
    assert ctx.target_layout.backups["b2"].state == BackupState.CREATED
    assert ctx.copy(scopes=["cloud_storage"]) == ([], [])


def test_cloud_storage_scope_skips_backups_without_copied_files() -> None:
    ctx = _scoped_context()
    ctx.copy(["b1"], scopes=["files"])
    ctx.target_layout.backups["b1"].state = BackupState.DELETING
    ctx.target_layout.backups["b2"] = _backup(
        "b2", state=BackupState.CREATING, cloud_storage_disks=["s3"]
    )

    assert ctx.copy(scopes=["cloud_storage"]) == ([], [])
    assert ctx.copy(["LAST"], scopes=["cloud_storage"]) == ([], [])

    assert not _disk_objects(ctx)


def test_cloud_storage_scope_requires_completed_files_scope() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["ch_backup/b1/metadata/a.tar"] = StorageError(
        "SlowDown"
    )
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], scopes=["files"], keep_going=True)
    ctx.target_layout.object_errors.clear()

    with pytest.raises(
        ClickhouseBackupError, match='scope "files" must be copied first'
    ):
        ctx.copy(["b1"], scopes=["cloud_storage"])

    assert not _disk_objects(ctx)


def test_files_scope_copies_backup_with_copied_cloud_storage_data() -> None:
    backup = _backup(
        "b1",
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}},
        cloud_storage_disks=["s3"],
    )
    backup.cloud_storage.data_copied = True
    ctx = CopyTestContext([backup])
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(("xyz/data", 100), version=3),
        )
    ]
    _with_files(
        ctx, "b1", {"disks/s3/db1/t1.tar.gz": 50, "cloud_storage/s3/xyz/data": 100}
    )

    assert ctx.copy(["b1"], scopes=["files"]) == (["b1"], [])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATED
    assert _scopes(target) == {"files": "completed", "cloud_storage": "completed"}
    assert ctx.copied_paths() == {
        "ch_backup/b1/cloud_storage/s3/xyz/data": "ch_backup_copy/b1/cloud_storage/s3/xyz/data"
    }


@pytest.mark.parametrize("stored", [True, False])
@pytest.mark.parametrize("window", [0, 36500])
def test_links_to_local_parts_of_incomplete_copies(stored: bool, window: int) -> None:
    """Reuse incomplete owners only when their local files are available."""
    ctx = _scoped_context()
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": window}
    ctx.layout.backups["b1"] = _backup(
        "b1", parts={"all_1_1_0": _part()}, cloud_storage_disks=["s3"]
    )
    ctx.layout.backups["b2"] = _backup(
        "b2",
        start_time="2026-01-02 00:00:00 +0000",
        parts={"all_1_1_0": _part(link="b1")},
    )
    part_file = "data/db1/t1/all_1_1_0/all_1_1_0.tar"
    part = ctx.layout.backups["b1"].get_parts()[0]
    # pylint: disable-next=protected-access
    size = ctx.target_layout._target_part_size(part, part.encrypted)  # type: ignore[misc]
    _with_files(ctx, "b1", {part_file: size})
    ctx.copy(["b1"], scopes=["files"])
    if not stored:
        ctx.dst_objects.pop(f"ch_backup_copy/b1/{part_file}")

    ctx.copy(["b2"], scopes=["files"])

    assert ctx.target_layout.backups["b1"].state == BackupState.CREATING
    target = ctx.target_layout.backups["b2"]
    assert target.state == BackupState.CREATED
    assert target.get_parts()[0].link == ("b1" if stored else None)
    assert (f"ch_backup_copy/b2/{part_file}" in ctx.copied_paths().values()) != stored


def test_cloud_storage_parts_of_incomplete_copies_are_copied() -> None:
    part = {**_part(), "disk_name": "s3"}
    owner = _backup("base", parts={"all_1_1_0": part}, cloud_storage_disks=["s3"])
    owner.cloud_storage.data_copied = True
    backup = _backup(
        "b2",
        start_time="2026-01-02 00:00:00 +0000",
        parts={"all_1_1_0": {**part, "link": "base"}},
        cloud_storage_disks=["s3"],
    )
    backup.cloud_storage.data_copied = True
    copied_owner = copy.deepcopy(owner)
    copied_owner.state = BackupState.CREATING
    ctx = CopyTestContext([owner, backup], target_backups=[copied_owner])
    ctx.target_layout.store = ctx.store
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.layout.cloud_storage_files["ch_backup/base/disks/s3/db1/t1.tar.gz"] = [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(("xyz/data", 100), version=3),
        )
    ]
    _with_files(
        ctx, "base", {"disks/s3/db1/t1.tar.gz": 50, "cloud_storage/s3/xyz/data": 100}
    )
    ctx.dst_objects["ch_backup_copy/base/data/db1/t1/all_1_1_0/all_1_1_0.tar"] = 100

    assert ctx.copy(["b2"]) == (["b2"], [])

    assert ctx.target_layout.backups["b2"].get_parts()[0].link is None
    assert "ch_backup_copy/b2/cloud_storage/s3/xyz/data" in ctx.copied_paths().values()


def test_disk_metadata_with_planning_errors_is_not_copied_as_is() -> None:
    ctx = _scoped_context()
    tarball = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[tarball].append(
        ("store/abc/uuid/all_1_1_0/broken.bin", b"garbage")
    )

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)

    assert "ch_backup_copy/b1/disks/s3/db1/t1.tar.gz" not in ctx.copied_paths().values()
    assert _disk_objects(ctx) == {
        "copies/b1/xyz/aaa",
        "copies/b1/xyz/bbb",
    }


def test_interrupted_cloud_storage_scope_keeps_failed_objects() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)
    failed = _failed_objects(ctx)
    assert failed is not None

    with patch.object(
        ctx.target_layout, "copy_objects", side_effect=TerminatingSignal()
    ):
        with pytest.raises(TerminatingSignal):
            ctx.copy(["b1"], scopes=["cloud_storage"])

    assert _failed_objects(ctx) == failed
    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "completed",
        "cloud_storage": "failed",
    }


def test_incomplete_cloud_storage_planning_keeps_failed_objects() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)
    failed = _failed_objects(ctx)
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    # pylint: disable-next=protected-access
    plan_objects = BackupCopier._plan_cloud_storage_objects

    def incomplete(self, backup, target, plan, result):
        plan_objects(self, backup, target, plan, result)
        result.add_error(StorageError("SlowDown"), "planning")

    with patch.object(BackupCopier, "_plan_cloud_storage_objects", incomplete):
        with pytest.raises(ClickhouseBackupError):
            ctx.copy(["b1"], scopes=["cloud_storage"], keep_going=True)

    assert set(ctx.copied_paths().values()) == {"copies/b1/xyz/bbb"}
    assert _failed_objects(ctx) == failed
    assert _scopes(ctx.target_layout.backups["b1"]) == {
        "files": "completed",
        "cloud_storage": "failed",
    }


def test_scope_without_resume_recopies_its_objects_and_checks_others() -> None:
    ctx = _scoped_context()
    ctx.target_layout.object_errors["data/xyz/bbb"] = StorageError("SlowDown")
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["b1"], keep_going=True)
    ctx.target_layout.object_errors.clear()
    ctx.target_layout.copied.clear()
    ctx.target_config["copy"]["resume"] = False
    report = CopyReport()

    ctx.copy(["b1"], scopes=["cloud_storage"], report=report)

    assert _disk_objects(ctx) == {
        "copies/b1/xyz/aaa",
        "copies/b1/xyz/bbb",
    }
    assert report.backups[0].objects_skipped == 0
    assert ctx.target_layout.backups["b1"].state == BackupState.CREATED


def test_repeated_scope_is_copied_and_counted_once() -> None:
    ctx = _scoped_context()
    report = CopyReport()

    ctx.copy(["b1"], scopes=["files", "files"], report=report)

    assert report.backups[0].objects_total == report.backups[0].objects_copied == 2


@pytest.mark.parametrize("keep_going", [False, True])
def test_cloud_storage_planning_failure_does_not_fail_backup_scope(
    keep_going: bool,
) -> None:
    ctx = _scoped_context()
    ctx.ch_config.config = {"storage_configuration": {"disks": {}}}

    assert ctx.copy(["b1"], scopes=["files"], keep_going=keep_going) == (["b1"], [])

    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATING
    assert _scopes(target) == {"files": "completed", "cloud_storage": "pending"}

    with pytest.raises((ConfigurationError, ClickhouseBackupError)):
        ctx.copy(["b1"], scopes=["cloud_storage"], keep_going=keep_going)

    target = ctx.target_layout.backups["b1"]
    assert target.state == (BackupState.FAILED if keep_going else BackupState.CREATING)
    assert _scopes(target) == {
        "files": "completed",
        "cloud_storage": "failed" if keep_going else "pending",
    }


@pytest.mark.parametrize("publication_failure", [False, True])
def test_cloud_retry_retains_original_source(publication_failure: bool) -> None:
    """Keep the original cloud source until publication, including failed publication retries."""
    ctx = _scoped_context(version=5)
    ctx.target_config["copy"]["cloud_storage"]["encrypt_data"] = True
    source: CloudStorageSource = {
        "endpoint_url": "http://minio:9000",
        "bucket": "cloud-storage",
        "path": "data",
    }
    ctx.layout.backups["b1"].cloud_storage.source = source
    ctx.copy(["b1"], scopes=["files"])
    failed = ctx.target_layout.backups["b1"]
    assert failed.cloud_storage.source == source
    assert failed.cloud_storage.data_encryption is None
    assert not any(path.endswith("/backup_struct.json") for path in ctx.copied_paths())
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    upload = ctx.target_layout.upload_backup_metadata

    def fail_publication(backup: BackupMetadata) -> None:
        """Fail before publishing the completed copy."""
        if publication_failure and backup.state == BackupState.CREATED:
            raise StorageError("publication failed")
        upload(backup)

    if not publication_failure:
        ctx.target_layout.object_errors["data/xyz/aaa"] = StorageError("copy failed")
    with patch.object(
        ctx.target_layout, "upload_backup_metadata", side_effect=fail_publication
    ):
        with pytest.raises(StorageError):
            ctx.copy(["b1"], scopes=["cloud_storage"])

    failed = ctx.target_layout.backups["b1"]
    assert failed.cloud_storage.source == source
    assert failed.cloud_storage.data_encryption is None
    ctx.target_layout.object_errors.clear()
    ctx.copy(["b1"], scopes=["cloud_storage"])
    target = ctx.target_layout.backups["b1"]
    assert target.state == BackupState.CREATED
    assert target.cloud_storage.source == {
        "endpoint_url": ENDPOINT,
        "bucket": "disk-copy",
        "path": "copies/b1",
    }
    assert target.cloud_storage.data_encryption is not None


@pytest.mark.parametrize("only_with_data", [True, False])
@pytest.mark.parametrize("names", [None, ["LAST"]])
def test_cloud_storage_selection_only_with_data(only_with_data, names):
    """Filter staged copies using target metadata for LAST and --all."""
    ctx = _scoped_context()
    ctx.copy(["b1"], scopes=["files"])
    data = ctx.target_layout.backups["b1"]
    data.size = 100
    empty = copy.deepcopy(data)
    empty.name = "empty"
    empty.size = 0
    empty.start_time = data.start_time.replace(year=data.start_time.year + 1)
    ctx.target_layout.backups[empty.name] = empty
    ctx.layout.backups.clear()
    ctx.target_config["copy"]["only_with_data"] = only_with_data
    ctx.target_config["copy"]["scopes"] = ["cloud_storage"]
    copier = ctx.make_copier()
    with patch.object(copier, "_copy_backup", return_value=True):
        copied, skipped = copier.copy(names)
    expected = ["b1"] if only_with_data else (["empty"] if names else ["b1", "empty"])
    assert copied == expected
    assert not skipped


@pytest.mark.parametrize("pending_side", ["source", "target"])
def test_pending_backups_do_not_block_independent_copy(pending_side):
    """Automatic source selection and target reservation skip deletion intents."""
    ctx = CopyTestContext([_backup("good")])
    layout = ctx.layout if pending_side == "source" else ctx.target_layout
    layout.pending.add("retired")
    assert ctx.copy() == (["good"], [])
    assert "retired" not in ctx.target_layout.backups


def test_export_rejects_missing_part_before_writing() -> None:
    ctx = CopyTestContext([_backup("b1", parts={"all_1_1_0": _part()})])
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "b1", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})

    with pytest.raises(
        ClickhouseBackupError, match=r'Missing backup file ".*/all_1_1_0.tar"'
    ):
        ctx.copy(["b1"])
    assert ctx.dst_objects == {}
    assert "b1" not in ctx.target_layout.backups


def test_export_rejects_incomplete_cloud_archive_before_writing() -> None:
    ctx = _cloud_storage_context()
    ctx.layout.backups["b1"] = _backup(
        "b1",
        cloud_storage_disks=["s3"],
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}},
    )
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "b1", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})
    ctx.layout.cloud_storage_files["ch_backup/b1/disks/s3/db1/t1.tar.gz"] = [
        ("data/db1/t1/all_1_1_0/data.bin", _object_storage_metadata(("xyz/aaa", 1000))),
    ]

    with pytest.raises(
        ClickhouseBackupError, match="Missing cloud metadata.*all_1_1_0"
    ):
        ctx.copy(["b1"])
    assert ctx.dst_objects == {}
    assert _disk_objects(ctx) == set()


def test_plain_copy_of_export_is_repeatable() -> None:
    """An ordinary transfer preserves the format and records its own mode."""
    backup = _backup("example")
    backup.copy_reencrypted = True
    backup.copy_encryption = {"version": 1, "target": {"key_id": "export-key"}}
    ctx = CopyTestContext([backup])
    _with_files(ctx, "example", {"metadata/db1.tar": 100})
    assert ctx.copy(["example"]) == (["example"], [])
    assert ctx.copy(["example"]) == ([], ["example"])
    assert (
        ctx.target_layout.backups["example"].copy_encryption == backup.copy_encryption
    )


def test_export_preserves_unclaimed_backup_objects() -> None:
    """An unowned schema object must survive an export with the same name."""
    ctx = CopyTestContext([_backup("b1")])
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "b1", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})
    ctx.dst_objects["ch_backup_copy/b1/metadata/db1.tar"] = 999
    with pytest.raises(ClickhouseBackupError, match="already contains data"):
        ctx.copy(["b1"])
    assert ctx.dst_objects == {"ch_backup_copy/b1/metadata/db1.tar": 999}


def test_export_can_change_an_occupied_cold_destination() -> None:
    """A rejected cold prefix does not bind the next attempt to that prefix."""
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "b1", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})
    cold = ctx.store.bucket("disk-copy")
    cold["copies/b1/unrelated"] = 8
    with pytest.raises(ClickhouseBackupError, match="already contains data"):
        ctx.copy(["b1"])
    assert ctx.dst_objects == {}
    ctx.target_config["copy"]["cloud_storage"]["target"]["path"] = "fresh"
    assert ctx.copy(["b1"]) == (["b1"], [])
    assert cold["copies/b1/unrelated"] == 8
    assert "fresh/b1/xyz/aaa" in cold


@pytest.mark.parametrize("damage", ["manifest", "file", None])
def test_staged_export_requires_verified_files(damage: str | None) -> None:
    """Only an intact files stage can publish an export without the source key."""
    ctx = _cloud_storage_context()
    ctx.target_layout.store = ctx.store
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "b1", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})
    ctx.copy(["b1"], scopes=["files"])
    ctx.config["encryption"]["key"] = None
    engine = ctx.store.engine(ctx.target_config["storage"])
    if damage == "manifest":
        path = next(
            path
            for path in ctx.dst_objects
            if path.endswith("/manifest/files.jsonl.gz")
        )
        engine.upload_data(b"", path)
    if damage:
        engine.delete_file("ch_backup_copy/b1/metadata/db1.tar")
        error = ValueError if damage == "manifest" else ClickhouseBackupError
        with pytest.raises(error, match="incomplete"):
            ctx.copy(["b1"], scopes=["cloud_storage"])
        assert ctx.target_layout.backups["b1"].state == BackupState.CREATING
        assert not _disk_objects(ctx)
    else:
        ctx.copy(["b1"], scopes=["cloud_storage"])
        assert ctx.target_layout.backups["b1"].state == BackupState.CREATED
        assert _disk_objects(ctx)


@pytest.mark.parametrize("separate_runs", [False, True])
def test_cloud_copy_reuses_unchanged_parts(
    separate_runs: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _cloud_storage_context("day1")
    part = {**_part(), "disk_name": "s3", "tarball": False}
    ctx.layout.backups = {
        "day1": _backup(
            "day1",
            parts={"all_1_1_0": part, "all_3_3_0": {**part, "checksum": "third"}},
            cloud_storage_disks=["s3"],
        ),
        "day2": _backup(
            "day2",
            start_time="2026-01-02 00:00:00 +0000",
            parts={"all_1_1_0": part, "all_4_4_0": {**part, "checksum": "fourth"}},
            cloud_storage_disks=["s3"],
        ),
    }
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": 7}
    monkeypatch.setattr(
        "ch_backup.backup.copier.utcnow", lambda: ctx.layout.backups["day2"].start_time
    )
    for name, numbers in [("day1", [1, 3]), ("day2", [1, 4])]:
        _with_files(ctx, name, {"disks/s3/db1/t1.tar.gz": 50})
        ctx.layout.cloud_storage_files[f"ch_backup/{name}/disks/s3/db1/t1.tar.gz"] = [
            (
                f"store/abc/uuid/all_{number}_{number}_0/data.bin",
                _object_storage_metadata((f"data/xyz/object-{number}", 100), version=5),
            )
            for number in numbers
        ]

    if separate_runs:
        assert ctx.copy(["day1"]) == (["day1"], [])
        assert ctx.copy(["day2"]) == (["day2"], [])
    else:
        assert ctx.copy() == (["day1", "day2"], [])

    objects = [
        entry.dst_path
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "disk-copy"
    ]
    assert sorted(objects) == sorted(
        [
            "copies/day1/xyz/object-1",
            "copies/day1/xyz/object-3",
            "copies/day2/xyz/object-4",
        ]
    )
    copied = ctx.target_layout.backups["day2"]
    copied_parts = {part.name: part for part in copied.get_parts()}
    assert copied_parts["all_1_1_0"].link == "day1"
    assert copied_parts["all_4_4_0"].link is None
    assert copied.real_size == 100
    files = ctx.target_layout.cloud_storage_files[
        "ch_backup_copy/day2/disks/s3/db1/t1.tar.gz"
    ]
    assert [name for name, _data in files] == ["store/abc/uuid/all_4_4_0/data.bin"]


def _linked_cloud_copy_context(*, owner_uuid: str | None = None) -> CopyTestContext:
    ctx = _cloud_storage_context("child")
    ctx.target_layout.store = ctx.store
    original = {**_part(), "disk_name": "s3", "tarball": False}
    owner = _backup(
        "owner",
        parts={"all_1_1_0": original},
        cloud_storage_disks=["s3"],
        table_uuid=owner_uuid,
    )
    owner.cloud_storage.source = {
        "endpoint_url": ENDPOINT,
        "bucket": "disk-copy",
        "path": "copies/owner",
    }
    child = _backup(
        "child",
        parts={
            "all_1_1_0_2": {**original, "link": "owner", "link_part_name": "all_1_1_0"}
        },
        cloud_storage_disks=["s3"],
    )
    child.cloud_storage.source = None
    ctx.layout.backups = {"owner": owner, "child": child}
    ctx.layout.cloud_storage_files.clear()
    ctx.layout.cloud_storage_files.update(
        {
            "ch_backup/owner/disks/s3/db1/t1.tar.gz": [
                (
                    "store/abc/uuid/all_1_1_0/data.bin",
                    _object_storage_metadata(("copies/owner/xyz/data", 100), version=5),
                )
            ]
        }
    )
    _with_files(ctx, "owner", {"disks/s3/db1/t1.tar.gz": 50})
    ctx.ch_config.config = {}
    ctx.target_config["copy"]["cloud_storage"]["target"]["bucket"] = "third-disk"

    return ctx


def test_materialization_scans_each_owner_archive_once_and_combines_aliases() -> None:
    ctx = _linked_cloud_copy_context()
    parts = ctx.layout.backups["child"].get_table("db1", "t1").raw_metadata["parts"]
    parts["all_1_1_0_3"] = dict(parts["all_1_1_0_2"])
    parts["all_2_2_0_2"] = {**parts["all_1_1_0_2"], "link_part_name": "all_2_2_0"}
    owner_parts = (
        ctx.layout.backups["owner"].get_table("db1", "t1").raw_metadata["parts"]
    )
    owner_parts["all_2_2_0"] = dict(owner_parts["all_1_1_0"])
    archive = "ch_backup/owner/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[archive].append(
        (
            "store/abc/uuid/all_2_2_0/data.bin",
            _object_storage_metadata(("copies/owner/xyz/second", 100), version=5),
        )
    )
    with (
        patch.object(
            ctx.layout,
            "download_cloud_storage_metadata_archive",
            wraps=ctx.layout.download_cloud_storage_metadata_archive,
        ) as download,
        patch.object(
            _ScopePlan,
            "add_metadata",
            autospec=True,
            side_effect=_ScopePlan.add_metadata,
        ) as merge,
    ):
        assert ctx.copy(["child"]) == (["child"], [])

    # One pass computes the fingerprints. One pass materializes every alias.
    assert sum(args.args[1] == archive for args in download.call_args_list) == 2
    assert merge.call_count == 1
    assert {
        name
        for name, _ in ctx.target_layout.cloud_storage_files[
            "ch_backup_copy/child/disks/s3/db1/t1.tar.gz"
        ]
    } == {
        "store/abc/uuid/all_1_1_0_2/data.bin",
        "store/abc/uuid/all_1_1_0_3/data.bin",
        "store/abc/uuid/all_2_2_0_2/data.bin",
    }


def test_materialization_keeps_complete_parts_after_one_part_fails() -> None:
    ctx = _linked_cloud_copy_context()
    owner_parts = (
        ctx.layout.backups["owner"].get_table("db1", "t1").raw_metadata["parts"]
    )
    owner_parts["all_2_2_0"] = dict(owner_parts["all_1_1_0"])
    parts = ctx.layout.backups["child"].get_table("db1", "t1").raw_metadata["parts"]
    parts["all_2_2_0_2"] = {**parts["all_1_1_0_2"], "link_part_name": "all_2_2_0"}
    archive = "ch_backup/owner/disks/s3/db1/t1.tar.gz"
    ctx.layout.cloud_storage_files[archive].extend(
        [
            ("all_2_2_0/data.bin", _object_storage_metadata(("xyz/second", 100))),
            ("all_2_2_0/checksums.txt", b"malformed"),
        ]
    )
    report = CopyReport()
    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["child"], keep_going=True, report=report)

    assert any("all_2_2_0" in error["source"] for error in report.backups[0].errors)
    files = ctx.target_layout.cloud_storage_files[
        "ch_backup_copy/child/disks/s3/db1/t1.tar.gz"
    ]
    assert [name for name, _ in files] == ["store/abc/uuid/all_1_1_0_2/data.bin"]


@pytest.mark.parametrize("staged", [False, True])
def test_cloud_copy_materializes_a_missing_owner(staged: bool) -> None:
    ctx = _linked_cloud_copy_context()
    if staged:
        ctx.copy(["child"], scopes=["files"])
        ctx.layout = UnavailableLayout()  # type: ignore[assignment]
        ctx.target_layout.source = None
    assert ctx.copy(["child"], scopes=["cloud_storage"] if staged else None) == (
        ["child"],
        [],
    )

    entries = [
        e
        for e in ctx.target_layout.copied
        if e.dst_storage["credentials"]["bucket"] == "third-disk"
    ]
    assert [
        (e.src_storage["credentials"]["bucket"], e.src_path, e.dst_path)
        for e in entries
    ] == [
        (
            "disk-copy",
            "copies/owner/xyz/data",
            "copies/child/xyz/data",
        )
    ]
    copied = ctx.target_layout.backups["child"]
    assert copied.get_parts()[0].link is None
    assert copied.get_parts()[0].link_part_name is None
    files = ctx.target_layout.cloud_storage_files[
        "ch_backup_copy/child/disks/s3/db1/t1.tar.gz"
    ]
    assert files[0][0] == "store/abc/uuid/all_1_1_0_2/data.bin"
    assert "copies/child/xyz/data".encode() in files[0][1]


@pytest.mark.parametrize(
    "state,difference",
    [
        (BackupState.CREATED, None),
        (BackupState.PARTIALLY_DELETED, None),
        (BackupState.FAILED, None),
        (BackupState.CREATED, "objects"),
        (BackupState.CREATED, "uuid"),
        (BackupState.CREATED, "bucket"),
        (BackupState.CREATED, "prefix"),
        (BackupState.CREATED, "outside_prefix"),
        (BackupState.CREATED, "legacy"),
    ],
)
def test_cloud_copy_reuses_only_complete_owning_parts(
    state: BackupState, difference: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _cloud_storage_context("child")
    ctx.target_config["copy"]["deduplication_age_limit"] = {"days": 7}
    monkeypatch.setattr(
        "ch_backup.backup.copier.utcnow", lambda: ctx.layout.backups["child"].start_time
    )
    part = {**_part(), "disk_name": "s3", "tarball": False}
    ctx.layout.backups["child"] = _backup(
        "child", parts={"all_1_1_0_2": part}, cloud_storage_disks=["s3"]
    )
    ctx.layout.cloud_storage_files.clear()
    ctx.layout.cloud_storage_files.update(
        {
            "ch_backup/child/disks/s3/db1/t1.tar.gz": [
                (
                    "store/abc/uuid/all_1_1_0_2/data.bin",
                    _object_storage_metadata(("xyz/data", 100)),
                )
            ]
        }
    )
    _with_files(ctx, "child", {"disks/s3/db1/t1.tar.gz": 50})
    ctx.layout.backups["owner"] = _backup(
        "owner",
        parts={"all_1_1_0": dict(part)},
        cloud_storage_disks=["s3"],
        table_uuid="different" if difference == "uuid" else None,
    )
    ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = [
        (
            "store/abc/uuid/all_1_1_0/data.bin",
            _object_storage_metadata(
                ("xyz/other" if difference == "objects" else "xyz/data", 100)
            ),
        )
    ]
    _with_files(ctx, "owner", {"disks/s3/db1/t1.tar.gz": 50})
    assert ctx.copy(["owner"]) == (["owner"], [])
    ctx.target_layout.copied.clear()
    owner = ctx.target_layout.backups["owner"]
    owner.state = state
    raw = owner.get_table("db1", "t1").raw_metadata["parts"]["all_1_1_0"]
    raw["checksum"] = "different-freeze"
    if difference == "legacy":
        del raw["cloud_storage_fingerprint"]
    assert owner.cloud_storage.source is not None
    if difference == "outside_prefix":
        ctx.layout.cloud_storage_files["ch_backup/child/disks/s3/db1/t1.tar.gz"] = [
            (
                "store/abc/uuid/all_1_1_0_2/data.bin",
                _object_storage_metadata(("xyz/data", 100), version=5),
            )
        ]
    elif difference == "bucket":
        owner.cloud_storage.source["bucket"] = "different"
    elif difference == "prefix":
        owner.cloud_storage.source["path"] = "different/owner"
    ctx.target_layout.backups[owner.name] = owner

    assert ctx.copy(["child"]) == (["child"], [])

    copied_part = ctx.target_layout.backups["child"].get_parts()[0]
    if state not in (BackupState.CREATED, BackupState.PARTIALLY_DELETED) or difference:
        assert copied_part.link is None
        assert any(
            e.dst_path == "copies/child/xyz/data" for e in ctx.target_layout.copied
        )
    else:
        assert copied_part.link == "owner"
        assert copied_part.link_part_name == "all_1_1_0"
        assert not any(
            e.dst_storage["credentials"]["bucket"] == "disk-copy"
            for e in ctx.target_layout.copied
        )


@pytest.mark.parametrize("archive_path", ["s3/db1/t1.tar.gz", "s3.tar.gz"])
@pytest.mark.parametrize("batch_bytes", [1, 1024 * 1024])
def test_cloud_copy_keeps_owned_metadata_when_materializing_a_link(
    monkeypatch: pytest.MonkeyPatch, batch_bytes: int, archive_path: str
) -> None:
    """Keep owned and materialized entries together through bounded archive reads.

    One-member batches force the archive merge to follow its continuation;
    otherwise a truncated merge could lose either part's restore metadata.
    """
    monkeypatch.setattr(
        "ch_backup.storage.metadata_archive.METADATA_ARCHIVE_BATCH_BYTES", batch_bytes
    )
    ctx = _linked_cloud_copy_context()
    child = ctx.layout.backups["child"]
    child.cloud_storage.source = {
        "endpoint_url": ENDPOINT,
        "bucket": "disk-copy",
        "path": "copies/child",
    }
    manifest = child.dump()
    manifest["databases"]["db1"]["tables"]["t1"]["uuid"] = "uuid"
    ctx.layout.backups["child"] = child = BackupMetadata.load(manifest)
    child.add_part(
        PartMetadata(
            "db1",
            "t1",
            "all_2_2_0",
            "owned-checksum",
            100,
            ["data.bin"],
            False,
            disk_name="s3",
        )
    )
    ctx.layout.cloud_storage_files[f"ch_backup/child/disks/{archive_path}"] = [
        (
            "store/abc/uuid/all_2_2_0/data.bin",
            _object_storage_metadata(("xyz/owned", 100)),
        )
    ]

    assert ctx.copy(["child"]) == (["child"], [])

    files = ctx.target_layout.cloud_storage_files[
        f"ch_backup_copy/child/disks/{archive_path}"
    ]
    assert {name for name, _data in files} == {
        "store/abc/uuid/all_1_1_0_2/data.bin",
        "store/abc/uuid/all_2_2_0/data.bin",
    }
    assert all(
        part.link is None for part in ctx.target_layout.backups["child"].get_parts()
    )
    assert {
        (entry.src_path, entry.dst_path)
        for entry in ctx.target_layout.copied
        if entry.dst_storage["credentials"]["bucket"] == "third-disk"
    } == {
        ("copies/owner/xyz/data", "copies/child/xyz/data"),
        ("copies/child/xyz/owned", "copies/child/xyz/owned"),
    }


@pytest.mark.parametrize("namespace", ["bucket", "prefix"])
def test_cloud_copy_does_not_share_equal_suffixes_from_different_sources(namespace):
    ctx = _cloud_storage_context("day1")
    part = {**_part(), "disk_name": "s3", "tarball": False}
    for index, name in enumerate(("day1", "day2")):
        backup = _backup(
            name,
            start_time=f"2026-01-0{index+1} 00:00:00 +0000",
            parts={"all_1_1_0": dict(part)},
            cloud_storage_disks=["s3"],
        )
        bucket = name if namespace == "bucket" else "source"
        prefix = name if namespace == "prefix" else "data"
        backup.cloud_storage.source = {
            "endpoint_url": ENDPOINT,
            "bucket": bucket,
            "path": prefix,
        }
        ctx.layout.backups[name] = backup
        ctx.layout.cloud_storage_files[f"ch_backup/{name}/disks/s3/db1/t1.tar.gz"] = [
            (
                "store/abc/uuid/all_1_1_0/data.bin",
                _object_storage_metadata((prefix + "/xyz/data", 100), version=5),
            )
        ]
    assert ctx.copy(["day1", "day2"]) == (["day1", "day2"], [])
    copied = ctx.target_layout.backups["day2"]
    assert copied.get_parts()[0].link is None
    assert any(
        entry.dst_path == "copies/day2/xyz/data" for entry in ctx.target_layout.copied
    )
    fingerprints = [
        ctx.target_layout.backups[name]
        .get_table("db1", "t1")
        .raw_metadata["parts"]["all_1_1_0"]["cloud_storage_fingerprint"]
        for name in ("day1", "day2")
    ]
    assert fingerprints[0] != fingerprints[1]


def test_split_copy_reads_legacy_owner_archive_using_staged_table_uuid() -> None:
    ctx = _linked_cloud_copy_context(owner_uuid="uuid")
    archives = ctx.layout.cloud_storage_files
    archives["ch_backup/owner/disks/s3.tar.gz"] = archives.pop(
        "ch_backup/owner/disks/s3/db1/t1.tar.gz"
    )
    _with_files(ctx, "owner", {"disks/s3.tar.gz": 50})
    ctx.copy(["child"], scopes=["files"])
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    ctx.copy(["child"], scopes=["cloud_storage"])
    part = ctx.target_layout.backups["child"].get_parts()[0]
    assert part.link is None
    assert part.cloud_storage_fingerprint and part.cloud_storage_fingerprint.startswith(
        "v2:"
    )
    archive = ctx.target_layout.cloud_storage_files[
        "ch_backup_copy/child/disks/s3/db1/t1.tar.gz"
    ]
    assert archive[0][0] == "store/abc/uuid/all_1_1_0_2/data.bin"


@pytest.mark.parametrize("in_backup", [False, True])
def test_staged_cloud_owner_retry_needs_no_source_backup(in_backup: bool) -> None:
    ctx = _linked_cloud_copy_context()
    archive = "ch_backup/owner/disks/s3/db1/t1.tar.gz"
    if in_backup:
        owner = ctx.layout.backups["owner"]
        owner.cloud_storage.data_copied = True
        owner.cloud_storage.source = None
        ctx.layout.cloud_storage_files[archive] = [
            (
                "store/abc/uuid/all_1_1_0/data.bin",
                _object_storage_metadata(("xyz/data", 100)),
            )
        ]
        _with_files(
            ctx,
            "owner",
            {"disks/s3/db1/t1.tar.gz": 50, "cloud_storage/s3/xyz/data": 100},
        )
    ctx.copy(["child"], scopes=["files"])
    staged_payload = [
        e.dst_path for e in ctx.target_layout.copied if "/cloud_storage/" in e.dst_path
    ]
    assert bool(staged_payload) == in_backup
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    payload = staged_payload[0] if in_backup else "copies/owner/xyz/data"
    ctx.target_layout.object_errors[payload] = StorageError("interrupted")

    with pytest.raises(ClickhouseBackupError):
        ctx.copy(["child"], scopes=["cloud_storage"], keep_going=True)
    failed = ctx.target_layout.backups["child"]
    assert failed.state == BackupState.FAILED
    assert failed.get_parts()[0].link == "owner"
    assert failed.cloud_storage.source is None

    ctx.target_layout.object_errors.clear()
    ctx.copy(["child"], scopes=["cloud_storage"])
    copied = ctx.target_layout.backups["child"]
    assert copied.state == BackupState.CREATED
    assert copied.get_parts()[0].link is None
    assert copied.cloud_storage.source is not None
    assert copied.cloud_storage.source["bucket"] == "third-disk"
    assert any(
        e.src_path == payload and e.dst_path == "copies/child/xyz/data"
        for e in ctx.target_layout.copied
    )


@pytest.mark.parametrize(
    "change,equal",
    [
        ({"name": "all_1_1_0_7"}, True),
        ({"link_part_name": None}, True),
        ({"link": "other"}, False),
        ({"database": "other"}, False),
        ({"table": "other"}, False),
        ({"link_part_name": "all_1_1_0_3"}, False),
        ({"disk_name": "other"}, False),
        ({"tarball": False}, False),
        ({"encrypted": False}, False),
    ],
)
def test_materialized_reuse_resolves_the_same_stored_dependency(change, equal):
    # pylint: disable=protected-access
    """
    Mutation renaming can leave the source dependency unchanged. The reuse key
    must distinguish changes to the stored dependency or its format without
    treating every requested name as new data.
    """
    fields: dict = dict(
        database="db",
        table="t",
        name="all_1_1_0",
        checksum="c",
        size=1,
        files=[],
        tarball=True,
        link="owner",
        link_part_name="all_1_1_0",
        encrypted=True,
    )
    first = PartMetadata(**fields)
    second = PartMetadata(**{**fields, **change})
    backup = _backup("child")
    assert (
        BackupCopier._materialized_part_key(first, backup)
        == BackupCopier._materialized_part_key(second, backup)
    ) is equal
    first.raw_metadata.link_part_name = None
    first.name = "all_1_1_0_9"
    assert BackupCopier._materialized_part_key(
        first, backup
    ) != BackupCopier._materialized_part_key(second, backup)


@pytest.mark.parametrize(
    "field,value,valid",
    [
        ("name", "all_1_1_0_7", False),
        ("table", "other", False),
        ("database", "other", False),
        ("link", "other", False),
        ("checksum", "other", False),
        ("disk_name", "other", True),
        ("tarball", False, True),
        ("encrypted", False, True),
    ],
)
def test_existing_link_checks_stored_address_without_reinterpreting_format(
    field, value, valid
):
    # pylint: disable=protected-access
    """
    An existing link identifies stored bytes through its owner and checksum.
    Requiring the requesting part to repeat the owner's storage format would
    reject valid links; accepting another stored address would read the wrong
    part.
    """
    owner = _backup(
        "owner",
        database="other" if field == "database" else "db1",
        parts={value if field == "name" else "all_1_1_0": _part()},
    )
    raw = owner.dump()
    if field == "table":
        tables = raw["databases"]["db1"]["tables"]
        tables["other"] = tables.pop("t1")
    elif field not in ("name", "database"):
        raw["databases"]["db1"]["tables"]["t1"]["parts"]["all_1_1_0"][field] = value
    ctx = CopyTestContext([], [BackupMetadata.load(raw)])
    requested = PartMetadata(
        "db1",
        "t1",
        "all_1_1_0_7",
        "checksum1",
        100,
        [],
        True,
        link="owner",
        link_part_name="all_1_1_0",
    )
    assert ctx.make_copier()._is_link_valid_in_target(requested) is valid


@pytest.mark.parametrize(
    "change,reusable",
    [
        ({}, True),
        ({"name": "all_1_1_0"}, False),
        ({"checksum": "other"}, False),
        ({"disk_name": "other"}, False),
        ({"tarball": False}, False),
        ({"encrypted": False}, False),
    ],
)
def test_materialized_owner_index_checks_the_published_part(change, reusable):
    # pylint: disable=protected-access
    """
    A matching source key does not prove that the target contains a compatible
    copy. This exercises registration and reuse together so an incompatible
    published part cannot become an alternative owner.
    """
    source = _backup(
        "child",
        parts={"all_1_1_0_7": _part(link="owner", link_part_name="all_1_1_0")},
    )
    stored = {**_part(), **change}
    target = _backup("child", parts={stored.pop("name", "all_1_1_0_7"): stored})
    copier = CopyTestContext([], [target]).make_copier()
    copier._remember_materialized_parts(source, target)
    next_backup = _backup(
        "next",
        parts={"all_1_1_0_9": _part(link="owner", link_part_name="all_1_1_0")},
    )
    requested = next_backup.get_parts()[0]
    assert copier._reuse_materialized_part(requested, next_backup) is reusable
    result = next_backup.get_parts()[0]
    assert (result.link, result.deduplicated_part_name) == (
        ("child", "all_1_1_0_7") if reusable else ("owner", "all_1_1_0")
    )


@pytest.mark.parametrize("missing", ["archive", "part", "metadata"])
def test_cloud_copy_requires_disk_metadata_for_each_owned_part(missing: str) -> None:
    ctx = _cloud_storage_context()
    ctx.layout.backups["b1"] = _backup(
        "b1",
        parts={"all_1_1_0": {**_part(), "disk_name": "s3"}},
        cloud_storage_disks=["s3"],
    )
    archive = "ch_backup/b1/disks/s3/db1/t1.tar.gz"
    if missing == "archive":
        ctx.layout.cloud_storage_files.clear()
        del ctx.src_objects[archive]
    else:
        ctx.layout.cloud_storage_files[archive] = [
            entry
            for entry in ctx.layout.cloud_storage_files[archive]
            if "all_1_1_0/" not in entry[0]
            or (missing == "metadata" and entry[0].endswith("frozen_metadata.txt"))
        ]

    with pytest.raises(ClickhouseBackupError, match="all_1_1_0"):
        ctx.copy(["b1"])
    assert all(state != BackupState.CREATED for _, state in ctx.target_layout.uploaded)


@pytest.mark.parametrize("embedded", [False, True])
def test_export_of_staged_cloud_owner(embedded: bool) -> None:
    ctx = _linked_cloud_copy_context()
    ctx.target_config["copy"]["reencrypt"] = True
    ctx.target_config["encryption"]["key"] = "b" * 32
    _with_files(ctx, "child", {"metadata/databases.tar": 100, "metadata/db1.tar": 100})
    owner = ctx.layout.backups["owner"]
    owner.cloud_storage.data_copied = embedded
    if embedded:
        owner.cloud_storage.source = None
        _with_files(ctx, "owner", {"cloud_storage/s3/xyz/data": 100})
    key = "xyz/data" if embedded else "copies/owner/xyz/data"
    data = _object_storage_metadata((key, 100), version=4 if embedded else 5)
    members = [("data/db1/t1/all_1_1_0/data.bin", data)]
    ctx.layout.cloud_storage_files["ch_backup/owner/disks/s3/db1/t1.tar.gz"] = members
    with pytest.raises(ClickhouseBackupError, match="Missing cloud metadata"):
        ctx.copy(["child"], scopes=["files"])
    assert not ctx.dst_objects

    members.append(("data/db1/t1/all_1_1_0/checksums.txt", data))
    ctx.copy(["child"], scopes=["files"])
    staged = [
        entry for entry in ctx.target_layout.copied if "/owners/" in entry.dst_path
    ]
    assert staged and all(entry.encrypt for entry in staged)
    ctx.layout = UnavailableLayout()  # type: ignore[assignment]
    ctx.target_layout.source = None
    ctx.config["encryption"]["key"] = None
    ctx.copy(["child"], scopes=["cloud_storage"])
    assert ctx.target_layout.backups["child"].state == BackupState.CREATED
    payload = next(
        entry
        for entry in ctx.target_layout.copied
        if entry.dst_path == "copies/child/xyz/data"
    )
    assert payload.encrypt == (not embedded)
    assert payload.dst_size > 100

    full = ctx.target_layout.backups["child"]
    ctx.target_layout.descriptors["child"] = CloudStorageBackup(
        "child", full.cloud_storage
    )
    target = ctx.target_config["copy"]["cloud_storage"]["target"]
    target["aws_config_file"] = "/missing/profile"
    assert ctx.copy(["child"], scopes=["cloud_storage"]) == ([], ["child"])
    target["path"] = "elsewhere"
    with pytest.raises(ClickhouseBackupError, match="Conflicting cloud destination"):
        ctx.copy(["child"], scopes=["cloud_storage"])


def test_completed_copy_accepts_missing_source_identity():
    """A read-only retry skips a complete copy after an older source writer drops the field."""
    ctx = CopyTestContext([_backup("a", local_key=None)], [_backup("a")])
    assert ctx.copy(["a"], scopes=["files"]) == ([], ["a"])
    assert not ctx.target_layout.uploaded


def _interrupted_schema_copy():
    """Leave a confirmed first file and interrupt the second file of an ordinary copy."""
    backup = _backup("a", local_key=None)
    backup.encrypted = False
    ctx = CopyTestContext([backup])
    ctx.target_layout.store = ctx.store
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    source = ctx.store.engine(ctx.config["storage"])
    source.upload_data(b"old", "ch_backup/a/metadata/a.tar")
    source.upload_data(b"two", "ch_backup/a/metadata/b.tar")
    ctx.target_layout.object_errors["ch_backup/a/metadata/b.tar"] = StorageError(
        "interrupted"
    )
    with pytest.raises(StorageError, match="interrupted"):
        ctx.copy(["a"])
    ctx.target_layout.object_errors.clear()
    return ctx


def test_source_owner_read_failures_are_reported():
    """A storage outage while reading a linked owner propagates before any publication."""
    child = _backup(
        "child", parts={f"all_{i}_{i}_0": _part(link="owner") for i in range(10)}
    )
    ctx = CopyTestContext([child])
    read = ctx.layout.get_backup
    owners = []

    def read_owner(name, *args, **kwargs):
        """Fail the same metadata read that an S3 outage would interrupt."""
        if name == "owner":
            owners.append(name)
            raise StorageError("source owner unavailable")
        return read(name, *args, **kwargs)

    report = CopyReport()
    with (
        patch.object(ctx.layout, "get_backup", side_effect=read_owner),
        pytest.raises(ClickhouseBackupError, match="Copy failed"),
    ):
        ctx.copy(["child"], keep_going=True, report=report)
    assert owners == ["owner"]
    assert (
        report.backups[0].errors[0]["message"]
        == "StorageError: source owner unavailable"
    )
    assert ctx.target_layout.backups["child"].state == BackupState.FAILED


def test_invalid_local_key_descriptor_is_rejected():
    """An explicitly unsupported key descriptor cannot take the legacy fallback."""
    raw = _backup("a").dump()
    raw["meta"]["local_data_encryption"]["version"] = 2
    with pytest.raises(
        InvalidBackupStruct, match="Invalid local_data_encryption descriptor"
    ):
        BackupMetadata.load(raw)


def test_keyless_copy_materializes_a_part_with_unreadable_legacy_owner():
    """Copy the original TAR when only its owner's full JSON needs an unavailable key."""
    part = "all_1_1_0"
    child = _backup("child", parts={part: _part(link="owner")})
    ctx = CopyTestContext([child])
    ctx.config["encryption"]["key"] = ctx.target_config["encryption"]["key"] = None
    ctx.target_config["copy"]["server_side_copy_mode"] = "disabled"
    ctx.target_layout.store = ctx.store
    path = f"data/db1/t1/{part}/{part}.tar"
    ctx.store.engine(ctx.config["storage"]).upload_data(
        b"ciphertext", f"ch_backup/owner/{path}"
    )
    read = ctx.layout.get_backup

    def read_backup(name, *args, **kwargs):
        """Keep the child readable and require the old key for the owner's metadata."""
        if name == "owner":
            raise BackupMetadataDecryptionError("legacy owner metadata")
        return read(name, *args, **kwargs)

    with patch.object(ctx.layout, "get_backup", side_effect=read_backup):
        ctx.copy(["child"])
    assert ctx.target_layout.backups["child"].get_parts()[0].link is None
    assert ctx.target_layout.backups["child"].local_data_encryption is None
    assert (
        ctx.store.engine(ctx.target_config["storage"]).download_data(
            f"ch_backup_copy/child/{path}"
        )
        == b"ciphertext"
    )


@pytest.mark.parametrize("mode", ["disabled", "strict"])
def test_plaintext_resume_writes_only_the_missing_file(mode, monkeypatch):
    """Reuse plaintext confirmations without reading file contents during planning."""
    ctx = _interrupted_schema_copy()
    ctx.target_config["copy"]["server_side_copy_mode"] = mode
    source = ctx.store.engine(ctx.config["storage"])
    target = ctx.store.engine(ctx.target_config["storage"])

    def copy_probe(engine, _bucket, src, dst):
        """Perform the successful server-side probe in fixture storage."""
        engine.upload_data(source.download_data(src), dst)
        return True

    monkeypatch.setattr(FakeEngine, "try_copy_object", copy_probe)
    report = CopyReport()
    with patch.object(
        FakeEngine,
        "create_multipart_download",
        side_effect=AssertionError("unexpected payload read"),
        create=True,
    ):
        ctx.copy(["a"], report=report)
    assert (report.backups[0].objects_copied, report.backups[0].objects_skipped) == (
        1,
        1,
    )
    assert [
        target.download_data(f"ch_backup_copy/a/metadata/{name}.tar")
        for name in ("a", "b")
    ] == [b"old", b"two"]
