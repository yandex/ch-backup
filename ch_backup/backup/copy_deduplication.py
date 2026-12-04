"""Target-local part ownership for an independent backup-copy window."""

from collections import defaultdict, deque
from collections.abc import Callable
from concurrent.futures import Future
from datetime import datetime, timedelta
from hashlib import blake2b
from itertools import islice
from typing import NamedTuple

from ch_backup import logging
from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import (
    BackupMetadata,
    BackupState,
    CopyScope,
    CopyScopeStatus,
    PartMetadata,
    split_part_name,
)
from ch_backup.config import as_datetime
from ch_backup.exceptions import ConfigurationError, is_broken_executor
from ch_backup.storage.async_pipeline.base_pipeline.exec_pool import ThreadExecPool

PartsByTable = dict[tuple[str, str], list[tuple[tuple, PartMetadata]]]


def copy_deduplication_cutoff(copy_config: dict, now: datetime) -> datetime | None:
    """Validate both bounds and return the shared age cutoff for owner discovery."""
    error = (
        "copy.deduplication_age_limit must be a mapping of timedelta units to "
        "finite nonnegative numbers, with a representable age"
    )
    if not isinstance(copy_config, dict):
        raise ConfigurationError(error)
    try:
        start = as_datetime(copy_config.get("deduplication_start_time"))
    except ValueError as exc:
        raise ConfigurationError(f"copy.deduplication_start_time: {exc}") from exc
    if start is not None and start > now:
        raise ConfigurationError(
            "copy.deduplication_start_time must not be in the future"
        )
    value = copy_config.get("deduplication_age_limit", {"days": 0})
    try:
        if not isinstance(value, dict) or any(
            isinstance(amount, bool)
            or not isinstance(amount, (int, float))
            or amount < 0
            for amount in value.values()
        ):
            raise ValueError(error)
        age = timedelta(**value)
        return now - age if age != timedelta(0) else None
    except (ValueError, TypeError, OverflowError) as exc:
        raise ConfigurationError(error) from exc


class StoredCopyPart(NamedTuple):
    """Physical owner and encryption of a candidate part."""

    backup_name: str
    start_time: datetime
    part_name: str
    encryption: dict | bool | None

    def matches(
        self,
        expected: dict | bool | None,
        verified: bool,
        same_bytes: Callable[[str, str], bool] | None,
        *,
        identical: bool = False,
    ) -> bool:
        """Accept matching known keys or compare bytes when either identity is missing."""
        if self.encryption is not None and expected is not None:
            if self.encryption != expected:
                return False
            if verified:
                return True
        return identical or (
            same_bytes is not None and same_bytes(self.backup_name, self.part_name)
        )


def _part_key(part: PartMetadata) -> tuple:
    # Use the same parser/rule as backup deduplication: only a mutation suffix may differ.
    name: tuple[str, int, int, int] | str
    try:
        name = split_part_name(part.name)[:4]
    except ValueError:
        name = part.name
    return (
        part.database,
        part.table,
        name,
        part.checksum,
        part.disk_name,
        part.size,
        part.tarball,
        part.encrypted,
        # File names cannot contain NUL. Preserve file-list matching without
        # retaining every name after the candidate metadata is released.
        blake2b("\0".join(sorted(part.files)).encode(), digest_size=16).digest(),
    )


def _local_parts(backup: BackupMetadata) -> PartsByTable:
    """Parse the entire candidate before indexing it or accessing its data objects."""
    parts: PartsByTable = defaultdict(list)
    for part in backup.get_parts():
        # Legacy per-file metadata has no individual sizes. Matching file names
        # cannot verify an existing owner, so materialize those parts from source.
        if (
            part.tarball
            and part.link is None
            and part.disk_name not in backup.cloud_storage.disks
        ):
            parts[(part.database, part.table)].append((_part_key(part), part))
    return parts


def local_files_published(backup: BackupMetadata) -> bool:
    """Check that the physical owner's local files were successfully written."""
    if (
        backup.copy_scopes
        and backup.copy_scopes.get(CopyScope.FILES) != CopyScopeStatus.COMPLETED
    ):
        return False
    return backup.state in (BackupState.CREATED, BackupState.PARTIALLY_DELETED) or (
        backup.state in (BackupState.CREATING, BackupState.FAILED)
        and backup.copy_scopes.get(CopyScope.FILES) == CopyScopeStatus.COMPLETED
    )


def same_local_owner(
    previous: BackupMetadata,
    target: BackupMetadata,
    part: PartMetadata,
    stored: PartMetadata,
) -> bool:
    """Check that the referenced physical part keeps its contents, format and key."""
    encryption = previous.local_part_encryption(part)
    return encryption == target.local_part_encryption(stored) and _part_key(
        part
    ) == _part_key(stored)


class CopyDeduplication:
    """Index verified physical local parts without keeping full metadata in the index."""

    def __init__(
        self,
        layout: BackupLayout,
        cutoff: datetime,
        command_start: datetime,
        *,
        local_start: datetime | None = None,
        validate_owner: Callable[[BackupMetadata], bool] | None = None,
        index_cloud_parts: Callable[[BackupMetadata], None] | None = None,
    ) -> None:
        """Keep cloud owners in the age window when local owners have a later cutoff."""
        self._layout = layout
        self._validate_owner = validate_owner
        self._index_cloud_parts = index_cloud_parts
        self.cutoff = (
            max(cutoff, local_start)
            if local_start and not index_cloud_parts
            else cutoff
        )
        self._local_start = local_start
        self.command_start = command_start
        self._parts: dict[tuple, list[StoredCopyPart]] = defaultdict(list)
        self._backup_keys: dict[str, set[tuple]] = defaultdict(set)

    def eligible(self, backup: BackupMetadata) -> bool:
        """A fresh reference cannot extend the physical owner's window."""
        return (
            backup.start_time is not None
            and self.cutoff <= backup.start_time <= self.command_start
            and local_files_published(backup)
            and not backup.schema_only
        )

    def load(self, backups: list[BackupMetadata], *, workers: int = 1) -> None:
        """Prefetch at most workers full metadata, indexing candidates sequentially."""
        with ThreadExecPool(workers) as pool:
            reads = (
                (
                    summary.name,
                    pool.submit_future(self._layout.get_backup, summary.name),
                )
                for summary in backups
            )
            pending = deque(islice(reads, workers))
            while pending:
                name, future = pending.popleft()
                self._load_candidate(name, future)
                del future
                pending.extend(islice(reads, 1))

    def _load_candidate(self, name: str, future: Future[BackupMetadata | None]) -> None:
        """Index one candidate, skipping optional metadata read or parse errors."""
        try:
            backup = future.result()
            if backup is None or backup.name != name or not self.eligible(backup):
                return
            if self._validate_owner is not None and not self._validate_owner(backup):
                return
            parts = _local_parts(backup)
        except Exception as exc:
            del future
            if is_broken_executor(exc):
                raise
            logging.warning(
                "Cannot read copy deduplication candidate {}, skipping it ({})",
                name,
                type(exc).__name__,
            )
            return
        # Storage/executor errors in the shared inventory operation stay fatal.
        self._index_parts(backup, parts, published=False)
        if self._index_cloud_parts:
            try:
                self._index_cloud_parts(backup)
            except Exception as exc:
                if is_broken_executor(exc):
                    raise
                logging.warning(
                    "Cannot use cloud parts from target backup {}: {}", name, exc
                )

    def add_backup(self, backup: BackupMetadata, *, published: bool = False) -> None:
        """Add owners whose backup or files scope has been published successfully."""
        if not self.eligible(backup):
            return
        self._index_parts(backup, _local_parts(backup), published=published)
        if self._index_cloud_parts:
            self._index_cloud_parts(backup)

    def _index_parts(
        self, backup: BackupMetadata, tables: PartsByTable, *, published: bool
    ) -> None:
        """Check incomplete owners' files and track every owner that can be restarted."""
        if self._local_start and backup.start_time < self._local_start:
            return
        published = published and backup.state == BackupState.CREATED
        for (database, table), parts in tables.items():
            # List once per table, release its file inventory before moving to the next.
            files = (
                {}
                if published
                else self._layout.get_table_data_files(backup.name, database, table)
            )
            for key, part in parts:
                if not published and not self._layout.check_data_part_files(
                    part, files.get(part.name, {})
                ):
                    continue
                candidates = self._parts[key]
                if backup.state != BackupState.CREATED:
                    self._backup_keys[backup.name].add(key)
                candidates.append(
                    StoredCopyPart(
                        backup.name,
                        backup.start_time,
                        part.name,
                        backup.local_part_encryption(part),
                    )
                )
                candidates.sort(
                    key=lambda item: (
                        item.start_time,
                        item.backup_name,
                        item.part_name,
                    ),
                    reverse=True,
                )
            del files

    def discard_backup(self, backup_name: str) -> None:
        """A restarted owner becomes unavailable before any of its metadata is rewritten."""
        for key in self._backup_keys.pop(backup_name, ()):
            remaining = [
                part for part in self._parts[key] if part.backup_name != backup_name
            ]
            if remaining:
                self._parts[key] = remaining
            else:
                del self._parts[key]

    def find_part(
        self,
        part: PartMetadata,
        target: BackupMetadata,
        matches: Callable[[str, str], bool] | None = None,
        *,
        verified: bool = True,
    ) -> StoredCopyPart | None:
        """Select the newest owner with matching keys or verified identical bytes."""
        expected = target.local_part_encryption(part)
        for candidate in self._parts.get(_part_key(part), ()):
            if candidate.backup_name == target.name:
                continue
            if candidate.matches(expected, verified, matches):
                return candidate
        return None
