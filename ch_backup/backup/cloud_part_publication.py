"""Publish parts independently of the copy that owns their external objects."""

import hashlib
import json
import os
import sqlite3
import uuid
from collections.abc import Iterator

from ch_backup.backup.copy_context import (
    COPY_CONTEXT_DIR,
    JournalWriter,
    journal_batches,
)
from ch_backup.backup.metadata import BackupMetadata, PartMetadata
from ch_backup.backup.metadata.cloud_storage_metadata import CloudStorageSource
from ch_backup.clickhouse.object_storage_metadata import FROZEN_METADATA_FNAME
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.storage.engine.base import PipeLineCompatibleStorageEngine

Identity = tuple[str, str, str]
# The source fingerprint is for discovery. The second digest pins the actual
# destination metadata (including rewritten keys) across retries.
Commits = dict[Identity, tuple[str, str]]


def _directory(root: str, descriptor: dict) -> str:
    generation = uuid.UUID(descriptor["id"]).hex
    return os.path.join(root, COPY_CONTEXT_DIR, "parts", generation).lstrip("/")


def read_commits(
    engine: PipeLineCompatibleStorageEngine, root: str, descriptor: dict
) -> Commits:
    """Read only part batches. Never silently discard a batch on a writer retry."""
    directory = _directory(root, descriptor)
    commits: Commits = {}
    for _, lines in journal_batches(engine, directory):
        for line in lines:
            db, table, name, fingerprint, digest = json.loads(line)
            record = (fingerprint, digest)
            if commits.setdefault((db, table, name), record) != record:
                raise ClickhouseBackupError("Conflicting published cloud parts")
    return commits


class _PartProgress:
    """One part's metadata and distinct outstanding objects."""

    def __init__(self, identity: Identity) -> None:
        self.identity = identity
        self.digest = hashlib.sha256()
        self.remaining = 0
        self.record: tuple[str, str] | None = None


class CloudPartPublication:
    """Count distinct destination objects per part, including shared keys."""

    def __init__(
        self,
        engine: PipeLineCompatibleStorageEngine,
        root: str,
        previous: dict | None,
        destination: CloudStorageSource,
        encryption: dict | None,
    ) -> None:
        self.committed = read_commits(engine, root, previous) if previous else {}
        self.descriptor = {
            "id": previous["id"] if previous and self.committed else uuid.uuid4().hex,
            "destination": destination,
            "encryption": encryption,
        }
        if self.committed and previous != self.descriptor:
            raise ClickhouseBackupError(
                "Cannot change destination or encryption of published cloud parts"
            )
        self._writer = JournalWriter(engine, _directory(root, self.descriptor))
        # A part can have millions of references. Keep the reverse index on disk.
        self._db = sqlite3.connect("")
        self._db.execute("PRAGMA synchronous=OFF")
        self._db.execute(
            "CREATE TABLE dependencies (path TEXT, part INTEGER, PRIMARY KEY(path, part)) WITHOUT ROWID"
        )
        self._db.execute(
            "CREATE TABLE members (part INTEGER, name TEXT, PRIMARY KEY(part, name)) WITHOUT ROWID"
        )
        self._ids: dict[Identity, int] = {}
        self._parts: list[_PartProgress] = []

    def close(self) -> None:
        """Release the temporary index at the end of one backup."""
        self._db.close()

    def add_file(
        self, part: PartMetadata, archive: str, name: str, data: bytes, paths: list[str]
    ) -> None:
        """Register dependencies before the transfer plan collapses shared keys."""
        identity = part.logical_identity
        index = self._ids.setdefault(identity, len(self._parts))
        if index == len(self._parts):
            self._parts.append(_PartProgress(identity))
        progress = self._parts[index]
        filename = name.split(part.name + "/", 1)[1]
        self._db.execute(
            "INSERT OR IGNORE INTO members VALUES (?, ?)", (index, filename)
        )
        # A retry may read the same archive from the staged files scope.
        relative = archive.rsplit("/disks/", 1)[-1]
        progress.digest.update(json.dumps([relative, name, paths]).encode())
        progress.digest.update(hashlib.sha256(data).digest())
        inserted = self._db.executemany(
            "INSERT OR IGNORE INTO dependencies VALUES (?, ?)",
            ((path, index) for path in paths),
        )
        progress.remaining += inserted.rowcount

    def prepare(self, target: BackupMetadata) -> None:
        """Pin the representation of every previously published part before writes."""
        for index, progress in enumerate(self._parts):
            part = target.find_part(*progress.identity)
            assert part is not None
            fingerprint = part.cloud_storage_fingerprint
            if part.link or not fingerprint or not progress.remaining:
                continue
            if any(
                not self._db.execute(
                    "SELECT 1 FROM members WHERE part=? AND name=?", (index, name)
                ).fetchone()
                for name in part.files
                if name != FROZEN_METADATA_FNAME
            ):
                continue
            progress.digest.update(
                json.dumps(
                    [
                        target.get_table(part.database, part.table).uuid,
                        part.disk_name,
                        part.checksum,
                        part.encrypted,
                        target.cloud_storage.compressed,
                        target.cloud_storage.encrypted,
                    ]
                ).encode()
            )
            progress.record = fingerprint, progress.digest.hexdigest()
        for identity, record in self.committed.items():
            slot = self._ids.get(identity)
            if slot is None or self._parts[slot].record != record:
                raise ClickhouseBackupError("Retry would change published cloud parts")
        self._ids.clear()

    def _dependents(self, path: str) -> Iterator[_PartProgress]:
        rows = self._db.execute("SELECT part FROM dependencies WHERE path=?", (path,))
        for (index,) in rows:
            yield self._parts[index]

    def protected(self, path: str) -> bool:
        """Even --no-resume must preserve objects already exposed to other backups."""
        return bool(self.committed) and any(
            part.identity in self.committed for part in self._dependents(path)
        )

    def confirm(self, path: str) -> None:
        """Called once per unique key, on verified resume or successful transfer."""
        for part in self._dependents(path):
            part.remaining -= 1
            if (
                not part.remaining
                and part.record
                and part.identity not in self.committed
            ):
                self._writer.append(json.dumps((*part.identity, *part.record)))

    def flush(self, force: bool = False) -> None:
        """Only flush after the destination metadata archives are durable."""
        self._writer.flush(force)
