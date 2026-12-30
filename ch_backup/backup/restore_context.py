"""
Backup restoring context.
"""

import json
import os
from collections import defaultdict
from dataclasses import asdict, dataclass
from enum import Enum
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Callable, Iterable
from uuid import UUID, uuid4

from ch_backup.backup.metadata import PartMetadata
from ch_backup.clickhouse.models import Database, Table
from ch_backup.exceptions import ClickhouseBackupError


class PartState(str, Enum):
    """
    Represents status of the data part, during restore.
    """

    NOT_DOWNLOADED = "not_downloaded"
    COPYING = "copying"
    INVALID = "invalid"
    DOWNLOADED = "downloaded"
    ATTACHING = "attaching"
    RESTORED = "restored"


@dataclass(frozen=True)
class AttachQuery:
    """An ATTACH whose outcome is still unknown."""

    query_id: str
    owns_objects: bool
    state: PartState = PartState.ATTACHING


PartEntry = PartState | AttachQuery


class RestoreContext:
    """
    Backup restore context. Allows continue restore process after errors.
    """

    def __init__(self, config: dict):
        self._state_file = Path(config["restore_context_path"])
        self._batch_id: str | None = None
        self._batch: list[tuple[str, str, str]] = []
        self._state_file_dump_threshold = config["restore_context_sync_threshold_ops"]
        self._state_updates_cnt = 0
        self._state_loaded = False
        # Persisted diagnostics must not affect the current invocation's exit code.
        self._has_failed_parts = False
        self._use_inplace_cloud_restore: bool | None = None
        self._databases_dict: dict[str, dict[str, dict[str, PartEntry]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(lambda: PartState.NOT_DOWNLOADED))
        )
        self._failed: dict[str, Any] = defaultdict(
            lambda: defaultdict(
                lambda: {
                    "failed_paths": [],
                    "failed_parts": {},
                }
            )
        )

    @staticmethod
    def _dump_state_if_need(function: Callable) -> Any:
        def wrapper(self, *args, **kwargs):
            # pylint: disable=protected-access
            # Load before mutations, including errors recorded before any part
            # state is read. Otherwise loading can overwrite the new diagnostics.
            self.load_state()
            result = function(self, *args, **kwargs)
            self._state_updates_cnt += 1
            if self._state_updates_cnt >= self._state_file_dump_threshold:
                self.dump_state()
                self._state_updates_cnt = 0
            return result

        return wrapper

    @property
    def _databases(self) -> dict[str, dict[str, dict[str, PartEntry]]]:
        """
        Databases property with lazy load.
        """
        self.load_state()
        return self._databases_dict

    def _part_state(self, logical_identity: tuple[str, str, str]) -> PartEntry:
        database_name, table_name, part_name = logical_identity
        return self._databases[database_name][table_name][part_name]

    def begin_attach(self, part: PartMetadata) -> str:
        """Save the query ID and the results since the last full sync."""
        db, table, name = part.logical_identity
        query_id = str(uuid4())
        parts = self._databases[db][table]
        batch_id = self._batch_id or query_id
        path = self._batch_path(batch_id)
        previous = parts[name]
        parts[name] = AttachQuery(query_id, self.owns_cloud_part(part))
        self._batch.append(part.logical_identity)
        try:
            self._write_json(path, [self._batch_entry(*key) for key in self._batch])
            if self._batch_id is None:
                self.dump_state(batch_id=batch_id)
        except BaseException:
            self._batch.pop()
            parts[name] = previous
            if self._batch_id is None:
                path.unlink(missing_ok=True)
            raise
        return query_id

    def _batch_entry(self, db: str, table: str, name: str) -> tuple:
        """Keep the saved error consistent with the result of a retry."""
        errors = self._failed.get(db, {}).get(table, {})
        error = errors.get("failed_parts", {}).get(name)
        return db, table, name, self._databases_dict[db][table][name], error

    def pending_attach(self, part: PartMetadata) -> str | None:
        """Return the query ID of an ATTACH whose outcome is still unknown."""
        progress = self._part_state(part.logical_identity)
        return progress.query_id if isinstance(progress, AttachQuery) else None

    def reset_progress(self, objects: Iterable[Database | Table]) -> None:
        """Discard saved part states before recreating databases or tables."""
        changed = False
        for obj in objects:
            removed = (
                self._databases.get(obj.database, {}).pop(obj.name, None)
                if isinstance(obj, Table)
                else self._databases.pop(obj.name, None)
            )
            if removed:
                changed = True
        if changed:
            self.dump_state()

    @_dump_state_if_need
    def change_part_state(self, state: PartState, part: PartMetadata) -> None:
        """
        Changes the state of the restoring part.
        """
        self._set_part_state(*part.logical_identity, state)

    def _set_part_state(
        self, database_name: str, table_name: str, part_name: str, state: PartEntry
    ) -> None:
        """Apply a live or recovered part state without triggering a sync."""
        self._databases_dict[database_name][table_name][part_name] = state
        if state == PartState.RESTORED:
            tables = self._failed.get(database_name, {})
            errors = tables.get(table_name)
            if errors is not None:
                errors["failed_parts"].pop(part_name, None)
                if not errors["failed_parts"] and not errors["failed_paths"]:
                    del tables[table_name]
                    if not tables:
                        del self._failed[database_name]

    @_dump_state_if_need
    def add_failed_chown(self, database: str, table: str, path: str) -> None:
        """
        Save information about failed detached dir chown in context
        """
        self._failed[database][table]["failed_paths"].append(path)
        self._has_failed_parts = True

    @_dump_state_if_need
    def add_failed_part(self, part: PartMetadata, e: Exception) -> None:
        """
        Save information about failed to restore part in context
        """
        database_name, table_name, part_name = part.logical_identity
        self._failed[database_name][table_name]["failed_parts"][part_name] = repr(e)
        self._has_failed_parts = True

    def has_failed_parts(self) -> bool:
        """
        Returns whether some parts failed during this restore invocation.
        """
        return self._has_failed_parts

    def part_downloaded(self, part: PartMetadata) -> bool:
        """
        Checks if data part was downloaded.
        """
        return self._part_state(part.logical_identity) == PartState.DOWNLOADED

    def part_restored(self, part: PartMetadata) -> bool:
        """
        Checks if data part was restored.
        """
        return self._part_state(part.logical_identity) == PartState.RESTORED

    def set_cloud_restore_mode(self, use_inplace_cloud_restore: bool) -> None:
        """Persist the mode when unknown and validate it on subsequent retries."""
        self.load_state()
        if self._use_inplace_cloud_restore is not None:
            if self._use_inplace_cloud_restore != use_inplace_cloud_restore:
                raise ClickhouseBackupError(
                    "Cannot change use_inplace_cloud_restore between restore attempts "
                    f"(saved: {self._use_inplace_cloud_restore}, "
                    f"requested: {use_inplace_cloud_restore})"
                )
            return
        # A recorded copy mode makes DOWNLOADED a proof of ownership. Old
        # unfinished parts must first go through metadata-only cleanup and copy.
        for tables in self._databases.values():
            for parts in tables.values():
                for name, state in parts.items():
                    if state in (PartState.COPYING, PartState.DOWNLOADED):
                        parts[name] = PartState.NOT_DOWNLOADED
        self._use_inplace_cloud_restore = use_inplace_cloud_restore
        self.dump_state()

    def owns_cloud_part(self, part: PartMetadata) -> bool:
        """A prepared object copy owns the objects created in its clean destination."""
        state = self._part_state(part.logical_identity)
        return self._use_inplace_cloud_restore is False and (
            state in (PartState.COPYING, PartState.DOWNLOADED)
            or (isinstance(state, AttachQuery) and state.owns_objects)
        )

    def dump_state(self, *, batch_id: str | None = None) -> None:
        """Save the full context before retiring the previous ATTACH batch."""
        json_dict: dict[str, Any] = {
            "databases": self._databases,
            "failed": self._failed,
            "use_inplace_cloud_restore": self._use_inplace_cloud_restore,
        }
        if batch_id is not None:
            json_dict["attach_batch"] = batch_id
        self._write_json(self._state_file, json_dict)
        previous = self._batch_id
        self._batch_id = batch_id
        if previous is not None:
            self._batch.clear()
            self._batch_path(previous).unlink(missing_ok=True)

    def _batch_path(self, batch_id: str) -> Path:
        """Use the first query ID to pair the batch with its restore context."""
        return Path(f"{self._state_file}.{UUID(batch_id)}")

    @staticmethod
    def _write_json(path: Path, data: Any) -> None:
        """Atomically replace a JSON file after syncing its contents."""
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as tmp:
            try:
                json.dump(data, tmp, default=asdict)
                tmp.flush()
                os.fsync(tmp.fileno())
                os.replace(tmp.name, path)
            finally:
                Path(tmp.name).unlink(missing_ok=True)

    @staticmethod
    def _parse_part_entry(entry: str | dict[str, Any]) -> PartEntry:
        """Decode a part state or a pending ATTACH from JSON."""
        if isinstance(entry, str) and entry != PartState.ATTACHING:
            return PartState(entry)
        if isinstance(entry, dict) and entry.get("state") == PartState.ATTACHING:
            query_id = entry.get("query_id")
            if isinstance(query_id, str) and query_id:
                return AttachQuery(query_id, entry.get("owns_objects") is True)
        raise ValueError("Invalid part entry in restore context")

    def load_state(self) -> None:
        """Load the context and its ATTACH journal once, before any DROP."""
        if self._state_loaded:
            return
        if not self._state_file.exists():
            self._state_loaded = True
            return
        with open(self._state_file, "r", encoding="utf-8") as f:
            state: dict[str, Any] = json.load(f)
            self._use_inplace_cloud_restore = state.get("use_inplace_cloud_restore")
            for db, tables in state.get("databases", {}).items():
                for table, parts in tables.items():
                    for part_name, part_state in parts.items():
                        self._databases_dict[db][table][part_name] = (
                            self._parse_part_entry(part_state)
                        )
            for db, tables in state.get("failed", {}).items():
                for table, errors in tables.items():
                    self._failed[db][table].update(errors)
        self._batch_id = state.get("attach_batch")
        if self._batch_id is not None:
            with self._batch_path(self._batch_id).open(encoding="utf-8") as batch:
                entries = json.load(batch)
                if not isinstance(entries, list) or not entries:
                    raise ValueError("Invalid ATTACH batch in restore context")
                for db, table, name, entry, error in entries:
                    self._batch.append((db, table, name))
                    if error is not None:
                        self._failed[db][table]["failed_parts"][name] = error
                    self._set_part_state(db, table, name, self._parse_part_entry(entry))
            self._state_updates_cnt = len(self._batch)
        self._state_loaded = True
