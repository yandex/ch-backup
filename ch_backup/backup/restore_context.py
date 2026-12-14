"""
Backup restoring context.
"""

import json
import os
from collections import defaultdict
from enum import Enum
from os.path import exists
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Callable
from uuid import uuid4

from ch_backup.backup.metadata import PartMetadata


class PartState(str, Enum):
    """
    Represents status of the data part, during restore.
    """

    NOT_DOWNLOADED = "not_downloaded"
    INVALID = "invalid"
    DOWNLOADED = "downloaded"
    ATTACHING = "attaching"
    RESTORED = "restored"


PartEntry = PartState | dict[str, str]


class RestoreContext:
    """
    Backup restore context. Allows continue restore process after errors.
    """

    def __init__(self, config: dict):
        self._state_file = config["restore_context_path"]
        self._state_file_dump_threshold = config["restore_context_sync_threshold_ops"]
        self._state_updates_cnt = 0
        self._state_loaded = False
        # Persisted diagnostics must not affect the current invocation's exit code.
        self._has_failed_parts = False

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
            self._load_state()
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
        self._load_state()
        return self._databases_dict

    def _part_state(self, logical_identity: tuple[str, str, str]) -> PartEntry:
        database_name, table_name, part_name = logical_identity
        return self._databases[database_name][table_name][part_name]

    def begin_attach(self, part: PartMetadata) -> str:
        """Save the query ID before sending ATTACH to ClickHouse."""
        db, table, name = part.logical_identity
        query_id = str(uuid4())
        parts = self._databases[db][table]
        previous = parts[name]
        parts[name] = {"state": PartState.ATTACHING, "query_id": query_id}
        try:
            self.dump_state()
        except BaseException:
            parts[name] = previous
            raise
        return query_id

    def pending_attach(self, part: PartMetadata) -> str | None:
        """Return the query ID of an ATTACH whose outcome is still unknown."""
        progress = self._part_state(part.logical_identity)
        return progress["query_id"] if isinstance(progress, dict) else None

    def pending_tables(self) -> set[tuple[str, str]]:
        """Return the tables that have an unconfirmed ATTACH."""
        return {
            (db, table)
            for db, tables in self._databases.items()
            for table, parts in tables.items()
            if any(isinstance(entry, dict) for entry in parts.values())
        }

    def check_can_recreate(self, database: str, table: str | None = None) -> None:
        """A completed ATTACH belongs to the table that received it."""
        tables = self._databases.get(database, {})
        for name in (table,) if table is not None else tables:
            for part, progress in tables.get(name, {}).items():
                if isinstance(progress, dict):
                    raise RuntimeError(
                        f"Cannot recreate {database}.{name} with a pending ATTACH "
                        f"for part {part}, query_id={progress['query_id']}"
                    )

    @_dump_state_if_need
    def change_part_state(self, state: PartState, part: PartMetadata) -> None:
        """
        Changes the state of the restoring part.
        """
        database_name, table_name, part_name = part.logical_identity
        self._databases[database_name][table_name][part_name] = state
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

    def dump_state(self) -> None:
        """
        Dumps restore state of file to disk.
        """
        # Using _databases property with empty dict might cause loading of the state file
        # So use it here before file is opened
        json_dict = {
            "databases": self._databases,
            "failed": self._failed,
        }
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=Path(self._state_file).parent, delete=False
        ) as tmp:
            try:
                json.dump(json_dict, tmp)
                tmp.flush()
                os.fsync(tmp.fileno())
                os.replace(tmp.name, self._state_file)
            finally:
                Path(tmp.name).unlink(missing_ok=True)

    def _load_state(self) -> None:
        if self._state_loaded:
            return
        if not exists(self._state_file):
            self._state_loaded = True
            return
        with open(self._state_file, "r", encoding="utf-8") as f:
            state: dict[str, Any] = json.load(f)
            for db, tables in state.get("databases", {}).items():
                for table, parts in tables.items():
                    for part_name, part_state in parts.items():
                        self._databases_dict[db][table][part_name] = part_state
            for db, tables in state.get("failed", {}).items():
                for table, errors in tables.items():
                    self._failed[db][table].update(errors)
        self._state_loaded = True
