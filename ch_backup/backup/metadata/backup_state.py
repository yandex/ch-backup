"""Backup lifecycle states and the operations they support."""

import json
from dataclasses import dataclass
from typing import ClassVar

from ch_backup.exceptions import ClickhouseBackupError, UnknownBackupStateError


@dataclass(frozen=True)
class BackupState:
    """Preserve the stored state, including values introduced by newer writers."""

    value: str

    CREATED: ClassVar["BackupState"]
    CREATING: ClassVar["BackupState"]
    DELETING: ClassVar["BackupState"]
    PARTIALLY_DELETED: ClassVar["BackupState"]
    FAILED: ClassVar["BackupState"]

    def __post_init__(self) -> None:
        """Reject malformed metadata while preserving every non-empty string."""
        if not isinstance(self.value, str) or not self.value:
            raise ValueError("Backup state must be a non-empty string")

    def __str__(self) -> str:
        """Show printable states verbatim and quote whitespace or control characters."""
        if self.value.isprintable() and self.value == self.value.strip():
            return self.value
        return self._quoted()

    def _quoted(self) -> str:
        """Quote a state for a diagnostic without emitting terminal control characters."""
        return json.dumps(self.value, ensure_ascii=not self.value.isprintable())

    @property
    def fails_check_if_broken(self) -> bool:
        """Make a broken completed backup or an unrecognized state visible to monitoring."""
        return self == self.CREATED or not self.is_known

    @property
    def is_known(self) -> bool:
        """Check whether this version understands the stored state."""
        return self in (
            self.CREATED,
            self.CREATING,
            self.DELETING,
            self.PARTIALLY_DELETED,
            self.FAILED,
        )

    @property
    def can_purge_partial(self) -> bool:
        """Check whether partial cleanup may select this state."""
        return self in (
            self.CREATING,
            self.FAILED,
            self.DELETING,
            self.PARTIALLY_DELETED,
        )

    @property
    def can_resume_copy(self) -> bool:
        """Check whether completed copy scopes can be reused."""
        return self in (self.CREATING, self.FAILED)

    @property
    def has_published_parts(self) -> bool:
        """Check whether surviving parts can serve as published copy owners."""
        return self in (self.CREATED, self.PARTIALLY_DELETED)

    def require_known(self, backup_name: str) -> None:
        """Refuse to operate on a backup in an unrecognized state."""
        if not self.is_known:
            raise UnknownBackupStateError(
                f"Backup {backup_name} is in unknown state {self._quoted()}"
            )

    def require_copy_source(self, backup_name: str) -> None:
        """Require a completed source backup for a copy including files."""
        self.require_known(backup_name)
        if self != self.CREATED:
            raise ClickhouseBackupError(
                f'Backup {backup_name} is in the state "{self.value}", '
                f'only backups in the state "{self.CREATED.value}" can be copied'
            )


BackupState.CREATED = BackupState("created")
BackupState.CREATING = BackupState("creating")
BackupState.DELETING = BackupState("deleting")
BackupState.PARTIALLY_DELETED = BackupState("partially_deleted")
BackupState.FAILED = BackupState("failed")
