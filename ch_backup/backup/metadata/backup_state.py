"""Backup lifecycle states and the operations they support."""

import json
from enum import Enum

from ch_backup.exceptions import ClickhouseBackupError, UnknownBackupStateError


class BackupState(Enum):
    """Preserve the stored state, including values introduced by newer writers."""

    CREATED = "created"
    CREATING = "creating"
    DELETING = "deleting"
    PARTIALLY_DELETED = "partially_deleted"
    FAILED = "failed"

    @classmethod
    def _missing_(cls, value: object) -> "BackupState":
        """Preserve a new state without registering it as a supported enum member."""
        if not isinstance(value, str) or not value:
            raise ValueError("Backup state must be a non-empty string")
        state = object.__new__(cls)
        state._name_ = ""
        state._value_ = value
        return state

    def __eq__(self, other: object) -> bool:
        """Compare stored values so unknown states from separate manifests match."""
        if not isinstance(other, BackupState):
            return NotImplemented
        return self.value == other.value

    def __hash__(self) -> int:
        """Hash the stored value used for equality."""
        return hash(self.value)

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
        return self == BackupState.CREATED or not self.is_known

    @property
    def is_known(self) -> bool:
        """Check whether this version understands the stored state."""
        return type(self).__members__.get(self.name) is self

    @property
    def can_purge_partial(self) -> bool:
        """Check whether partial cleanup may select this state."""
        return self in (
            BackupState.CREATING,
            BackupState.FAILED,
            BackupState.DELETING,
            BackupState.PARTIALLY_DELETED,
        )

    @property
    def can_resume_copy(self) -> bool:
        """Check whether completed copy scopes can be reused."""
        return self in (BackupState.CREATING, BackupState.FAILED)

    @property
    def has_published_parts(self) -> bool:
        """Check whether surviving parts can serve as published copy owners."""
        return self in (BackupState.CREATED, BackupState.PARTIALLY_DELETED)

    def require_known(self, backup_name: str) -> None:
        """Refuse to operate on a backup in an unrecognized state."""
        if not self.is_known:
            raise UnknownBackupStateError(
                f"Backup {backup_name} is in unknown state {self._quoted()}"
            )

    def require_copy_source(self, backup_name: str) -> None:
        """Require a completed source backup for a copy including files."""
        self.require_known(backup_name)
        if self != BackupState.CREATED:
            raise ClickhouseBackupError(
                f'Backup {backup_name} is in the state "{self.value}", '
                f'only backups in the state "{BackupState.CREATED.value}" can be copied'
            )
