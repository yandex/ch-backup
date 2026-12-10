"""
Backup metadata.
"""

from ch_backup.backup.metadata.access_control_metadata import AccessControlMetadata
from ch_backup.backup.metadata.backup_metadata import (
    BackupMetadata,
    BackupState,
    CopyScope,
    CopyScopeStatus,
    StaleBackupState,
    parse_copy_scopes,
    sanitize_backup_name,
)
from ch_backup.backup.metadata.cloud_storage_metadata import CloudStorageMetadata
from ch_backup.backup.metadata.common import BackupStorageFormat
from ch_backup.backup.metadata.detached_part_metadata import DetachedPartMetadata
from ch_backup.backup.metadata.part_metadata import (
    PartMetadata,
    StoredPart,
    normalize_backup_link,
)
from ch_backup.backup.metadata.table_metadata import TableMetadata, split_part_name
