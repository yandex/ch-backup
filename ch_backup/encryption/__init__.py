"""
Encryption package
"""

import hmac
import re
from hashlib import sha256
from typing import Any, Mapping, NamedTuple

from ch_backup.calculators import calc_encrypted_size
from ch_backup.config import Config
from ch_backup.encryption.base import BaseEncryption
from ch_backup.encryption.nacl import NaClEncryption
from ch_backup.encryption.noop import NoopEncryption
from ch_backup.exceptions import ConfigurationError, UnknownEncryptionError

SUPPORTED_CRYPTO: Mapping[str, type[BaseEncryption]] = {
    "noop": NoopEncryption,
    "nacl": NaClEncryption,
}

CLOUD_STORAGE_DATA_ENCRYPTION_VERSION = 1
_CLOUD_STORAGE_DATA_KEY_ID_CONTEXT = b"ch-backup cloud data key id"


class LocalDataEncryption(NamedTuple):
    """Public identity of the encryption used for physical local parts."""

    version: int
    type: str
    chunk_size: int
    key_id: str

    @classmethod
    def load(cls, data: Any) -> "LocalDataEncryption | None":
        """Accept only a complete identity in a known encryption format."""
        if not isinstance(data, dict) or data.get("type") != "nacl":
            return None
        version, chunk, key_id = (
            data.get("version"),
            data.get("chunk_size"),
            data.get("key_id"),
        )
        if not isinstance(version, int) or isinstance(version, bool) or version != 1:
            return None
        if not isinstance(chunk, int) or isinstance(chunk, bool) or chunk <= 0:
            return None
        if not isinstance(key_id, str) or not re.fullmatch("[0-9a-f]{32}", key_id):
            return None
        return cls(version, "nacl", chunk, key_id)


def get_encryption_class(type_id: str) -> type[BaseEncryption]:
    """
    Resolve an encryption provider without requiring its key.
    """
    try:
        return SUPPORTED_CRYPTO[type_id]
    except KeyError as e:
        raise UnknownEncryptionError(f'Unknown encryption type "{type_id}"') from e


def get_encryption(type_id: str, config: dict) -> BaseEncryption:
    """
    Resolve and instantiate a supported encryption provider.
    """
    return get_encryption_class(type_id)(config)


def get_cloud_storage_data_encryption_config(config: Config | dict) -> dict:
    """
    Return encryption settings for copied cloud storage data objects.

    Dedicated settings override the main backup encryption settings. This lets
    copy use either the main backup key or a separate session key.
    """
    result = dict(config["encryption"])
    result.update(config["cloud_storage"].get("data_encryption") or {})
    return result


def get_cloud_storage_data_encryption_metadata(config: dict) -> dict[str, Any]:
    """Return the non-secret identity of the cloud data encryption format and key."""
    key_id = hmac.new(
        config["key"].encode("utf-8"),
        _CLOUD_STORAGE_DATA_KEY_ID_CONTEXT,
        sha256,
    ).hexdigest()[:32]
    return {
        "version": CLOUD_STORAGE_DATA_ENCRYPTION_VERSION,
        "type": config["type"],
        "chunk_size": config["chunk_size"],
        "key_id": key_id,
    }


def _encryption_mismatch(config: dict, metadata: Mapping[str, Any]) -> str | None:
    """Return the first encryption setting that differs from the recorded identity."""
    expected = get_cloud_storage_data_encryption_metadata(config)
    for field in ("version", "type", "chunk_size"):
        if metadata.get(field) != expected[field]:
            return field
    key_id = metadata.get("key_id")
    if (
        not isinstance(key_id, str)
        or not key_id.isascii()
        or not hmac.compare_digest(key_id, expected["key_id"])
    ):
        return "key"
    return None


def validate_export_encryption(
    config: Config | dict, metadata: Mapping[str, Any]
) -> None:
    """Check the export key and format before mutating the restore destination."""
    encryption = config["encryption"]
    if encryption["type"] != "nacl" or not isinstance(encryption.get("key"), str):
        raise ConfigurationError(
            "A NaCl encryption key is required to restore this export"
        )
    try:
        get_encryption("nacl", encryption)
    except (UnicodeError, ValueError):
        raise ConfigurationError(
            "Invalid NaCl encryption key for export restore"
        ) from None
    target = metadata.get("target")
    if metadata.get("version") != 1 or not isinstance(target, dict):
        raise ConfigurationError("Invalid backup export encryption metadata")
    if field := _encryption_mismatch(encryption, target):
        raise ConfigurationError(
            f"encryption.{field} does not match the exported backup"
        )


def validate_cloud_storage_data_encryption_config(
    config: Config | dict, metadata: Mapping[str, Any]
) -> dict:
    """Return cloud data encryption config after matching it to backup metadata."""
    encryption_config = get_cloud_storage_data_encryption_config(config)
    if not encryption_config.get("key"):
        raise ConfigurationError(
            "cloud_storage.data_encryption.key or encryption.key is required "
            "to restore encrypted cloud storage data"
        )

    get_encryption(encryption_config["type"], encryption_config)
    if field := _encryption_mismatch(encryption_config, metadata):
        raise ConfigurationError(
            f"cloud_storage.data_encryption.{field} does not match backup metadata"
        )
    return encryption_config


def calc_encrypted_size_from_config(config: dict, data_size: int) -> int:
    """Calculate encrypted object size without requiring its encryption key."""
    metadata_size = get_encryption_class(config["type"]).metadata_size()
    return calc_encrypted_size(data_size, config["chunk_size"], metadata_size)
