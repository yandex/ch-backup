"""
config module defines Config class and default values
"""

import copy
import socket
from datetime import datetime, timezone
from tarfile import BLOCKSIZE
from typing import Any

import yaml
from humanfriendly import parse_size, parse_timespan
from loguru import logger
from nacl.secret import SecretBox

from ch_backup.calculators import tar_read_buffer_size
from ch_backup.exceptions import ConfigurationError


def _as_seconds(t: str) -> int:
    return int(parse_timespan(t))


def as_datetime(value: Any) -> datetime | None:
    """Parse an optional timezone-aware ISO timestamp and normalize it to UTC."""
    if value is None:
        return None

    error = "Expected an ISO 8601 timestamp with a timezone, or null"
    if isinstance(value, str):
        try:
            # Python 3.10 does not accept the UTC suffix Z in fromisoformat.
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(error) from exc

    # YAML may already have parsed an unquoted timestamp into a datetime.
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(error)
    return value.astimezone(timezone.utc)


_DEFAULT_ENCRYPTION_CHUNK = parse_size("8 MiB")
_RESTORE_WIRE_FRAME = (
    _DEFAULT_ENCRYPTION_CHUNK + SecretBox.NONCE_SIZE + SecretBox.MACBYTES
)
_RESTORE_BUFFER = parse_size("129 MiB")

S3_CREDENTIAL_KEYS = {"aws_config_file", "access_key_id", "secret_access_key"}
CLOUD_CREDENTIAL_SECTIONS = (
    ("copy", "cloud_storage", "source"),
    ("copy", "cloud_storage", "target"),
    ("restore", "cloud_storage", "source"),
    ("restore", "cloud_storage", "decryption_staging"),
)

DEFAULT_CONFIG: dict[str, Any] = {
    "clickhouse": {
        "data_path": "/var/lib/clickhouse",
        "metadata_path": "/var/lib/clickhouse/metadata",
        "access_control_path": "/var/lib/clickhouse/access",
        "tmp_path": "/var/lib/clickhouse/_mdb_tmp",
        "zk_access_control_path": "/clickhouse/access",
        "config_dir": "/etc/clickhouse-server/config.d/",
        "preprocessed_config_path": "/var/lib/clickhouse/preprocessed_configs/config.xml",
        "named_collections_path": "/var/lib/clickhouse/named_collections",
        "host": socket.gethostname(),
        "protocol": "http",
        "port": None,
        "ca_path": None,
        "connect_timeout": _as_seconds("10 sec"),
        "timeout": _as_seconds("1.5 min"),
        "freeze_timeout": _as_seconds("45 min"),
        "unfreeze_timeout": _as_seconds("1 hour"),
        "restore_replica_timeout": _as_seconds("30 min"),
        "refreshable_views_stop_timeout": _as_seconds("10 min"),
        "sync_database_replica_timeout": _as_seconds("30 min"),
        "sync_database_replica_poll_interval": 10,
        "sync_database_replica_stall_threshold": 6,
        "drop_replica_timeout": _as_seconds("1 hour"),
        "user": "clickhouse",
        "group": "clickhouse",
        "clickhouse_user": None,
        "clickhouse_password": None,
    },
    "clickhouse_disks": {
        # Supported for ClickHouse 25.9+. None keeps the ClickHouse defaults.
        "s3_retry_attempts": None,
        "s3_retry_initial_delay_ms": None,
        "s3_retry_max_delay_ms": None,
        "s3_slow_all_threads_after_network_error": None,
    },
    "backup": {
        "system_database": "_system",
        "exclude_dbs": [],
        "path_root": None,
        "deduplicate_parts": True,
        "delete_unreadable": False,
        "deduplication_start_time": None,
        "deduplication_age_limit": {
            "days": 7,
        },
        "deduplication_batch_size": 500,
        "deduplication_verify_links": True,
        "min_interval": {
            "minutes": 0,
        },
        "time_format": "%Y-%m-%d %H:%M:%S.%f %z",
        # Leave out a data part, or the data of a table, that cannot be backed
        # up, instead of failing the whole backup. Such a backup is created, and
        # list shows how many tables are left without data or some parts.
        "keep_going": False,
        # Retain policy for the purge command that sets the maximum age of
        # backups to keep.
        "retain_time": {},
        # Retain policy for the purge command that sets the maximum number of
        # valid backups to keep.
        "retain_count": None,
        # Copies in creating or failed are kept by purge and delete --purge-partial
        # while copying was saved within this time. Copies with files completed
        # and cloud_storage pending or failed use ordinary retention instead.
        "retain_incomplete_copy_time": {
            "days": 7,
        },
        # User data including into backup metadata.
        "labels": {},
        # Backup sources used when none of the source options is passed to the backup
        # command. Empty means all sources. Possible keys (bool):
        #   schema - databases and tables schemas (--schema),
        #   data - tables data, implies schema (--data),
        #   access - access control entities (--access),
        #   udf - user defined functions (--udf),
        #   named_collections - named collections (--nc),
        #   workload_entities - workloads and resources (--workload),
        #   http_handlers - SQL-defined HTTP handlers (--http-handlers).
        # An unknown key selects all sources with a warning.
        "sources": {},
        # Backup of detached parts. Options of the backup command take precedence.
        "detached_parts": {
            "enabled": False,
            "disks": ["object_storage"],
            "reasons": None,
        },
        "keep_freezed_data_on_failure": True,
        "override_replica_name": "{replica}",
        "force_non_replicated": False,
        "backup_access_control": False,
        "restore_context_path": "/tmp/ch_backup_restore_state.json",  # nosec
        "restore_context_sync_threshold_ops": 100,
        "validate_part_after_upload": False,
        "restore_fail_on_attach_error": False,
        "fail_on_unparsable_part_metadata": False,
        "update_metadata_interval": _as_seconds("30 min"),
        "kill_old_freeze_queries": True,
    },
    "copy": {
        "reencrypt": False,
        "scopes": ["files", "cloud_storage"],
        "only_with_data": True,
        "deduplication_start_time": None,
        # Zero disables independent owner discovery for both local and cloud parts.
        "deduplication_age_limit": {"days": 0},
        # strict requires server-side copy without fallback: any failed object makes the command
        # fail even with --keep-going. Incompatible with copy.cloud_storage.encrypt_data=true.
        # auto uses server-side copy when possible, falling back to streaming through ch-backup.
        # disabled always streams objects through ch-backup.
        "server_side_copy_mode": "auto",
        "resume": True,
        # Copying of data stored on object storage (S3) disks.
        "cloud_storage": {
            # Encrypt data objects copied from ClickHouse object storage disks.
            # Encryption settings inherit values from the top-level "encryption"
            # section, allowing either the backup key or a dedicated override.
            "encrypt_data": False,
            # Location of the source disk objects. If not set, it's taken from backup metadata
            # (for backups that were already copied) or from ClickHouse disk configuration.
            # A stored endpoint must match a configured storage/disk endpoint unless explicitly overridden.
            "source": {
                "endpoint_url": None,
                "bucket": None,
                "path": None,
                "aws_config_file": None,
                "access_key_id": None,
                "secret_access_key": None,
            },
            # Location where disk objects are copied to. Objects of the backup are put
            # under "<path>/<backup name>/". Endpoint and credentials default to ones of the target storage.
            "target": {
                "endpoint_url": None,
                "bucket": None,
                "path": "",
                "aws_config_file": None,
                "access_key_id": None,
                "secret_access_key": None,
            },
        },
    },
    "restore": {
        "use_inplace_cloud_restore": False,
        "largest_parts_first": True,
        "local_data": {
            "encryption_queue_size": 2,
            "filesystem_queue_size": 4,
            "direct_chunks": True,
            "direct_write": True,
            "download_range_size": 0,
            "decrypt_threads": 1,
        },
        # Plaintext staging location used to restore cloud storage data encrypted
        # by the copy command. Unset values inherit endpoint, bucket and credentials
        # from the destination ClickHouse disk. An unset path is selected safely at
        # restore time depending on whether source and staging buckets are the same.
        # An explicit path or a shared default gets a subdirectory per owner/disk.
        # An explicitly configured endpoint or bucket requires its own credentials.
        "cloud_storage": {
            "source": dict.fromkeys(S3_CREDENTIAL_KEYS),
            "decryption_staging": {
                "endpoint_url": None,
                "bucket": None,
                "path": None,
                "aws_config_file": None,
                "access_key_id": None,
                "secret_access_key": None,
            },
            "allowed_backup_prefix": None,
        },
        # Max table name length. Actually it is just a result of the getMaxTableNameLengthForDatabase(<atomic_db>) ch function.
        "max_table_name": 206,
    },
    "storage": {
        "type": "s3",
        "credentials": {
            "endpoint_url": None,
            "aws_config_file": None,
            "access_key_id": None,
            "secret_access_key": None,
            "bucket": None,
        },
        "boto_config": {
            "addressing_style": "auto",
            "region_name": "us-east-1",
        },
        # Keyword arguments passed directly to the corresponding SDK constructors.
        "module_config": {
            "botocore": {},
            "transfer": {},
        },
        # Service that provides proxy connection settings at runtime. For example, it can be used
        # to facilitate direct access to S3 servers bypassing balancer.
        "proxy_resolver": {
            "uri": None,
            "proxy_port": None,
            # HTTP connect and read timeout, in seconds (not a total DNS/request deadline).
            "timeout": 10,
        },
        # Refresh cached S3 clients and proxy discovery at this interval, in seconds.
        "client_ttl": _as_seconds("5 min"),
        "disable_ssl_warnings": True,
        # Chunk size used when uploading / downloading data, in bytes.
        "chunk_size": parse_size("8 MiB"),
        # Buffer size, in bytes.
        "buffer_size": parse_size("32 MiB"),
        # The maximum number of chunks on which uploading or downloading data
        # can be split. If data_size > chunk_size * max_chunk_count,
        # chunk_size will be multiplied on a required number of times
        # to satisfy the limit.
        "max_chunk_count": 10000,
        # Base S3 retry policy; 1 attempt disables retries.
        "retry_max_attempts": 10,
        # Base upper bound of the randomized exponential pause, in seconds.
        "retry_max_interval": 60,
        # Command-specific fields below override the base values above.
        "retry": {
            # All S3 requests made by the list command, including metadata reads.
            "list": {
                "max_attempts": 5,
                "max_interval": 10,
            },
            # All S3 requests made while creating or copying a backup.
            "backup": {
                "max_attempts": 60,
            },
            # All S3 requests made while restoring a backup.
            "restore": {
                "max_attempts": 60,
            },
        },
        # Enable bulk delete (DeleteObjects in S3 API)
        "bulk_delete_enabled": True,
        # How many files we can delete by bulk delete operation in one call
        "bulk_delete_chunk_size": 1000,
        # The number of uploading threads for multipart storage uploading
        "uploading_threads": 4,
        # The maximum number of objects the stage's input queue can hold simultaneously, `0`is unbounded
        "queue_size": 10,
    },
    "rate_limiter": {
        # Upper bound of network loading per second on the uploading stage for each worker. (bytes/sec)
        # Example: for following conf:
        #          workers: 4
        #          max_upload_rate: 100
        #          Total upload rate = 400 bytes/sec.
        # If the value is 0, then the traffic rate is unlimited.
        "max_upload_rate": 0,
        # The wait time for the next attempt upload the chunk to the storage. The value in seconds.
        "retry_interval": 0.01,
    },
    # Same structure as 'storage' section, but for cloud storage
    "cloud_storage": {
        # Encryption and compression are applied to cloud storage metadata only.
        # Data copied by "copy_data" is stored as ClickHouse wrote it.
        "encryption": False,
        "compression": True,
        "copy_data": False,
        # Overrides of the top-level "encryption" section used for data objects
        # encrypted by the copy command. Empty means use the main backup key.
        "data_encryption": {},
    },
    "compression": {
        "type": "gzip",
        # The maximum number of objects the stage's input queue can hold simultaneously, `0` is unbounded
        "queue_size": 10,
    },
    "encryption": {
        "enabled": True,
        "type": "nacl",
        # Chunk size used when encrypting / decrypting data, in bytes.
        "chunk_size": _DEFAULT_ENCRYPTION_CHUNK,
        # Buffer size, in bytes.
        "buffer_size": parse_size("32 MiB"),
        # Encryption key.
        "key": None,
        # The maximum number of objects the stage's input queue can hold simultaneously, `0` is unbounded
        "queue_size": 10,
    },
    "filesystem": {
        "type": "unlimited",
        # Chunk size used when reading from / writing to filesystem, in bytes.
        "chunk_size": parse_size("1 MiB"),
        # Buffer size, in bytes.
        "buffer_size": parse_size("32 MiB"),
        # The maximum number of objects the stage's input queue can hold simultaneously, `0`is unbounded
        "queue_size": 50,
    },
    "multiprocessing": {
        # The number of processes allocating for data processing. If set to 0, all processing will be performed
        # in the main process.
        "workers": 4,
        # The number of threads for reading source/target light metadata at copy startup.
        "metadata_read_threads": 4,
        # Concurrent full-metadata reads for copy deduplication.
        "full_metadata_read_threads": 2,
        # The number of processes for parts restoring from S3 disks.
        "cloud_storage_restore_workers": 4,
        # The number of threads for copying data of S3 disks into the backup.
        "cloud_storage_backup_workers": 4,
        # The number of threads for parallel freeze of tables
        "freeze_threads": 4,
        # To execute freeze efficiently, we should parallelize freeze operations. We have two options where we can parallelize:
        # 1) Inside ch-backup: We can perform several `ALTER TABLE FREEZE PARTITION` queries. Then freeze_partition_threads are used.
        # 2) Inside clickhouse(preferable): Since 25.11 clickhouse can parallelize `ALTER TABLE FREEZE` queries. Then freeze_table_query_max_threads are used.
        #    https://github.com/ClickHouse/ClickHouse/pull/71743
        "parallelize_freeze_in_clickhouse": True,
        # The number of threads for parallel freeze of partitions. If set to 0, will freeze table in one query.
        "freeze_partition_threads": 16,
        "freeze_table_query_max_threads": 16,
        # The number of threads for parallel drop replica
        "drop_replica_threads": 8,
    },
    "pipeline": {
        # Is asynchronous pipelines used (based on Pypeln library)
        "async": True,
        # How often idle pipeline threads poll their queues, in seconds (pypeln "TIMEOUT").
        # Smaller values cost CPU, larger ones make every pipeline finish
        # about "number of stages * interval" later.
        "queue_poll_interval": 0.01,
    },
    "main": {
        "user": "clickhouse",
        "group": "clickhouse",
        "working_dir": "/tmp",
        "drop_privileges": True,
        "ca_bundle": [],
        "disable_ssl_warnings": False,
        "tracemalloc": 0,
    },
    "loguru": {
        "logs_directory": "/var/log/ch-backup",
        "formatters": {
            "ch-backup": "{time:YYYY-MM-DD HH:mm:ss,SSS} {process.name:11} {process.id:5} [{level:8}] {extra[logger_name]}: {message}",
            "clickhouse-disks": "{time:YYYY-MM-DD HH:mm:ss,SSS} {extra[tag]} {process.id:5} [{level:8}]: {message}",
        },
        "handlers": {
            "ch-backup": {
                "sink": "ch-backup.log",
                "level": "DEBUG",
                "format": "ch-backup",
            },
            "zookeeper": {
                "sink": "ch-backup.log",
                "level": "DEBUG",
                "format": "ch-backup",
            },
            "botocore": {
                "sink": "boto.log",
                "format": "ch-backup",
                "filter": {
                    "botocore": "INFO",
                    "botocore.endpoint": "DEBUG",
                    "botocore.vendored.requests": "DEBUG",
                    "botocore.parsers": "DEBUG",
                },
            },
            "clickhouse-disks": {
                "sink": "clickhouse-disks.log",
                "level": "DEBUG",
                "format": "clickhouse-disks",
            },
            "urllib3.connectionpool": {
                "sink": "boto.log",
                "level": "DEBUG",
                "format": "ch-backup",
            },
        },
    },
    "zookeeper": {
        "secure": False,
        "cert": None,
        "key": None,
        "ca": None,
        "timeout": 10,
        "connect_timeout": 10,
        "hosts": [],
        "root_path": "",
        "user": None,
        "password": None,
        "randomize_hosts": True,
    },
    "lock": {
        "flock": False,
        "zk_flock": False,
        "flock_path": "/tmp/flock.lock",
        "zk_flock_path": "/tmp/zk_flock.lock",
        "exitcode": 0,
        "lock_timeout": _as_seconds("1 min"),
    },
}


class Config:
    """
    Config for all components
    """

    _aws_config_source: dict | None = None

    def __init__(self, config_file: str, *, restore: bool = False) -> None:
        """Load command defaults, then apply the settings supplied by the operator."""
        self._conf = copy.deepcopy(DEFAULT_CONFIG)
        if restore:
            self._recursively_update(
                self._conf,
                {
                    "restore": {
                        "local_data": {
                            "download_range_size": 16 * _RESTORE_WIRE_FRAME,
                            "decrypt_threads": 2,
                        }
                    },
                    "storage": {"chunk_size": _RESTORE_WIRE_FRAME},
                    "filesystem": {
                        "chunk_size": _DEFAULT_ENCRYPTION_CHUNK,
                        "buffer_size": _RESTORE_BUFFER,
                    },
                    "encryption": {"buffer_size": _RESTORE_BUFFER},
                    "multiprocessing": {"workers": 2},
                },
            )
        self.restore = restore
        self.implicit_tar_read_sizes = (
            (_DEFAULT_ENCRYPTION_CHUNK, _RESTORE_WIRE_FRAME, 16 * _RESTORE_WIRE_FRAME)
            if restore
            else None
        )
        self._implicit_write_chunk = _DEFAULT_ENCRYPTION_CHUNK if restore else None
        self._read_config(file_name=config_file)

    def _recursively_update(self, base_dict, update_dict, path=()):
        """Replace cloud credentials together so different layers cannot supply half a key pair."""
        if path in CLOUD_CREDENTIAL_SECTIONS and any(
            update_dict.get(key) for key in S3_CREDENTIAL_KEYS
        ):
            base_dict.update(dict.fromkeys(S3_CREDENTIAL_KEYS))
        for key, value in update_dict.items():
            if isinstance(value, dict) and isinstance(base_dict.get(key), dict):
                self._recursively_update(base_dict[key], value, (*path, key))
            else:
                base_dict[key] = copy.deepcopy(value)

    def merge(self, patch_dict):
        """
        Merge config with the patch.
        """
        self._recursively_update(self._conf, update_dict=patch_dict)
        match patch_dict:
            case {"storage": {"chunk_size": _}} | {
                "restore": {"local_data": {"download_range_size": _}}
            }:
                self.implicit_tar_read_sizes = None
        filesystem = patch_dict.get("filesystem", {})
        if isinstance(filesystem, dict):
            if "chunk_size" in filesystem:
                self._implicit_write_chunk = None
            if "buffer_size" in filesystem:
                self._fit_restore_chunk()
        return self._conf

    def _fit_restore_chunk(self) -> None:
        """Fit an implicit write chunk to the buffer on a TAR block boundary."""
        fs = self._conf["filesystem"]
        if (
            self._implicit_write_chunk is not None
            and fs["chunk_size"] == self._implicit_write_chunk
        ):
            size = fs["buffer_size"]
            if isinstance(size, int) and size >= BLOCKSIZE:
                self._implicit_write_chunk = min(
                    _DEFAULT_ENCRYPTION_CHUNK, size // BLOCKSIZE * BLOCKSIZE
                )
                fs["chunk_size"] = self._implicit_write_chunk

    def validate_restore_buffers(self) -> None:
        """Reject invalid TAR write sizes before restore can change the destination."""
        if self.restore:
            fs = self._conf["filesystem"]
            if not isinstance(fs, dict):
                raise ConfigurationError("filesystem must be a mapping")
            self._fit_restore_chunk()
            chunk, buffer = fs["chunk_size"], fs["buffer_size"]
            if not isinstance(buffer, int) or buffer < BLOCKSIZE:
                raise ConfigurationError(
                    f"filesystem.buffer_size must be at least {BLOCKSIZE} bytes"
                )
            if isinstance(chunk, bool) or not isinstance(chunk, int) or chunk <= 0:
                raise ConfigurationError(
                    "filesystem.chunk_size must be a positive integer"
                )

            required = tar_read_buffer_size(chunk)
            if buffer < required:
                raise ConfigurationError(
                    f"filesystem.buffer_size must be at least {required} bytes for filesystem.chunk_size={chunk}"
                )

    def derive(
        self, config_file: str | None = None, patch: dict | None = None
    ) -> "Config":
        """
        Return a copy of the config with applied changes from config file and the patch.
        """
        config = copy.deepcopy(self)
        overrides = self._load_config_file(config_file) if config_file else {}
        if patch:
            self._recursively_update(overrides, patch)
        credentials = overrides.get("storage", {}).get("credentials", {})
        storage = self["storage"]
        parent = None
        if S3_CREDENTIAL_KEYS.intersection(credentials):
            config["storage"]["credentials"].update(dict.fromkeys(S3_CREDENTIAL_KEYS))
            config["storage"].pop("_aws_config", None)
        elif storage["credentials"].get("aws_config_file"):
            parent = (
                storage
                if storage.get("_aws_config")
                else self._aws_config_source or storage
            )
        config._aws_config_source = parent  # pylint: disable=protected-access
        config.merge(overrides)
        return config

    @property
    def inherited_aws_config(self) -> dict | None:
        """Get the parent's startup snapshot when storage credentials were inherited."""
        return self._aws_config_source and self._aws_config_source.get("_aws_config")

    def _read_config(self, file_name):
        custom_config = self._load_config_file(file_name)
        if custom_config:
            self.merge(custom_config)

    @staticmethod
    def _load_config_file(file_name: str) -> dict:
        with open(file_name, "r", encoding="utf-8") as fileobj:
            try:
                return yaml.safe_load(fileobj) or {}
            except yaml.YAMLError as e:
                raise RuntimeError(f"Failed to load config file: {e}")

    def __getitem__(self, item):
        try:
            return self._conf[item]
        except KeyError:
            logger.critical('Config item "{}" was not defined', item)
            raise

    def __setitem__(self, item, value):
        try:
            self._conf[item] = value
        except KeyError:
            logger.critical('Config item "{}" was not defined', item)
            raise

    def get(self, key: str, default: Any = None) -> Any:
        """
        Returns value by key or default
        """

        return self._conf.get(key, default)
