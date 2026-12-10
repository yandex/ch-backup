"""
Pipeline builder.
"""

from functools import reduce
from math import ceil
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterable, Iterator, Sequence, Union

from pypeln import utils as pypeln_utils
from pypeln.thread.api.from_iterable import from_iterable
from pypeln.thread.queue import IterableQueue
from pypeln.thread.supervisor import Supervisor

from ch_backup.calculators import tar_read_buffer_size
from ch_backup.compression import get_compression
from ch_backup.config import Config
from ch_backup.encryption import get_encryption
from ch_backup.storage.async_pipeline import thread_flat_map
from ch_backup.storage.async_pipeline.base_pipeline.input import thread_input
from ch_backup.storage.async_pipeline.base_pipeline.map import thread_map
from ch_backup.storage.async_pipeline.restore import local_restore_options
from ch_backup.storage.async_pipeline.stages import (
    ChunkingStage,
    CollectDataStage,
    CompleteStorageUploadStage,
    CompressStage,
    DecompressStage,
    DecryptStage,
    DeleteFilesScanStage,
    DeleteFilesStage,
    DeleteMultipleStorageStage,
    DownloadStorageStage,
    EncryptStage,
    RateLimiterStage,
    ReadDataTarballStage,
    ReadFileStage,
    ReadFilesTarballScanStage,
    ReadFilesTarballStage,
    StartMultipartUploadStage,
    StorageUploadingStage,
    UnpackTarballStage,
    WriteFilesStage,
    WriteFileStage,
)
from ch_backup.storage.engine import get_storage_engine

# Union here is a workaround according to https://github.com/python/mypy/issues/7866
PypelnStage = Union[pypeln_utils.BaseStage]  # noqa: UP007


class _PipelineQueue(IterableQueue):
    """Carry original thread exceptions through pypeln's exception queue."""

    def get_pipeline_exception(self, exception: BaseException) -> Any:
        """Supply pypeln with a callable that returns the original exception."""
        return (lambda _traceback: exception), ""


class PipelineBuilder:
    """
    Build the whole pipeline stage by stage and return the final result.

    build_* functions can be chained.
    """

    def __init__(self, config: Config | dict, *, local_restore: bool = False) -> None:
        """Build stages with optional local TAR restore settings."""
        self._config = config
        self._metadata_restore = (
            isinstance(config, Config) and config.restore and not local_restore
        )
        self._restore_options = local_restore_options(config) if local_restore else {}
        self._stages: list[PypelnStage] = []
        # Process-wide pypeln setting, set per pipeline since spawned workers do not inherit it.
        pypeln_utils.TIMEOUT = config["pipeline"]["queue_poll_interval"]

    def build_iterable_stage(self, iterable: Iterable[Any]) -> "PipelineBuilder":
        """
        Build stage from arbitrary iterable.
        """
        self.append(from_iterable(iterable))
        return self

    def build_read_file_stage(self, file_path: Path) -> "PipelineBuilder":
        """
        Build reading file stage.
        """
        stage_config = self._config[ReadFileStage.stype]
        queue_size = stage_config["queue_size"]

        self.append(
            thread_input(ReadFileStage(stage_config, file_path), maxsize=queue_size)
        )

        return self

    def build_compress_stage(self) -> "PipelineBuilder":
        """
        Build compressing stage.
        """
        stage_config = self._config[CompressStage.stype]
        compressor = get_compression(stage_config["type"])
        queue_size = stage_config["queue_size"]

        self.append(
            thread_map(
                CompressStage(
                    compressor,
                ),
                maxsize=queue_size,
            )
        )

        return self

    def build_decompress_stage(self) -> "PipelineBuilder":
        """
        Build decompressing stage.
        """
        stage_config = self._config[CompressStage.stype]
        compressor = get_compression(stage_config["type"])
        queue_size = stage_config["queue_size"]

        self.append(
            thread_flat_map(
                DecompressStage(
                    compressor,
                    self._config[WriteFilesStage.stype]["chunk_size"],
                ),
                maxsize=queue_size,
            )
        )

        return self

    def build_read_files_tarball_scan_stage(
        self,
        dir_path: Path,
        tar_base_dir: str | None = None,
        exclude_file_names: list[str] | None = None,
        file_reader: Callable[[Path], bytes] | None = None,
    ) -> "PipelineBuilder":
        """
        Build reading files to tarball stage.
        """
        stage_config = self._config[ReadFilesTarballStage.stype]
        queue_size = stage_config["queue_size"]

        self.append(
            thread_input(
                ReadFilesTarballScanStage(
                    stage_config,
                    dir_path,
                    tar_base_dir,
                    exclude_file_names,
                    file_reader,
                ),
                maxsize=queue_size,
            )
        )

        return self

    def build_read_files_tarball_stage(
        self, dir_path: Path, file_relative_paths: list[Path]
    ) -> "PipelineBuilder":
        """
        Build reading files to tarball stage.
        """
        stage_config = self._config[ReadFilesTarballStage.stype]
        queue_size = stage_config["queue_size"]

        self.append(
            thread_input(
                ReadFilesTarballStage(stage_config, dir_path, file_relative_paths),
                maxsize=queue_size,
            )
        )

        return self

    def build_read_data_tarball_stage(
        self, file_names: list[str], data_list: list[bytes]
    ) -> "PipelineBuilder":
        """
        Build reading in-memory data to tarball stage.
        """
        stage_config = self._config[ReadDataTarballStage.stype]
        queue_size = stage_config["queue_size"]

        self.append(
            thread_input(
                ReadDataTarballStage(stage_config, file_names, data_list),
                maxsize=queue_size,
            )
        )

        return self

    def build_encrypt_stage(
        self, encryption_config: dict | None = None
    ) -> "PipelineBuilder":
        """
        Build encrypting stage.
        """
        stage_config = encryption_config or self._config[EncryptStage.stype]

        buffer_size = stage_config["buffer_size"]
        chunk_size = stage_config["chunk_size"]
        queue_size = stage_config["queue_size"]
        crypto = get_encryption(stage_config["type"], stage_config)

        self.append(
            thread_flat_map(ChunkingStage(chunk_size, buffer_size), maxsize=queue_size),
            thread_map(EncryptStage(crypto), maxsize=queue_size),
        )

        return self

    def build_decrypt_stage(
        self, encryption_config: dict | None = None
    ) -> "PipelineBuilder":
        """
        Build decrypting stage.
        """
        stage_config = encryption_config or self._config[EncryptStage.stype]

        buffer_size = stage_config["buffer_size"]
        chunk_size = stage_config["chunk_size"]
        queue_limit = self._restore_options.get(
            "encryption_queue_size", stage_config["queue_size"]
        )
        queue_size = (
            min(stage_config["queue_size"], queue_limit)
            if stage_config["queue_size"] > 0
            else queue_limit
        )
        workers = self._restore_options.get("decrypt_threads", 1)

        crypto = get_encryption(stage_config["type"], stage_config)
        chunk_size += crypto.metadata_size()
        if self._metadata_restore:
            buffer_size = min(buffer_size, chunk_size)

        self.append(
            thread_flat_map(
                ChunkingStage(
                    chunk_size,
                    buffer_size,
                    direct_chunks=self._restore_options.get("direct_chunks", False),
                ),
                maxsize=queue_size,
            ),
            thread_map(
                DecryptStage(crypto),
                maxsize=queue_size,
                workers=workers,
                ordered=workers > 1,
            ),
        )

        return self

    def build_uploading_stage(
        self, remote_path: str, source_size: int, storage_config: dict | None = None
    ) -> "PipelineBuilder":
        """
        Build uploading stage.

        Storage config can be overridden to upload data to a storage other than the configured one.
        """
        stage_config = storage_config or self._config[StorageUploadingStage.stype]

        max_chunk_count = stage_config["max_chunk_count"]
        buffer_size = stage_config["buffer_size"]
        chunk_size = stage_config["chunk_size"]
        queue_size = stage_config["queue_size"]

        rate_limiter_config = self._config["rate_limiter"]

        max_upload_rate = rate_limiter_config["max_upload_rate"]
        retry_interval = rate_limiter_config["retry_interval"]

        storage = get_storage_engine(stage_config)

        if source_size > chunk_size:
            # Adjust chunk size for multipart uploading if needed
            chunk_count = source_size / chunk_size
            if chunk_count > max_chunk_count:
                multiplier = ceil(chunk_count / max_chunk_count)
                buffer_size *= multiplier
                chunk_size *= multiplier

        stages = [
            thread_map(
                StartMultipartUploadStage(
                    stage_config, chunk_size, storage, remote_path
                ),
                maxsize=queue_size,
            ),
            thread_map(
                StorageUploadingStage(stage_config, storage, remote_path),
                maxsize=queue_size,
                workers=stage_config["uploading_threads"],
            ),
            thread_map(
                CompleteStorageUploadStage(stage_config, storage, remote_path),
                maxsize=queue_size,
            ),
        ]

        self.append(
            thread_flat_map(
                RateLimiterStage(max_upload_rate, retry_interval),
                maxsize=queue_size,
            ),
            thread_flat_map(ChunkingStage(chunk_size, buffer_size), maxsize=queue_size),
            *stages,
        )
        return self

    def build_delete_files_scan_stage(
        self, base_path: Path, exclude_file_names: list[str] | None = None
    ) -> "PipelineBuilder":
        """
        Build deleting files stage.
        """
        stage_config = self._config[DeleteFilesStage.stype]

        self.append(
            thread_map(
                DeleteFilesScanStage(stage_config, base_path, exclude_file_names)
            )
        )
        return self

    def build_delete_files_stage(self, files: list[Path]) -> "PipelineBuilder":
        """
        Build deleting files stage.
        """
        stage_config = self._config[DeleteFilesStage.stype]

        self.append(thread_map(DeleteFilesStage(stage_config, files)))
        return self

    def build_download_storage_stage(
        self,
        remote_path: str,
        storage_config: dict | None = None,
        *,
        expected_size: int | None = None,
        plain_tar: bool = False,
    ) -> "PipelineBuilder":
        """
        Build downloading from storage stage.

        Storage config can be overridden to download data from a storage other than the configured one.
        """
        stage_config = storage_config or self._config[DownloadStorageStage.stype]
        storage = get_storage_engine(stage_config)
        queue_size = stage_config["queue_size"]
        range_size = self._restore_options.get("download_range_size", 0)
        if plain_tar and isinstance(self._config, Config):
            chunk_size = self._config["filesystem"]["chunk_size"]
            read_sizes = (chunk_size, stage_config["chunk_size"], range_size)
            if read_sizes == self._config.implicit_tar_read_sizes:
                stage_config = {**stage_config, "chunk_size": chunk_size}
                range_size = 16 * chunk_size

        self.append(
            thread_input(
                DownloadStorageStage(
                    stage_config,
                    storage,
                    remote_path,
                    expected_size,
                    range_size=range_size,
                ),
                maxsize=queue_size,
            )
        )
        return self

    def _tar_buffer_size(self, config: dict) -> int:
        """A metadata reader needs one input chunk plus at most a partial TAR header."""
        limit = config["buffer_size"]
        if self._metadata_restore:
            return min(limit, tar_read_buffer_size(config["chunk_size"]))
        return limit

    def build_write_files_stage(
        self, dir_path: Path, *, decrypted_tar: bool = False
    ) -> "PipelineBuilder":
        """
        Build writing files to local filesystem stage.
        """
        stage_config = self._config[WriteFilesStage.stype]

        buffer_size = self._tar_buffer_size(stage_config)
        chunk_size = stage_config["chunk_size"]
        queue_limit = self._restore_options.get(
            "filesystem_queue_size", stage_config["queue_size"]
        )
        queue_size = (
            min(stage_config["queue_size"], queue_limit)
            if stage_config["queue_size"] > 0
            else queue_limit
        )

        direct_chunks = self._restore_options.get("direct_chunks", False)
        if not (
            decrypted_tar
            and direct_chunks
            and self._config["encryption"]["type"] == "nacl"
            and self._config["encryption"]["chunk_size"] == chunk_size
            and 0 < chunk_size <= buffer_size
        ):
            self.append(
                thread_flat_map(
                    ChunkingStage(chunk_size, buffer_size, direct_chunks=direct_chunks),
                    maxsize=queue_size,
                )
            )
        if self._restore_options:
            buffer_size = min(buffer_size, tar_read_buffer_size(chunk_size))
        self.append(
            thread_map(
                WriteFilesStage(
                    stage_config,
                    dir_path,
                    buffer_size,
                    direct_write=self._restore_options.get("direct_write", False),
                ),
                maxsize=queue_size,
            ),
        )
        return self

    def build_unpack_data_tarball_stage(self) -> "PipelineBuilder":
        """
        Build unpacking data tarball stage.
        """
        stage_config = self._config[WriteFilesStage.stype]
        buffer_size = self._tar_buffer_size(stage_config)
        chunk_size = stage_config["chunk_size"]
        queue_size = stage_config["queue_size"]

        self.append(
            thread_flat_map(ChunkingStage(chunk_size, chunk_size), maxsize=queue_size),
            thread_map(
                UnpackTarballStage(stage_config, buffer_size), maxsize=queue_size
            ),
        )
        return self

    def build_collect_data_stage(self) -> "PipelineBuilder":
        """
        Build collecting data stage.
        """
        self.append(thread_map(CollectDataStage()))
        return self

    def build_write_file_stage(self, file_path: Path | BinaryIO) -> "PipelineBuilder":
        """
        Build writing single file stage.
        """
        self.append(thread_map(WriteFileStage(file_path)))
        return self

    def build_delete_multiple_storage_stage(
        self, remote_paths: Sequence[str]
    ) -> "PipelineBuilder":
        """
        Build deleting objects from storage stage.
        """
        stage_config = self._config[DeleteMultipleStorageStage.stype]
        storage = get_storage_engine(stage_config)

        self.append(
            thread_map(DeleteMultipleStorageStage(stage_config, remote_paths, storage))
        )
        return self

    def append(self, *stages: PypelnStage) -> None:
        """
        Append new stage to pipeline that is being built.
        """
        for stage in stages:
            self._stages.append(stage)

    def pipeline(self) -> Iterator[Any]:
        """
        Return built pipeline.
        """
        if len(self._stages) == 0:
            raise RuntimeError(
                "Pipeline must not be empty. Please build at least one stage"
            )

        # The pipeline must start with a pypeln iterable Stage object (pypeln library requirement),
        # but all helper functions, like flat_map, produce pypeln_utils.Partial wrapper.
        # Therefore, we add dummy_stage in that case
        if isinstance(self._stages[0], pypeln_utils.Partial):
            dummy_stage = from_iterable([])
            self._stages = [dummy_stage, *self._stages]

        # pipeline = stage1 | stage2 | ... | stageN
        stage = reduce(lambda pipeline, stage: pipeline | stage, self._stages)
        return self._iterate(stage)

    @staticmethod
    def _iterate(stage: PypelnStage) -> Iterator[Any]:
        main_queue = _PipelineQueue(maxsize=stage.maxsize, total_sources=stage.workers)
        workers = list(stage.build({}, main_queue, main_queue))

        with Supervisor(workers=workers, main_queue=main_queue):
            for element in main_queue:
                yield element.value

            # After successful exhaustion, join before the supervisor force-stops workers.
            # A late `StopThreadException` can otherwise interrupt Python's thread teardown.
            for worker in workers:
                worker.process.join()
