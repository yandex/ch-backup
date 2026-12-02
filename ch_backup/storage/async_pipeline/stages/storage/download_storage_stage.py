"""
Downloading object from a storage stage.
"""

from inspect import signature
from typing import Generator

from ch_backup.exceptions import StorageError
from ch_backup.storage.async_pipeline.base_pipeline.handler import InputHandler
from ch_backup.storage.async_pipeline.stages.types import StageType
from ch_backup.storage.engine.base import PipeLineCompatibleStorageEngine


class DownloadStorageStage(InputHandler):
    """
    Download object from the storage as a set of parts.
    """

    stype = StageType.STORAGE

    def __init__(
        self,
        config: dict,
        loader: PipeLineCompatibleStorageEngine,
        remote_path: str,
        expected_size: int | None = None,
        *,
        range_size: int = 0,
    ) -> None:
        """Read chunks with an optional larger persistent HTTP range."""
        self._chunk_size = config["chunk_size"]
        if range_size:
            try:
                signature(loader.download_part).bind_partial(range_len=range_size)
            except (TypeError, ValueError):
                range_size = 0
        self._range_size = range_size
        self._loader = loader
        self._remote_path = remote_path
        self._expected_size = expected_size
        self._download_id: str | None = None

    def on_start(self) -> None:
        """Resolve the object identity before reading its first byte."""
        self._download_id = self._loader.create_multipart_download(self._remote_path)

    def __call__(self) -> Generator[bytes, None, None]:
        """Yield bounded chunks and close the response even on cancellation."""
        options = {"range_len": self._range_size} if self._range_size else {}
        size = 0
        try:
            while True:
                data = self._loader.download_part(
                    download_id=self._download_id, part_len=self._chunk_size, **options
                )
                if not data:
                    if self._expected_size is not None and size != self._expected_size:
                        raise StorageError(
                            f'Copy source "{self._remote_path}" changed size'
                        )
                    return
                size += len(data)
                if self._expected_size is not None and size > self._expected_size:
                    raise StorageError(
                        f'Copy source "{self._remote_path}" changed size'
                    )
                yield data
        finally:
            self.on_done()

    def on_done(self) -> None:
        """Release the download once after exhaustion or an interrupted consumer."""
        if self._download_id is not None:
            self._loader.complete_multipart_download(download_id=self._download_id)
            self._download_id = None
