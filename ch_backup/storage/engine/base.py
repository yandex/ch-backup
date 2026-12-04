"""
Interfaces for storage engines.
"""

from abc import ABCMeta, abstractmethod
from typing import Sequence


class StorageEngine(metaclass=ABCMeta):
    """
    Base class for storage engines.
    """

    @abstractmethod
    def upload_file(self, local_path: str, remote_path: str) -> str:
        """
        Upload file from local filesystem.
        """
        pass

    @abstractmethod
    def upload_data(self, data: bytes, remote_path: str) -> str:
        """
        Upload given bytes or file-like object.
        """
        pass

    @abstractmethod
    def download_file(self, remote_path: str, local_path: str) -> None:
        """
        Download file from storage to local filesystem.
        """
        pass

    @abstractmethod
    def download_data(self, remote_path: str) -> bytes:
        """
        Download file from storage and return its content as a string.
        """
        pass

    def delete_file(self, remote_path: str) -> None:
        """
        Delete file from storage
        """
        pass

    @abstractmethod
    def list_dir(
        self, remote_path: str, recursive: bool = False, absolute: bool = False
    ) -> Sequence[str]:
        """
        Get directory listing.
        """
        pass

    @abstractmethod
    def path_exists(self, remote_path: str, is_dir: bool = False) -> bool:
        """
        Check if remote path exists.
        """
        pass


class PipeLineCompatibleStorageEngine(StorageEngine):
    """
    Base class for pipeline-compatible storage engines.
    """

    @abstractmethod
    def create_multipart_upload(self, remote_path: str) -> str:
        """
        Start multipart upload.
        """
        pass

    @abstractmethod
    def upload_part(
        self,
        data: bytes,
        remote_path: str,
        upload_id: str,
        part_num: int | None = None,
    ) -> None:
        """
        Upload data part in multipart upload.
        """
        pass

    @abstractmethod
    def complete_multipart_upload(self, remote_path, upload_id):
        """
        Finish multipart upload.
        """
        pass

    @abstractmethod
    def create_multipart_download(self, remote_path):
        """
        Start multipart download.
        """
        pass

    @abstractmethod
    def download_part(self, download_id, part_len=None, *, range_len=None):
        """
        Read one chunk, optionally keeping a larger HTTP range open between calls.
        """
        pass

    @abstractmethod
    def complete_multipart_download(self, download_id):
        """
        Finish multipart download.
        """
        pass

    @abstractmethod
    def delete_files(self, remote_paths: Sequence[str]) -> None:
        """
        Delete files from storage.
        """
        pass

    @abstractmethod
    def get_object_size(self, remote_path: str) -> int:
        """
        Return object size.
        """
        pass

    def list_dir_with_sizes(self, remote_path: str) -> dict[str, int]:
        """Collect recursive object sizes through the shared page API."""
        result: dict[str, int] = {}
        continuation = None
        while True:
            entries, continuation = self.read_listing_page(remote_path, continuation)
            result.update(entries)
            if continuation is None:
                return result

    def prefix_has_files(self, remote_path: str) -> bool:
        """Find a stored file while ignoring zero-byte S3 directory markers."""
        continuation = None
        while True:
            page, continuation = self.read_listing_page(remote_path, continuation)
            if any(size or not key.endswith("/") for key, size in page):
                return True
            if continuation is None:
                return False

    @abstractmethod
    def read_listing_page(
        self, remote_path: str, continuation: str | None = None
    ) -> tuple[list[tuple[str, int]], str | None]:
        """Read one recursive listing page; None starts and marks completion."""

    @abstractmethod
    def copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> None:
        """
        Copy object from another bucket of the same storage service on the server side.
        """
        pass

    @abstractmethod
    def try_copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> bool:
        """
        Try to copy object on the server side. Return False if the storage service rejected the request.
        """
        pass
