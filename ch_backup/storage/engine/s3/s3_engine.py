"""
S3 storage engine.
"""

import base64
import os
import time
from tempfile import TemporaryFile
from typing import Sequence

import requests
from botocore.exceptions import ClientError, IncompleteReadError

from ch_backup import logging
from ch_backup.exceptions import StorageError
from ch_backup.storage.engine.base import PipeLineCompatibleStorageEngine
from ch_backup.storage.engine.s3.s3_client_factory import (
    S3ClientCachedFactory,
    S3ClientFactory,
)
from ch_backup.storage.engine.s3.s3_config import build_transfer_config
from ch_backup.storage.engine.s3.s3_multipart_uploader import S3MultipartUploader
from ch_backup.storage.engine.s3.s3_retry import (
    RetryExponential,
    S3RetryingError,
    S3RetryMeta,
    S3RetryPolicy,
    is_retryable_s3_error,
    resolve_s3_failure_limits,
    resolve_s3_retry_config,
)
from ch_backup.type_hints.boto3.s3 import S3Client


class S3StorageEngine(PipeLineCompatibleStorageEngine, metaclass=S3RetryMeta):
    """
    Engine for S3-compatible storage services.
    """

    DEFAULT_DOWNLOAD_PART_LEN = 128 * 1024 * 1024

    def __init__(
        self,
        config: dict,
        retry_policy: S3RetryPolicy | None = None,
        *,
        client_factory: S3ClientCachedFactory | None = None,
    ) -> None:
        max_attempts, max_interval = resolve_s3_retry_config(config, retry_policy)
        failure_limits = resolve_s3_failure_limits(config, retry_policy)
        self._transfer_config = build_transfer_config(config)
        self._s3_client_factory = client_factory or S3ClientCachedFactory(
            S3ClientFactory(config),
            client_ttl=config["client_ttl"],
        )
        self._s3_bucket_name = config["credentials"]["bucket"]

        self._multipart_uploader = S3MultipartUploader(
            self._s3_bucket_name, self._s3_client_factory
        )
        self._multipart_downloads: dict = {}

        if config.get("disable_ssl_warnings"):
            requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]

        self._bulk_delete_enabled = config.get("bulk_delete_enabled", True)

        self._retry = RetryExponential(
            S3RetryingError,
            max_attempts=max_attempts,
            max_interval=max_interval,
            failure_limits=failure_limits,
        )

    @property
    def _s3_client(self) -> S3Client:
        return self._s3_client_factory.create_s3_client()

    def upload_file(self, local_path: str, remote_path: str) -> str:
        remote_path = remote_path.lstrip("/")
        with open(local_path, "rb") as data:
            self._s3_client.upload_fileobj(
                data, self._s3_bucket_name, remote_path, Config=self._transfer_config
            )
        return remote_path

    def upload_data(self, data: bytes, remote_path: str) -> str:
        remote_path = remote_path.lstrip("/")
        self._s3_client.put_object(
            Body=data, Bucket=self._s3_bucket_name, Key=remote_path
        )
        return remote_path

    def download_file(self, remote_path: str, local_path: str) -> None:
        remote_path = remote_path.lstrip("/")
        self._s3_client.download_file(
            self._s3_bucket_name, remote_path, local_path, Config=self._transfer_config
        )

    def download_data(self, remote_path):
        remote_path = remote_path.lstrip("/")
        with TemporaryFile() as fileobj:
            self._s3_client.download_fileobj(
                self._s3_bucket_name, remote_path, fileobj, Config=self._transfer_config
            )
            fileobj.seek(0)
            data = fileobj.read()
        return data

    def delete_file(self, remote_path: str) -> None:
        remote_path = remote_path.lstrip("/")
        try:
            self._s3_client.delete_object(Bucket=self._s3_bucket_name, Key=remote_path)
        except ClientError as e:
            # delete_object should return success if no such object
            # https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
            # but GCP returns error in this case
            # https://cloud.google.com/storage/docs/xml-api/delete-object
            if e.response["Error"]["Code"] == "NoSuchKey":
                return
            raise

    def delete_files(self, remote_paths: Sequence[str]) -> None:
        """
        Delete multiple files from S3
        """

        def delete_by_one(remote_paths: Sequence[str]) -> None:
            for remote_path in remote_paths:
                self.delete_file(remote_path)

        if not self._bulk_delete_enabled:
            delete_by_one(remote_paths)
            return

        # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.Client.delete_objects
        try:
            objects_to_delete: list = [
                {"Key": path.lstrip("/")} for path in remote_paths
            ]
            response = self._s3_client.delete_objects(
                Bucket=self._s3_bucket_name, Delete={"Objects": objects_to_delete}
            )
            errors = [
                error
                for error in response.get("Errors", [])
                if error.get("Code") not in ("NoSuchKey", "NoSuchVersion", "404")
            ]
            if errors:
                raise StorageError(f"Failed to delete S3 objects: {errors}")
        except ClientError as e:
            if "MalformedXML" not in repr(e):
                raise
            delete_by_one(remote_paths)

    def list_dir(
        self, remote_path: str, recursive: bool = False, absolute: bool = False
    ) -> Sequence[str]:
        remote_path = remote_path.strip("/") + "/"
        contents = []
        paginator = self._s3_client.get_paginator("list_objects")
        list_object_kwargs = dict(Bucket=self._s3_bucket_name, Prefix=remote_path)
        if not recursive:
            list_object_kwargs["Delimiter"] = "/"

        for page in paginator.paginate(**list_object_kwargs):
            common_prefixes = page.get("CommonPrefixes")
            if common_prefixes is not None:
                for dir_prefix in common_prefixes:
                    if absolute:
                        dir_path = dir_prefix["Prefix"]
                    else:
                        dir_path = os.path.relpath(dir_prefix["Prefix"], remote_path)

                    contents.append(dir_path)

            page_contents = page.get("Contents")
            if page_contents is not None:
                for file_key in page_contents:
                    if absolute:
                        file_path = file_key["Key"]
                    else:
                        file_path = os.path.relpath(file_key["Key"], remote_path)

                    contents.append(file_path)

        return contents

    def read_listing_page(
        self, remote_path: str, continuation: str | None = None
    ) -> tuple[list[tuple[str, int]], str | None]:
        """Read one page with request-level retries and reject invalid continuation."""
        prefix = remote_path.strip("/") + "/"
        if continuation is not None and (
            not continuation.startswith(prefix) or continuation < prefix
        ):
            raise ValueError("Invalid S3 listing continuation")
        page = self._s3_client.list_objects(
            Bucket=self._s3_bucket_name, Prefix=prefix, Marker=continuation or ""
        )
        entries = [(item["Key"], item["Size"]) for item in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            return entries, None
        marker = page.get("NextMarker") or (entries[-1][0] if entries else None)
        if (
            not marker
            or not marker.startswith(prefix)
            or (continuation is not None and marker <= continuation)
        ):
            raise ValueError("S3 listing did not advance its marker")
        return entries, marker

    def copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> None:
        """
        Copy object from the bucket of the same S3 service on the server side.
        """
        self._copy_object(source_bucket, source_path, remote_path)

    def try_copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> bool:
        """
        Try server-side copy, retrying temporary errors. Return False on permanent rejection.
        """
        try:
            self._copy_object(source_bucket, source_path, remote_path)
            return True
        except ClientError as e:
            if is_retryable_s3_error(e):
                raise
            logging.warning(
                "Server-side copy of '{}' from bucket '{}' failed: {}",
                source_path,
                source_bucket,
                e,
            )
            return False

    def _copy_object(
        self, source_bucket: str, source_path: str, remote_path: str
    ) -> None:
        # Managed copy uses UploadPartCopy for large objects.
        self._s3_client.copy(
            CopySource={"Bucket": source_bucket, "Key": source_path.lstrip("/")},
            Bucket=self._s3_bucket_name,
            Key=remote_path.lstrip("/"),
            Config=self._transfer_config,
        )

    def path_exists(self, remote_path: str, is_dir: bool = False) -> bool:
        """
        Check if remote path exists.
        """
        if is_dir:
            return self._directory_exists(remote_path)
        try:
            self._s3_client.head_object(Bucket=self._s3_bucket_name, Key=remote_path)
            return True
        except ClientError as ce:
            code = ce.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code == 404:
                return False
            raise ce

    def _directory_exists(self, remote_path: str) -> bool:
        """
        Check if remote directory exists.
        """
        remote_path = remote_path.rstrip("/")
        resp = self._s3_client.list_objects(
            Bucket=self._s3_bucket_name, Prefix=remote_path, Delimiter="/"
        )
        # CommonPrefixes contains all (if there are any) keys between
        # Prefix and the next occurrence of the string specified by the delimiter.
        # If there are more than 1000 keys which satisfy given Prefix this may not work,
        # but there should be almost never more than one such key in our cases.
        # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3/client/list_objects.html
        for prefix in resp.get("CommonPrefixes", []):
            if prefix["Prefix"].rstrip("/") == remote_path:
                return True
        return False

    def create_multipart_upload(self, remote_path: str) -> str:
        return self._multipart_uploader.create_multipart_upload(remote_path)

    def upload_part(
        self,
        data: bytes,
        remote_path: str,
        upload_id: str,
        part_num: int | None = None,
    ) -> None:
        self._multipart_uploader.upload_part(
            data, remote_path, upload_id, part_num=part_num
        )

    def complete_multipart_upload(self, remote_path: str, upload_id: str) -> None:
        self._multipart_uploader.complete_multipart_upload(remote_path, upload_id)

    def create_multipart_download(self, remote_path: str) -> str:
        remote_path = remote_path.lstrip("/")

        resp = self._s3_client.head_object(Bucket=self._s3_bucket_name, Key=remote_path)
        download_id = f"{remote_path}_{time.time()}"
        self._multipart_downloads[download_id] = {
            "path": remote_path,
            "range_start": 0,
            "total_size": resp["ContentLength"],
            "etag": resp["ETag"],
        }

        return download_id

    def download_part(
        self, download_id: str, part_len: int = None, *, range_len: int | None = None
    ) -> bytes | None:
        """Read a complete range or a bounded chunk of a persistent response."""
        if not part_len:
            part_len = self.DEFAULT_DOWNLOAD_PART_LEN
        if range_len is not None:
            if part_len < 1 or range_len < 1:
                raise ValueError("Download chunk and range sizes must be positive")
            return self._download_stream_chunk(download_id, part_len, range_len)

        download = self._multipart_downloads[download_id]

        if download["range_start"] >= download["total_size"]:
            return None

        range_start = download["range_start"]
        range_end = min(range_start + part_len, download["total_size"]) - 1
        part = self._s3_client.get_object(
            Bucket=self._s3_bucket_name,
            Key=download["path"],
            Range=f"bytes={range_start}-{range_end}",
        )

        # Detect concurrent object overwrite by comparing ETag.
        part_etag = part.get("ETag")
        if part_etag and part_etag != download["etag"]:
            if range_start == 0:
                # No data delivered yet — the object was overwritten before we
                # started reading.  Update metadata and continue with the new
                # version so the caller gets a consistent response.
                logging.warning(
                    "Object '{}' was overwritten before download started "
                    "(old ETag: {}, new ETag: {}), restarting with new version",
                    download["path"],
                    download["etag"],
                    part_etag,
                )
                # ContentRange format: "bytes <start>-<end>/<total>"
                content_range = part.get("ContentRange", "")
                if content_range:
                    download["total_size"] = int(content_range.rsplit("/", 1)[1])
                download["etag"] = part_etag
            else:
                # Already delivered chunks of the old version — the data stream
                # is now inconsistent.
                raise StorageError(
                    f"Object '{download['path']}' was overwritten during download "
                    f"after {range_start} bytes (old ETag: {download['etag']}, "
                    f"new ETag: {part_etag})"
                )

        buffer = part["Body"].read()
        download["range_start"] += len(buffer)
        return buffer if buffer else None

    def _download_stream_chunk(
        self, download_id: str, chunk_size: int, range_size: int
    ) -> bytes | None:
        """Resume failed reads from the first byte not yet returned to the caller."""
        download = self._multipart_downloads[download_id]
        start = download["range_start"]
        if start >= download["total_size"]:
            return None
        try:
            if "body" not in download:
                end = min(start + range_size, download["total_size"])
                response = self._s3_client.get_object(
                    Bucket=self._s3_bucket_name,
                    Key=download["path"],
                    Range=f"bytes={start}-{end - 1}",
                    IfMatch=download["etag"],
                )
                download["body"] = response["Body"]
                if (
                    response.get("ETag") != download["etag"]
                    or response.get("ContentRange")
                    != f"bytes {start}-{end - 1}/{download['total_size']}"
                    or response.get("ContentLength") != end - start
                ):
                    raise StorageError(
                        "S3 download response does not match the requested object range"
                    )
                download["range_end"] = end
            size = min(chunk_size, download["range_end"] - start)
            data = download["body"].read(size)
            if not data:
                raise IncompleteReadError(actual_bytes=0, expected_bytes=size)
            if len(data) > size:
                raise StorageError(
                    "S3 download response exceeded the requested chunk size"
                )
            next_start = start + len(data)
            if next_start == download["range_end"]:
                self._close_download_body(download)
        except BaseException:
            self._close_download_body(download)
            raise
        download["range_start"] = next_start
        return data

    @staticmethod
    def _close_download_body(download: dict) -> None:
        """Release the current response before retry, cancellation or completion."""
        body = download.pop("body", None)
        if body is not None:
            body.close()

    def complete_multipart_download(self, download_id):
        """Close an unfinished response and remove its download state."""
        self._close_download_body(self._multipart_downloads.pop(download_id))

    def get_object_size(self, remote_path: str) -> int:
        """
        Returns remote object size in bytes.
        """
        return self._s3_client.head_object(
            Bucket=self._s3_bucket_name, Key=remote_path
        )["ContentLength"]

    def get_full_sha256(self, remote_path: str, expected_size: int) -> bytes | None:
        """Read a full-object SHA-256; older SDKs expose its type only in HTTP headers."""
        head = self._s3_client.head_object(
            Bucket=self._s3_bucket_name, Key=remote_path, ChecksumMode="ENABLED"
        )
        headers = head["ResponseMetadata"]["HTTPHeaders"]
        if (
            head["ContentLength"] != expected_size
            or headers.get("x-amz-checksum-type") != "FULL_OBJECT"
        ):
            return None
        try:
            raw = base64.b64decode(head.get("ChecksumSHA256") or "", validate=True)
        except ValueError:
            return None
        return raw if len(raw) == 32 else None

    def get_client(self):
        """
        Return S3 raw client.
        """
        return self._s3_client
