# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import logging
import os
import uuid
from abc import ABC, abstractmethod
from typing import Dict, List, Optional

import pyarrow.fs as pafs

from pypaimon.common.options import Options

_LOG = logging.getLogger(__name__)


class LegacyOssDirectoryListingError(RuntimeError):
    """Raised when legacy PyArrow OSS cannot enumerate a directory."""


def _is_local_path(path):
    from urllib.parse import urlparse

    uri = urlparse(path)
    # urlparse treats a Windows drive letter as a URI scheme.
    return not uri.scheme or uri.scheme == "file" or (
        os.name == "nt" and len(uri.scheme) == 1 and not uri.netloc)


def supports_pread(stream) -> bool:
    """Check if the stream supports position-based reads (thread-safe I/O)."""
    if hasattr(stream, 'read_at'):
        return True
    if callable(getattr(os, 'pread', None)) and hasattr(stream, 'fileno'):
        try:
            stream.fileno()
            return True
        except Exception:
            pass
    return False


def pread(stream, length: int, offset: int) -> bytes:
    """Position-based read without changing the stream cursor. Thread-safe."""
    if hasattr(stream, 'read_at'):
        return stream.read_at(length, offset)
    return os.pread(stream.fileno(), length, offset)


_COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION = 2.0


def create_temp_path(path: str) -> str:
    """Create the hidden temporary path used for an atomic write."""
    separator = max(path.rfind('/'), path.rfind('\\'))
    return f"{path[:separator + 1]}.{path[separator + 1:]}.{uuid.uuid4()}.tmp"


def _coalesce_ranges(items, max_gap, max_span):
    """Group ``(idx, path, offset, length)`` (length >= 0) into merged spans:
    ``[(path, span_offset, span_length, [(idx, offset, length), ...])]``."""
    from collections import defaultdict
    by_path = defaultdict(list)
    for it in items:
        by_path[it[1]].append(it)
    spans = []
    for path, group in by_path.items():
        group.sort(key=lambda x: x[2])
        cur, start, end = [], None, None
        for idx, _, off, length in group:
            stop = off + length
            if cur and off - end <= max_gap and stop - start <= max_span:
                cur.append((idx, off, length))
                # An empty range needs no bytes, even if its offset is past EOF.
                if length:
                    end = max(end, stop)
            else:
                if cur:
                    spans.append((path, start, end - start, cur))
                cur, start, end = [(idx, off, length)], off, stop
        if cur:
            spans.append((path, start, end - start, cur))
    return spans


class FileIO(ABC):
    """
    File IO interface to read and write files.
    """

    @abstractmethod
    def new_input_stream(self, path: str):
        pass

    @abstractmethod
    def new_output_stream(self, path: str):
        pass

    @abstractmethod
    def get_file_status(self, path: str):
        pass

    @abstractmethod
    def list_status(self, path: str):
        pass

    @abstractmethod
    def exists(self, path: str) -> bool:
        pass

    def exists_batch(self, paths: List[str]) -> Dict[str, bool]:
        """Check existence of multiple paths, returning {path: bool}."""
        return {path: self.exists(path) for path in paths}

    @abstractmethod
    def delete(self, path: str, recursive: bool = False) -> bool:
        pass

    @abstractmethod
    def mkdirs(self, path: str) -> bool:
        pass

    @abstractmethod
    def rename(self, src: str, dst: str) -> bool:
        pass

    def delete_quietly(self, path: str):
        logger = logging.getLogger(__name__)
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(f"Ready to delete {path}")

        try:
            if not self.delete(path, False) and self.exists(path):
                logger.warning(f"Failed to delete file {path}")
        except Exception:
            logger.warning(f"Exception occurs when deleting file {path}", exc_info=True)

    def delete_files_quietly(self, files: List[str]):
        for file_path in files:
            self.delete_quietly(file_path)

    def delete_directory_quietly(self, directory: str):
        logger = logging.getLogger(__name__)
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(f"Ready to delete {directory}")

        try:
            if not self.delete(directory, True) and self.exists(directory):
                logger.warning(f"Failed to delete directory {directory}")
        except Exception:
            logger.warning(f"Exception occurs when deleting directory {directory}", exc_info=True)

    def get_file_size(self, path: str) -> int:
        file_info = self.get_file_status(path)
        if file_info.size is None:
            raise ValueError(f"File size not available for {path}")
        return file_info.size

    def is_dir(self, path: str) -> bool:
        file_info = self.get_file_status(path)
        return file_info.type == pafs.FileType.Directory

    def check_or_mkdirs(self, path: str):
        if self.exists(path):
            if not self.is_dir(path):
                raise ValueError(f"The path '{path}' should be a directory.")
        else:
            self.mkdirs(path)

    def read_file_range(self, path, offset, length):
        """Read a byte range. Thread-safe. ``length < 0`` = read to EOF (pread
        can't express that, so seek + read)."""
        stream = self.new_input_stream(path)
        try:
            if length >= 0 and supports_pread(stream):
                return pread(stream, length, offset)
            stream.seek(offset)
            return stream.read() if length < 0 else stream.read(length)
        finally:
            stream.close()

    def read_ranges_coalesced(self, ranges, parallelism, *, _session=None):
        """Read ranges in input order, returning bytes for each non-null range."""
        raise NotImplementedError

    def read_ranges_coalesced_views(self, ranges, parallelism, *,
                                    max_retained_amplification=_COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION):
        """Read ranges as buffer views."""
        raise NotImplementedError

    def read_blobs_concurrent(self, blobs, parallelism, *, _session=None):
        raise NotImplementedError

    def read_file_utf8(self, path: str) -> str:
        with self.new_input_stream(path) as input_stream:
            return input_stream.read().decode('utf-8')

    def try_to_write_atomic(self, path: str, content: str) -> bool:
        raise NotImplementedError

    def write_file(self, path: str, content: str, overwrite: bool = False):
        if not overwrite and self.exists(path):
            raise FileExistsError(f"File {path} already exists and overwrite=False")

        with self.new_output_stream(path) as output_stream:
            output_stream.write(content.encode('utf-8'))

    def overwrite_file_utf8(self, path: str, content: str):
        with self.new_output_stream(path) as output_stream:
            output_stream.write(content.encode('utf-8'))

    def copy_file(self, source_path: str, target_path: str, overwrite: bool = False):
        raise NotImplementedError

    def copy_files(self, source_directory: str, target_directory: str, overwrite: bool = False):
        file_infos = self.list_status(source_directory)
        for file_info in file_infos:
            if file_info.type == pafs.FileType.File:
                source_file = file_info.path
                file_name = source_file.split('/')[-1]
                target_file = f"{target_directory.rstrip('/')}/{file_name}" if target_directory else file_name
                self.copy_file(source_file, target_file, overwrite)

    def create_blob_presigned_url(self, table_root, descriptor, validity, *, endpoint=None) -> str:
        """Create a temporary URL for a descriptor-backed BLOB.

        File systems which support presigning override this method. ``table_root``
        identifies the table which owns ``descriptor`` and ``validity`` is a
        :class:`datetime.timedelta` containing positive whole seconds.
        The optional endpoint overrides only the signed GET address.
        """
        raise NotImplementedError(
            "{} does not support creating blob presigned URLs.".format(
                type(self).__name__))

    def create_temporary_presigned_blob(self, table_root, descriptor, validity, *,
                                        header=b"", content_type="application/octet-stream",
                                        staging_prefix=None, endpoint=None):
        """Return a private copy with a GET URL. Call close() to remove the copy.

        The optional header precedes the descriptor range. For OSS it forms
        the first multipart part and must meet the minimum size if data follows.
        The optional endpoint overrides only the signed GET address.
        """
        raise NotImplementedError(
            "{} does not support temporary presigned blobs.".format(type(self).__name__))

    def read_overwritten_file_utf8(self, path: str) -> Optional[str]:
        retry_number = 0
        exception = None
        while retry_number < 5:
            try:
                return self.read_file_utf8(path)
            except FileNotFoundError:
                return None
            except Exception as e:
                if not self.exists(path):
                    return None

                if (str(type(e).__name__).endswith("RemoteFileChangedException") or
                        (str(e) and "Blocklist for" in str(e) and "has changed" in str(e))):
                    exception = e
                    retry_number += 1
                else:
                    raise e

        if exception:
            if isinstance(exception, Exception):
                raise exception
            else:
                raise RuntimeError(exception)

        return None

    def to_filesystem_path(self, path: str) -> str:
        return path

    def parse_location(self, location: str):
        import os
        from urllib.parse import urlparse

        uri = urlparse(location)
        if not uri.scheme:
            return "file", uri.netloc, os.path.abspath(location)
        elif uri.scheme in ("hdfs", "viewfs"):
            return uri.scheme, uri.netloc, uri.path
        else:
            return uri.scheme, uri.netloc, f"{uri.netloc}{uri.path}"

    def close(self):
        pass

    @staticmethod
    def get(path: str, catalog_options: Optional[Options] = None) -> 'FileIO':
        """
        Returns a FileIO instance for accessing the file system identified by the given path.
        - LocalFileIO for local file system (file://, no scheme, or Windows drive paths)
        - HdfsNativeFileIO for HDFS/ViewFS (default; pure protocol client, no Hadoop install)
        - OssFileIO for OSS (oss://)
        - PyArrowFileIO for other remote file systems (s3://, gs://, ...),
          and for HDFS when explicitly requested via hdfs.client.impl=pyarrow
        """
        from pypaimon.execution.python.filesystem.factory import create_file_io
        return create_file_io(path, catalog_options)
