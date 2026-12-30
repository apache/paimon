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
import shutil
import threading
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlparse

import pyarrow.fs as pafs

from pypaimon.common.file_io import create_temp_path
from pypaimon.common.options import Options
from pypaimon.common.uri_reader import UriReaderFactory
from pypaimon.execution.python.file_io import PythonFileIO
from pypaimon.execution.python.filesystem.local import PaimonLocalFileSystem
from pypaimon.common.uri_utils import _file_uri_path, local_path  # noqa: F401 (legacy import)

# Escape only characters consumed by urlparse or unquote. Quoting the whole name
# would reject undecodable bytes in local filenames.
_FILE_URI_NAME_ESCAPES = str.maketrans({c: quote(c) for c in "%#?\t\r\n"})


class LocalFileIO(PythonFileIO):
    """
    Local file system implementation of FileIO.
    """

    RENAME_LOCK = threading.Lock()

    def __init__(self, path: str = None, catalog_options: Optional[Options] = None):
        self.logger = logging.getLogger(__name__)
        self.path = path
        self.properties = catalog_options or Options({})
        self.filesystem = PaimonLocalFileSystem()
        self.uri_reader_factory = UriReaderFactory(self.properties)

    @property
    def _is_plain_local(self):
        # Subclasses such as FuseLocalFileIO can translate paths.
        return type(self) is LocalFileIO

    def __reduce__(self):
        if type(self) is LocalFileIO:
            return LocalFileIO, (self.path, self.properties)
        return super().__reduce__()

    @staticmethod
    def create():
        return LocalFileIO()

    _to_file = staticmethod(local_path)

    def new_input_stream(self, path: str):
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking new_input_stream for {path}")

        file_path = self._to_file(path)
        if not file_path.exists():
            raise FileNotFoundError(f"File {path} does not exist")

        return open(file_path, 'rb')

    def new_output_stream(self, path: str):
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking new_output_stream for {path}")

        file_path = self._to_file(path)
        # Create parent directories if needed
        parent = file_path.parent
        if parent and not parent.exists():
            parent.mkdir(parents=True, exist_ok=True)

        return open(file_path, 'wb')

    def get_file_status(self, path: str):
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking get_file_status for {path}")

        file_path = self._to_file(path)
        if not file_path.exists():
            import getpass
            user = getpass.getuser()
            raise FileNotFoundError(
                f"File {path} does not exist or the user running "
                f"Paimon ('{user}') has insufficient permissions to access it."
            )

        class LocalFileStatus:
            def __init__(self, file_path: Path, original_path: str):
                stat_info = file_path.stat()
                self.path = file_path.absolute().as_posix()
                self.original_path = original_path
                self.base_name = os.path.basename(original_path)
                self.size = stat_info.st_size if file_path.is_file() else None
                self.type = (
                    pafs.FileType.Directory if file_path.is_dir()
                    else pafs.FileType.File if file_path.is_file()
                    else pafs.FileType.NotFound
                )
                self.mtime = stat_info.st_mtime
                self.mtime_ns = stat_info.st_mtime_ns

        return LocalFileStatus(file_path, path)

    def list_status(self, path: str):
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking list_status for {path}")

        file_path = self._to_file(path)
        results = []

        if not file_path.exists():
            return results

        if file_path.is_file():
            results.append(self.get_file_status(path))
        elif file_path.is_dir():
            for item in file_path.iterdir():
                try:
                    if path.startswith('file://'):
                        item_path = item.absolute().as_uri()
                    else:
                        item_path = str(item)
                    results.append(self.get_file_status(item_path))
                except FileNotFoundError:
                    # A child may disappear between listing and stat.
                    pass

        return results

    def exists(self, path: str) -> bool:
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking exists for {path}")

        file_path = self._to_file(path)
        return file_path.exists()

    def delete(self, path: str, recursive: bool = False) -> bool:
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking delete for {path}")

        file_path = self._to_file(path)

        if not file_path.exists():
            return False

        if file_path.is_file():
            file_path.unlink()
            return True
        elif file_path.is_dir():
            if not recursive:
                try:
                    items = list(file_path.iterdir())
                    if items:
                        raise OSError(f"Directory {path} is not empty")
                except PermissionError:
                    raise OSError(
                        f"Directory {path} does not exist or an I/O error occurred"
                    )
                file_path.rmdir()
            else:
                shutil.rmtree(file_path)
            return True

        return False

    def mkdirs(self, path: str) -> bool:
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking mkdirs for {path}")

        file_path = self._to_file(path)

        if file_path.is_dir():
            return True
        elif file_path.exists() and not file_path.is_dir():
            raise FileExistsError(f"Path exists but is not a directory: {path}")

        file_path.mkdir(parents=True, exist_ok=True)
        return True

    def rename(self, src: str, dst: str) -> bool:
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(f"Invoking rename for {src} to {dst}")

        src_file = self._to_file(src)
        dst_file = self._to_file(dst)

        dst_parent = dst_file.parent
        if dst_parent and not dst_parent.exists():
            dst_parent.mkdir(parents=True, exist_ok=True)

        try:
            with LocalFileIO.RENAME_LOCK:
                if dst_file.exists():
                    if dst_file.is_file():
                        return False
                    # Make it compatible with HadoopFileIO: if dst is an existing directory,
                    # dst=dst/srcFileName
                    dst_file = dst_file / src_file.name
                    if dst_file.exists():
                        return False

                # Perform atomic move
                src_file.rename(dst_file)
                return True
        except FileNotFoundError:
            return False
        except (PermissionError, OSError):
            return False

    def try_to_write_atomic(self, path: str, content: str) -> bool:
        file_path = self._to_file(path)
        if file_path.exists() and file_path.is_dir():
            return False

        parent = file_path.parent
        if parent and not parent.exists():
            parent.mkdir(parents=True, exist_ok=True)

        temp_path = Path(create_temp_path(str(file_path)))
        success = False
        try:
            with open(temp_path, 'w', encoding='utf-8') as f:
                f.write(content)
            success = self.rename(str(temp_path), path)
        finally:
            if not success and temp_path.exists():
                self.delete_quietly(str(temp_path))
        return success

    def copy_files(self, source_directory: str, target_directory: str, overwrite: bool = False):
        """Preserve literal filenames when copying local files to a file URI."""
        if (not self._is_plain_local or not isinstance(target_directory, str)
                or not target_directory.lower().startswith("file:")):
            return super().copy_files(source_directory, target_directory, overwrite)

        self._copy_files_to_uri(source_directory, target_directory, overwrite, self.copy_file)

    def _copy_files_to_uri(self, source_directory, target_directory, overwrite, copy_file):
        # Preserve the caller's single-file copy and overwrite behavior.
        directory = target_directory.partition("?")[0].partition("#")[0].rstrip("/")
        for status in self.list_status(source_directory):
            if status.type == pafs.FileType.File:
                # Keep the original URI spelling until the child is joined, including drive roots.
                name = status.path.rsplit("/", 1)[-1].translate(_FILE_URI_NAME_ESCAPES)
                copy_file(status.path, f"{directory}/{name}", overwrite)

    def copy_file(self, source_path: str, target_path: str, overwrite: bool = False):
        if not overwrite and self.exists(target_path):
            raise FileExistsError(f"Target file {target_path} already exists and overwrite=False")

        source_file = self._to_file(source_path)
        target_file = self._to_file(target_path)

        target_parent = target_file.parent
        if target_parent and not target_parent.exists():
            target_parent.mkdir(parents=True, exist_ok=True)

        shutil.copy2(source_file, target_file)

    def to_filesystem_path(self, path: str) -> str:
        file_path = self._to_file(path)
        result = str(file_path)
        parsed = urlparse(path)
        original_path = parsed.path if parsed.scheme else path
        if original_path.startswith('./') and not result.startswith('./'):
            result = './' + result
        return result

    @staticmethod
    def parse_location(location: str):
        uri = urlparse(location)
        if not uri.scheme:
            return "file", uri.netloc, os.path.abspath(location)
        elif uri.scheme == "file":
            return "file", uri.netloc, uri.path
        else:
            raise ValueError(f"LocalFileIO only supports file:// scheme, got {uri.scheme}")


class FuseLocalFileIO(LocalFileIO):
    """LocalFileIO that translates remote OSS paths to FUSE-mounted local paths.

    All file operations receive paths like:
        oss://clg-paimon-xxx/db-xxx/tbl-xxx/manifest/manifest-xxx
    This class replaces the path prefix with fuse_path so the actual
    I/O goes through the FUSE mount point.
    """

    def __init__(self, path: str, fuse_path: str,
                 catalog_options: Optional[Options] = None):
        super().__init__(path=fuse_path, catalog_options=catalog_options)
        self.path = path
        self.fuse_path = fuse_path

    def _to_file(self, path: str) -> Path:
        return super()._to_file(self._translate(path))

    def _translate(self, path: str) -> str:
        if path == self.path or path.startswith(self.path + "/"):
            return self.fuse_path + path[len(self.path):]
        return path
