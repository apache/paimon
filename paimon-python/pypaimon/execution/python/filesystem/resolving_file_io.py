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

from collections import defaultdict
from shutil import SameFileError
from typing import Dict, List
from urllib.parse import urlparse

from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions
from pypaimon.common.uri_reader import UriReaderFactory
from pypaimon.common.uri_utils import local_path
from pypaimon.execution.python.file_io import PythonFileIO


class ResolvingFileIO(PythonFileIO):
    """A FileIO that dynamically selects the appropriate FileIO based on the
    URI scheme of the given path. Caches FileIO instances by (scheme, authority)
    to avoid repeated creation.

    This is the Python equivalent of Java's ``ResolvingFileIO``.
    """

    def __init__(self, catalog_options: Options):
        opts_map = dict(catalog_options.to_map())
        opts_map.pop(CatalogOptions.RESOLVING_FILE_IO_ENABLED.key(), None)
        self._options = Options(opts_map)
        self._fileio_cache: Dict[tuple, FileIO] = {}
        self.uri_reader_factory = UriReaderFactory(self._options)

    def _cache_key(self, path: str) -> tuple:
        uri = urlparse(path)
        return (uri.scheme or 'file', uri.netloc or '')

    def _get_fileio(self, path: str) -> FileIO:
        cache_key = self._cache_key(path)
        fileio = self._fileio_cache.get(cache_key)
        if fileio is None:
            created = FileIO.get(path, self._options)
            fileio = self._fileio_cache.setdefault(cache_key, created)
            if fileio is not created:
                created.close()
        return fileio

    @property
    def properties(self):
        return self._options

    def is_object_store(self) -> bool:
        """Check if the warehouse path points to an object store (not local or HDFS)."""
        warehouse = self._options.to_map().get(CatalogOptions.WAREHOUSE.key())
        if not warehouse:
            return False
        uri = urlparse(warehouse)
        scheme = (uri.scheme or '').lower()
        return scheme != '' and scheme != 'file' and scheme != 'hdfs'

    def new_input_stream(self, path: str):
        return self._get_fileio(path).new_input_stream(path)

    def new_output_stream(self, path: str):
        return self._get_fileio(path).new_output_stream(path)

    def get_file_status(self, path: str):
        return self._get_fileio(path).get_file_status(path)

    def list_status(self, path: str):
        return self._get_fileio(path).list_status(path)

    def copy_files(self, source_directory: str, target_directory: str, overwrite: bool = False):
        if not self._try_copy_local_files_to_uri(source_directory, target_directory, overwrite, self.copy_file):
            return super().copy_files(source_directory, target_directory, overwrite)

    def _try_copy_local_files_to_uri(self, source_directory, target_directory, overwrite, copy_file) -> bool:
        if not isinstance(target_directory, str) or not target_directory.lower().startswith("file:"):
            return False

        from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
        source = self._get_fileio(source_directory)
        if not isinstance(source, LocalFileIO) or not source._is_plain_local:
            return False

        def copy_child(src, dst, overwrite):
            target = local_path(dst)
            # A path containing ".." may only refer to an existing file after mkdir.
            if not target.parent.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
            # Opening the output stream would truncate the input before it is read.
            if overwrite:
                try:
                    if target.samefile(src):
                        raise SameFileError(f"{src!r} and {dst!r} are the same file")
                except FileNotFoundError:
                    pass
            copy_file(src, dst, overwrite)

        source._copy_files_to_uri(source_directory, target_directory, overwrite, copy_child)
        return True

    def exists(self, path: str) -> bool:
        return self._get_fileio(path).exists(path)

    def exists_batch(self, paths: List[str]) -> Dict[str, bool]:
        groups: Dict[tuple, List[str]] = defaultdict(list)
        for path in paths:
            groups[self._cache_key(path)].append(path)
        result = {}
        for key, group_paths in groups.items():
            fio = self._get_fileio(group_paths[0])
            result.update(fio.exists_batch(group_paths))
        return result

    def delete(self, path: str, recursive: bool = False) -> bool:
        return self._get_fileio(path).delete(path, recursive)

    def mkdirs(self, path: str) -> bool:
        return self._get_fileio(path).mkdirs(path)

    def rename(self, src: str, dst: str) -> bool:
        return self._get_fileio(src).rename(src, dst)

    def try_to_write_atomic(self, path: str, content: str) -> bool:
        return self._get_fileio(path).try_to_write_atomic(path, content)

    def create_blob_presigned_url(self, table_root, descriptor, validity, *, endpoint=None) -> str:
        return self._get_fileio(descriptor.uri).create_blob_presigned_url(
            table_root, descriptor, validity, endpoint=endpoint)

    def create_temporary_presigned_blob(self, table_root, descriptor, validity, **options):
        uri = descriptor.uri
        resolve = options.get("cleanup_file_io")
        if resolve is not None:
            # Refreshed REST credentials yield a new resolver with its own delegates.
            options["cleanup_file_io"] = lambda: resolve()._get_fileio(uri)
        return self._get_fileio(uri).create_temporary_presigned_blob(
            table_root, descriptor, validity, **options)

    def get_file_size(self, path: str) -> int:
        return self._get_fileio(path).get_file_size(path)

    def is_dir(self, path: str) -> bool:
        return self._get_fileio(path).is_dir(path)

    def to_filesystem_path(self, path: str) -> str:
        return self._get_fileio(path).to_filesystem_path(path)

    def write_parquet(self, path: str, data, compression: str = 'zstd',
                      zstd_level: int = 1, **kwargs):
        return self._get_fileio(path).write_parquet(path, data, compression,
                                                    zstd_level, **kwargs)

    def write_orc(self, path: str, data, compression: str = 'zstd',
                  zstd_level: int = 1, **kwargs):
        return self._get_fileio(path).write_orc(path, data, compression,
                                                zstd_level, **kwargs)

    def write_avro(self, path: str, data, avro_schema=None,
                   compression: str = 'zstd', zstd_level: int = 1, **kwargs):
        return self._get_fileio(path).write_avro(path, data, avro_schema,
                                                 compression, zstd_level, **kwargs)

    def write_mosaic(self, path: str, data, **kwargs):
        return self._get_fileio(path).write_mosaic(path, data, **kwargs)

    def close(self):
        first_error = None
        try:
            self.uri_reader_factory.close()
        except Exception as error:
            first_error = error
        for fileio in self._fileio_cache.values():
            try:
                fileio.close()
            except Exception as error:
                if first_error is None:
                    first_error = error
        self._fileio_cache.clear()
        if first_error is not None:
            raise first_error
