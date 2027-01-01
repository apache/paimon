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

"""Typed partition formatting and physical file paths for Python execution."""

from pathlib import Path
from typing import Tuple

from pypaimon.execution.python.utils.string_utils import is_null_or_whitespace_only, render_object, render_value
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.utils import path_options
from pypaimon.utils.path import resolve_path, to_file_io_path


def manifest_data_file_path(paths, entry) -> str:
    """Display a manifest entry's logical path before filesystem URI conversions."""
    if entry.file.external_path is not None:
        return entry.file.external_path
    relative = paths.relative_bucket_path(tuple(entry.partition.values), entry.bucket)
    bucket = resolve_path(paths.root(), relative)
    return bucket.rstrip('/') + '/' + entry.file.file_name


def _escape_partition_component(value: str) -> str:
    # Java PartitionPathUtils.CHAR_TO_ESCAPE (spaces and Unicode stay as-is).
    escape_chars = "\"#%'*/:=?\\{}[]^"
    return ''.join('%{:02X}'.format(ord(char))
                   if ord(char) < 32 or ord(char) == 127 or char in escape_chars else char
                   for char in value)


class PythonTablePaths:
    def __init__(self, table):
        self._root = str(table.table_path).rstrip('/')
        self.data_file_path_directory = table.options.get(path_options.DATA_FILE_PATH_DIRECTORY)
        if self.data_file_path_directory == '':
            raise ValueError('data-file.path-directory must not be empty')
        self.index_file_in_data_file_dir = table.options.get(path_options.INDEX_FILE_IN_DATA_FILE_DIR)
        self._table = table
        self.partition_fields = table.partition_keys_fields
        self.default_part_value = table.options.get(path_options.PARTITION_DEFAULT_NAME)
        self.legacy_partition_name = table.options.get(path_options.PARTITION_GENERATE_LEGACY_NAME)

    def root(self) -> str:
        return self._root

    def manifest_path(self) -> str:
        return f"{self._root}/manifest"

    def index_path(self) -> str:
        return f"{self._root}/index"

    def statistics_path(self) -> str:
        return f"{self._root}/statistics"

    def data_file_path(self) -> str:
        path = resolve_path(self._root, self.data_file_path_directory)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def index_file_path(self, index_file) -> str:
        return index_file.external_path or f"{self.index_path()}/{index_file.file_name}"

    def bucket_index_directory(self, partition: Tuple, bucket: int) -> str:
        if self.index_file_in_data_file_dir:
            return to_file_io_path(self.bucket_path(partition, bucket))
        return self.index_path()

    def bucket_index_path(self, partition: Tuple, bucket: int, index_file) -> str:
        if not self.index_file_in_data_file_dir:
            return self.index_file_path(index_file)
        if index_file.external_path:
            return to_file_io_path(index_file.external_path)
        directory = self.bucket_index_directory(partition, bucket)
        return to_file_io_path(f"{directory}/{index_file.file_name}")

    def partition_spec(self, partition: Tuple) -> dict:
        """Compute the unescaped partition names used in metadata and commit statistics."""
        if len(partition) != len(self.partition_fields):
            raise ValueError("partition arity does not match partition fields")
        render = render_object if self.legacy_partition_name else render_value
        spec = {}
        for field, value in zip(self.partition_fields, partition):
            text = None if value is None else render(value, field.type)
            spec[field.name] = self.default_part_value if is_null_or_whitespace_only(text) else text
        return spec

    def partition_path_components(self, partition):
        return ['{}={}'.format(_escape_partition_component(key), _escape_partition_component(value))
                for key, value in self.partition_spec(partition).items()]

    def relative_bucket_path(self, partition: Tuple, bucket: int) -> str:
        name = "postpone" if bucket == BucketMode.POSTPONE_BUCKET.value else str(bucket)
        relative = "/".join(self.partition_path_components(partition) + ["bucket-" + name])
        if self.data_file_path_directory:
            return resolve_path(self.data_file_path_directory, relative)
        return relative

    def bucket_path(self, partition: Tuple, bucket: int) -> str:
        path = resolve_path(self._root, self.relative_bucket_path(partition, bucket))
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def physical_data_file_path(self, partition, bucket: int, file_name: str) -> str:
        """Locate a file in Java's escaped partition directory."""
        bucket_path = self.bucket_path(tuple(partition), bucket)
        path = f"{bucket_path.rstrip('/')}/{file_name}"
        data_root = self.data_file_path()
        root = resolve_path(data_root, '.').rstrip('/')
        if not root.startswith('file:') or not path.startswith(root + '/'):
            return path
        relative_path = path[len(root) + 1:]
        if any(char in path for char in '%?#'):
            # Resolve the original URI through the table's FileIO to honor FUSE mounts.
            # Append the literal suffix afterwards so URI parsing cannot decode %2F
            # or truncate a file name at '?' or '#'.
            return str(Path(self._table.file_io.to_filesystem_path(data_root)) / relative_path)
        return path
