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

"""Paths shared by table metadata readers. Each backend owns typed partition layout."""

from typing import Tuple

from pypaimon.table.bucket_mode import BucketMode
from pypaimon.utils.path import resolve_path, to_file_io_path


def _is_null_or_whitespace_only(value) -> bool:
    if value is None:
        return True
    s = str(value)
    # Character.isWhitespace, as used by Java StringUtils. Python isspace also
    # folds NBSP, NEL and other characters Java keeps in a partition name.
    return all(char in '\t\n\v\f\r\x1c\x1d\x1e\x1f \u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006'
               '\u2008\u2009\u200a\u2028\u2029\u205f\u3000' for char in s)


class TablePaths:
    MANIFEST_PATH = "manifest"
    INDEX_PATH = "index"
    STATISTICS_PATH = "statistics"
    BUCKET_PATH_PREFIX = "bucket-"

    def __init__(self, root, partition_keys, default_part_value, data_file_path_directory,
                 index_file_in_data_file_dir):
        self._root = root.rstrip('/')
        self.partition_keys = partition_keys
        self.default_part_value = default_part_value
        if data_file_path_directory == '':
            raise ValueError('data-file.path-directory must not be empty')
        self.data_file_path_directory = data_file_path_directory
        self.index_file_in_data_file_dir = index_file_in_data_file_dir
        self._global_index_path_factory = IndexPathFactory(self.index_path())

    def root(self) -> str:
        return self._root

    def manifest_path(self) -> str:
        return f"{self._root}/{self.MANIFEST_PATH}"

    def index_path(self) -> str:
        return f"{self._root}/{self.INDEX_PATH}"

    def statistics_path(self) -> str:
        return f"{self._root}/{self.STATISTICS_PATH}"

    def data_file_path(self) -> str:
        path = resolve_path(self._root, self.data_file_path_directory)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def relative_bucket_path(self, partition: Tuple, bucket: int, canonical_partition: bool = False) -> str:
        if canonical_partition:
            return self._canonical_relative_bucket_path(partition, bucket)
        parts = []
        for key, value in zip(self.partition_keys, partition):
            if _is_null_or_whitespace_only(value):
                value = self.default_part_value
            parts.append(f"{key}={value}")
        return self._relative_bucket_path(parts, bucket)

    def _canonical_relative_bucket_path(self, partition, bucket):
        raise NotImplementedError

    def _relative_bucket_path(self, parts, bucket):
        name = "postpone" if bucket == BucketMode.POSTPONE_BUCKET.value else str(bucket)
        relative = "/".join(parts + [self.BUCKET_PATH_PREFIX + name])
        # Legacy Python timestamp partitions contain literal colons. Prefix a
        # relative path so URI resolution cannot mistake the first field for a scheme.
        if ':' in relative.split('/', 1)[0]:
            relative = './' + relative
        if self.data_file_path_directory:
            return resolve_path(self.data_file_path_directory, relative)
        return relative

    def bucket_path(self, partition: Tuple, bucket: int, canonical_partition: bool = False) -> str:
        relative_path = self.relative_bucket_path(partition, bucket, canonical_partition)
        path = resolve_path(self._root, relative_path)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def global_index_path_factory(self) -> 'IndexPathFactory':
        return self._global_index_path_factory

    def bucket_index_path(self, partition: Tuple, bucket: int, index_file) -> str:
        """Resolve a bucket index using Java partition paths and explicit locations."""
        if index_file.external_path:
            return to_file_io_path(index_file.external_path)
        if not self.index_file_in_data_file_dir:
            return f"{self.index_path()}/{index_file.file_name}"
        return to_file_io_path(f"{self.bucket_path(partition, bucket, True)}/{index_file.file_name}")


class IndexPathFactory:
    def __init__(self, index_path: str):
        self._index_path = index_path

    def index_path(self) -> str:
        """Return the default table index directory."""
        return self._index_path

    def to_path(self, file_name: str) -> str:
        """Resolve an existing file whose metadata has no external path."""
        return f"{self._index_path}/{file_name}"
