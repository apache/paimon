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

"""Select locations for new data and index files written by Python."""

import ctypes
import random
import struct
from abc import ABC, abstractmethod
from itertools import accumulate
from typing import List, Tuple
from urllib.parse import urlparse

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.common.table_options import ExternalPathStrategy
from pypaimon.utils.path import resolve_path, to_file_io_path


def external_data_paths(options) -> List[str]:
    """Select the configured roots eligible for data file writes."""
    paths = py_options.data_file_external_paths(options)
    if not paths:
        return []
    strategy = options.get(py_options.DATA_FILE_EXTERNAL_PATHS_STRATEGY)
    if strategy == ExternalPathStrategy.NONE:
        return []

    specific_fs = None
    if strategy == ExternalPathStrategy.SPECIFIC_FS:
        specific_fs = options.get(py_options.DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS)
        if not specific_fs:
            raise ValueError("data-file.external-paths.specific-fs must be set when strategy is specific-fs")

    roots = []
    for path in paths:
        scheme = urlparse(path).scheme
        if not scheme:
            raise ValueError(f"External path must have a scheme (e.g., oss://, s3://, file://): {path}")
        if not specific_fs or scheme.lower() == specific_fs.lower():
            roots.append(path)
    if not roots:
        raise ValueError("No valid external paths found after filtering")
    return roots


class ExternalPathProvider(ABC):
    """Provider for external data paths."""

    @abstractmethod
    def get_next_external_data_path(self, file_name: str) -> str:
        """Choose the external path for one new file."""

    @staticmethod
    def for_bucket(table, partition: Tuple, bucket: int):
        options = table.options
        paths = external_data_paths(options)
        if not paths:
            return None
        relative = table.path_factory().relative_bucket_path(partition, bucket, canonical_partition=True)
        return ExternalPathProvider.create(
            options.get(py_options.DATA_FILE_EXTERNAL_PATHS_STRATEGY), paths, relative,
            py_options.data_file_external_paths_weights(options))

    @staticmethod
    def create(strategy, external_table_paths, relative_bucket_path="", weights=None):
        if strategy is None or strategy == ExternalPathStrategy.NONE:
            return None
        strategy = ExternalPathStrategy(strategy)
        if strategy == ExternalPathStrategy.ENTROPY_INJECT:
            return EntropyInjectExternalPathProvider(external_table_paths, relative_bucket_path)
        if strategy == ExternalPathStrategy.WEIGHTED and len(external_table_paths) > 1 and weights:
            return WeightedExternalPathProvider(external_table_paths, relative_bucket_path, weights)
        # SPECIFIC_FS has already filtered the roots. Weights are optional.
        return RoundRobinExternalPathProvider(external_table_paths, relative_bucket_path)


def _data_path(root: str, relative_bucket_path: str, file_name: str) -> str:
    if not relative_bucket_path:
        return f"{root.rstrip('/')}/{file_name}"
    return to_file_io_path(resolve_path(resolve_path(root, relative_bucket_path), file_name))


class RoundRobinExternalPathProvider(ExternalPathProvider):
    """Rotate through the available roots, starting at a random position."""

    def __init__(self, external_table_paths, relative_bucket_path="", *, start=None):
        if not external_table_paths:
            raise ValueError("external_table_paths must not be empty")
        self._external_table_paths = external_table_paths
        self._relative_bucket_path = relative_bucket_path
        self._position = random.randrange(len(external_table_paths)) if start is None else start

    def next_root(self) -> str:
        self._position = (self._position + 1) % len(self._external_table_paths)
        return self._external_table_paths[self._position]

    def get_next_external_data_path(self, file_name: str) -> str:
        return _data_path(self.next_root(), self._relative_bucket_path, file_name)


class EntropyInjectExternalPathProvider(RoundRobinExternalPathProvider):
    """Use Java's deterministic rotation and hashed subdirectories."""

    def __init__(self, external_table_paths, relative_bucket_path=""):
        super().__init__(external_table_paths, relative_bucket_path, start=0)

    def get_next_external_data_path(self, file_name: str) -> str:
        path = f"{self._compute_hash(file_name)}/{file_name}"
        if self._relative_bucket_path:
            path = resolve_path(self._relative_bucket_path, path)
        return to_file_io_path(resolve_path(self.next_root(), path))

    @staticmethod
    def _compute_hash(file_name: str) -> str:
        bits = format(_murmur3_32(file_name.encode('utf-8')) & 0xFFFFF, '020b')
        return '/'.join((bits[:4], bits[4:8], bits[8:12], bits[12:]))


class WeightedExternalPathProvider(ExternalPathProvider):
    def __init__(self, external_table_paths: List[str], relative_bucket_path: str, weights: List[int]):
        if len(external_table_paths) != len(weights):
            raise ValueError(
                f"The number of external paths and weights should be the same. "
                f"Paths: {len(external_table_paths)}, Weights: {len(weights)}"
            )
        self._external_table_paths = external_table_paths
        self._relative_bucket_path = relative_bucket_path
        self._cumulative_weights = list(accumulate(weights))

    def get_next_external_data_path(self, file_name: str) -> str:
        root = random.choices(self._external_table_paths, cum_weights=self._cumulative_weights)[0]
        return _data_path(root, self._relative_bucket_path, file_name)


def global_index_external_paths(options) -> List[str]:
    """Return configured index roots, with a legacy single-URI fallback."""
    if options.options.contains(py_options.GLOBAL_INDEX_EXTERNAL_PATHS):
        values = (options.options.get(py_options.GLOBAL_INDEX_EXTERNAL_PATHS) or '').split(',')
        return [path for path in map(str.strip, values) if path]

    value = options.options.to_map().get("global-index.external-path")
    if value is None:
        return []
    value = str(value).strip()
    if not value:
        return []
    if not urlparse(value).scheme:
        raise ValueError("scheme should not be null: %s" % value)
    return [value]


class IndexPathProvider:
    """Keep index root rotation local to one Python writer or index build."""

    def __init__(self, table):
        self._table = table
        self._paths = table.path_factory()
        roots = [path.rstrip('/') for path in global_index_external_paths(table.options)]
        self.is_external = bool(roots)
        self.root = roots[0] if roots else self._paths.index_path()
        self._rotation = RoundRobinExternalPathProvider(roots) if len(roots) > 1 else None

    def new_root_path(self) -> str:
        return self._rotation.next_root() if self._rotation else self.root

    def new_bucket_index_path(self, partition: Tuple, bucket: int, file_name: str) -> Tuple[str, bool]:
        """Return the new path and whether it must be recorded in the manifest."""
        if not self._paths.index_file_in_data_file_dir:
            return f"{self.new_root_path()}/{file_name}", self.is_external
        external = ExternalPathProvider.for_bucket(self._table, partition, bucket)
        if external is not None:
            return external.get_next_external_data_path(file_name), True
        directory = self._paths.bucket_path(partition, bucket, canonical_partition=True)
        return to_file_io_path(f"{directory}/{file_name}"), False


def _murmur3_32(data: bytes, seed: int = 0) -> int:
    """Pure-Python murmur3_32 hash, compatible with Guava Hashing.murmur3_32().

    Returns a signed 32-bit integer identical to Java's int representation.
    """
    c1 = 0xCC9E2D51
    c2 = 0x1B873593
    length = len(data)
    h1 = seed & 0xFFFFFFFF
    rounded_end = (length & 0xFFFFFFFC)

    for i in range(0, rounded_end, 4):
        k1 = struct.unpack_from('<I', data, i)[0]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1
        h1 = ((h1 << 13) | (h1 >> 19)) & 0xFFFFFFFF
        h1 = (h1 * 5 + 0xE6546B64) & 0xFFFFFFFF

    k1 = 0
    remaining = length & 3
    if remaining >= 3:
        k1 ^= data[rounded_end + 2] << 16
    if remaining >= 2:
        k1 ^= data[rounded_end + 1] << 8
    if remaining >= 1:
        k1 ^= data[rounded_end]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1

    h1 ^= length
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & 0xFFFFFFFF
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & 0xFFFFFFFF
    h1 ^= h1 >> 16

    return ctypes.c_int32(h1).value
