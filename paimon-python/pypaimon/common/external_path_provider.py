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

"""Shared strategies for selecting the next external file location."""

import ctypes
import random
import struct
from abc import ABC, abstractmethod
from itertools import accumulate
from typing import List

from pypaimon.utils.path import resolve_path, to_file_io_path


class ExternalPathProvider(ABC):
    """Provider for external data paths."""

    @abstractmethod
    def get_next_external_data_path(self, file_name: str) -> str:
        """Choose the external path for one new file."""

    @staticmethod
    def create(strategy, external_table_paths, relative_bucket_path="", weights=None):
        from pypaimon.common.options.core_options import ExternalPathStrategy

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
