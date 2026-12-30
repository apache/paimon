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

"""
SlicedSplit wraps a Split with file index ranges for shard/slice processing.
"""

from typing import Dict, List, Tuple

from pypaimon.read.split import DataSplit, Split
from pypaimon.utils.range import Range


class SlicedSplit(Split):
    """
    Wrapper for Split that adds file-level slicing information.
    
    This is used when a split needs to be further divided at the file level,
    storing the start and end row indices for each file in shard_file_idx_map.
    
    Maps file_name -> (start_row, end_row) where:
    - start_row: starting row index within the file (inclusive)
    - end_row: ending row index within the file (exclusive)
    - (-1, -1): file should be skipped entirely
    """

    def __init__(
        self,
        data_split: 'Split',
        shard_file_idx_map: Dict[str, Tuple[int, int]],
    ):
        self._data_split = data_split
        self._shard_file_idx_map = shard_file_idx_map

    def data_split(self) -> 'Split':
        return self._data_split

    def shard_file_idx_map(self) -> Dict[str, Tuple[int, int]]:
        return self._shard_file_idx_map

    @property
    def files(self) -> List['DataFileMeta']:
        return self._data_split.files

    @property
    def partition(self) -> 'GenericRow':
        return self._data_split.partition

    @property
    def bucket(self) -> int:
        return self._data_split.bucket

    @property
    def row_count(self) -> int:
        if not self._shard_file_idx_map:
            return self._data_split.row_count
        return sum(end - start for _, start, end in self._file_slices())

    def _file_slices(self):
        for file in self.files:
            start, end = self._shard_file_idx_map.get(file.file_name, (0, file.row_count))
            start = max(0, start)
            yield file, start, max(start, min(file.row_count, end))

    def to_row_ranges(self, use_row_ids: bool) -> List[Range]:
        ranges = []
        offset = 0
        for file, start, end in self._file_slices():
            if start < end:
                base = file.first_row_id if use_row_ids else offset
                if base is None:
                    raise ValueError("Row-tracked file '%s' is missing first_row_id" % file.file_name)
                ranges.append(Range(base + start, base + end - 1))
            offset += file.row_count
        return ranges

    @property
    def file_paths(self):
        return self._data_split.file_paths

    @property
    def file_size(self):
        return self._data_split.file_size

    @property
    def is_streaming(self):
        return getattr(self._data_split, 'is_streaming', False)

    @property
    def snapshot_id(self):
        return self._data_split.snapshot_id

    @property
    def raw_convertible(self):
        return self._data_split.raw_convertible

    @property
    def data_deletion_files(self):
        return self._data_split.data_deletion_files

    def merged_row_count(self):
        if not self._shard_file_idx_map:
            return self._data_split.merged_row_count()
        # Only raw append files have one output row per physical row. A
        # second selector needs the reader's coordinate system to intersect.
        if not isinstance(self._data_split, DataSplit):
            return None
        count = self.row_count
        if count == self._data_split.row_count:
            return self._data_split.merged_row_count()
        if not self.raw_convertible or any(d is not None for d in self.data_deletion_files or ()):
            return None
        return count

    def __eq__(self, other):
        if not isinstance(other, SlicedSplit):
            return False
        return (
            self._data_split == other._data_split
            and self._shard_file_idx_map == other._shard_file_idx_map
        )

    def __hash__(self):
        return hash((
            id(self._data_split),
            tuple(sorted(self._shard_file_idx_map.items())),
        ))

    def __repr__(self):
        return (f"SlicedSplit(data_split={self._data_split}, "
                f"shard_file_idx_map={self._shard_file_idx_map})")
