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

"""File and row distribution for the Python scan planner."""

from copy import copy
from typing import List

from pypaimon.table.source.indexed_split import IndexedSplit, has_nested_selection, split_selections
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.table.source.sliced_split import SlicedSplit
from pypaimon.table.source.split import Split
from pypaimon.utils.range import Range


def java_file_name_shard(file_name: str, count: int) -> int:
    """Java SnapshotReaderImpl: abs(String.hashCode(file_name) % count)."""
    encoded = file_name.encode('utf-16-be', 'surrogatepass')
    hash_code = 0
    for offset in range(0, len(encoded), 2):
        unit = (encoded[offset] << 8) | encoded[offset + 1]
        hash_code = (31 * hash_code + unit) & 0xffffffff
    if hash_code >= 0x80000000:
        hash_code -= 0x100000000
    # Python integers do not overflow for Integer.MIN_VALUE. abs(hash) % count
    # therefore equals Java's abs(hash % count), including negative hashes.
    return abs(hash_code) % count


def filter_files(split, keep):
    """Select file positions once so deletion vectors stay aligned with the data files."""
    positions = [i for i, file in enumerate(split.files) if keep(file)]
    if not positions:
        return None
    selected = copy(split)
    selected._files = [split.files[i] for i in positions]
    if split.data_deletion_files is not None:
        selected.data_deletion_files = [split.data_deletion_files[i] for i in positions]
    return selected


def slice_row_ranges(split: SlicedSplit, use_row_ids: bool) -> List[Range]:
    ranges = []
    offset = 0
    for file, start, end in split.file_slices():
        if start < end:
            base = file.first_row_id if use_row_ids else offset
            if base is None:
                raise ValueError("Row-tracked file '%s' is missing first_row_id" % file.file_name)
            ranges.append(Range(base + start, base + end - 1))
        offset += file.row_count
    return ranges


def slice_append_splits(splits: List[Split], start: int, end: int) -> List[Split]:
    """Select physical rows in [start, end), preserving file order and DVs.

    File statistics have already pruned the input; residual row predicates and
    deletion vectors are applied by the reader after selecting these positions.
    An end beyond the table is naturally clamped by each file's row count.
    """
    if start >= end:
        return []
    selected = []
    offset = 0
    for split in splits:
        keep_ids, ranges = set(), {}
        for file in split.files:
            begin, stop = max(0, start - offset), min(file.row_count, end - offset)
            offset += file.row_count
            if begin < stop:
                keep_ids.add(id(file))
                if begin != 0 or stop != file.row_count:
                    ranges[file.file_name] = (begin, stop)
        if not keep_ids:
            continue
        kept = filter_files(split, lambda file: id(file) in keep_ids)
        selected.append(SlicedSplit(kept, ranges) if ranges else kept)
        if offset >= end:
            break
    return selected


def normalize_file_slices(split, ranges_use_row_ids):
    """Intersect selectors in the reader's coordinates, leaving scores on the original result."""
    selected = split.split if isinstance(split, QueryAuthSplit) else split
    if not isinstance(selected, SlicedSplit) and not has_nested_selection(split):
        return split
    base, selectors = split_selections(split)
    # A slice already clips the selection to actual files. Indexes alone can span gaps.
    if not any(isinstance(s, SlicedSplit) for s in selectors):
        selectors.append(SlicedSplit(base, {}))
    ranges = None
    for selector in selectors:
        if isinstance(selector, SlicedSplit):
            if ranges_use_row_ids is None:
                raise ValueError('File-slice conversion requires the reader row-tracking mode')
            current = slice_row_ranges(selector, ranges_use_row_ids)
        else:
            current = selector.row_ranges()
        current = Range.sort_and_merge_overlap(current)
        ranges = current if ranges is None else Range.and_(ranges, current)
    if isinstance(base, QueryAuthSplit):
        return QueryAuthSplit(IndexedSplit(base.split, ranges), base.auth_result)
    return IndexedSplit(base, ranges)
