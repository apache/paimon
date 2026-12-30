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

from typing import List

from pypaimon.globalindex.indexed_split import IndexedSplit, has_nested_selection, split_selections
from pypaimon.read.query_auth_split import QueryAuthSplit
from pypaimon.read.sliced_split import SlicedSplit
from pypaimon.read.split import Split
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
        kept = split.filter_file(lambda file: id(file) in keep_ids)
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
            current = selector.to_row_ranges(ranges_use_row_ids)
        else:
            current = selector.row_ranges()
        current = Range.sort_and_merge_overlap(current)
        ranges = current if ranges is None else Range.and_(ranges, current)
    if isinstance(base, QueryAuthSplit):
        return QueryAuthSplit(IndexedSplit(base.split, ranges), base.auth_result)
    return IndexedSplit(base, ranges)
