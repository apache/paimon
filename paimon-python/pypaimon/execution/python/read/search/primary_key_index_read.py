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

"""Apply primary-key file visibility before ranking full-text and vector hits."""

from concurrent.futures import wait
from heapq import nsmallest

from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
from pypaimon.execution.python.read.search.primary_key_splits import _partition_bytes
from pypaimon.table.source.primary_key_scored_result import PrimaryKeySearchPosition
from pypaimon.utils.roaring_bitmap import RoaringBitmap64

_UNSET = object()


def search_indexed_candidates(table, plan, limit, evaluate):
    futures = []
    contexts = []
    for split in plan.splits():
        for payload, source, include in _indexed_payloads(table, split):
            row_count = sum(file.row_count for file in source.source_files)
            futures.append(evaluate(row_count, payload, include))
            contexts.append((split, source, include))
    wait(futures)
    candidates = (hit for future, context in zip(futures, contexts)
                  for hit in _localized_candidates(future.result(), *context))
    return _top_k(candidates, limit)


def _localized_candidates(result, split, source_meta, include_row_ids):
    if result is None:
        return
    score_getter = result.score_getter()
    for local_row_id in result.results():
        source, position = _localize(source_meta.source_files, local_row_id)
        # Enforce the same payload-local filter even if the index returns extra hits.
        if include_row_ids is not None and local_row_id not in include_row_ids:
            continue
        yield PrimaryKeySearchPosition(
            _partition_bytes(split.data_split.partition), split.data_split.bucket,
            source.file_name, position, score_getter(local_row_id))


def _rank_key(position):
    return (
        -position.score, position.partition_bytes, position.bucket,
        position.data_file_name, position.row_position)


def _top_k(candidates, limit):
    # nsmallest uses a size-K heap and preserves the previous total ordering.
    return nsmallest(limit, candidates, key=_rank_key)


def _localize(source_files, local_row_id):
    offset = 0
    for source in source_files:
        end = offset + source.row_count
        if offset <= local_row_id < end:
            return source, local_row_id - offset
        offset = end
    raise ValueError("Primary-key index returned out-of-range local row id %s." % local_row_id)


def _indexed_payloads(table, split):
    """Yield each searchable index file, its source metadata and its row ID filter.

    Check row ranges and deletion counts before loading any deletion vectors.
    Skipped sources still contribute to the row ID offsets of later files.
    """
    if not split.payloads:
        return
    deletions = split.data_split.data_deletion_files or ()
    # Map eligible file names to their deletion metadata, or None for files without a DV.
    active = {}
    for i, file in enumerate(split.data_split.files):
        ranges = split.row_ranges_by_file.get(file.file_name)
        if not file.row_count or (ranges is not None and not ranges):
            continue
        deletion = deletions[i] if i < len(deletions) else None
        if deletion is not None and deletion.cardinality == file.row_count:
            continue
        active[file.file_name] = deletion

    # Cache each file's deleted physical positions across payloads in this split.
    deleted = {}
    for payload in split.payloads:
        meta = PrimaryKeyIndexSourceMeta.from_index_file(payload)
        if deletions:
            for source in meta.source_files:
                name = source.file_name
                deletion = active.get(name)
                if deletion is not None and deletion.cardinality != 0 and name not in deleted:
                    deleted[name] = DeletionVector.read(table.file_io, deletion).bit_map()
        # Express the filter in this payload's row ID space. None allows all rows.
        # An empty bitmap lets us skip the payload.
        include = _include_row_ids(split, meta.source_files, deleted, active_files=active)
        if include is None or not include.is_empty():
            yield payload, meta, include


def _active_file_names(split):
    data_split = getattr(split, "data_split", None)
    if data_split is None:
        return None
    return {data_file.file_name for data_file in data_split.files}


def _position_allowed(split, file_name, position):
    ranges = split.row_ranges_by_file.get(file_name)
    return ranges is None or any(row_range.contains(position) for row_range in ranges)


def _include_row_ids(split, source_files, deleted_positions, active_files=_UNSET):
    """Map live, pre-filtered physical positions to payload-local row ids."""
    if active_files is _UNSET:
        active_files = _active_file_names(split)
    include = RoaringBitmap64()
    deleted_ids = RoaringBitmap64()
    offset = 0
    filtered = False
    for source in source_files:
        if active_files is not None and source.file_name not in active_files:
            filtered = True
            offset += source.row_count
            continue
        deleted = deleted_positions.get(source.file_name, ())
        ranges = split.row_ranges_by_file.get(source.file_name)
        if deleted or ranges is not None:
            filtered = True
        if ranges is None:
            if source.row_count > 0:
                include.add_range(offset, offset + source.row_count - 1)
        else:
            for row_range in ranges:
                start = max(0, row_range.from_)
                end = min(source.row_count - 1, row_range.to)
                if start <= end:
                    include.add_range(offset + start, offset + end)
        for position in deleted:
            if 0 <= position < source.row_count:
                deleted_ids.add(offset + position)
        offset += source.row_count
    if not filtered:
        return None
    return RoaringBitmap64.remove_all(include, deleted_ids)
