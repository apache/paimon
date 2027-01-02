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


from collections import namedtuple
from copy import copy
from functools import partial, reduce

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.common.options.core_options import GlobalIndexSearchMode
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.execution.python.read.search.search_types import (PrimaryKeyVectorSearchSplit, PrimaryKeyVectorScanPlan)

from pypaimon.common.options.options import Options
from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
from pypaimon.execution.python.index.pk.primary_key_index_source_policy import (
    should_read as _should_read_source)
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.table.source.split import DataSplit
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
from pypaimon.execution.python.read.search.global_index_live_row_filter import table_at_snapshot
from pypaimon.execution.python.read.search.vector_search_scan import VectorSearchScan
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.utils.range import Range
from pypaimon.execution.python.utils.roaring_bitmap import RoaringBitmap


_DV_CACHE_BYTES = 8 * 1024 * 1024


class PrimaryKeyVectorScan(VectorSearchScan):
    """Plan source-backed vector payloads with their current PK data files."""

    def __init__(self, table, vector_column, filter_=None,
                 partition_filter=None, options=None, index_type=None):
        self._table = table
        self._vector_column = vector_column
        self._filter = filter_
        self._partition_filter = partition_filter
        self._options = dict(options or {})
        self._index_type = index_type

    def scan(self):
        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
        if snapshot is None:
            return PrimaryKeyVectorScanPlan(0, [])

        scan_table = table_at_snapshot(self._table, snapshot)
        builder = scan_table.new_read_builder()
        if self._partition_filter is not None:
            builder = builder.with_partition_filter(self._partition_filter)
        if self._filter is not None:
            builder = builder.with_filter(self._filter)
        source_splits = []
        for split in builder.new_scan().plan().splits():
            split = split.split if isinstance(split, QueryAuthSplit) else split
            if isinstance(split, IndexedSplit):
                data_split = split.data_split()
                if len(data_split.files) != 1:
                    raise ValueError("Primary-key pre-filter split must contain one data file.")
                source_splits.append((data_split, {
                    data_split.files[0].file_name: tuple(split.row_ranges())}))
            elif isinstance(split, DataSplit):
                source_splits.append((split, {}))

        preloaded = {}
        remaining = _DV_CACHE_BYTES

        def cache_bitmap(excluded_files, data_file, deletion, bitmap):
            nonlocal remaining
            if data_file.file_name in excluded_files or not _should_read_source(data_file):
                return
            # Only 32-bit bitmaps have a memory estimate. Read 64-bit DVs as usual.
            if not isinstance(bitmap, RoaringBitmap):
                return
            if deletion.length is None or deletion in preloaded:
                return
            # The 1 KiB floor limits the number of tiny entries. Check it and
            # the serialized length first to skip collecting Roaring statistics
            # when the entry cannot fit.
            size = max(1024, deletion.length)
            if size > remaining:
                return
            # The copied key, original key's __dict__, cache dictionary and Python
            # wrappers added about 420–440 bytes per entry in local measurements.
            # Round up to 512 bytes to allow for allocation overhead.
            size = max(size, 512 + bitmap.estimated_size_in_bytes())
            if size <= remaining:
                # Keep the original section as the key even if the split is edited.
                preloaded[copy(deletion)] = bitmap
                remaining -= size

        index_type = self._index_type
        if index_type is None:
            index_type = VectorIndexOptions.resolve(
                Options(dict(scan_table.table_schema.options)), None,
                self._vector_column.name, default_metric=False).index_type
        entries = IndexManifestFile(scan_table).read_snapshot(
            snapshot,
            lambda entry: _matches(entry, self._vector_column.id, index_type,
                                   self._partition_filter))
        splits = _bucket_splits(
            source_splits, entries, snapshot.id,
            allow_pruned_sources=self._filter is not None)

        if self._filter is not None:
            # FAST still pre-filters uncovered files, but never searches them.
            indexed_only = py_options.vector_index_search_mode(scan_table.options) == GlobalIndexSearchMode.FAST
            for split in splits:
                excluded_files = set(split.uncovered_data_files) if indexed_only else ()
                split.row_ranges_by_file.update(_residual_row_ranges(
                    scan_table, self._filter, split.data_split, split.row_ranges_by_file,
                    on_matched_dv=partial(cache_bitmap, excluded_files)))
        if preloaded:
            return _PrefilteredPlan(snapshot, splits, preloaded)
        return PrimaryKeyVectorScanPlan(snapshot.id, splits, snapshot)


class _PrefilteredPlan(PrimaryKeyVectorScanPlan):
    """Keep pre-filter bitmaps for local index and exact searches."""

    def __init__(self, snapshot, splits, preloaded):
        super().__init__(snapshot.id, splits, snapshot)
        self.preloaded = preloaded

    def __reduce__(self):
        # Workers load their own DVs from the public plan.
        return PrimaryKeyVectorScanPlan, (self.snapshot_id, self.splits(), self.snapshot())


def _matches(entry, field_id, index_type, partition_filter):
    meta = entry.index_file.global_index_meta
    return (entry.kind == 0 and entry.index_file.index_type == index_type
            and meta is not None and meta.source_meta is not None
            and meta.index_field_id == field_id
            and (partition_filter is None or evaluate(partition_filter, entry.partition)))


def _bucket_splits(source_splits, entries, snapshot_id=None, allow_pruned_sources=False):
    payloads_by_bucket = {}
    for entry in entries:
        key = (_partition_key(entry.partition), entry.bucket)
        payloads_by_bucket.setdefault(key, []).append(entry.index_file)
    combined = {}
    ranges_by_bucket = {}
    for split, ranges in source_splits:
        key = (_partition_key(split.partition), split.bucket)
        ranges_by_bucket.setdefault(key, {}).update(ranges)
        previous = combined.get(key)
        if previous is None:
            combined[key] = copy(split)
            if snapshot_id is not None:
                combined[key].snapshot_id = snapshot_id
            continue
        files = list(previous.files) + list(split.files)
        deletions = None
        if (previous.data_deletion_files is not None
                or split.data_deletion_files is not None):
            deletions = list(previous.data_deletion_files or [None] * len(previous.files))
            deletions.extend(split.data_deletion_files or [None] * len(split.files))
        merged = copy(previous)
        merged._files = files
        merged.raw_convertible = False
        merged.data_deletion_files = deletions
        combined[key] = merged

    result = []
    for split in combined.values():
        active = {data_file.file_name: data_file for data_file in split.files
                  if _should_read_source(data_file)}
        bucket_payloads = payloads_by_bucket.get(
            (_partition_key(split.partition), split.bucket), ())
        current, covered = _select_bucket_payloads(
            split, active, bucket_payloads, allow_pruned_sources)
        key = (_partition_key(split.partition), split.bucket)
        result.append(PrimaryKeyVectorSearchSplit(
            split, tuple(current), tuple(name for name in active if name not in covered),
            dict(ranges_by_bucket.get(key, {}))))
    return result


_SelectedPayload = namedtuple(
    "_SelectedPayload", ("level", "payload", "exact_match", "source_names"))


def _unique_exact_payload(candidates):
    exact = [candidate for candidate in candidates if candidate.exact_match]
    return exact[0] if len(exact) == 1 else None


def _select_bucket_payloads(split, active, payloads, allow_pruned_sources):
    active_level_by_file = (
        {data_file.file_name: data_file.level for data_file in split.files}
        if allow_pruned_sources else None)
    sources_by_level = {}
    for data_file in active.values():
        sources_by_level.setdefault(data_file.level, []).append(
            (data_file.file_name, data_file.row_count))
    for sources in sources_by_level.values():
        sources.sort(key=lambda source: source[0])

    payloads_by_level = {}
    for payload in payloads:
        try:
            source_meta = PrimaryKeyIndexSourceMeta.from_index_file(payload)
            sources = [(source.file_name, source.row_count)
                       for source in source_meta.source_files]
            source_row_count = sum(source.row_count
                                   for source in source_meta.source_files)
            global_meta = payload.global_index_meta
            desired = sources_by_level.get(source_meta.data_level)
            if not desired:
                continue
            exact_match = desired == sources
            subset_match = False
            if not exact_match and allow_pruned_sources:
                has_cross_level_active = any(
                    name in active_level_by_file
                    and active_level_by_file[name] != source_meta.data_level
                    for name, _ in sources)
                is_ordered = all(
                    sources[i - 1][0] < sources[i][0]
                    for i in range(1, len(sources)))
                subset_match = (not has_cross_level_active
                                and is_ordered
                                and len(sources) > len(desired)
                                and set(desired).issubset(sources))
            if (payload.row_count == source_row_count
                    and global_meta.row_range_start == 0
                    and global_meta.row_range_end == source_row_count - 1
                    and (exact_match or subset_match)):
                candidate = _SelectedPayload(
                    source_meta.data_level,
                    payload,
                    exact_match,
                    tuple(name for name, _ in sources),
                )
                payloads_by_level.setdefault(
                    source_meta.data_level, []).append(candidate)
        except (ValueError, OverflowError, TypeError, AttributeError):
            pass

    selected = []
    has_subset_selected = False
    for level in sorted(payloads_by_level):
        level_payloads = payloads_by_level[level]
        winner = (
            level_payloads[0] if len(level_payloads) == 1
            else (_unique_exact_payload(level_payloads)
                  if allow_pruned_sources else None))
        if winner is not None:
            selected.append(winner)
            if not winner.exact_match:
                has_subset_selected = True

    conflicted = set()
    if has_subset_selected:
        selected_by_source = {}
        for index, candidate in enumerate(selected):
            for name in candidate.source_names:
                selected_by_source.setdefault(name, []).append(index)
        for group in selected_by_source.values():
            if len(group) <= 1:
                continue
            winner = _unique_exact_payload([selected[idx] for idx in group])
            for idx in group:
                if selected[idx] is not winner:
                    conflicted.add(idx)

    current = []
    covered = set()
    for index, candidate in enumerate(selected):
        if index in conflicted:
            continue
        current.append(candidate.payload)
        covered.update(name for name, _ in sources_by_level[candidate.level])
    return current, covered


_INTEGER_COMPARISONS = {
    'equal': pc.equal,
    'lessThan': pc.less,
    'lessOrEqual': pc.less_equal,
    'greaterThan': pc.greater,
    'greaterOrEqual': pc.greater_equal,
}


def _is_integer_comparison(predicate, schema):
    if not predicate.literals:
        return False
    if predicate.method == 'and':
        return all(_is_integer_comparison(child, schema) for child in predicate.literals)
    if predicate.method != 'between' and predicate.method not in _INTEGER_COMPARISONS:
        return False
    return (pa.types.is_signed_integer(schema.field(predicate.field).type)
            and all(type(value) is int and -2 ** 63 <= value < 2 ** 63
                    for value in predicate.literals))


def _integer_mask(predicate, data):
    if predicate.method == 'and':
        return reduce(pc.and_kleene, (_integer_mask(child, data) for child in predicate.literals))
    column = data.column(predicate.field)
    if predicate.method == 'between':
        lower, upper = predicate.literals
        return pc.and_kleene(pc.greater_equal(column, lower), pc.less_equal(column, upper))
    return _INTEGER_COMPARISONS[predicate.method](column, predicate.literals[0])


def _residual_matches(predicate, fields, data):
    if _is_integer_comparison(predicate, data.schema):
        # Run the kernels on the file's chunked columns once, even for small read batches.
        # NULLs and non-matches still consume one live physical position each.
        mask = _integer_mask(predicate, data)
        if mask.null_count:
            mask = mask.fill_null(False)
        return mask.to_numpy()
    return (evaluate(predicate, GenericRow([row[field.name] for field in fields], fields))
            for batch in data.to_batches() for row in batch.to_pylist())


def _live_positions(vector, selected):
    """Return the positions in the selected ranges that the deletion vector keeps."""
    deleted = vector.bit_map()
    # The deletion vector may use a 32-bit or a 64-bit bitmap.
    candidates = type(deleted)()
    for r in selected:
        candidates.add_range(r.from_, r.to)
    return type(deleted).remove_all(candidates, deleted)


def _residual_row_ranges(table, predicate, split, candidate_ranges, on_matched_dv=None):
    """Evaluate the residual predicate on physical rows before ANN search."""
    from pypaimon.execution.python.read.split_read import _PreloadedDeletionVectorSplit
    from pypaimon.common.predicate_utils import (
        predicate_field_names, rewrite_predicate_indices)

    field_names = predicate_field_names(predicate)
    fields = [field for field in table.fields if field.name in field_names]
    residual = rewrite_predicate_indices(predicate, fields)
    read_table = table
    reader = read_table.new_read_builder().with_projection(
        [field.name for field in fields]).new_read()
    result = {}
    deletions = split.data_deletion_files or []
    for index, data_file in enumerate(split.files):
        result[data_file.file_name] = ()
        deletion_file = deletions[index] if index < len(deletions) else None
        if data_file.row_count == 0 or (
                deletion_file is not None and deletion_file.cardinality == data_file.row_count):
            continue

        ranges = candidate_ranges.get(data_file.file_name)
        selected = [Range(0, data_file.row_count - 1)]
        if ranges is not None:
            selected = Range.sort_and_merge_overlap(Range.and_(selected, ranges))
            if not selected:
                continue

        vector = None
        if deletion_file is not None and deletion_file.cardinality != 0:
            # Use the same deletion vector for the predicate reader and the
            # physical positions of the rows it returns, in file order.
            vector = DeletionVector.read(table.file_io, deletion_file)
            live = _live_positions(vector, selected)
            if live.is_empty():
                continue
            positions = iter(live)
            single = _PreloadedDeletionVectorSplit(
                data_file, split.partition, split.bucket, deletion_file, vector)
        else:
            positions = (pos for r in selected for pos in range(r.from_, r.to + 1))
            single = DataSplit([data_file], split.partition, split.bucket, True)

        read_split = IndexedSplit(single, selected, None) if ranges is not None else single
        matched = []
        for matches in _residual_matches(residual, fields, reader.to_arrow([read_split])):
            try:
                position = next(positions)
            except StopIteration:
                raise ValueError(
                    "Residual filter row count does not match physical positions.")
            if matches:
                if matched and matched[-1].to + 1 == position:
                    matched[-1] = Range(matched[-1].from_, position)
                else:
                    matched.append(Range(position, position))
        try:
            next(positions)
            raise ValueError(
                "Residual filter row count does not match physical positions.")
        except StopIteration:
            pass
        result[data_file.file_name] = tuple(matched)
        if on_matched_dv is not None and matched and vector is not None:
            on_matched_dv(data_file, deletion_file, vector.bit_map())
    return result


def _partition_key(partition):
    return repr(tuple(getattr(partition, "values", ())))
