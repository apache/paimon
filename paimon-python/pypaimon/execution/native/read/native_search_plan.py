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

"""Translate ordinary snapshot-and-split plans to and from Rust Core."""

from copy import copy, deepcopy
import json

from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
from pypaimon.read.split_serializer import deserialize_split_v1, serialize_split_v1
from pypaimon.execution.native.table import _options_to_native, _partition_fields
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.table.source.search_types import (
    FullTextScanPlan, VectorSearchScanPlan,
    PrimaryKeyFullTextScanPlan, PrimaryKeyFullTextSearchSplit,
    PrimaryKeyVectorScanPlan, PrimaryKeyVectorSearchSplit,
)
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult, PrimaryKeySearchPosition
from pypaimon.table.source.vector_search_split import IndexVectorSearchSplit, RawVectorSearchSplit
from pypaimon.utils.range import Range
from pypaimon.write.commit_message_serializer import _index_from_row, _index_row


def _native_prefilter_options(table, options):
    """Mirror the explicit prefilter mode for native runtimes with only the legacy key."""
    native_options = _options_to_native(options)
    key = CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key()
    mode = native_options.get(key, table.options.options.to_map().get(key))
    if mode is not None:
        native_options[CoreOptions.SCALAR_INDEX_SEARCH_MODE.key()] = mode
    return native_options


def _range(value):
    return Range(*value)


def _files(values):
    return [_index_from_row(bytes(value._serialize())) for value in values]


def _split_from_native(table, split, full_text):
    from pypaimon_rust import datafusion as sdk
    from pypaimon.table.source.full_text_search_split import IndexFullTextSearchSplit, RawFullTextSearchSplit

    native_pk = sdk.PrimaryKeyFullTextSearchSplit if full_text else sdk.PrimaryKeyVectorSearchSplit
    native_index = sdk.IndexFullTextSearchSplit if full_text else sdk.IndexVectorSearchSplit
    native_raw = sdk.RawFullTextSearchSplit if full_text else sdk.RawVectorSearchSplit
    if isinstance(split, native_pk):
        data_split = deserialize_split_v1(bytes(split.data_split().serialize()), _partition_fields(table),
                                          table.trimmed_primary_keys_fields)
        ranges = {name: tuple(_range(value) for value in values)
                  for name, values in split.row_ranges_by_file().items()}
        cls = PrimaryKeyFullTextSearchSplit if full_text else PrimaryKeyVectorSearchSplit
        return cls(data_split, tuple(_files(split.payloads())), tuple(split.uncovered_data_files()), ranges)
    if isinstance(split, native_index):
        args = (split.row_range_start(), split.row_range_end(),
                _files(split.full_text_index_files() if full_text else split.vector_index_files()),
                _files(split.scalar_index_files()))
        return IndexFullTextSearchSplit(split.column_name(), *args) if full_text else IndexVectorSearchSplit(*args)
    if isinstance(split, native_raw):
        ranges = [_range(value) for value in split.row_ranges()]
        return RawFullTextSearchSplit(ranges) if full_text else RawVectorSearchSplit(
            ranges, _files(split.scalar_index_files()), split.index_type())
    raise TypeError('Unsupported Native %s search split: %s' % (
        'full-text' if full_text else 'vector', type(split).__name__))


def _plan_from_native(table, native, full_text, primary_key):
    captured = native.snapshot()
    snapshot = None if captured is None else JSON.from_json(captured._to_json(), Snapshot)
    splits = [_split_from_native(table, split, full_text) for split in native.splits()]
    if primary_key:
        cls = PrimaryKeyFullTextScanPlan if full_text else PrimaryKeyVectorScanPlan
        return cls(0 if snapshot is None else snapshot.id, splits, snapshot)
    if full_text:
        return FullTextScanPlan(splits, snapshot)
    # Preserve the candidate filtering chosen by the native planner when a
    # local reader consumes the captured plan or receives only its splits.
    for split in splits:
        split._native_vector_layout = True
    raw_splits = [split for split in splits if isinstance(split, RawVectorSearchSplit)]
    if (raw_splits and hasattr(native, '_from_json')
            and any(file.global_index_meta is not None and file.global_index_meta.has_centroid_scalar_fields()
                    for split in splits if isinstance(split, IndexVectorSearchSplit)
                    for file in split.vector_index_files)):
        # The SDK pickle codec also carries the ranges planned solely for scalar prefiltering.
        # Keep those ranges with each split so both reader entry points preserve their purpose.
        _, (state,) = native.__reduce__()
        ranges = [Range(value['from'], value['to']) for value in json.loads(state).get('scalar_prefilter_ranges', ())]
        for split in raw_splits:
            split._scalar_prefilter_ranges = Range.and_(split.row_ranges, ranges)
    return VectorSearchScanPlan(splits, snapshot)


def _pk_vector_sources_for_native(split):
    """Downgrade pruned-source ANN payloads to uncovered files on older native runtimes."""
    if not split.payloads:
        return split.payloads, list(split.uncovered_data_files)
    from pypaimon.execution.native.runtime import native_pk_vector_pruned_sources_supported
    if native_pk_vector_pruned_sources_supported():
        return split.payloads, list(split.uncovered_data_files)

    from pypaimon.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta

    sources_by_level = {}
    for data_file in split.data_split.files:
        # FileSource.COMPACT = 1; keep native translation free of Python execution imports.
        if data_file.file_source == 1 and data_file.level > 0:
            sources_by_level.setdefault(data_file.level, []).append(
                (data_file.file_name, data_file.row_count))
    for sources in sources_by_level.values():
        sources.sort(key=lambda source: source[0])

    kept_payloads = []
    kept_covered = set()
    pruned_files = []
    for payload in split.payloads:
        try:
            source_meta = PrimaryKeyIndexSourceMeta.from_index_file(payload)
        except (ValueError, OverflowError, TypeError, AttributeError):
            kept_payloads.append(payload)
            continue
        desired = sources_by_level.get(source_meta.data_level)
        if not desired:
            kept_payloads.append(payload)
            continue
        sources = [(source.file_name, source.row_count) for source in source_meta.source_files]
        is_ordered = all(sources[i - 1][0] < sources[i][0] for i in range(1, len(sources)))
        if is_ordered and len(sources) > len(desired) and set(desired).issubset(sources):
            pruned_files.extend(name for name, _ in desired)
            continue
        kept_payloads.append(payload)
        if sources == desired:
            kept_covered.update(name for name, _ in desired)

    if not pruned_files:
        return split.payloads, list(split.uncovered_data_files)

    uncovered = list(split.uncovered_data_files)
    seen = set(uncovered) | kept_covered
    for name in pruned_files:
        if name not in seen:
            seen.add(name)
            uncovered.append(name)
    return tuple(kept_payloads), uncovered


def _split_to_native(split, full_text, snapshot=None):
    from pypaimon_rust import datafusion as sdk
    from pypaimon.table.source.full_text_search_split import IndexFullTextSearchSplit, RawFullTextSearchSplit

    expected = ((PrimaryKeyFullTextSearchSplit, IndexFullTextSearchSplit, RawFullTextSearchSplit) if full_text else
                (PrimaryKeyVectorSearchSplit, IndexVectorSearchSplit, RawVectorSearchSplit))
    if not isinstance(split, expected):
        raise TypeError('Unsupported %s search split: %s' % (
            'full-text' if full_text else 'vector', type(split).__name__))

    def files(values):
        return [sdk.IndexFileMeta._deserialize(_index_row(value)) for value in values]

    def ranges(values):
        return [(value.from_, value.to) for value in values]

    if isinstance(split, (PrimaryKeyVectorSearchSplit, PrimaryKeyFullTextSearchSplit)):
        cls = sdk.PrimaryKeyFullTextSearchSplit if full_text else sdk.PrimaryKeyVectorSearchSplit
        data_split = split.data_split
        if data_split.snapshot_id is None and snapshot is not None:
            data_split = copy(data_split)
            data_split.snapshot_id = snapshot.id
        payloads, uncovered = (
            (split.payloads, list(split.uncovered_data_files))
            if full_text else _pk_vector_sources_for_native(split)
        )
        return cls(sdk.Split.deserialize(serialize_split_v1(data_split)), files(payloads),
                   uncovered,
                   {name: ranges(values) for name, values in split.row_ranges_by_file.items()})
    if isinstance(split, IndexFullTextSearchSplit):
        return sdk.IndexFullTextSearchSplit(split.column_name, split.row_range_start, split.row_range_end,
                                            files(split.full_text_index_files), files(split.scalar_index_files))
    if isinstance(split, IndexVectorSearchSplit):
        return sdk.IndexVectorSearchSplit(split.row_range_start, split.row_range_end,
                                          files(split.vector_index_files), files(split.scalar_index_files))
    if isinstance(split, RawVectorSearchSplit):
        return sdk.RawVectorSearchSplit(ranges(split.row_ranges), files(split.scalar_index_files), split.index_type)
    return sdk.RawFullTextSearchSplit(ranges(split.row_ranges))


def _plan_to_native(plan, full_text):
    from pypaimon_rust import datafusion as sdk

    captured = plan.snapshot()
    snapshot = None if captured is None else sdk.Snapshot._from_json(JSON.to_json(captured))
    cls = sdk.FullTextScanPlan if full_text else sdk.VectorScanPlan
    native = cls([_split_to_native(split, full_text, captured) for split in plan.splits()], snapshot)
    ranges = _scalar_prefilter_ranges(plan.splits()) if not full_text else []
    if ranges:
        restore, (state,) = native.__reduce__()
        state = json.loads(state)
        state['scalar_prefilter_ranges'] = [{'from': r.from_, 'to': r.to} for r in ranges]
        return restore(json.dumps(state))
    return native


def _scalar_prefilter_ranges(splits):
    raw_splits = [split for split in splits if isinstance(split, RawVectorSearchSplit)]
    if not any(getattr(split, '_scalar_prefilter_ranges', ()) for split in raw_splits):
        return []
    prefilter, scoring = [], []
    for split in raw_splits:
        ranges = Range.and_(split.row_ranges, getattr(split, '_scalar_prefilter_ranges', ()))
        prefilter.extend(ranges)
        for row_range in split.row_ranges:
            scoring.extend(row_range.exclude(ranges))
    # An explicitly supplied raw split can request scoring over a range that
    # another split supplied only for scalar prefiltering.
    scoring = Range.sort_and_merge_overlap(scoring, True, True)
    return [uncovered for row_range in prefilter for uncovered in row_range.exclude(scoring)]


def _capture_builder(builder):
    # Public builders contain only table configuration. Freeze query values and
    # options for reader transport without copying the catalog or live SDK cache.
    captured = copy(builder)
    captured.__dict__ = {key: value if key == '_table' else deepcopy(value)
                         for key, value in builder.__dict__.items()}
    return captured


def _result(table, value, primary_key):
    if not primary_key:
        return DictBasedScoredIndexResult(value.row_ids())
    result = PrimaryKeyScoredResult.__new__(PrimaryKeyScoredResult)
    result._snapshot_id = value.snapshot_id() or 0
    result._positions = tuple(PrimaryKeySearchPosition(*position) for position in value.positions())
    result._splits = tuple(deserialize_split_v1(
        split, _partition_fields(table), table.trimmed_primary_keys_fields)
        for split in value.splits())
    result._native_result = value
    return result


class NativeSearchScan:
    """Convert Rust scan metadata without selecting another executor."""

    def __init__(self, table, scan, full_text, primary_key, builder=None, batch=False):
        self._table = table
        self._scan = scan
        self._full_text = full_text
        self._primary_key = primary_key
        self._builder = builder
        self._batch = batch

    def __getstate__(self):
        state = self.__dict__.copy()
        state['_scan'] = None
        return state

    def available(self):
        return self._scan is not None or self._builder is not None

    def scan(self):
        if self._scan is None:
            native = _builder_to_native(self._builder, self._full_text, self._batch, scan=True)
            self._scan = native.new_full_text_scan() if self._full_text else native.new_vector_search_scan()
        plan = _plan_from_native(self._table, self._scan.scan(), self._full_text, self._primary_key)
        if not self._full_text and not self._primary_key:
            # Rebuilding a native plan from SDK splits otherwise loses this distinction.
            plan._planned_for_range = getattr(self._builder, '_distance_range', None) is not None
        return plan


class NativeSearchRead:
    """Convert source metadata and delegate complete queries to Rust Core."""

    def __init__(self, table, native, primary_key, full_text=False, builder=None, batch=False):
        self._table = table
        self._native = native
        self._primary_key = primary_key
        self._full_text = full_text
        self._builder = builder
        self._batch = batch

    def __getstate__(self):
        state = self.__dict__.copy()
        state['_native'] = None
        return state

    def _get_native_reader(self):
        if self._native is None:
            native = _builder_to_native(self._builder, self._full_text, self._batch)
            self._native = (native.new_full_text_read() if self._full_text else
                            native.new_batch_vector_search_read() if self._batch else
                            native.new_vector_search_read())
        return self._native

    def _plan(self, plan):
        if (self._primary_key and isinstance(plan, (PrimaryKeyVectorScanPlan, PrimaryKeyFullTextScanPlan))
                and plan.snapshot() is None and plan.snapshot_id):
            snapshot = self._table.snapshot_manager().get_snapshot_by_id(plan.snapshot_id)
            if snapshot is None:
                raise ValueError('Captured search snapshot %s is unavailable' % plan.snapshot_id)
            plan = copy(plan)
            plan._snapshot = snapshot
        planned = getattr(plan, '_planned_for_range', None)
        if planned is not None and planned != (getattr(self._builder, '_distance_range', None) is not None):
            raise ValueError("Cannot reuse a vector scan plan across Top-K and range searches")
        return _plan_to_native(plan, self._full_text)

    def read_plan(self, plan, executor=None):
        native = self._get_native_reader()
        plan = self._plan(plan)
        if executor is None:
            result = native.read_plan(plan)
        else:
            self._validate_task_execution()
            from pypaimon.execution.native.read.search_execution import native_task_executor
            callback = native_task_executor(self._table, executor)
            try:
                result = native._read_plan_with_executor(plan, callback)
            finally:
                callback.cancel()
                callback.raise_if_failed()
        return _result(self._table, result, self._primary_key)

    def read_batch_plan(self, plan, executor=None):
        native = self._get_native_reader()
        plan = self._plan(plan)
        if executor is None:
            results = native.read_batch_plan(plan)
        else:
            self._validate_task_execution()
            from pypaimon.execution.native.read.search_execution import native_task_executor
            callback = native_task_executor(self._table, executor)
            try:
                results = native._read_batch_plan_with_executor(plan, callback)
            finally:
                callback.cancel()
                callback.raise_if_failed()
        return [_result(self._table, result, self._primary_key)
                for result in results]

    def _validate_task_execution(self):
        if self._primary_key or not self._table.options.data_evolution_enabled():
            raise ValueError('Distributed search supports only data-evolution tables')

    def read(self, splits):
        return self.read_plan(self._split_plan(splits))

    def read_batch(self, splits):
        return self.read_batch_plan(self._split_plan(splits))

    def _split_plan(self, splits):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
        if self._primary_key:
            cls = PrimaryKeyFullTextScanPlan if self._full_text else PrimaryKeyVectorScanPlan
            return cls(0 if snapshot is None else snapshot.id, splits, snapshot)
        return (FullTextScanPlan if self._full_text else VectorSearchScanPlan)(splits, snapshot)


def _builder_to_native(builder, full_text, batch=False, scan=False):
    if full_text:
        from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
        native = _native_full_text_builder(builder, require_limit=not scan)
    else:
        from pypaimon.execution.native.read.native_vector_search import _native_vector_builder, _set_native_query
        native = _native_vector_builder(builder, batch)
        if native is not None and not scan:
            queries = builder._query_vectors if batch else builder._query_vector
            _set_native_query(native, builder, queries, batch)
    if native is None:
        raise RuntimeError('Native search runtime is unavailable for the captured reader configuration')
    return native


def native_vector_scan(builder, batch=False):
    from pypaimon.execution.native.read.native_vector_search import _native_vector_builder
    native = _native_vector_builder(builder, batch)
    return None if native is None else NativeSearchScan(
        builder._table, native.new_vector_search_scan(), False,
        builder._is_primary_key_vector_search(), _capture_builder(builder), batch)


def native_vector_read(builder, batch=False):
    from pypaimon.execution.native.read.native_vector_search import _native_vector_builder, _set_native_query
    native = _native_vector_builder(builder, batch)
    if native is None:
        return None
    queries = builder._query_vectors if batch else builder._query_vector
    _set_native_query(native, builder, queries, batch)
    reader = native.new_batch_vector_search_read() if batch else native.new_vector_search_read()
    return NativeSearchRead(
        builder._table, reader, builder._is_primary_key_vector_search(), False,
        _capture_builder(builder), batch)


def native_full_text_scan(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder, require_limit=False)
    return None if native is None else NativeSearchScan(
        builder._table, native.new_full_text_scan(), True,
        builder._primary_key_full_text_definition() is not None, _capture_builder(builder))


def native_full_text_read(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder)
    return None if native is None else NativeSearchRead(
        builder._table, native.new_full_text_read(),
        builder._primary_key_full_text_definition() is not None, True, _capture_builder(builder))
