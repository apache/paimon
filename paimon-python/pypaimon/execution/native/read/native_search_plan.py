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
from dataclasses import dataclass
from functools import cached_property, partial

from pypaimon.execution.native.metadata import _native_snapshot, _snapshot
from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
from pypaimon.execution.native.read.split_adapter import plan_split
from pypaimon.table.source.full_text_search_split import IndexFullTextSearchSplit, RawFullTextSearchSplit
from pypaimon.table.source.search_types import (
    FullTextScanPlan, VectorSearchScanPlan,
    PrimaryKeyFullTextScanPlan, PrimaryKeyFullTextSearchSplit,
    PrimaryKeyVectorScanPlan, PrimaryKeyVectorSearchSplit,
)
from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult, PrimaryKeySearchPosition
from pypaimon.table.source.vector_search_split import IndexVectorSearchSplit, RawVectorSearchSplit
from pypaimon.utils.range import Range
from pypaimon.execution.native.file_metadata import index_file
from pypaimon.execution.common.commit_rows import _index_row


@dataclass
class _SplitFields:
    source: object

    def __call__(self, name):
        if name == "row_ranges_by_file":
            return {key: tuple(Range(*pair) for pair in values)
                    for key, values in self.source.row_ranges_by_file().items()}
        if name == "_scalar_prefilter_ranges":
            return [Range(*pair) for pair in self.source.scalar_only_ranges()]
        value = getattr(self.source, name)()
        if name == "row_ranges":
            return [Range(*pair) for pair in value]
        if name == "payloads":
            return tuple(map(index_file, value))
        if name == "uncovered_data_files":
            return tuple(value)
        if name.endswith("_index_files"):
            return list(map(index_file, value))
        return value

    def unchanged(self, split):
        # Compare only inspected fields. Untouched file metadata stays in Rust.
        return all(name == "_fields" or value == self(name) for name, value in vars(split).items())


def _split_from_native(split, full_text):
    from pypaimon_rust import datafusion as sdk
    types = ((PrimaryKeyFullTextSearchSplit, IndexFullTextSearchSplit, RawFullTextSearchSplit)
             if full_text else (PrimaryKeyVectorSearchSplit, IndexVectorSearchSplit, RawVectorSearchSplit))
    for cls in types:
        if isinstance(split, getattr(sdk, cls.__name__)):
            public = object.__new__(cls)
            vars(public)["_fields"] = _SplitFields(split)
            return public
    raise TypeError(f"Unsupported search split: {type(split).__name__}")


@dataclass
class _SearchSplits:
    plan: object
    full_text: bool

    def __call__(self):
        return [_split_from_native(split, self.full_text) for split in self.plan.splits()]


def _plan_from_native(native, full_text, primary_key):
    if primary_key:
        cls = PrimaryKeyFullTextScanPlan if full_text else PrimaryKeyVectorScanPlan
        snapshot = native.snapshot()
        plan = cls(snapshot.id() if snapshot is not None else 0, [])
    else:
        plan = (FullTextScanPlan if full_text else VectorSearchScanPlan)([])
    plan._splits = _SearchSplits(native, full_text)
    plan._snapshot = partial(_plan_snapshot, native)
    return plan


def _plan_snapshot(native):
    return _snapshot(native.snapshot())


def _split_to_native(split, full_text, snapshot=None):
    from pypaimon_rust import datafusion as sdk

    expected = ((PrimaryKeyFullTextSearchSplit, IndexFullTextSearchSplit, RawFullTextSearchSplit) if full_text else
                (PrimaryKeyVectorSearchSplit, IndexVectorSearchSplit, RawVectorSearchSplit))
    if not isinstance(split, expected):
        raise TypeError('Unsupported %s search split: %s' % (
            'full-text' if full_text else 'vector', type(split).__name__))

    fields = vars(split).get("_fields")
    if fields is not None and fields.unchanged(split):
        return fields.source

    def files(values):
        return [sdk.IndexFileMeta._deserialize(_index_row(value)) for value in values]

    def ranges(values):
        return [(value.from_, value.to) for value in values]

    if isinstance(split, (PrimaryKeyVectorSearchSplit, PrimaryKeyFullTextSearchSplit)):
        cls = sdk.PrimaryKeyFullTextSearchSplit if full_text else sdk.PrimaryKeyVectorSearchSplit
        data_split = split.data_split
        if not isinstance(data_split, sdk.Split) and snapshot is not None and data_split.snapshot_id is None:
            data_split = copy(data_split)
            data_split.snapshot_id = snapshot.id
        return cls(plan_split(data_split), files(split.payloads),
                   list(split.uncovered_data_files),
                   {name: ranges(values) for name, values in split.row_ranges_by_file.items()})
    if isinstance(split, IndexFullTextSearchSplit):
        return sdk.IndexFullTextSearchSplit(split.column_name, split.row_range_start, split.row_range_end,
                                            files(split.full_text_index_files), files(split.scalar_index_files))
    if isinstance(split, IndexVectorSearchSplit):
        return sdk.IndexVectorSearchSplit(split.row_range_start, split.row_range_end,
                                          files(split.vector_index_files), files(split.scalar_index_files))
    if isinstance(split, RawVectorSearchSplit):
        return sdk.RawVectorSearchSplit(
            ranges(split.row_ranges), files(split.scalar_index_files), split.index_type,
            scalar_only_ranges=ranges(split._scalar_prefilter_ranges))
    return sdk.RawFullTextSearchSplit(ranges(split.row_ranges))


def _plan_to_native(plan, full_text):
    from pypaimon_rust import datafusion as sdk

    if isinstance(plan._splits, _SearchSplits):
        if callable(plan._snapshot) or plan._snapshot is None:
            return plan._splits.plan
        source = vars(plan._snapshot).get('_source')
        if source is not None and source[1] == plan._snapshot:
            return plan._splits.plan
    captured = plan.snapshot()
    snapshot = _native_snapshot(captured)
    splits = [_split_to_native(split, full_text, captured) for split in plan.splits()]
    if full_text:
        return sdk.FullTextScanPlan(splits, snapshot)
    return sdk.VectorScanPlan(splits, snapshot)


def _capture_builder(builder, *, vector_scan=False):
    # Public builders contain only table configuration. Freeze query values and
    # options for reader transport without copying the catalog or live SDK cache.
    captured = copy(builder)
    captured.__dict__ = {key: value if key == '_table' else deepcopy(value)
                         for key, value in builder.__dict__.items()
                         if not vector_scan or key not in ('_query_vector', '_query_vectors')}
    return captured


class NativeScoredResult(ScoredGlobalIndexResult):
    """Only expose a mutable bitmap when a caller asks for it."""

    def __init__(self, native, source=None, offset=0):
        self._native_result = native
        self._bitmap = None
        self._source = native if source is None else source
        self._offset = offset

    def score_getter(self):
        if not self._offset:
            return self._source.score
        return lambda row_id: self._source.score(row_id - self._offset)

    def results(self):
        from pypaimon.utils.roaring_bitmap import RoaringBitmap64
        if self._bitmap is None:
            self._bitmap = RoaringBitmap64.deserialize(self._native_result.bitmap())
        return self._bitmap

    def _selected(self, default_score=None):
        if self._bitmap is None:
            return self._native_result
        source = self._source.offset(self._offset) if self._offset else self._source
        return source.select_row_ids(self._bitmap.serialize(), default_score=default_score)

    def is_empty(self):
        return self._bitmap.is_empty() if self._bitmap is not None else not len(self._native_result)

    def or_(self, other):
        if isinstance(other, NativeScoredResult):
            return NativeScoredResult(self._selected().or_(other._selected()))
        return super().or_(other)

    def offset(self, offset):
        if not offset:
            return self
        if offset < 0:
            return super().offset(offset)
        return NativeScoredResult(self._selected().offset(offset), self._source, self._offset + offset)

    def top_k(self, k):
        if k < 0:
            raise ValueError("k must be non-negative")
        native = self._selected()
        if len(native) <= k:
            return self
        # The public bitmap may later restore a hit excluded from the top k.
        return NativeScoredResult(native.top_k(k), self._source, self._offset)


def to_native_scored_result(result, *, default_score=None):
    """Reuse live hits or reconstruct the current selection after mutation."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result
    if isinstance(result, NativeScoredResult):
        return result._selected(default_score)

    rows = result.results()
    scores = {}
    if not rows.is_empty():
        get_score = result.score_getter()
        for row_id in rows:
            score = get_score(row_id)
            if score is None:
                if default_score is None:
                    raise ValueError("Missing score for a selected search row.")
                score = default_score
            scores[row_id] = score
    return GlobalIndexResult.from_scored_row_ids(scores)


def to_native_index_result(table, result):
    """Adapt the public scan selection once, retaining physical PK splits."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result
    # With query authorization Core validates the result kind but ignores the
    # raw selection. Do not evaluate lazy splits or scores just to discard them.
    if isinstance(result, GlobalIndexSplitResult):
        if table.options.query_auth_enabled:
            return GlobalIndexResult.from_splits(None, [])
        if isinstance(result, _NativePrimaryKeyScoredResult):
            # An uncommitted table uses snapshot 0 in Java and None in Rust.
            if result._native_result.snapshot_id() is not None:
                return result._native_result
        splits = [plan_split(split) for split in result.splits]
        return GlobalIndexResult.from_splits(result.snapshot_id, splits)
    from pypaimon.globalindex.global_index_result import GlobalIndexResult as RowRangeResult
    if not isinstance(result, RowRangeResult):
        raise TypeError("Expected a global-index result")
    if table.options.query_auth_enabled:
        return GlobalIndexResult.from_row_ranges([])
    if isinstance(result, ScoredGlobalIndexResult):
        return to_native_scored_result(result)
    return GlobalIndexResult.from_bitmap(result.results().serialize())


class _NativePrimaryKeyScoredResult(PrimaryKeyScoredResult):
    def __init__(self, value):
        self._snapshot_id = value.snapshot_id() or 0
        self._native_result = value

    @cached_property
    def positions(self):
        return tuple(PrimaryKeySearchPosition(*position) for position in self._native_result.positions())

    @cached_property
    def splits(self):
        return tuple(self._native_result.data_splits())


def _result(value, primary_key):
    return _NativePrimaryKeyScoredResult(value) if primary_key else NativeScoredResult(value)


class NativeSearchScan:
    """Convert Rust scan metadata without selecting another executor."""

    def __init__(self, scan, full_text, primary_key, builder=None, batch=False):
        self._scan = scan
        self._full_text = full_text
        self._primary_key = primary_key
        self._builder = builder
        self._batch = batch

    def __getstate__(self):
        state = self.__dict__.copy()
        state['_scan'] = None
        return state

    def scan(self):
        if self._scan is None:
            native = _builder_to_native(self._builder, self._full_text, self._batch, scan=True)
            self._scan = native.new_full_text_scan() if self._full_text else native.new_vector_search_scan()
        return _plan_from_native(self._scan.scan(), self._full_text, self._primary_key)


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
                and plan.snapshot_id and plan._snapshot is None):
            snapshot = self._table.metadata_reader().snapshot(plan.snapshot_id)
            if snapshot is None:
                raise ValueError('Captured search snapshot %s is unavailable' % plan.snapshot_id)
            plan = copy(plan)
            plan._snapshot = snapshot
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
        return _result(result, self._primary_key)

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
        return [_result(result, self._primary_key) for result in results]

    def _validate_task_execution(self):
        if self._primary_key:
            raise ValueError('Distributed search supports only data-evolution tables')

    def _split_plan(self, splits):
        snapshot = self._table.resolve_snapshot()
        if self._primary_key:
            cls = PrimaryKeyFullTextScanPlan if self._full_text else PrimaryKeyVectorScanPlan
            return cls(0 if snapshot is None else snapshot.id, splits, snapshot)
        return (FullTextScanPlan if self._full_text else VectorSearchScanPlan)(splits, snapshot)


class _SingleSearchRead(NativeSearchRead):
    def read(self, splits):
        return self.read_plan(self._split_plan(splits))


class _BatchSearchRead(NativeSearchRead):
    def read_batch(self, splits):
        return self.read_batch_plan(self._split_plan(splits))


def _builder_to_native(builder, full_text, batch=False, scan=False):
    if full_text:
        from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
        native = _native_full_text_builder(builder)
    else:
        from pypaimon.execution.native.read.native_vector_search import _native_vector_builder, _set_native_query
        native = _native_vector_builder(builder, batch)
        if not scan or getattr(builder, "_multi_vector", None) is not None:
            queries = None if scan else (builder._query_vectors if batch else builder._query_vector)
            _set_native_query(native, builder, queries, batch)
    return native


def native_vector_scan(builder, batch=False):
    native = _builder_to_native(builder, False, batch, scan=True)
    return NativeSearchScan(
        native.new_vector_search_scan(), False,
        native.is_primary_key_search(), _capture_builder(builder, vector_scan=True), batch)


def native_vector_read(builder, batch=False):
    native = _builder_to_native(builder, False, batch)
    reader = native.new_batch_vector_search_read() if batch else native.new_vector_search_read()
    reader_type = _BatchSearchRead if batch else _SingleSearchRead
    return reader_type(
        builder._table, reader, native.is_primary_key_search(), False,
        builder, batch)


def native_full_text_scan(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder)
    return NativeSearchScan(
        native.new_full_text_scan(), True,
        native.is_primary_key_search(), _capture_builder(builder))


def native_full_text_read(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder)
    return _SingleSearchRead(
        builder._table, native.new_full_text_read(),
        native.is_primary_key_search(), True, _capture_builder(builder))


def new_vector_scan(request):
    return native_vector_scan(request, request._native_batch_search)


def execute_vector(request):
    from pypaimon.execution.native.read.native_vector_search import native_vector_search
    return native_vector_search(request, request._query_vector)


def new_vector_read(request):
    return native_vector_read(_capture_builder(request))


def execute_batch_vector(request):
    from pypaimon.execution.native.read.native_vector_search import native_vector_search
    return native_vector_search(request, request._query_vectors, batch=True)


def new_batch_vector_read(request):
    return native_vector_read(_capture_builder(request), batch=True)


def execute_full_text(request):
    from pypaimon.execution.native.read.native_full_text_search import native_full_text_search
    return native_full_text_search(request)


def new_full_text_scan(request):
    return native_full_text_scan(request)


def new_full_text_read(request):
    return native_full_text_read(request)


def execute_hybrid(builder, executor):
    from pypaimon.execution.native.runtime import unsupported_native
    from pypaimon.execution.native.read.native_hybrid_search import native_hybrid_search
    if not _standard_hybrid_builder(builder):
        unsupported_native('custom hybrid search hooks')
    return native_hybrid_search(builder, executor=executor)


def route_builders(builder):
    from pypaimon.execution.native.read.native_hybrid_search import native_hybrid_routes
    return native_hybrid_routes(builder)


def rank(builder, results):
    from pypaimon.execution.native.read.native_hybrid_search import rank_hybrid_results
    return rank_hybrid_results(builder, results)


def _standard_hybrid_builder(builder):
    from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl
    # Instance and subclass hooks own their execution protocol. Native cannot
    # replace them, and copying their owner would change observable side effects.
    return type(builder) is HybridSearchBuilderImpl and not any(name in vars(builder) for name in (
        'route_builders', 'to_route_result', 'rank', '_new_vector_search_builder', '_new_full_text_search_builder'))


def selection(result):
    hits = to_native_scored_result(result)
    return hits, len(hits) == 0


def scored_rows(result, *, sort_by_score, vector):
    return to_native_scored_result(result).scored_rows(sort_by_score=sort_by_score)


def score_rows(result, ids, *, sort_by_score, vector):
    from pypaimon_rust import GlobalIndexResult

    (indices, scores), = GlobalIndexResult.select_rows(
        [to_native_scored_result(result)], ids.combine_chunks(), sort_by_score=sort_by_score)
    if len(indices) != len(ids):
        raise ValueError("Missing score for a selected search row.")
    return indices, scores


def read_split_batch(query, results):
    from pypaimon.execution.native.read.table_read import arrow_reader, project_reader, read_builder

    read = query._configured_read_builder().new_read()
    builder = read_builder(read)
    plans = [builder.new_scan().with_global_index_result(to_native_index_result(read.table, result)).plan()
             for result in results]
    tables = []
    for reader in builder.new_read().read_plans(plans):
        with arrow_reader(project_reader(reader, read), read) as batches:
            tables.append(batches.read_all())
    return tables


def read_batch(query, results):
    from pypaimon_rust import GlobalIndexResult

    hits = [to_native_scored_result(result) for result in results]
    table, ids, added = query._read_shared_rows(GlobalIndexResult.union_row_ids(hits))
    matches = GlobalIndexResult.select_rows(
        hits, ids.combine_chunks(), limit=query._limit, sort_by_score=query._sort_by_score)
    return [query._with_scores(table.take(indices), scores, added) for indices, scores in matches]
