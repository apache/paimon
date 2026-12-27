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
from functools import cached_property, partial

from pypaimon.common.native_support import require_native
from pypaimon.common.json_util import JSON
from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult, ScoredGlobalIndexResult
from pypaimon.execution.native.read.split_adapter import from_native_split, plan_split
from pypaimon.snapshot.snapshot import Snapshot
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
from pypaimon.write.commit_message_serializer import _index_row


def _range(value):
    return Range(*value)


def _files(values):
    return [index_file(value) for value in values]


def _split_from_native(table, split, full_text):
    from pypaimon_rust import datafusion as sdk
    from pypaimon.table.source.full_text_search_split import IndexFullTextSearchSplit, RawFullTextSearchSplit

    native_pk = sdk.PrimaryKeyFullTextSearchSplit if full_text else sdk.PrimaryKeyVectorSearchSplit
    native_index = sdk.IndexFullTextSearchSplit if full_text else sdk.IndexVectorSearchSplit
    native_raw = sdk.RawFullTextSearchSplit if full_text else sdk.RawVectorSearchSplit
    if isinstance(split, native_pk):
        data_split = from_native_split(table, split.data_split())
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
    if primary_key:
        cls = PrimaryKeyFullTextScanPlan if full_text else PrimaryKeyVectorScanPlan
        plan = cls(0 if snapshot is None else snapshot.id, [], snapshot)
    else:
        plan = (FullTextScanPlan if full_text else VectorSearchScanPlan)([], snapshot)
    plan._native_plan = native
    layout = _key_layout(table) if primary_key else None
    plan._splits = partial(_public_splits, layout, native, full_text)
    return plan


def _key_layout(table):
    from types import SimpleNamespace
    return SimpleNamespace(partition_keys_fields=table.partition_keys_fields,
                           trimmed_primary_keys_fields=table.trimmed_primary_keys_fields)


def _public_splits(table, native, full_text):
    splits = [_split_from_native(table, split, full_text) for split in native.splits()]
    if not full_text:
        ranges = [_range(pair) for pair in native.scalar_prefilter_ranges()]
        for split in splits:
            if isinstance(split, RawVectorSearchSplit):
                split._scalar_prefilter_ranges = Range.and_(split.row_ranges, ranges)
    return splits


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
        return sdk.RawVectorSearchSplit(ranges(split.row_ranges), files(split.scalar_index_files), split.index_type)
    return sdk.RawFullTextSearchSplit(ranges(split.row_ranges))


def _plan_to_native(plan, full_text):
    from pypaimon_rust import datafusion as sdk

    if getattr(plan, '_native_plan', None) is not None:
        return plan._native_plan
    captured = plan.snapshot()
    snapshot = None if captured is None else sdk.Snapshot._from_json(JSON.to_json(captured))
    splits = [_split_to_native(split, full_text, captured) for split in plan.splits()]
    if full_text:
        return sdk.FullTextScanPlan(splits, snapshot)
    ranges = [(r.from_, r.to) for r in _scalar_prefilter_ranges(plan.splits())]
    return sdk.VectorScanPlan(splits, snapshot, scalar_prefilter_ranges=ranges)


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


class NativeScoredResult(DictBasedScoredIndexResult):
    def __init__(self, native):
        self._native_result = native
        self._bitmap = None

    @cached_property
    def _id_to_scores(self):
        return self._native_result.row_ids()

    def results(self):
        result = super().results()
        # Exposing the mutable bitmap transfers ownership to the Python caller.
        self._native_result = None
        return result


def to_native_scored_result(result, *, default_score=None):
    """Reuse live hits or reconstruct the current selection after mutation."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result
    if isinstance(result, NativeScoredResult) and result._bitmap is None:
        return result._native_result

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


def to_native_index_result(result):
    """Adapt the public scan selection once, retaining physical PK splits."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result
    if isinstance(result, GlobalIndexSplitResult):
        if isinstance(result, _NativePrimaryKeyScoredResult) and result._native_result is not None:
            # An uncommitted table uses snapshot 0 in Java and None in Rust.
            if result._native_result.snapshot_id() is not None:
                return result._native_result
        splits = [plan_split(split) for split in result.splits]
        return GlobalIndexResult.from_splits(result.snapshot_id, splits)
    if isinstance(result, ScoredGlobalIndexResult):
        return to_native_scored_result(result)
    return GlobalIndexResult.from_row_ranges([
        (item.from_, item.to) for item in result.results().to_range_list()])


class _NativePrimaryKeyScoredResult(PrimaryKeyScoredResult):
    def __init__(self, table, value):
        self._snapshot_id = value.snapshot_id() or 0
        self._native_result = value
        self._layout = _key_layout(table)

    @cached_property
    def positions(self):
        return tuple(PrimaryKeySearchPosition(*position) for position in self._native_result.positions())

    @cached_property
    def splits(self):
        # Public splits are mutable. Once exposed they own the selection.
        splits = tuple(from_native_split(self._layout, split) for split in self._native_result.data_splits())
        self.positions
        self._native_result = None
        return splits

    def __copy__(self):
        self.splits
        result = type(self).__new__(type(self))
        result.__dict__.update(vars(self))
        return result


def _result(table, value, primary_key):
    return _NativePrimaryKeyScoredResult(table, value) if primary_key else NativeScoredResult(value)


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

    def scan(self):
        if self._scan is None:
            native = _builder_to_native(self._builder, self._full_text, self._batch, scan=True)
            self._scan = native.new_full_text_scan() if self._full_text else native.new_vector_search_scan()
        return _plan_from_native(self._table, self._scan.scan(), self._full_text, self._primary_key)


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
        return [_result(self._table, result, self._primary_key) for result in results]

    def _validate_task_execution(self):
        if self._primary_key or not self._table.options.data_evolution_enabled():
            raise ValueError('Distributed search supports only data-evolution tables')

    def _split_plan(self, splits):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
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
        native = _native_full_text_builder(builder, require_limit=not scan)
    else:
        from pypaimon.execution.native.read.native_vector_search import _native_vector_builder, _set_native_query
        native = _native_vector_builder(builder, batch)
        if native is not None and not scan:
            queries = builder._query_vectors if batch else builder._query_vector
            _set_native_query(native, builder, queries, batch)
    return require_native(native, 'the captured search configuration')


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
    reader_type = _BatchSearchRead if batch else _SingleSearchRead
    return reader_type(
        builder._table, reader, builder._is_primary_key_vector_search(), False,
        builder, batch)


def native_full_text_scan(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder, require_limit=False)
    return None if native is None else NativeSearchScan(
        builder._table, native.new_full_text_scan(), True,
        builder._primary_key_full_text_definition() is not None, _capture_builder(builder))


def native_full_text_read(builder):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    native = _native_full_text_builder(builder)
    return None if native is None else _SingleSearchRead(
        builder._table, native.new_full_text_read(),
        builder._primary_key_full_text_definition() is not None, True, _capture_builder(builder))


def new_vector_scan(request):
    return require_native(native_vector_scan(request, request._native_batch_search), 'this vector search scan')


def execute_vector(request):
    from pypaimon.execution.native.read.native_vector_search import try_native_vector_search
    return require_native(try_native_vector_search(request, request._query_vector), 'this vector search')


def new_vector_read(request):
    return require_native(native_vector_read(_capture_builder(request)), 'this vector search read')


def execute_batch_vector(request):
    from pypaimon.execution.native.read.native_vector_search import try_native_vector_search
    return require_native(try_native_vector_search(request, request._query_vectors, batch=True), 'this vector search')


def new_batch_vector_read(request):
    return require_native(native_vector_read(_capture_builder(request), batch=True), 'this vector search read')


def execute_full_text(request):
    from pypaimon.execution.native.read.native_full_text_search import try_native_full_text_search
    return require_native(try_native_full_text_search(request), 'this full-text search')


def new_full_text_scan(request):
    return require_native(native_full_text_scan(request), 'this full-text search scan')


def new_full_text_read(request):
    return require_native(native_full_text_read(request), 'this full-text search read')


def execute_hybrid(builder, executor):
    from pypaimon.common.native_support import unsupported_native
    from pypaimon.execution.native.read.native_hybrid_search import try_native_hybrid_search
    if not _standard_hybrid_builder(builder):
        unsupported_native('custom hybrid search hooks')
    result = (try_native_hybrid_search(builder) if executor is None else
              try_native_hybrid_search(builder, executor=executor))
    return require_native(result, 'this hybrid search')


def route_builders(builder):
    from pypaimon.execution.native.read.native_hybrid_search import try_native_hybrid_routes
    return require_native(try_native_hybrid_routes(builder), 'these hybrid search routes')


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
    return [query._read_global_index_result(result) for result in results]


def read_batch(query, results):
    from pypaimon_rust import GlobalIndexResult

    hits = [to_native_scored_result(result) for result in results]
    table, ids, added = query._read_shared_rows(GlobalIndexResult.union_row_ids(hits))
    matches = GlobalIndexResult.select_rows(
        hits, ids.combine_chunks(), limit=query._limit, sort_by_score=query._sort_by_score)
    return [query._with_scores(table.take(indices), scores, added) for indices, scores in matches]
