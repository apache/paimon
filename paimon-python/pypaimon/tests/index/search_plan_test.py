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

"""Explicit search plans keep native work and transportable source metadata."""

from contextlib import ExitStack
from copy import copy
import pickle
from unittest.mock import patch

import pytest
import pyarrow as pa

from pypaimon.tests.table_utils import python_table
from pypaimon.table.source.split import is_native_split
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan
from pypaimon.execution.python.read.search.primary_key_full_text_read import PrimaryKeyFullTextRead
from pypaimon.execution.python.read.search.primary_key_full_text_scan import PrimaryKeyFullTextScan
from pypaimon.execution.python.read.search.primary_key_vector_read import PrimaryKeyVectorRead
from pypaimon.execution.python.read.search.primary_key_vector_scan import PrimaryKeyVectorScan
from pypaimon.execution.python.read.search.vector_search_read import BatchVectorSearchReadImpl, DataEvolutionVectorRead
from pypaimon.execution.python.read.search.vector_search_scan import DataEvolutionVectorScan
from pypaimon.tests.index import hybrid_search_test as hybrid
from pypaimon.tests.index import pk_full_text_search_test as text
from pypaimon.tests.index import sorted_index_build_test as indexes
from pypaimon.tests.index import vector_search_test as vectors

golden_catalog = text.golden_catalog
source = text.source
pk_vector_table = vectors.pk_vector_table
pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason='pypaimon-rust not installed')]


@pytest.fixture
def table(rest_catalog):
    table = hybrid._table(rest_catalog[0], options={}, partial=True)
    table.create_global_index('label', index_type='btree')
    # Count actual table planning/reading in the native CI lanes, in addition
    # to the separate search APIs exercised below.
    read = table.new_read_builder()
    assert read.new_read().to_arrow(read.new_scan().plan().splits()).num_rows == 12
    return table


def _builder(table, family, *, filtered=False, partition=False, limit=3):
    if family == 'full-text':
        builder = text._builder(table, text='paimon', limit=limit)
    elif family == 'batch':
        builder = (table.new_batch_vector_search_builder().with_vector_column('embedding')
                   .with_query_vectors([[0., 0.], [7., 0.]]).with_limit(limit))
    else:
        builder = (table.new_vector_search_builder().with_vector_column('embedding')
                   .with_query_vector([0., 0.]).with_limit(limit))
    predicate = table.new_read_builder().new_predicate_builder()
    if filtered:
        builder.with_filter(predicate.equal('label', 'keep'))
    if partition:
        builder.with_partition_filter(predicate.equal('pt', 1))
    return builder


def _scan(builder, family):
    return builder.new_full_text_scan() if family == 'full-text' else builder.new_vector_search_scan()


def _python_reader(builder, family):
    # Use the captured query with an explicitly selected Python reader.
    builder = pickle.loads(pickle.dumps(builder))
    builder._table = builder._table
    return _reader(builder, family)


def _reader(builder, family):
    if family == 'full-text':
        return builder.new_full_text_read()
    return builder.new_batch_vector_search_read() if family == 'batch' else builder.new_vector_search_read()


def _read(reader, family, plan):
    return reader.read_batch_plan(plan) if family == 'batch' else [reader.read_plan(plan)]


def _scores(result):
    from pypaimon_rust import GlobalIndexResult
    if isinstance(result, GlobalIndexResult):
        if result.is_split_result():
            return {p[:4]: p[4] for p in result.positions()}
        return result.row_ids()
    if hasattr(result, 'positions'):
        return {(p.partition_bytes, p.bucket, p.data_file_name, p.row_position): p.score for p in result.positions}
    getter = result.score_getter() if not result.is_empty() else None
    return {row_id: getter(row_id) for row_id in result.results()}


def _assert_results(actual, expected):
    assert len(actual) == len(expected)
    for a, b in zip(actual, expected):
        assert _scores(a) == pytest.approx(_scores(b), abs=1e-6)


def _native_only():
    stack = ExitStack()
    for cls in [DataEvolutionVectorScan, DataEvolutionFullTextScan,
                PrimaryKeyVectorScan, PrimaryKeyFullTextScan]:
        stack.enter_context(patch.object(cls, 'scan', side_effect=AssertionError('Python search scan ran')))
    for cls, method in [(DataEvolutionVectorRead, 'read_plan'), (DataEvolutionFullTextRead, 'read_plan'),
                        (BatchVectorSearchReadImpl, 'read_batch_plan'), (PrimaryKeyVectorRead, 'read_plan'),
                        (PrimaryKeyFullTextRead, 'read_plan')]:
        stack.enter_context(patch.object(cls, method, side_effect=AssertionError('Python search read ran')))
    return stack


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
@pytest.mark.parametrize('mode', ['fast', 'full', 'detail'])
@pytest.mark.parametrize('filtered,partition', [(False, False), (True, False), (False, True)])
def test_explicit_native_plan_and_read_avoid_python_search(table, family, mode, filtered, partition):
    table = table.copy({'vector-index.search-mode': mode, 'full-text-index.search-mode': mode})
    classic = _builder(python_table(table), family, filtered=filtered, partition=partition)
    expected_plan = _scan(classic, family).scan()
    expected = _read(_reader(classic, family), family, expected_plan)
    native = _builder(table, family, filtered=filtered, partition=partition)
    with _native_only():
        plan = _scan(native, family).scan()
        actual = _read(_reader(native, family), family, plan)
    assert plan.snapshot().id == expected_plan.snapshot().id
    _assert_results(actual, expected)
    _assert_results(_read(_reader(native, family), family, pickle.loads(pickle.dumps(plan))), expected)


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
@pytest.mark.parametrize('transport', ['pickle-plan', 'pickle-reader', 'pickle-both', 'pickle-scan'])
def test_transported_plan_uses_captured_snapshot_without_replanning(table, family, transport):
    native = _builder(table, family, limit=20)
    scan = _scan(native, family)
    if transport == 'pickle-scan':
        scan = pickle.loads(pickle.dumps(scan))
    plan = scan.scan()
    reader = _reader(native, family)
    expected = _read(reader, family, plan)
    snapshot = plan.snapshot().id
    captured = pickle.dumps(plan.splits())
    indexes._append(table, hybrid._rows(12, 4), hybrid.SCHEMA)
    if transport in ('pickle-plan', 'pickle-both'):
        plan = pickle.loads(pickle.dumps(plan))
    if transport in ('pickle-reader', 'pickle-both'):
        reader = pickle.loads(pickle.dumps(reader))
    with _native_only():
        actual = _read(reader, family, plan)
    assert plan.snapshot().id == snapshot
    assert pickle.dumps(plan.splits()) == captured
    _assert_results(actual, expected)


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_sdk_plan_reconstruction_selects_only_the_requested_sources(table, family):
    builder = _builder(table, family, limit=20)
    plan = _scan(builder, family).scan()
    captured = plan.splits()
    assert len(captured) > 1
    reader = _reader(builder, family)
    with _native_only():
        empty = type(plan)([], plan.snapshot())
        results = _read(reader, family, empty)
        assert len(results) == (2 if family == 'batch' else 1)
        assert all(result.is_empty() for result in results)
        subset = type(plan)(captured[:1], plan.snapshot())
        actual = _read(pickle.loads(pickle.dumps(reader)), family, pickle.loads(pickle.dumps(subset)))
        expected = (reader.read_batch(captured[:1]) if family == 'batch' else [reader.read(captured[:1])])
    _assert_results(actual, expected)
    assert pickle.dumps(plan.splits()) == pickle.dumps(captured)
    assert all(set(_scores(part)) < set(_scores(full))
               for part, full in zip(actual, _read(reader, family, plan)))


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_reader_filter_applies_to_explicit_sources_without_replanning(table, family):
    plan = _scan(_builder(table, family, limit=20), family).scan()
    captured_sources = pickle.dumps(plan.splits())
    classic = _builder(python_table(table), family, filtered=True, limit=20)
    classic_plan = _scan(_builder(python_table(table), family, limit=20), family).scan()
    expected = _read(_reader(classic, family), family, classic_plan)
    reader = _reader(_builder(table, family, filtered=True, limit=20), family)
    with _native_only():
        actual = _read(reader, family, pickle.loads(pickle.dumps(plan)))
    _assert_results(actual, expected)
    assert pickle.dumps(plan.splits()) == captured_sources


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_reader_modes_do_not_expand_the_captured_plan(table, family):
    fast = table.copy({'vector-index.search-mode': 'fast', 'full-text-index.search-mode': 'fast'})
    native = _builder(fast, family, limit=20)
    plan = _scan(native, family).scan()
    read_builder = _builder(table, family, limit=20)
    if family != 'full-text':
        read_builder.with_options({'vector-index.search-mode': 'full'})
    reader = _reader(read_builder, family)
    transported = pickle.loads(pickle.dumps(plan))
    expected = _read(reader, family, transported)
    actual = _read(reader, family, plan)
    _assert_results(actual, expected)
    assert all(set(_scores(result)) <= set(range(8)) for result in actual)


@pytest.mark.parametrize('family', ['vector', 'batch'])
def test_reader_table_options_apply_to_captured_sources(rest_catalog, family):
    table = hybrid._table(rest_catalog[0], indexed=False)
    scan_builder = _builder(table.copy({'fields.embedding.distance.metric': 'l2'}), family, limit=2)
    plan = _scan(scan_builder, family).scan()
    read_builder = _builder(table.copy({'fields.embedding.distance.metric': 'inner_product'}),
                            family, limit=2)
    if family == 'vector':
        read_builder.with_query_vector([1., 0.])
    else:
        read_builder.with_query_vectors([[1., 0.], [2., 0.]])
    reader = _reader(read_builder, family)
    expected = _read(reader, family, pickle.loads(pickle.dumps(plan)))
    _assert_results(_read(reader, family, plan), expected)
    assert all(set(_scores(result)) == {6, 7} for result in expected)


@pytest.mark.parametrize('family', ['vector', 'batch'])
@pytest.mark.parametrize('metric', [None, 'cosine'])
@pytest.mark.parametrize('index_type', ['ivf-flat', 'diskann'])
def test_raw_native_plans_use_java_configured_indexer_default(rest_catalog, family, metric, index_type):
    options = {
        'global-index.%s.index-columns' % index_type: 'embedding', 'fields.other.distance.metric': 'l2',
    }
    if metric is not None:
        options[index_type.strip().lower() + '.distance.metric'] = metric
    table = hybrid._table(rest_catalog[0], indexed=False, options=options)
    builder = _builder(table, family, limit=2)
    builder.with_options({'fields.other.metric': 'l2'})
    if family == 'vector':
        builder.with_query_vector([1., 0.])
    else:
        builder.with_query_vectors([[1., 0.], [2., 0.]])
    with _native_only():
        plan = _scan(builder, family).scan()
        actual = _read(_reader(builder, family), family, plan)
    assert all(split.index_type() == index_type.strip().lower() for split in plan.splits())
    expected = _read(_python_reader(builder, family), family, pickle.loads(pickle.dumps(plan)))
    _assert_results(actual, expected)
    assert all(set(_scores(result)) == ({6, 7} if metric is None else {1, 2}) for result in actual)


def test_scan_and_execute_reject_mixed_persisted_vector_formats(table):
    table.create_global_index('embedding', index_type='ivf-sq', options={
        'ivf-sq.dimension': '2', 'ivf-sq.nlist': '1', 'ivf-sq.distance.metric': 'l2'})
    classic = _builder(python_table(table), 'vector')
    with pytest.raises(ValueError, match='multiple index types'):
        classic.new_vector_search_scan().scan()
    for family in ('vector', 'batch'):
        builder = _builder(table, family)
        with _native_only(), pytest.raises(Exception, match='multiple index types'):
            builder.new_vector_search_scan().scan()
        with _native_only(), pytest.raises(Exception, match='multiple index types'):
            (builder.execute_batch_local() if family == 'batch' else builder.execute_local())


@pytest.mark.parametrize('family', ['vector', 'batch'])
def test_persisted_vector_family_ignores_other_columns_metric(table, family):
    assert table.options.to_map().get('fields.embedding.index-type') is None
    builder = _builder(table, family, limit=20).with_options({
        'fields.other.metric': 'inner_product', 'ivf-flat.distance.metric': 'l2'})
    with _native_only():
        plan = _scan(builder, family).scan()
        actual = _read(_reader(builder, family), family, plan)
        implicit = builder.execute_batch_local() if family == 'batch' else [builder.execute_local()]
    expected = _read(_python_reader(builder, family), family, pickle.loads(pickle.dumps(plan)))
    _assert_results(actual, expected)
    _assert_results(implicit, expected)


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_empty_native_plans_remain_transportable(rest_catalog, family):
    catalog, _ = rest_catalog
    table = indexes._create(catalog, schema=hybrid.SCHEMA)
    builder = _builder(table, family)
    with _native_only():
        plan = _scan(builder, family).scan()
        results = _read(_reader(builder, family), family, plan)
    assert plan.snapshot() is None
    assert plan.splits() == []
    assert all(result.is_empty() for result in results)
    with _native_only():
        copied_reader = pickle.loads(pickle.dumps(_reader(builder, family)))
        _assert_results(_read(copied_reader, family, pickle.loads(pickle.dumps(plan))), results)


def test_vector_scan_does_not_require_query_or_limit(table):
    builder = table.new_vector_search_builder().with_vector_column('embedding')
    with _native_only():
        plan = builder.new_vector_search_scan().scan()
    assert plan.snapshot() is not None and plan.splits()
    builder.with_query_vector([0., 0.]).with_limit(3)
    with _native_only():
        assert len(builder.new_vector_search_read().read_plan(plan).results()) == 3


def test_full_text_scan_does_not_require_limit(table):
    builder = text._builder(table, limit=None)
    with _native_only():
        plan = builder.new_full_text_scan().scan()
    assert plan.snapshot() is not None and plan.splits()
    builder.with_limit(3)
    with _native_only():
        assert len(builder.new_full_text_read().read_plan(plan).results()) == 3


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_plan_is_query_independent_and_pickle_preserves_native_sources(table, family):
    builder = _builder(table, family, limit=1)
    plan = _scan(builder, family).scan()
    captured = pickle.dumps(plan)
    restored = pickle.loads(captured)
    assert type(restored) is type(plan)
    if family == 'full-text':
        builder.with_query('content', text.match_query('lake'))
    elif family == 'batch':
        builder.with_query_vectors([[7., 0.], [0., 0.], [4., 0.]])
    else:
        builder.with_query_vector([7., 0.]).with_options({'ivf.nprobe': '1'})
    builder.with_limit(4)
    classic = _python_reader(builder, family)
    expected = _read(classic, family, pickle.loads(pickle.dumps(plan)))
    with _native_only():
        actual = _read(_reader(builder, family), family, plan)
    _assert_results(actual, expected)


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_ray_accepts_native_reader_and_transports_captured_sources(table, family):
    # Exercise the real Native task bridge with process-style serialization,
    # without rebuilding the SDK or starting another cluster in Native CI.
    from pypaimon.ray import vector_search, batch_vector_search, full_text_search
    from pypaimon.table.source.search_execution import SearchTaskExecutor
    module, execute = {
        'vector': (vector_search, vector_search._execute_vector_search),
        'batch': (batch_vector_search, batch_vector_search._execute_batch_vector_search),
        'full-text': (full_text_search, full_text_search._execute_full_text_search),
    }[family]
    classic = _builder(python_table(table), family, limit=20)
    expected = _read(_reader(classic, family), family, _scan(classic, family).scan())
    appended = []

    class SerializedExecutor(SearchTaskExecutor):
        def map(self, tasks, ordered=False):
            from pypaimon_rust import SearchTask, SearchTaskResult
            assert ordered
            assert all(type(task) is SearchTask for task in tasks)
            if not appended:
                indexes._append(table, hybrid._rows(12, 4), hybrid.SCHEMA)
                appended.append(True)
            for ordinal, task in enumerate(tasks):
                transported = pickle.loads(pickle.dumps(task))
                assert not transported.dependencies
                result = transported.execute()
                assert type(result) is SearchTaskResult
                yield ordinal, pickle.loads(pickle.dumps(result))

    with _native_only(), patch.object(module, 'RaySearchTaskExecutor', return_value=SerializedExecutor()):
        actual = execute(_builder(table, family, limit=20))
    _assert_results(actual if family == 'batch' else [actual], expected)
    assert appended


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
@pytest.mark.parametrize('filtered', [False, True])
def test_pickled_pk_plans_match_python(source, pk_vector_table, family, filtered):
    table = source[0] if family == 'full-text' else pk_vector_table

    def builder(value):
        if family == 'full-text':
            return text._builder(value)
        if family == 'batch':
            query = (value.new_batch_vector_search_builder().with_vector_column('embedding')
                     .with_query_vectors([[1., 0., 0., 0.], [0., 1., 0., 0.]]).with_limit(2))
        else:
            query = vectors._single(value, [1., 0., 0., 0.], 2)
        if filtered:
            query.with_filter(value.new_read_builder().new_predicate_builder().equal('id', 3))
        return query

    classic = builder(python_table(table))
    python_plan = _scan(classic, family).scan()
    expected = _read(_reader(classic, family), family, python_plan)
    native = builder(table)
    with _native_only():
        plan = _scan(native, family).scan()
        actual = _read(_reader(native, family), family, plan)
    assert plan.snapshot().id == expected[0].snapshot_id
    _assert_results(actual, expected)
    transported = pickle.loads(pickle.dumps(plan))
    _assert_results(_read(_reader(native, family), family, transported), expected)
    assert all(is_native_split(s.data_split()) for s in transported.splits())


def test_pk_native_search_uses_one_metric(pk_vector_table):
    from pypaimon.tests.primary_key_global_index_golden_test import _append_unindexed_vector

    table = pk_vector_table.copy({
        'vector-index.search-mode': 'full'})
    _append_unindexed_vector(table)
    predicate = table.new_read_builder().new_predicate_builder().is_in('id', [2, 5])
    search = vectors._single(table, [.1, 0., 0., 0.], 2).with_filter(predicate)
    with _native_only():
        plan = search.new_vector_search_scan().scan()
        assert any(s.uncovered_data_files() for s in plan.splits())
        direct = search.execute_local()
        captured = search.new_vector_search_read().read_plan(plan)
    for result in [direct, captured]:
        assert sorted(vectors._rows(table, result).column('id').to_pylist()) == [2, 5]
        assert [p[4] for p in result.positions()] == pytest.approx([0.09, 0.0])


@pytest.mark.parametrize('mode', ['fast', 'detail'])
def test_pk_transported_pruned_plan_preserves_coverage_in_fast_and_detail(
        pk_vector_table, mode, monkeypatch):
    import sys
    from pypaimon.execution.python.index.pk.primary_key_index_source_file import PrimaryKeyIndexSourceFile
    from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
    from pypaimon.execution.python.read.search.search_types import (
        PrimaryKeyVectorScanPlan,
        PrimaryKeyVectorSearchSplit,
    )

    def builder(source, filtered=True):
        value = source.copy({
            'vector-index.search-mode': mode,
        })
        search = vectors._single(value, [1., 0., 0., 0.], 2)
        if filtered:
            search = search.with_filter(
                value.new_read_builder().new_predicate_builder().equal('id', 3))
        return search

    classic = builder(python_table(pk_vector_table))
    base_plan = classic.new_vector_search_scan().scan()
    assert len(base_plan.splits()) == 1
    base_split = base_plan.splits()[0]
    assert len(base_split.payloads) == 1

    # Append a synthetic pruned sibling file after the real file so existing
    # payload ordinals stay unchanged while the payload becomes a strict superset.
    pruned_payload = copy(base_split.payloads[0])
    pruned_meta = copy(pruned_payload.global_index_meta)
    source_meta = PrimaryKeyIndexSourceMeta.from_index_file(base_split.payloads[0])
    expanded_sources = list(source_meta.source_files) + [
        PrimaryKeyIndexSourceFile('zzz-pruned.parquet', 3),
    ]
    pruned_meta.source_meta = PrimaryKeyIndexSourceMeta(
        source_meta.data_level, expanded_sources).serialize()
    pruned_payload.global_index_meta = pruned_meta

    pruned_split = PrimaryKeyVectorSearchSplit(
        base_split.data_split,
        (pruned_payload,),
        (),
        base_split.row_ranges_by_file,
    )
    pruned_plan = PrimaryKeyVectorScanPlan(
        base_plan.snapshot_id, [pruned_split], base_plan.snapshot())
    transported = pickle.loads(pickle.dumps(pruned_plan))

    expected = classic.new_vector_search_read().read_plan(transported)
    assert vectors._rows(pk_vector_table, expected).column('id').to_pylist() == [3]

    # Native consumer must work without optional paimon_vindex installed or repeating the filter.
    for name in [k for k in sys.modules if k == 'paimon_vindex' or k.startswith('paimon_vindex.')]:
        monkeypatch.setitem(sys.modules, name, None)
    monkeypatch.setitem(sys.modules, 'paimon_vindex', None)
    from pypaimon_rust import IndexFileMeta, PrimaryKeyVectorSearchSplit as SdkSplit, VectorScanPlan
    from pypaimon.execution.common.commit_rows import _index_row
    from pypaimon.execution.native.read.split_adapter import plan_split

    sdk_split = SdkSplit(plan_split(pruned_split.data_split), [IndexFileMeta._deserialize(_index_row(pruned_payload))],
                         [], {name: [(r.from_, r.to) for r in ranges]
                              for name, ranges in pruned_split.row_ranges_by_file.items()})
    transported = VectorScanPlan([sdk_split], pk_vector_table.snapshot(pruned_plan.snapshot_id))
    native_reader = pickle.loads(pickle.dumps(builder(pk_vector_table, filtered=False).new_vector_search_read()))
    with _native_only():
        actual = native_reader.read_plan(transported)
        with pytest.raises(ValueError, match="captured plan"):
            native_reader.read(transported.splits())
    _assert_results([actual], [expected])
    assert vectors._rows(pk_vector_table, actual).column('id').to_pylist() == [3]


@pytest.mark.parametrize('family', ['vector', 'full-text'])
def test_pk_plan_retains_snapshot_and_sources_after_primary_key_update(source, pk_vector_table, family):
    table = source[0] if family == 'full-text' else pk_vector_table
    native = table
    builder = text._builder(native) if family == 'full-text' else vectors._single(native, [1., 0., 0., 0.], 2)
    plan = _scan(builder, family).scan()
    expected = _read(_reader(builder, family), family, plan)
    expected_rows = vectors._rows(table, expected[0]).to_pylist()
    captured = plan.snapshot().id
    if family == 'full-text':
        schema = pa.schema([pa.field('id', pa.int32(), False), pa.field('content', pa.string())])
        rows = [{'id': 1, 'content': 'changed after the captured search'}, {'id': 100, 'content': 'new document'}]
    else:
        schema = pa.schema([pa.field('id', pa.int32(), False),
                            pa.field('embedding', pa.list_(pa.float32(), 4))])
        rows = [{'id': 1, 'embedding': [0., 0., 0., 1.]}, {'id': 100, 'embedding': [0., 0., 0., 1.]}]
    write = table.copy({'pk-vector.index.columns': None,
                        'pk-full-text.index.columns': None}).new_batch_write_builder()
    writer, commit = write.new_write(), write.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    assert table.snapshot_manager().get_latest_snapshot().id > captured
    with _native_only():
        actual = _read(_reader(builder, family), family, plan)
    with _native_only():
        transported = _read(pickle.loads(pickle.dumps(_reader(builder, family))), family,
                            pickle.loads(pickle.dumps(plan)))
    _assert_results(actual, expected)
    _assert_results(transported, expected)
    assert vectors._rows(table, actual[0]).to_pylist() == expected_rows
    assert vectors._rows(table, transported[0]).to_pylist() == expected_rows


@pytest.mark.parametrize('family', ['vector', 'batch', 'full-text'])
def test_public_sdk_plan_constructs_from_typed_sources_and_snapshot(table, family):
    from pypaimon_rust import datafusion as sdk

    builder = _builder(table, family)
    with _native_only():
        source = _scan(builder, family).scan()
        reader = _reader(builder, family)
        expected = _read(reader, family, source)
        full_text = family == 'full-text'
        native = pickle.loads(pickle.dumps(source))
        assert type(reader) is (sdk.FullTextRead if full_text else
                                sdk.BatchVectorRead if family == "batch" else sdk.VectorRead)
        cls = sdk.FullTextScanPlan if full_text else sdk.VectorScanPlan
        reconstructed = cls(native.splits(), native.snapshot())
        assert reconstructed.snapshot().id == source.snapshot().id
        assert all(isinstance(split, (sdk.IndexFullTextSearchSplit, sdk.RawFullTextSearchSplit))
                   if full_text else isinstance(split, (sdk.IndexVectorSearchSplit, sdk.RawVectorSearchSplit))
                   for split in reconstructed.splits())
        assert not hasattr(reconstructed, 'metadata') and not hasattr(reconstructed, 'snapshot_id')
        with patch('pypaimon.index.index_file_meta.IndexFileMeta.__init__',
                   side_effect=AssertionError("Decoded index metadata in Python")):
            files = [file for split in reconstructed.splits()
                     if isinstance(split, (sdk.IndexFullTextSearchSplit, sdk.IndexVectorSearchSplit))
                     for file in (split.full_text_index_files() if full_text else split.vector_index_files())]
            assert files and all(isinstance(file, sdk.IndexFileMeta) for file in files)
            transported = pickle.loads(pickle.dumps(reconstructed))
            actual = _read(pickle.loads(pickle.dumps(reader)), family, transported)
    assert pickle.dumps(transported.splits()) == pickle.dumps(source.splits())
    _assert_results(actual, expected)
