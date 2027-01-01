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

"""Backend scan and reader lifetimes, captured selections and worker reconstruction."""

from dataclasses import replace
import pickle
from copy import copy
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.split_utils import SCAN_PLANS, mock_native_split
from pypaimon.execution.native.read import table_read as native_read_api
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.execution.python.read.plan import Plan
from pypaimon.utils.range import Range

pytestmark = pytest.mark.execution_defaults


def test_native_read_and_scan_reuse_sdk_handles(tmp_path):
    import pypaimon_rust as sdk
    builder = _table(tmp_path, native=True).new_read_builder()
    scan, read = builder.new_scan(), builder.new_read()
    planner, reader = scan._execution, read._execution
    assert isinstance(planner, sdk.TableScan)
    assert isinstance(reader, sdk.TableRead)
    assert read.to_arrow(scan.plan())['id'].to_pylist() == [1, 2, 3]
    assert scan._execution is planner
    assert read._execution is reader
    scan.with_shard(0, 2)
    read = replace(read, limit=1)
    assert scan._execution is not planner
    assert read._execution is not reader
    assert read.to_arrow(scan.plan()).num_rows == 1


@pytest.fixture
def table(tmp_path):
    return _table(tmp_path, native=False)


def _table(tmp_path, native, options=None, primary_keys=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())]), options=options, primary_keys=primary_keys)
    catalog.create_table('default.protocol', schema, False)
    table = catalog.get_table('default.protocol')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': pa.array([1, 2, 3], type=pa.int32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


@pytest.mark.parametrize('native', [False, True])
def test_backend_builders_and_balanced_shards(tmp_path, native):
    table = _table(tmp_path, native)
    batch = table.new_read_builder()
    stream = table.new_stream_read_builder()
    scan, reader = batch.new_scan(), batch.new_read()
    backend = 'native' if native else 'python'
    for obj in (batch, stream, scan, reader, stream.new_read()):
        assert type(obj).__module__.startswith(f'pypaimon.execution.{backend}.')

    # Split a single file between workers. The SDK default assigns whole files.
    batch.with_limit(1)
    for index in range(3):
        plan = scan.with_shard(index, 3).plan()
        assert reader.to_arrow(plan.splits()).to_pydict() == {'id': [index + 1]}
    shuffled = table.new_read_builder().new_scan().with_chunk_shuffle(seed=42, chunk_size=1)
    with reader.to_arrow_batch_reader(shuffled.plan()) as batches:
        assert sorted(batches.read_all()['id'].to_pylist()) == [1, 2, 3]


@pytest.mark.parametrize('native', [False, True])
def test_invalid_range_keeps_previous_plan(tmp_path, native):
    table = _table(tmp_path, native, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    builder = table.new_read_builder()
    scan = builder.new_scan().with_row_ranges([(1, 1)])
    reader = builder.new_read()
    assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [2]}

    reversed_range = Range(1, 2)
    reversed_range.to = 0
    for invalid, error in [(reversed_range, ValueError), ((0.5, 1.5), TypeError), ((0, 2 ** 63), OverflowError)]:
        with pytest.raises(error):
            scan.with_row_ranges([(0, 0), invalid])
        assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [2]}


@pytest.mark.parametrize('native', [False, True])
def test_scan_round_trip_keeps_only_the_configured_selection(tmp_path, native):
    table = _table(tmp_path, native, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    builder = table.new_read_builder().with_projection(['id'])
    scan = builder.new_scan()
    ranges = [Range(0, 0)]
    assert scan.with_row_ranges(ranges) is scan
    ranges[0].to = 2
    ranges.clear()
    with pytest.raises(ValueError, match="Invalid range"):
        scan.with_row_ranges([(2, 1)])
    plan, stats = scan.scan_with_stats()
    assert stats is not None
    assert builder.new_read().to_arrow(plan).to_pydict() == {'id': [1]}
    restored = pickle.loads(pickle.dumps(scan))
    assert restored.read_type == tuple(builder.read_type())
    assert builder.new_read().to_arrow(restored.plan()).to_pydict() == {'id': [1]}
    restored.with_row_ranges([Range(1, 2)])
    assert builder.new_read().to_arrow(restored.plan()).to_pydict() == {'id': [2, 3]}
    restored.with_row_ranges([])
    assert builder.new_read().to_arrow(restored.plan()).num_rows == 0
    assert builder.new_read().to_arrow(scan.plan()).to_pydict() == {'id': [1]}


def test_scan_uses_the_request_captured_before_authorization(table):
    builder = table.new_read_builder().with_projection(['id'])
    scan = builder.new_scan().with_slice(0, 1)

    def authorize(select):
        # A configuration change during authorization belongs to the next plan.
        assert list(select) == ['id']
        assert scan.with_slice(1, 2) is scan

    scan._query_auth_fn = authorize
    reader = builder.new_read()
    assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [1]}
    assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [2]}


@pytest.mark.parametrize('native', [False, True])
def test_scan_needs_no_public_file_scanner(tmp_path, native):

    builder = _table(tmp_path, native).new_read_builder()
    scan = builder.new_scan()
    assert type(scan).__module__.startswith('pypaimon.execution.native.' if native else 'pypaimon.execution.python.')
    assert not hasattr(scan, 'file_scanner')
    if native:
        from pypaimon_rust import TableScan as RustTableScan
        assert isinstance(scan._execution, RustTableScan)
    scan.with_slice(0, 1)
    first = scan.plan()
    second, stats = scan.with_slice(1, 2).scan_with_stats()
    assert stats is not None
    assert builder.new_read().to_arrow(first).to_pydict() == {'id': [1]}
    assert builder.new_read().to_arrow(second).to_pydict() == {'id': [2]}


def test_empty_python_plan_does_not_open_a_native_reader(tmp_path):
    reader = _table(tmp_path, native=True).new_read_builder().new_read()
    with patch.object(native_read_api, 'read_batches', side_effect=AssertionError('opened native reader')):
        assert list(reader.to_iterator(Plan([]))) == []


def test_native_split_round_trip_preserves_selection(tmp_path):
    from pypaimon.table.source.indexed_split import IndexedSplit

    builder = _table(tmp_path, native=True).new_read_builder()
    split, = builder.new_scan().plan().splits()
    selected = IndexedSplit(split, [Range(1, 2)])
    restored = pickle.loads(pickle.dumps(selected))
    assert builder.new_read().to_arrow([restored]).to_pydict() == {'id': [2, 3]}


def test_python_reader_keeps_the_public_request_and_state_separate(table):
    builder = table.new_read_builder().with_projection(['id'])
    projection = builder.output_projection()
    read = builder.new_read()
    scan = builder.new_scan()
    assert read.output_projection is projection
    assert read._execution.output_projection is None
    assert not {'_scan_read_type', '_adapter_read_type', '_parquet_row_group_cache'} & vars(read).keys()
    assert '_file_scanner_cache' not in vars(scan)
    plan = scan.plan()
    read = replace(read, limit=1)
    assert read.to_arrow(plan)['id'].to_pylist() == [1]
    read = replace(read, limit=2)
    assert [row.get_field(0) for row in read.to_iterator(plan)] == [1, 2]
    assert read.output_projection is projection


@pytest.mark.parametrize('native', [False, True])
def test_copied_read_uses_its_own_options(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    original = builder.new_read()
    read = replace(original, limit=1, include_row_kind=True)
    assert read.to_arrow(plan).to_pydict() == {'_row_kind': ['+I'], 'id': [1]}
    assert [row.get_field(0) for row in read.to_iterator(plan)] == [1]
    assert original.to_arrow(plan).to_pydict() == {'id': [1, 2, 3]}


@pytest.mark.parametrize('native', [False, True])
def test_read_reuses_the_bound_executor_and_isolates_copies(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    short = replace(read, limit=1)
    read = replace(read, limit=2)
    assert short.to_arrow(plan)['id'].to_pylist() == [1]
    with read.to_arrow_batch_reader(plan) as batches:
        assert batches.read_all()['id'].to_pylist() == [1, 2]
    read = replace(read, limit=3)
    assert [row.get_field(0) for row in read.to_iterator(plan)] == [1, 2, 3]
    assert short.to_arrow(plan)['id'].to_pylist() == [1]


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('limit', [None, 2])
def test_open_batch_stream_keeps_its_limit_and_row_kind(tmp_path, native, limit):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    read = replace(read, limit=limit, include_row_kind=True)
    with read.to_arrow_batch_reader(plan) as first:
        read = replace(read, limit=1, include_row_kind=False)
        assert read.to_arrow(plan).to_pydict() == {'id': [1]}
        ids = [1, 2, 3][:limit]
        assert first.read_all().to_pydict() == {'_row_kind': ['+I'] * len(ids), 'id': ids}


@pytest.mark.parametrize('native', [False, True])
def test_read_round_trip_rebuilds_worker_handles(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder().for_update()
    read = builder.new_read()
    plan = builder.new_scan().plan()
    assert read.to_arrow(plan).num_rows == 3
    short = builder.with_limit(1).new_read()
    restored, short = pickle.loads(pickle.dumps((read, short)))
    assert '_execution' not in vars(restored)
    restored = replace(restored, limit=2)
    assert restored.update_read and short.update_read
    assert restored.to_arrow(plan).to_pydict() == {'id': [1, 2]}
    assert short.to_arrow(plan).to_pydict() == {'id': [1]}


@pytest.mark.parametrize('native', [False, True])
def test_ray_worker_preserves_reader_options_without_capturing_handles(tmp_path, native):
    from pypaimon.ray.split_provider import PreResolvedSplitProvider

    builder = _table(tmp_path, native).new_read_builder().for_update().with_projection({'key': 'id'})
    builder.with_filter('id > 1')
    reader = builder.new_read()
    plan = builder.new_scan().plan()
    assert reader.to_arrow(plan).to_pydict() == {'key': [2, 3]}
    factory = PreResolvedSplitProvider.from_read(reader, plan).reader_factory(limit=1)
    worker = pickle.loads(pickle.dumps(factory))()
    assert worker.update_read
    assert worker.to_arrow(plan).to_pydict() == {'key': [2]}
    assert reader.to_arrow(plan).to_pydict() == {'key': [2, 3]}


@pytest.mark.parametrize('native', [False, True])
def test_copied_scan_applies_slice_independently(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    scan = builder.new_scan()
    sliced = copy(scan).with_slice(0, 1)
    assert builder.new_read().to_arrow(sliced.plan())['id'].to_pylist() == [1]
    assert builder.new_read().to_arrow(scan.plan())['id'].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize('native', [False, True])
def test_scan_captures_update_mode_independently_of_later_builder_changes(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    ordinary = builder.new_scan()
    update = builder.for_update().new_scan()
    assert update.with_shard(0, 1).update_read
    assert not ordinary.update_read
    assert builder.new_read().update_read


def test_cached_scanner_does_not_modify_previous_plan_statistics(table):
    scan = table.new_read_builder().new_scan()
    plan, stats = scan.scan_with_stats()
    assert stats.entries_total == 1
    scan.plan()
    assert plan.stats().entries_total == 1


def test_failed_statistics_scan_restores_regular_planning(table):
    scan = table.new_read_builder().new_scan()
    scanner = scan._file_scanner()
    with patch.object(scanner, 'scan', side_effect=OSError('scan failed')):
        with pytest.raises(OSError, match='scan failed'):
            scan.scan_with_stats()
    assert scanner.scan_stats is None


@pytest.mark.parametrize('backend', ['python', 'native'])
@pytest.mark.parametrize('method', ['read_rows', 'to_arrow_batch_reader', 'managed_arrow_batch_reader'])
def test_bound_read_uses_live_configuration_and_selected_executor(tmp_path, backend, method):
    table = _table(tmp_path, native=backend == 'native')
    splits = table.new_read_builder().new_scan().plan().splits()
    read = table.new_read_builder().new_read()
    read = replace(read, limit=2)
    closed = []

    def native_batches(config, splits, **kwargs):
        values = [1, 2, 3][:config.limit]
        batch = pa.record_batch([pa.array(values, type=pa.int32())], names=['id'])
        if config.include_row_kind or kwargs['internal_rows']:
            batch = pa.record_batch(
                [pa.array(['+I'] * len(values)), batch.column(0)], names=['rowkind', 'id'])

        def batches():
            try:
                yield batch
            finally:
                closed.append(True)
        return pa.RecordBatchReader.from_batches(batch.schema, batches())

    with patch('pypaimon.execution.native.read.table_read.native_read', side_effect=native_batches) as native, \
            patch.object(PythonTableRead, '_create_reader_for_split', autospec=True,
                         side_effect=PythonTableRead._create_reader_for_split) as python:
        if method == 'read_rows':
            values = [row.get_field(0) for row in read.to_iterator(splits)]
        else:
            open_reader = read.to_arrow_batch_reader if method == 'to_arrow_batch_reader' else (
                read._to_managed_arrow_batch_reader)
            with open_reader(splits, parallelism=1) as batches:
                assert batches.schema.names == ['id']
                values = [value for batch in batches for value in batch.column('id').to_pylist()]
    assert values == [1, 2]
    assert read.limit == 2 and not read.include_row_kind
    if backend == 'native':
        native.assert_called_once()
        assert native.call_args[0][0].limit == 2
        python.assert_not_called()
        assert closed == [True]
    else:
        native.assert_not_called()
        python.assert_called_once()


@pytest.mark.parametrize('method', ['to_arrow_batch_reader', '_to_managed_arrow_batch_reader'])
def test_native_reader_returns_a_pyarrow_stream(tmp_path, method):
    builder = _table(tmp_path, native=True).new_read_builder()
    plan = builder.new_scan().plan()
    with getattr(builder.new_read(), method)(plan) as reader:
        assert isinstance(reader, pa.RecordBatchReader)
        assert reader.read_next_batch().to_pydict() == {'id': [1, 2, 3]}
    reader.close()


def test_native_shard_update_returns_a_pyarrow_stream(tmp_path):
    table = _table(tmp_path, native=True, options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    update = table.new_batch_write_builder().new_update()
    update.with_read_projection(['id'])
    update.with_update_type(['id'])
    shard = update.new_shard_updator(0, 1)
    try:
        with shard.arrow_reader() as reader:
            assert isinstance(reader, pa.RecordBatchReader)
            assert reader.read_next_batch().to_pydict() == {'id': [1, 2, 3]}
    finally:
        shard.close()


def test_empty_native_arrow_read_uses_rust_schema_without_polling(tmp_path):
    read = _table(tmp_path, native=True).new_read_builder().new_read()
    with patch.object(read, '_output_arrow_schema', side_effect=AssertionError('Python schema')):
        reader = read.to_arrow_batch_reader([])
        assert reader.schema.names == ['id']
        assert reader.schema.field('id').metadata[b'PARQUET:field_id'] == b'0'
        assert reader.read_all().num_rows == 0
        assert read.to_arrow([]).schema.equals(reader.schema, check_metadata=True)


@pytest.mark.parametrize('failure', [False, True])
def test_python_all_files_leaves_the_batch_scanner_unchanged(table, failure):
    execution = table.new_read_builder().new_scan()
    scanner = execution._file_scanner()
    scanner.skip_level0 = True
    expected = Plan([], 9)

    def scan(current):
        assert current.skip_level0 is False
        assert scanner.skip_level0 is True
        if failure:
            raise OSError('planning failed')
        return expected

    with patch.object(type(scanner), 'scan', scan):
        if failure:
            with pytest.raises(OSError, match='planning failed'):
                execution.plan(all_files=True)
        else:
            assert execution.plan(all_files=True) is expected
    assert execution._file_scanner() is scanner
    assert scanner.skip_level0 is True


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
def test_bound_scan_uses_live_configuration_without_creating_a_python_scanner(tmp_path, plan_scan):
    scan = _table(tmp_path, native=True).new_read_builder().new_scan()
    from pypaimon_rust import Plan as NativePlan
    scan.with_shard(0, 2)
    expected = NativePlan(9, [])
    with patch('pypaimon.execution.native.read.plan.create_scan', return_value=Mock(
            plan=Mock(return_value=expected))) as native, \
            patch.object(PythonTableScan, '_create_file_scanner', side_effect=AssertionError('Python scanner created')):
        result = plan_scan(scan)
    assert result is expected
    assert native.call_args[0][0].shard == (0, 2)
    native.return_value.plan.assert_called_once()
    assert not hasattr(scan, 'file_scanner')


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
def test_bound_scan_does_not_turn_preparation_failure_into_an_empty_plan(tmp_path, plan_scan):
    scan = _table(tmp_path, native=True).new_read_builder().new_scan()
    with patch('pypaimon.execution.native.read.plan.create_scan', side_effect=OSError('prepare failed')), \
            patch.object(PythonTableScan, '_create_file_scanner', side_effect=AssertionError('Python scanner created')):
        with pytest.raises(OSError, match='prepare failed'):
            plan_scan(scan)
    assert not hasattr(scan, 'file_scanner')


@pytest.mark.parametrize('ordered', [False, True])
def test_bound_batches_preserve_the_requested_order_mode(tmp_path, ordered):
    read = _table(tmp_path, native=True).new_read_builder().new_read()
    split = mock_native_split()
    with patch('pypaimon.execution.native.read.table_read.native_read', return_value=[]) as native:
        assert list(native_read_api.read_batches(read, [split], parallelism=3, ordered=ordered)) == []
    assert native.call_args[1]['parallelism'] == 3
    assert native.call_args[1]['ordered'] is ordered


def test_python_scanner_uses_private_cache_and_captured_configuration(table):
    scan = table.new_read_builder().new_scan().with_shard(1, 3)
    execution = scan
    scanner = execution._file_scanner()
    assert execution._file_scanner() is scanner
    request = scanner._request
    assert request.shard == (1, 3)
    assert '_python_file_scanner' not in vars(scan)
    scan.with_shard(0, 3)
    assert execution._file_scanner() is not scanner
    assert scanner._request.shard == (1, 3)


def test_row_kind_is_separate_from_projected_fields(tmp_path):
    from pypaimon.execution.native.read.row_iterator import native_rows
    from pypaimon.table.row.row_kind import RowKind

    table = _table(tmp_path, native=True)
    kinds = ['+I', '-U', '+U', '-D']
    batch = pa.record_batch([pa.array(kinds), pa.array([1, 2, 3, 4])], names=['rowkind', 'id'])
    rows = native_rows([batch], table, table.fields)
    assert [(row.get_row_kind(), row.get_field(0), len(row)) for row in rows] == [
        (RowKind.from_string(kind), i, 1) for i, kind in enumerate(kinds, 1)]
    invalid = pa.record_batch([pa.array(['?']), pa.array([1])], names=['rowkind', 'id'])
    with pytest.raises(ValueError, match='Unknown row kind'):
        next(native_rows([invalid], table, table.fields))


def test_conflict_rewrite_keeps_staged_plan_captured(tmp_path):
    pytest.importorskip('ray')
    from pypaimon.ray.row_id_conflict_rewriter import _rewrite_group
    from pypaimon.execution.python.write.row_id_rewrite import RowIdRewriteGroup

    table = _table(tmp_path, native=True)
    plan = table.new_read_builder().new_scan().plan()
    group = RowIdRewriteGroup(['id'], plan, plan)
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError('materialized staged splits')), \
            patch('ray.data.read_datasource') as read, \
            patch('pypaimon.ray.data_evolution_merge_join.distributed_update_apply',
                  return_value=([], 3, 0)) as update:
        assert _rewrite_group(table, group, num_partitions=1) == []
        assert read.call_args[0][0]._read_input() is plan
        assert update.call_args[1]['estimated_num_rows'] == 3
        assert update.call_args[1]['estimated_size_bytes'] > 0


@pytest.mark.parametrize('wrapper,expected', [
    ('slice', [1]), ('index', [2]), ('nested', [2]), ('overshoot', [2, 3]), ('overlap', [1, 2, 3]),
])
@pytest.mark.parametrize('evolution', [False, True])
def test_native_split_inside_python_selectors(tmp_path, wrapper, expected, evolution):
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.table.source.sliced_split import SlicedSplit
    from pypaimon.table.source.split import split_files
    from pypaimon.ray.split_provider import _chunk_metadata
    from pypaimon.tests.table_utils import python_table

    options = {'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'}
    table = _table(tmp_path, native=True, options=options if evolution else None)
    split, = table.new_read_builder().new_scan().plan().splits()
    name = split_files(split)[0].file_name
    if wrapper == 'slice':
        selected = SlicedSplit(split, {name: (0, 1)})
    elif wrapper == 'index':
        selected = IndexedSplit(split, [Range(1, 1)])
    elif wrapper == 'overshoot':
        selected = IndexedSplit(split, [Range(1, 4)])
    elif wrapper == 'overlap':
        selected = IndexedSplit(split, [Range(0, 1), Range(1, 2)])
    else:
        selected = IndexedSplit(SlicedSplit(split, {name: (1, 3)}), [Range(0, 1)])
    for view in (table, python_table(table)):
        read = view.new_read_builder().new_read()
        assert read.to_arrow([selected])['id'].to_pylist() == expected
        with read.to_arrow_batch_reader([selected]) as batches:
            assert batches.read_all()['id'].to_pylist() == expected
        assert [row.get_field(0) for row in read.to_iterator([selected])] == expected
        count, size, paths = _chunk_metadata([selected], view)
        assert count == len(expected)
        assert size > 0
        assert len(paths) == 1 and paths[0].endswith(name)
    assert split.row_ranges() is None
    assert table.new_read_builder().new_read().to_arrow([split])['id'].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize('native', [False, True])
def test_torch_selectors_use_the_table_reader(tmp_path, native):
    pytest.importorskip('torch')
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.table.source.sliced_split import SlicedSplit
    from pypaimon.table.source.split import split_files
    from pypaimon.tests.table_utils import python_table

    table = _table(tmp_path, native=True, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    split, = table.new_read_builder().new_scan().plan().splits()
    view = table if native else python_table(table)
    reader = view.new_read_builder().new_read()
    dataset = reader.to_torch([IndexedSplit(split, [Range(1, 4)])])
    assert len(dataset) == 2
    assert dataset[:] == [{'id': 2}, {'id': 3}]
    sliced = SlicedSplit(split, {split_files(split)[0].file_name: (0, 1)})
    limited = view.new_read_builder().with_limit(1).new_read()
    assert list(limited.to_torch([sliced], streaming=True)) == [{'id': 1}]


@pytest.mark.parametrize('ids, error', [
    (pa.array([0], type=pa.int32()), TypeError),
    (pa.array([None], type=pa.int64()), ValueError),
])
@pytest.mark.parametrize('native', [False, True])
def test_scanner_rejects_invalid_arrow_ids_without_changing_selection(tmp_path, ids, error, native):
    table = _table(tmp_path, native=native, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    scan = table.new_read_builder().new_scan()
    scan.with_row_ranges([Range(0, 0)])
    with pytest.raises(error, match='int64 row IDs|cannot contain nulls'):
        scan.with_row_ranges(ids)
    assert table.new_read_builder().new_read().to_arrow(scan.plan()).to_pydict() == {'id': [1]}


@pytest.mark.parametrize('native', [False, True])
def test_index_and_distribution_checks_leave_the_previous_request_intact(tmp_path, native):
    table = _table(tmp_path, native, options={'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    builder = table.new_read_builder()
    scan = builder.new_scan().with_row_ranges([Range(1, 2)]).with_shard(0, 1)
    with pytest.raises(ValueError, match='mutually exclusive'):
        scan.with_global_index_result(object())
    with pytest.raises(ValueError, match='with_shard'):
        scan.with_slice(0, 1)
    assert builder.new_read().to_arrow(scan.plan()).to_pydict() == {'id': [2, 3]}


@pytest.mark.parametrize('native', [False, True])
def test_table_scan_validates_selection_for_each_table_type(tmp_path, native):
    table = _table(tmp_path / 'pk', native, primary_keys=['id'], options={'bucket': '1'})
    with pytest.raises(NotImplementedError, match='Primary key tables'):
        table.new_read_builder().new_scan().with_slice(0, 1)
    table = _table(tmp_path / 'tracked', native, options={'row-tracking.enabled': 'true', 'bucket': '-1'})
    with pytest.raises(ValueError, match='data evolution'):
        table.new_read_builder().new_scan().with_row_ranges([Range(0, 1)])


def test_point_reads_reuse_native_reader_and_restore_it_on_worker(tmp_path):

    table = _table(tmp_path, native=True, options={'row-tracking.enabled': 'true'})
    builder = table.new_read_builder().with_projection(['id'])
    plan = builder.new_scan().plan()
    read = builder.new_read()
    with patch.object(native_read_api, 'prepare_read', wraps=native_read_api.prepare_read) as create:
        for ids in ([2, 0, 2], [1], [2, 2]):
            assert read._read_row_ids(plan, ids).to_pydict() == {'id': [i + 1 for i in ids]}
        assert create.call_count == 1
        restored = pickle.loads(pickle.dumps(read))
        assert restored._read_row_ids(plan, [2]).to_pydict() == {'id': [3]}
        assert create.call_count == 2


@pytest.mark.parametrize('evolution', [False, True])
def test_limited_torch_reader_reused_for_point_reads(tmp_path, evolution):
    pytest.importorskip('torch')

    table = _table(tmp_path, native=True, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': str(evolution).lower()})
    builder = table.new_read_builder().with_projection(['id']).with_limit(2)
    dataset = builder.new_read().to_torch(builder.new_scan().plan())
    with patch.object(native_read_api, 'prepare_read', wraps=native_read_api.prepare_read) as create:
        assert len(dataset) == 2
        for i in [1, 0, 1, 0, 1]:
            assert dataset[i] == {'id': i + 1}
        assert dataset.__getitems__([1, 0, 1]) == [{'id': 2}, {'id': 1}, {'id': 2}]
        assert create.call_count == 1
        restored = pickle.loads(pickle.dumps(dataset))
        assert restored[1] == {'id': 2}
        assert create.call_count == 2
