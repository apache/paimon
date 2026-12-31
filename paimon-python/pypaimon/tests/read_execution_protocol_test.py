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

"""Bound scan/read executors share an explicit protocol and live configuration."""

import pickle
from copy import copy
from inspect import signature
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.split_utils import mock_native_split
from pypaimon.execution.native.read.plan import NativeTableScan
from pypaimon.execution.native.read.table_read import NativeTableRead
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.read.file_scanner import FileScanner
from pypaimon.execution.python.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.read.table_read import TableRead
from pypaimon.utils.range import Range

pytestmark = pytest.mark.execution_defaults


@pytest.mark.parametrize('method', ['read_rows', 'to_arrow_batch_reader', 'managed_arrow_batch_reader'])
def test_bound_read_executors_have_the_same_call_contract(method):
    assert signature(getattr(PythonTableRead, method)) == signature(getattr(NativeTableRead, method))


@pytest.mark.parametrize('method', ['plan', 'plan_all', 'scan_with_stats'])
def test_bound_scan_executors_have_the_same_call_contract(method):
    assert signature(getattr(PythonTableScan, method)) == signature(getattr(NativeTableScan, method))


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
@pytest.mark.parametrize('scanner_first', [False, True])
def test_scan_round_trip_keeps_only_the_configured_selection(tmp_path, native, scanner_first):
    table = _table(tmp_path, native, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    builder = table.new_read_builder().with_projection(['id'])
    scan = builder.new_scan()
    scanner = scan.file_scanner
    ranges = [Range(0, 0)]
    assert scanner.with_row_ranges(ranges) is scanner
    ranges[0].to = 2
    ranges.clear()
    scanner.plan_files()
    plan, stats = scanner.scan_with_stats()
    assert stats is not None
    assert builder.new_read().to_arrow(plan).to_pydict() == {'id': [1]}
    assert not {'_row_ranges', '_scanned_snapshot', '_scanned_snapshot_id', 'scan_stats'} & vars(scanner).keys()
    restored = pickle.loads(pickle.dumps(scanner if scanner_first else scan))
    if scanner_first:
        assert restored is restored._scan.file_scanner
        restored = restored._scan
    assert restored._scan_request().read_type == tuple(builder.read_type())
    assert builder.new_read().to_arrow(restored.plan()).to_pydict() == {'id': [1]}
    restored.file_scanner.with_row_ranges([Range(1, 2)])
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
        assert scan.file_scanner.with_slice(1, 2) is scan.file_scanner

    scan._execution._query_auth_fn = authorize
    reader = builder.new_read()
    assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [1]}
    assert reader.to_arrow(scan.plan()).to_pydict() == {'id': [2]}


def test_empty_python_plan_does_not_open_a_native_reader(tmp_path):
    reader = _table(tmp_path, native=True).new_read_builder().new_read()
    with patch.object(reader._execution, 'read_batches', side_effect=AssertionError('opened native reader')):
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
    assert '_query_auth_fn' not in vars(scan)
    plan = scan.plan()
    read.limit = 1
    assert read.to_arrow(plan)['id'].to_pylist() == [1]
    read.limit = 2
    assert [row.get_field(0) for row in read.to_iterator(plan)] == [1, 2]
    assert read.output_projection is projection


@pytest.mark.parametrize('native', [False, True])
def test_copied_read_uses_its_own_options(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    original = builder.new_read()
    read = copy(original)
    read.limit = 1
    read.include_row_kind = True
    assert read.to_arrow(plan).to_pydict() == {'_row_kind': ['+I'], 'id': [1]}
    assert [row.get_field(0) for row in read.to_iterator(plan)] == [1]
    assert original.to_arrow(plan).to_pydict() == {'id': [1, 2, 3]}


@pytest.mark.parametrize('native', [False, True])
def test_read_reuses_the_bound_executor_and_isolates_copies(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    short = copy(read)
    short.limit = 1
    read.limit = 2
    executor = NativeTableRead if native else PythonTableRead
    with patch.object(executor, '__init__', side_effect=AssertionError('reader rebuilt')):
        assert short.to_arrow(plan)['id'].to_pylist() == [1]
        with read.to_arrow_batch_reader(plan) as batches:
            assert batches.read_all()['id'].to_pylist() == [1, 2]
        read.limit = 3
        assert [row.get_field(0) for row in read.to_iterator(plan)] == [1, 2, 3]
        assert short.to_arrow(plan)['id'].to_pylist() == [1]


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('limit', [None, 2])
def test_open_batch_stream_keeps_its_limit_and_row_kind(tmp_path, native, limit):
    builder = _table(tmp_path, native).new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    read.limit = limit
    read.include_row_kind = True
    with read.to_arrow_batch_reader(plan) as first:
        read.limit = 1
        read.include_row_kind = False
        assert read.to_arrow(plan).to_pydict() == {'id': [1]}
        ids = [1, 2, 3][:limit]
        assert first.read_all().to_pydict() == {'_row_kind': ['+I'] * len(ids), 'id': ids}


class _TaggedRead(TableRead):
    __slots__ = ('tag',)


@pytest.mark.parametrize('native', [False, True])
def test_read_round_trip_preserves_copy_and_subclass_state(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    read = _TaggedRead(builder.table, None, builder.read_type(), update_read=True)
    read.tag = 'original'
    short = copy(read)
    short.limit = 1
    restored, short = pickle.loads(pickle.dumps((read, short)))
    restored.limit = 2
    plan = builder.new_scan().plan()
    assert restored.tag == short.tag == 'original'
    assert restored.update_read and short.update_read
    assert restored.to_arrow(plan).to_pydict() == {'id': [1, 2]}
    assert short.to_arrow(plan).to_pydict() == {'id': [1]}


@pytest.mark.parametrize('native', [False, True])
def test_copied_scan_applies_slice_independently(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    scan = builder.new_scan()
    sliced = copy(scan).with_slice(0, 1)
    assert builder.new_read().to_arrow(sliced.plan())['id'].to_pylist() == [1]
    assert builder.new_read().to_arrow(scan.plan())['id'].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_scanner_keeps_update_mode_on_the_receiver(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    ordinary = builder.new_scan()
    update = builder.for_update().new_scan()
    update.file_scanner = ordinary.file_scanner
    assert update._scan_request().update_read
    assert update.with_shard(0, 1)._scan_request().update_read
    ordinary.file_scanner = update.file_scanner
    assert not ordinary._scan_request().update_read
    assert builder.new_read().update_read


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_scanner_applies_local_distribution(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    owner = builder.new_scan()
    read = builder.new_read()

    def borrow():
        scan = builder.new_scan()
        scan.file_scanner = owner.file_scanner
        return scan

    shards = [read.to_arrow(borrow().with_shard(i, 2).plan())['id'].to_pylist() for i in range(2)]
    assert shards == [[1, 2], [3]]
    assert read.to_arrow(borrow().with_slice(0, 1).plan())['id'].to_pylist() == [1]
    assert read.to_arrow(owner.plan())['id'].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_scanner_keeps_row_selection_local(tmp_path, native):
    table = _table(tmp_path, native, options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    builder = table.new_read_builder()
    owner = builder.new_scan()
    scan = builder.new_scan()
    scan.file_scanner = owner.file_scanner
    scan.with_row_ranges([Range(0, 0)])
    read = builder.new_read()
    assert read.to_arrow(scan.plan())['id'].to_pylist() == [1]
    assert read.to_arrow(owner.plan())['id'].to_pylist() == [1, 2, 3]


def test_detached_scan_does_not_call_a_hook_bound_to_the_owner(table):
    builder = table.new_read_builder()
    owner = builder.new_scan()
    base = owner.file_scanner.scan
    owner.file_scanner.scan = lambda: base()
    scan = builder.new_scan()
    scan.file_scanner = owner.file_scanner
    read = builder.new_read()
    assert read.to_arrow(scan.with_slice(0, 1).plan())['id'].to_pylist() == [1]
    assert read.to_arrow(owner.plan())['id'].to_pylist() == [1, 2, 3]


def test_copied_scan_rebinds_its_scanner_subclass(table):
    class SlicedScanner(FileScanner):
        def scan(self):
            self.with_slice(0, 1)
            return super().scan()

    builder = table.new_read_builder()
    scan = builder.new_scan()
    scan.file_scanner = SlicedScanner(scan)
    assert builder.new_read().to_arrow(copy(scan).plan())['id'].to_pylist() == [1]
    assert scan._scan_request().start_pos_of_this_subtask is None


def test_cached_scanner_does_not_modify_previous_plan_statistics(table):
    scan = table.new_read_builder().new_scan()
    plan, stats = scan.file_scanner.scan_with_stats()
    assert stats.entries_total == 1
    scan.file_scanner = None
    scan.plan()
    assert plan.stats().entries_total == 1


def test_failed_statistics_scan_restores_regular_planning(table):
    scan = table.new_read_builder().new_scan()
    scanner = scan._execution._file_scanner()
    with patch.object(scanner, 'scan', side_effect=OSError('scan failed')):
        with pytest.raises(OSError, match='scan failed'):
            scan.scan_with_stats()
    assert scanner.scan_stats is None


@pytest.mark.parametrize('initial,updated,all_files', [(False, True, True), (True, None, False)])
def test_hook_file_filter_changes_survive_the_current_scan(tmp_path, initial, updated, all_files):
    table = _table(tmp_path, False, options={'bucket': '1'}, primary_keys=['id'])
    scan = table.new_read_builder().new_scan()
    scanner = scan.file_scanner
    scanner.skip_level0 = initial
    base = scanner.scan

    def hook():
        scanner.skip_level0 = updated
        return base()

    scanner.scan = hook
    assert (scan.plan_all() if all_files else scan.plan()).splits()
    del scanner.scan
    assert bool(scan.plan().splits()) == (not updated)


def test_replacing_scanner_drops_hooks_even_if_the_request_is_unchanged(table):
    scan = table.new_read_builder().new_scan()
    scanner = scan.file_scanner
    scanner.scan = Mock(wraps=scanner.scan)
    scan.plan()
    scan.file_scanner = None
    scan.plan()
    scanner.scan.assert_called_once_with()


@pytest.mark.parametrize('backend', ['python', 'native'])
@pytest.mark.parametrize('method', ['read_rows', 'to_arrow_batch_reader', 'managed_arrow_batch_reader'])
def test_bound_read_uses_live_configuration_and_selected_executor(tmp_path, backend, method):
    table = _table(tmp_path, native=backend == 'native')
    splits = table.new_read_builder().new_scan().plan().splits()
    read = table.new_read_builder().new_read()
    execution = read._execution
    read.limit = 2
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
            values = [row.get_field(0) for row in execution.read_rows(splits)]
        else:
            with getattr(execution, method)(splits, parallelism=1) as batches:
                assert batches.schema.names == ['id']
                values = [value for batch in batches for value in batch.column('id').to_pylist()]
    assert values == [1, 2]
    assert read.limit == 2 and not read.include_row_kind and read._row_kind_column == '_row_kind'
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
def test_python_bound_all_files_restores_scanner_configuration_on_success_or_failure(table, failure):
    scanner = SimpleNamespace(skip_level0=True)
    expected = Plan([], 9)

    def scan():
        assert scanner.skip_level0 is False
        if failure:
            raise OSError('planning failed')
        return expected

    scanner.scan = scan
    execution = PythonTableScan(table.new_read_builder().new_scan())
    with patch.object(execution, '_file_scanner', return_value=scanner):
        if failure:
            with pytest.raises(OSError, match='planning failed'):
                execution.plan_all()
        else:
            assert execution.plan_all() is expected
    assert scanner.skip_level0 is True


@pytest.mark.parametrize('method', ['plan', 'plan_all', 'scan_with_stats'])
def test_bound_scan_uses_live_configuration_without_creating_a_python_scanner(table, method):
    scan = table.new_read_builder().new_scan()
    execution = NativeTableScan(scan)
    from pypaimon_rust import Plan as NativePlan
    scan.limit = 1
    expected = NativePlan(9, [])
    with patch('pypaimon.execution.native.read.plan.native_plan', return_value=expected) as native, \
            patch.object(scan, '_create_file_scanner', side_effect=AssertionError('Python scanner created')):
        result = getattr(execution, method)()
    assert (result[0] if method == 'scan_with_stats' else result) is expected
    assert native.call_args[0][1].read_limit == 1
    assert bool(native.call_args[1].get('all_files')) is (method == 'plan_all')
    assert scan._file_scanner is None


@pytest.mark.parametrize('method', ['plan', 'plan_all', 'scan_with_stats'])
def test_bound_scan_does_not_turn_preparation_failure_into_an_empty_plan(table, method):
    scan = table.new_read_builder().new_scan()
    execution = NativeTableScan(scan)
    with patch('pypaimon.execution.native.read.plan.native_plan', side_effect=OSError('prepare failed')), \
            patch.object(scan, '_create_file_scanner', side_effect=AssertionError('Python scanner created')):
        with pytest.raises(OSError, match='prepare failed'):
            getattr(execution, method)()
    assert scan._file_scanner is None


@pytest.mark.parametrize('ordered', [False, True])
def test_bound_batches_preserve_the_requested_order_mode(tmp_path, ordered):
    read = _table(tmp_path, native=True).new_read_builder().new_read()
    execution = NativeTableRead(read)
    split = mock_native_split()
    with patch('pypaimon.execution.native.read.table_read.native_read', return_value=[]) as native:
        assert list(execution.read_batches([split], parallelism=3, ordered=ordered)) == []
    assert native.call_args[1]['parallelism'] == 3
    assert native.call_args[1]['ordered'] is ordered


def test_python_scanner_uses_private_cache_and_captured_configuration(table):
    request = ScanRequest(idx_of_this_subtask=1, number_of_para_subtasks=3,
                          row_ranges=((7, 9),))

    class Scan:
        _file_scanner = None
        _query_auth_fn = None

        @property
        def file_scanner(self):
            raise AssertionError('Python execution entered public scanner dispatch')

        def _scan_request(self):
            return request

    scan = Scan()
    scan.table = table
    scanner = Mock(skip_level0=True)
    execution = PythonTableScan(scan)
    with patch.object(PythonTableScan, '_create_file_scanner', return_value=scanner) as create:
        assert execution._file_scanner() is scanner
        assert execution._file_scanner() is scanner
    create.assert_called_once()
    scanner.bind_request.assert_called_once_with(request)
    assert request.idx_of_this_subtask == 1 and request.number_of_para_subtasks == 3
    assert request.row_ranges == ((7, 9),)
    assert '_python_file_scanner' not in vars(scan)
    assert execution._file_scanner_cache is scanner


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
    from pypaimon.write.row_id_conflict import RowIdRewriteGroup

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
def test_torch_selectors_and_custom_read_constructor(tmp_path, native):
    pytest.importorskip('torch')
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.table.source.sliced_split import SlicedSplit
    from pypaimon.table.source.split import split_files
    from pypaimon.tests.table_utils import python_table

    class TaggedRead(TableRead):
        def __init__(self, table, predicate, read_type, *, tag):
            super().__init__(table, predicate, read_type)
            self.tag = tag

    table = _table(tmp_path, native=True, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    split, = table.new_read_builder().new_scan().plan().splits()
    view = table if native else python_table(table)
    reader = TaggedRead(view, None, view.new_read_builder().read_type(), tag='source')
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
        scan.file_scanner.with_row_ranges(ids)
    assert table.new_read_builder().new_read().to_arrow(scan.plan()).to_pydict() == {'id': [1]}


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_scanner_uses_the_receiving_bucket_layout(tmp_path, native):
    source = _table(tmp_path / 'source', native=not native, options={'bucket': '2', 'bucket-key': 'id'})
    target = _table(tmp_path / 'target', native=native, options={'bucket': '1', 'bucket-key': 'id'})
    builder = target.new_read_builder()
    scan = builder.new_scan()
    scan.file_scanner = source.new_read_builder().new_scan().file_scanner
    buckets = scan._execution.group_by_bucket()
    assert list(buckets) == [0]
    assert builder.new_read().to_arrow(buckets[0]).to_pydict() == {'id': [1, 2, 3]}


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_slice_is_rejected_by_primary_key_receiver(tmp_path, native):
    source = _table(tmp_path / 'source', native=not native)
    target = _table(tmp_path / 'target', native=native, primary_keys=['id'], options={'bucket': '1'})
    scan = target.new_read_builder().new_scan()
    scan.file_scanner = source.new_read_builder().new_scan().with_slice(0, 1).file_scanner
    with pytest.raises(NotImplementedError, match='Primary key tables'):
        scan.plan()


@pytest.mark.parametrize('native', [False, True])
def test_borrowed_row_ids_require_data_evolution_on_receiver(tmp_path, native):
    options = {'row-tracking.enabled': 'true', 'bucket': '-1'}
    source = _table(tmp_path / 'source', native=True, options={**options, 'data-evolution.enabled': 'true'})
    target = _table(tmp_path / 'target', native=native, options=options)
    scan = target.new_read_builder().new_scan()
    scan.file_scanner = source.new_read_builder().new_scan().with_row_ranges([Range(0, 1)]).file_scanner
    with pytest.raises(ValueError, match='data evolution'):
        scan.plan()
