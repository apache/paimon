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

from copy import copy
from inspect import signature
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.read.plan import NativeTableScan
from pypaimon.execution.native.read.table_read import NativeTableRead
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest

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
def test_copied_scan_applies_slice_independently(tmp_path, native):
    builder = _table(tmp_path, native).new_read_builder()
    scan = builder.new_scan()
    sliced = copy(scan).with_slice(0, 1)
    assert builder.new_read().to_arrow(sliced.plan())['id'].to_pylist() == [1]
    assert builder.new_read().to_arrow(scan.plan())['id'].to_pylist() == [1, 2, 3]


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
    execution = (NativeTableRead if backend == 'native' else PythonTableRead)(read)
    read.limit = 2
    closed = []

    def native_batches(config, splits, **kwargs):
        values = [1, 2, 3][:config.limit]
        batch = pa.record_batch([pa.array(values, type=pa.int32())], names=['id'])
        if config.include_row_kind:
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
    scan.limit = 1
    expected = Plan([], 9)
    with patch('pypaimon.execution.native.read.plan.native_plan', return_value=expected) as native, \
            patch.object(scan, '_create_file_scanner', side_effect=AssertionError('Python scanner created')):
        result = getattr(execution, method)()
    assert (result[0] if method == 'scan_with_stats' else result).snapshot_id == 9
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
    split = SimpleNamespace(files=[SimpleNamespace(file_name='data.parquet')], _native_split=object())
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
    scanner.with_shard.assert_called_once_with(1, 3)
    ranges, = scanner.with_row_ranges.call_args.args
    assert [(value.from_, value.to) for value in ranges] == [(7, 9)]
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
    with patch('pypaimon.execution.native.read.split_adapter.from_native_split',
               side_effect=AssertionError('materialized staged splits')), \
            patch('ray.data.read_datasource') as read, \
            patch('pypaimon.ray.data_evolution_merge_join.distributed_update_apply',
                  return_value=([], 3, 0)) as update:
        assert _rewrite_group(table, group, num_partitions=1) == []
        assert read.call_args[0][0]._read_input() is plan._captured_plan()
        assert update.call_args[1]['estimated_num_rows'] == 3
        assert update.call_args[1]['estimated_size_bytes'] > 0
