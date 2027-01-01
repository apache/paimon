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

"""A selected Native backend never constructs Python execution resources."""

from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.tests.split_utils import SCAN_PLANS
from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
from pypaimon.utils.range import Range
from pypaimon.globalindex.global_index_result import GlobalIndexResult


def _empty_plan():
    from pypaimon_rust import Plan
    return Plan(7, [])


@pytest.fixture
def table(tmp_path):
    catalog = CatalogFactory.create({'native.enabled': True, 'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.lazy_execution', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())]), options={
            'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        }), False)
    return catalog.get_table('default.lazy_execution')


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
def test_scan_does_not_construct_python_executors(table, plan_scan):
    with ExitStack() as stack:
        for target in (
                'pypaimon.execution.python.read.table_scan.FileScanner',
                'pypaimon.execution.python.read.table_scan.ManifestListManager',
                'pypaimon.execution.python.read.scanner.file_scanner.ManifestFileManager'):
            stack.enter_context(patch(target, side_effect=AssertionError(target)))
        stack.enter_context(patch('pypaimon.execution.python.read.table_scan.authorize',
                                  side_effect=AssertionError('Python authorization ran')))
        scan = table.new_read_builder().new_scan()
        scan.with_shard(1, 3).with_row_ranges([Range(1, 4), Range(3, 8)])
        plan = plan_scan(scan)
    assert plan.splits() == []


def test_preparation_failure_does_not_construct_python_scanner(table):
    with patch('pypaimon.execution.python.read.table_scan.FileScanner', wraps=FileScanner) as create, \
            patch.object(table, '_native_table', side_effect=RuntimeError('prepare')):
        with pytest.raises(RuntimeError, match='prepare'):
            table.new_read_builder().new_scan()
        create.assert_not_called()


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
@pytest.mark.parametrize('window', ['100,100', '100,200'])
def test_timestamp_scan_delegates_snapshot_selection_and_authorization(table, plan_scan, window):
    table = table.copy({'incremental-between-timestamp': window, 'query-auth.enabled': 'true'})
    with ExitStack() as stack:
        stack.enter_context(patch.object(
            table, 'snapshot_manager', side_effect=AssertionError('Python resolved Native snapshots')))
        stack.enter_context(patch(
            'pypaimon.execution.python.read.table_scan.authorize',
            side_effect=AssertionError('Python authorization ran')))
        # A filesystem catalog cannot satisfy a REST authorization request.
        with pytest.raises(NotImplementedError, match='query-auth.enabled'):
            plan_scan(table.new_read_builder().new_scan())


def test_scan_forwards_slice_and_row_ids_to_native(tmp_path):
    from pypaimon.tests.read_execution_protocol_test import _table
    builder = _table(tmp_path, True, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'}).new_read_builder()
    scan = builder.new_scan().with_row_position_slice(1, 3).with_row_ranges([Range(0, 1)])
    assert builder.new_read().to_arrow(scan.plan()).to_pydict() == {'id': [2]}


@pytest.mark.parametrize('end', ['close', 'error'])
def test_read_never_initializes_or_replays_python_read(tmp_path, end):
    from pypaimon.tests.read_execution_protocol_test import _table
    builder = _table(tmp_path, True).new_read_builder()
    plan = builder.new_scan().plan()
    with ExitStack() as stack:
        for target in (
                'pypaimon.execution.python.read.merge_engine_support.check_supported',
                'pypaimon.execution.python.read.table_read.RawFileSplitRead',
                'pypaimon.execution.python.read.table_read.MergeFileSplitRead',
                'pypaimon.execution.python.read.table_read.DataEvolutionSplitRead'):
            stack.enter_context(patch(target, side_effect=AssertionError(target)))

        if end == 'error':
            next(tmp_path.rglob('*.parquet')).unlink()
            with pytest.raises((ValueError, OSError, RuntimeError), match='parquet'):
                builder.new_read().to_arrow(plan)
        else:
            with builder.new_read().to_arrow_batch_reader(plan) as reader:
                assert reader.read_next_batch().to_pydict() == {'id': [1, 2, 3]}


def test_stream_scan_does_not_construct_python_executors(table):
    with ExitStack() as stack:
        for target in (
                'pypaimon.execution.python.read.streaming_table_scan.FileScanner',
                'pypaimon.execution.python.read.streaming_table_scan.ManifestListManager',
                'pypaimon.execution.python.read.streaming_table_scan.ManifestFileManager'):
            stack.enter_context(patch(target, side_effect=AssertionError(target)))
        sdk = stack.enter_context(patch.object(table, '_native_table'))
        core = sdk.return_value.new_read_builder.return_value.with_read_type.return_value.new_stream_scan.return_value
        expected = _empty_plan()
        core.plan.return_value = expected
        scan = table.new_stream_read_builder().new_streaming_scan()
        assert scan is core
        assert scan.plan() is expected
        core.plan.assert_called_once()


def test_stream_propagates_setup_failure(table):
    with patch('pypaimon.execution.native.rust_table.RustTable._native_table',
               side_effect=RuntimeError('prepare')) as native:
        with pytest.raises(RuntimeError, match='prepare'):
            table.new_stream_read_builder().new_streaming_scan()
        native.assert_called_once()


def test_setup_failure_does_not_allocate_python_resources(table):
    from pypaimon.execution.python.read.merge_engine_support import check_supported
    from pypaimon.execution.python.read.split_read import RawFileSplitRead

    table = table.copy({
        'data-evolution.enabled': 'false', 'row-tracking.enabled': 'false'})
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': pa.array([1, 2], type=pa.int32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    read_builder = table.new_read_builder()
    splits = read_builder.new_scan().plan().splits()
    assert splits
    with patch('pypaimon.execution.python.read.merge_engine_support.check_supported', wraps=check_supported) as check, \
            patch('pypaimon.execution.python.read.table_read.RawFileSplitRead', wraps=RawFileSplitRead) as create, \
            patch('pypaimon.execution.native.read.table_read.new_read_builder', side_effect=RuntimeError('prepare')):
        with pytest.raises(RuntimeError, match='prepare'):
            read_builder.new_read()
        check.assert_not_called()
        create.assert_not_called()


@pytest.mark.parametrize('configure', [
    lambda scan: scan.with_shard(1, 1),
    lambda scan: scan.with_row_position_slice(-1, 3),
    lambda scan: scan.with_shard(0, 2).with_row_position_slice(0, 2),
    lambda scan: scan.with_row_position_slice(0, 2).with_shard(0, 2),
    lambda scan: scan.with_chunk_shuffle('seed', 2),
    lambda scan: scan.with_chunk_shuffle(1, 0),
    lambda scan: scan.with_row_ranges(None),
    lambda scan: scan.with_row_ranges([]).with_global_index_result(object()),
    lambda scan: scan.with_global_index_result(GlobalIndexResult.create_empty()).with_row_ranges([]),
])
def test_public_scan_input_validation_does_not_need_a_python_scanner(table, configure):
    with patch('pypaimon.execution.python.read.table_scan.FileScanner',
               side_effect=AssertionError('Python scanner constructed')):
        scan = table.new_read_builder().new_scan()
        with pytest.raises(ValueError):
            configure(scan)


def test_importing_python_scan_and_read_executors_does_not_load_polars():
    import subprocess
    import sys

    subprocess.run([sys.executable, '-c', '''
import sys
from typing import Optional, get_type_hints

import pypaimon.execution.python.read.table_scan
import pypaimon.execution.python.read.table_read
from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader

assert 'polars' not in sys.modules
return_type = get_type_hints(RecordBatchReader.read_next_df)['return']
import polars
assert return_type == Optional[polars.DataFrame]
'''], check=True)
