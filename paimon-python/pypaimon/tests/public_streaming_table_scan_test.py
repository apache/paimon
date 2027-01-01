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

"""The builder returns the selected backend scan directly."""

import asyncio
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.execution.python.read.streaming_table_scan import AsyncStreamingTableScan as PythonStreamScan


@pytest.fixture
def table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.stream_facade', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())])), False)
    return catalog.get_table('default.stream_facade')


@pytest.mark.python_only
def test_stream_authorization_keeps_captured_read_type(table):
    fields = list(table.fields)
    requested = []
    with patch.object(table.catalog_environment, 'table_query_auth',
                      return_value=requested.append):
        scan = table.new_stream_read_builder().with_read_type(fields).new_streaming_scan()
    fields.clear()
    try:
        assert scan.plan() is None
        assert requested == [['id']]
    finally:
        scan.close()


def test_latest_delta_is_rejected_for_streaming_scans(table):
    with pytest.raises(ValueError, match="latest-delta"):
        table.copy({'scan.mode': 'latest-delta'}).new_stream_read_builder().new_streaming_scan()


@pytest.mark.execution_defaults
def test_native_builder_returns_sdk_scan_without_python_resources(table):
    with patch('pypaimon.execution.python.read.streaming_table_scan.AsyncStreamingTableScan',
               side_effect=AssertionError('Python cursor created')):
        scan = table.new_stream_read_builder().new_streaming_scan()
        try:
            from pypaimon_rust import StreamTableScan
            assert type(scan) is StreamTableScan
            assert scan.plan() is None
        finally:
            scan.close()


@pytest.mark.python_only
def test_python_builder_returns_its_scan_without_consulting_native_runtime(table):
    with patch('pypaimon.execution.native.runtime.native_runtime_available') as runtime:
        scan = table.new_stream_read_builder().new_streaming_scan()
        try:
            assert isinstance(scan, PythonStreamScan)
            assert scan.plan() is None
        finally:
            scan.close()
    runtime.assert_not_called()


@pytest.mark.parametrize('synchronous', [False, True])
def test_polling_acknowledges_on_resume_and_cancels_on_early_close(table, synchronous):
    builder = table.new_batch_write_builder()
    for value in (1, 2):
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.table({'id': pa.array([value], pa.int32())}))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    scan = (table.new_stream_read_builder().with_consumer_id('job')
            .with_poll_interval_ms(10).new_streaming_scan())
    assert scan.poll_interval == 0.01
    scan.restore(1)
    consumers = table.consumer_manager()

    async def consume():
        iterator = scan.stream()
        try:
            assert plan_snapshot_id(await iterator.__anext__()) == 1
            assert consumers.consumer('job') is None
            assert plan_snapshot_id(await iterator.__anext__()) == 2
        finally:
            await iterator.aclose()

    try:
        if synchronous:
            iterator = scan.stream_sync()
            try:
                assert plan_snapshot_id(next(iterator)) == 1
                assert consumers.consumer('job') is None
                assert plan_snapshot_id(next(iterator)) == 2
            finally:
                iterator.close()
        else:
            asyncio.run(consume())
        assert scan.checkpoint() == 3
        assert consumers.consumer('job').next_snapshot == 2
        if isinstance(scan, PythonStreamScan):
            assert scan._prefetch_future is None
    finally:
        scan.close()
