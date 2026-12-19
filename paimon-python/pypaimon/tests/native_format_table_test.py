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

import pickle
from datetime import datetime, time
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.format import Format
from pypaimon.table.format.format_data_split import FormatDataSplit
from pypaimon.tests.format_write_execution_test import _table, _table_with_partition
from pypaimon.tests.native_plan_rest_test import rest_catalog  # noqa: F401

pytestmark = pytest.mark.native_plan


def _prepare(builder, data):
    writer = builder.new_write()
    try:
        writer.write_arrow(data)
        return pickle.loads(pickle.dumps(writer.prepare_commit()))
    finally:
        writer.close()


@pytest.mark.parametrize('managed', [False, True])
def test_rest_format_table_shares_metadata_and_stages_files(rest_catalog, managed):  # noqa: F811
    cat, server = rest_catalog
    schema = pa.schema([('id', pa.int64()), ('dt', pa.string())])
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['dt'],
        options={'type': 'format-table', 'file.format': 'parquet',
                 'metastore.partitioned-table': str(managed).lower()}), False)
    with patch.object(server, '_table_handle', wraps=server._table_handle) as requests, \
            patch('pypaimon.execution.python.write.format_table_write.PythonFormatTableWrite',
                  side_effect=AssertionError('Python writer')), \
            patch('pypaimon.execution.python.write.format_table_commit.PythonFormatTableCommit',
                  side_effect=AssertionError('Python committer')), \
            patch('pypaimon.execution.python.read.format_table_scan.plan',
                  side_effect=AssertionError('Python scan')), \
            patch('pypaimon.execution.python.read.format_table_read.to_arrow',
                  side_effect=AssertionError('Python reader')):
        table = cat.get_table('default.t')
        batch = table.new_batch_write_builder()
        messages = _prepare(batch, pa.table({'id': [1, 2], 'dt': ['a/b', 'b']}, schema=schema))
        paths = messages[0].written_paths
        assert all(not table.file_io.exists(p) for p in paths)
        batch.new_commit().commit(messages)
        assert all(table.file_io.exists(p) for p in paths)

        overwrite = table.new_batch_write_builder().overwrite({'dt': 'b'})
        replacement = pa.table({'id': [3], 'dt': ['b']}, schema=schema)
        discarded = _prepare(overwrite, replacement)
        overwrite.new_commit().abort(discarded)
        assert all(table.file_io.exists(p) for p in paths)
        overwrite.new_commit().commit(_prepare(overwrite, replacement))

        builder = table.new_read_builder().with_partition_filter({'dt': 'b'})
        splits = pickle.loads(pickle.dumps(builder.new_scan().plan().splits()))
        assert [split.partition for split in splits] == [{'dt': 'b'}]
        native = splits[0]._native_split
        assert splits[0].file_size == native.total_size() > 0
        assert native.partition() == splits[0].partition
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [3], 'dt': ['b']}
        manual = [FormatDataSplit(s.file_path, s.file_size, s.partition) for s in splits]
        assert builder.new_read().to_arrow(manual).to_pydict() == {'id': [3], 'dt': ['b']}
        assert requests.call_count == 1
        assert cat._rest_api is None


def test_empty_format_overwrite_only_clears_the_requested_partition(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    messages = _prepare(builder, pa.table({'id': [1, 2], 'pt': ['a', 'b']}))
    builder.new_commit().commit(messages)
    table = pickle.loads(pickle.dumps(table))
    overwrite = table.new_batch_write_builder().overwrite({'pt': 'a'})
    writer = overwrite.new_write()
    try:
        overwrite.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    read = table.new_read_builder()
    splits = read.new_scan().plan().splits()
    assert read.new_read().to_arrow(splits).to_pydict() == {'id': [2], 'pt': ['b']}


def test_native_format_messages_require_the_matching_backend(tmp_path):
    table = _table(tmp_path)
    messages = _prepare(table.new_batch_write_builder(), pa.table({'id': [3], 'pt': ['b']}))
    table.options()['commit.native.enabled'] = 'false'
    with pytest.raises(ValueError, match='native committer'):
        table.new_batch_write_builder().new_commit().commit(messages)
    table.options()['commit.native.enabled'] = 'true'
    table.new_batch_write_builder().new_commit().abort(messages)
    assert not list(Path(table.location()).rglob('*.parquet'))


@pytest.mark.parametrize('fmt', [Format.CSV, Format.JSON])
def test_local_timestamp_and_time_follow_java(tmp_path, fmt):
    schema = pa.schema([('ts', pa.timestamp('ms', tz='UTC')), ('t', pa.time32('ms')), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, fmt)
    if fmt == Format.JSON:
        content = '{"ts":"2025-01-02 03:04:05.123","t":"12:34:56.789456"}\n'
    else:
        content = 'ts,t\n2025-01-02 03:04:05.123,12:34:56.789456,ignored\n'
    (directory / ('data.' + fmt.value)).write_text(content)
    builder = table.new_read_builder()
    values = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert values['ts'].cast(pa.int64()).to_pylist() == [int(datetime(2025, 1, 2, 3, 4, 5).timestamp()) * 1000 + 123]
    assert values['t'].to_pylist() == [time(12, 34, 56, 789000)]


def test_filesystem_format_table_uses_native_splits(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int64())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, options={'type': 'format-table', 'file.format': 'parquet'}), False)
    table = catalog.get_table('default.t')
    batch = table.new_batch_write_builder()
    batch.new_commit().commit(_prepare(batch, pa.table({'id': [4]}, schema=schema)))
    builder = table.new_read_builder()
    split, = builder.new_scan().plan().splits()
    assert split._native_split is not None
    assert builder.new_read().to_arrow([split]).to_pydict() == {'id': [4]}


@pytest.mark.parametrize('from_scan', [False, True])
def test_native_format_reader_uses_public_file_splits(tmp_path, from_scan):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.string())])
    table, directory = _table_with_partition(tmp_path, schema, Format.PARQUET)
    path = directory / 'data %2F#1.parquet'
    pq.write_table(pa.table({'id': pa.array([1, 2], type=pa.int32())}), path)
    table.options()['scan.native-plan.enabled'] = 'false'
    builder = table.new_read_builder().with_projection(['pt', 'id']).with_limit(1)
    if from_scan:
        split, = builder.new_scan().plan().splits()
        expected_partition = 'a'
    else:
        split = FormatDataSplit(path.as_uri(), path.stat().st_size, {'pt': 'explicit/partition'})
        expected_partition = 'explicit/partition'
    assert split._native_split is None
    reader = builder.new_read()
    expected = {'pt': [expected_partition], 'id': [1]}
    with patch('pypaimon.execution.python.read.format_table_read._read_file_to_arrow',
               side_effect=AssertionError('Format Table used the Python reader')):
        assert reader.to_arrow([split]).to_pydict() == expected
        batch, = reader.to_iterator([split])
        assert batch.to_pydict() == expected
