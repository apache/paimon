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

"""Scan filters and authorized metadata use the selected execution backend."""

from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.table.source.split import split_files
from pypaimon.tests.commit_utils import message_files
from pypaimon.execution.native.rust_table import RustTable
from pypaimon import CatalogFactory, Schema
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.native.read.plan import NativeTableScan
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.table.source.plan import is_native_plan
from pypaimon.schema.schema_change import SchemaChange


SCHEMA = pa.schema([('id', pa.int32()), ('pt', pa.string())])


@pytest.fixture
def table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.files', Schema.from_pyarrow_schema(
        SCHEMA, partition_keys=['pt'], options={'file.format': 'parquet'}), False)
    return catalog.get_table('default.files')


def _append(table, rows):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
        messages = writer.prepare_commit()
        commit.commit(messages)
        return messages
    finally:
        writer.close()
        commit.close()


def test_read_type_does_not_expose_table_fields(table):
    builder = table.new_read_builder()
    builder.read_type().clear()
    assert [field.name for field in table.fields] == ['id', 'pt']
    assert [field.name for field in builder.read_type()] == ['id', 'pt']


@pytest.mark.parametrize('streaming', [False, True])
def test_scan_and_reader_keep_the_same_projection_after_input_changes(table, streaming):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    fields = [table.fields[0]]
    builder = table.new_stream_read_builder() if streaming else table.new_read_builder()
    builder.with_read_type(fields)
    scan = builder.new_streaming_scan() if streaming else builder.new_scan()
    try:
        reader = builder.new_read()
        plan = scan.plan()
        fields[:] = [table.fields[1]]
        builder.read_type().clear()
        result = reader.to_arrow(plan)
        assert result.column_names == ['id']
        assert sorted(result['id'].to_pylist()) == [1, 2]
        assert [field.name for field in builder.read_type()] == ['id']
    finally:
        if streaming:
            scan.close()


def test_iterator_uses_an_explicit_split_selection(table):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    builder = table.new_read_builder().with_projection(['id'])
    plan = builder.new_scan().plan()
    reader = builder.new_read()
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError('materialized the captured plan')):
        assert sorted(row.get_field(0) for row in reader.to_iterator(plan)) == [1, 2]
    splits = plan.splits()
    splits.clear()
    assert list(reader.to_iterator(splits)) == []
    if is_native_plan(plan):
        assert sorted(row.get_field(0) for row in reader.to_iterator(plan)) == [1, 2]


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native planner required")
def test_native_partition_predicate_is_bound_by_rust(table):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    builder = table.new_read_builder()
    selector = builder.new_predicate_builder().equal('pt', 'b')
    builder = builder.with_projection(['id'])
    assert selector.index == 1
    with patch('pypaimon.common.predicate_utils.bind_predicate_indices',
               side_effect=AssertionError('bound partition indices in Python')):
        scan = builder.with_partition_filter(selector).new_scan()
        assert scan._request.partition_filter is selector
        assert [entry.spec for entry in scan.list_partition_entries()] == [{'pt': 'b'}]
        assert builder.new_read().to_arrow(scan.plan())['id'].to_pylist() == [2]


def test_partition_metadata_ignores_result_transforms_and_never_loads_the_other_backend(table):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    builder = table.new_read_builder().with_projection(['id']).with_limit(0)
    scan = builder.new_scan().with_shard(0, 2)
    target = ('pypaimon.execution.python.read.table_scan.FileScanner' if isinstance(table, RustTable)
              else 'pypaimon.execution.native.read.builder._native_read_builder')
    with patch(target, side_effect=AssertionError('Entered the other execution backend')):
        assert sorted(entry.spec['pt'] for entry in scan.list_partition_entries()) == ['a', 'b']
        assert builder.new_read().to_arrow(scan.plan()).num_rows == 0


def test_metadata_ignores_query_only_shuffle_validation(table):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    scan = table.new_read_builder().with_limit(1).new_scan().with_chunk_shuffle(1, 2)
    assert sorted(entry.spec['pt'] for entry in scan.list_partition_entries()) == ['a', 'b']
    with pytest.raises(ValueError, match='chunk_shuffle cannot combine with limit'):
        scan.plan()


def test_scan_keeps_the_filter_captured_before_the_builder_is_reused(table):
    _append(table, [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}])
    builder = table.new_read_builder().with_projection(['id'])
    predicates = table.new_read_builder().new_predicate_builder()
    first = builder.with_partition_filter({'pt': 'b'}).new_scan()
    second = builder.with_partition_filter(None).with_filter(predicates.equal('pt', 'a')).new_scan()
    assert [entry.spec for entry in first.list_partition_entries()] == [{'pt': 'b'}]
    assert [entry.spec for entry in second.list_partition_entries()] == [{'pt': 'a'}]
    assert [entry.spec for entry in first.list_partition_entries()] == [{'pt': 'b'}]


@pytest.mark.python_only
@pytest.mark.parametrize('partition', [False, True])
def test_authorization_includes_filter_fields_before_file_access(table, partition):
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().equal('pt', 'a')
    if partition:
        builder.with_partition_filter(predicate)
    else:
        builder.with_filter(predicate)
    scan = builder.with_projection(['id']).new_scan()
    requested = []
    scan._execution._query_auth_fn = lambda columns: requested.append(set(columns))
    scan.plan()
    assert requested == [{'id', 'pt'}]


def test_incremental_facade_retains_level_zero(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.files', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=['id'], options={'bucket': '1', 'merge-engine': 'first-row'}), False)
    table = catalog.get_table('default.files')
    _append(table, [{'id': 1, 'pt': 'a'}])
    selected = table.copy({'incremental-between-timestamp': '0,9223372036854775807'})
    scan = selected.new_read_builder().new_scan()
    if isinstance(table, RustTable):
        with patch('pypaimon.execution.native.read.plan.native_plan', side_effect=OSError('planning failed')):
            with pytest.raises(OSError, match='planning failed'):
                scan.plan()
    plan = scan.plan()
    assert len(plan.splits()) == 1
    assert all(file.level == 0 for split in plan.splits() for file in split_files(split))


def test_file_metadata_bridge_keeps_partition_sequence_and_path(table):
    messages = _append(table, [{'id': 1, 'pt': '甲🙂'}])
    entry_message = messages[0]
    execution = table.new_read_builder().new_scan()._execution
    if isinstance(table, RustTable):
        from pypaimon.execution.native.read.file_scan import manifest_entries
        decoded, = manifest_entries(table, execution._file_scan().plan_files().files())
    else:
        decoded, = execution.plan_files()
    assert decoded.partition.values == ['甲🙂'] and decoded.total_buckets == table.total_buckets
    assert decoded.file.file_name == entry_message.written_files()[0].file_name
    if isinstance(table, RustTable):
        assert decoded.file.file_path == message_files(entry_message)[0].file_path
    assert decoded.file.max_sequence_number == message_files(entry_message)[0].max_sequence_number
    assert decoded.file.schema_id == message_files(entry_message)[0].schema_id


def test_raw_metadata_never_falls_back_past_restricted_authorization(table):
    scan = table.new_read_builder().new_scan()
    scan._execution._query_auth_fn = object()
    with patch.object(NativeTableScan, '_file_scan', side_effect=PermissionError('access denied')), \
            patch('pypaimon.execution.python.read.table_scan.authorize', return_value=object()) as authorize, \
            patch.object(PythonTableScan, '_file_scanner', side_effect=AssertionError('Raw metadata leaked')):
        if isinstance(table, RustTable):
            with pytest.raises(PermissionError, match='access denied'):
                scan.list_partition_entries()
            authorize.assert_not_called()
        else:
            with pytest.raises(TableNoPermissionException):
                scan.list_partition_entries()
            assert authorize.call_args[0][2] is None


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
@pytest.mark.parametrize('policy', ['filter', 'mask', 'denied', 'unrestricted'])
def test_rest_raw_file_authorization_matches_both_backends(rest_catalog, policy):
    import json
    from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse, ErrorResponse
    catalog, server = rest_catalog
    catalog.create_table('default.files', Schema.from_pyarrow_schema(SCHEMA), False)
    table = catalog.get_table('default.files')
    _append(table, [{'id': 1, 'pt': 'a'}])
    catalog.alter_table(table.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
    table = catalog.get_table('default.files')
    if policy == 'filter':
        rule = {'kind': 'LEAF', 'transform': {'name': 'FIELD_REF',
                'fieldRef': {'index': 0, 'name': 'id', 'type': 'INT'}},
                'function': 'GREATER_THAN', 'literals': [0]}
        response = AuthTableQueryResponse(filter=[json.dumps(rule)])
    elif policy == 'mask':
        response = AuthTableQueryResponse(column_masking={
            'pt': json.dumps({'name': 'UPPER', 'inputs': [{'index': 1, 'name': 'pt', 'type': 'STRING'}]})})
    else:
        response = AuthTableQueryResponse()
    server.table_query_auth_store[table.identifier.get_full_name()] = response
    with ExitStack() as stack:
        if policy == 'denied':
            denied = server._mock_response(ErrorResponse('TABLE', 'files', 'permission denied', 403), 403)
            stack.enter_context(patch.object(server, '_table_query_auth_handle', return_value=denied))
        scan = table.new_read_builder().with_projection(['id']).new_scan()
        for read in (scan.plan_all, scan.list_partition_entries):
            if policy == 'unrestricted':
                result = read()
                assert len(result if isinstance(result, list) else result.splits()) == 1
            else:
                with pytest.raises(Exception, match='[Pp]ermission|denied|unrestricted|403'):
                    read()
