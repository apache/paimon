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

"""Existing REST authorized stream and incremental reads through Rust core."""

from pypaimon.common.read_support import copy_reader
import json
from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.tests.split_utils import SCAN_PLANS
from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.tests.table_utils import python_table
from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse, ErrorResponse
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.internal_row import RowKind


pytestmark = pytest.mark.execution_defaults


def _filter(function, value):
    return json.dumps({'kind': 'LEAF', 'transform': {'name': 'FIELD_REF',
                       'fieldRef': {'index': 0, 'name': 'id', 'type': 'INT'}},
                       'function': function, 'literals': [value]})


def _policy(function='GREATER_THAN', value=1, mask=True):
    return AuthTableQueryResponse(filter=[_filter(function, value)], column_masking={
        'name': json.dumps({'name': 'UPPER', 'inputs': [{'index': 1, 'name': 'name', 'type': 'STRING'}]})
    } if mask else None)


def _write(table, rows, kinds=None):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        if kinds is None:
            writer.write_arrow(pa.Table.from_pylist(rows, schema=PyarrowFieldParser.from_paimon_schema(table.fields)))
        else:
            for row, kind in zip(rows, kinds):
                writer.write_row(GenericRow([row[field.name] for field in table.fields], table.fields, kind))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table.snapshot_manager().get_latest_snapshot()


@pytest.fixture(params=['append', 'pk', 'de'])
def source(rest_catalog, request):
    catalog, server = rest_catalog
    options = {'read.batch-size': '1'}
    if request.param == 'pk':
        options.update({'bucket': '1', 'changelog-producer': 'input'})
    elif request.param == 'de':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    schema = pa.schema([('id', pa.int32()), ('name', pa.string()), ('p', pa.string())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['p'], primary_keys=['id', 'p'] if request.param == 'pk' else [],
        options=options), False)
    plain = catalog.get_table('default.t')
    _write(plain, [{'id': 1, 'name': 'alice', 'p': 'a'}, {'id': 2, 'name': 'bob', 'p': 'b'},
                   {'id': 3, 'name': 'carol', 'p': 'a'}])
    catalog.alter_table(plain.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
    return plain, catalog.get_table('default.t'), server, request.param


def _builder(table, projection=None, predicate=None, kinds=True):
    result = table.new_stream_read_builder()
    result.with_include_row_kind(kinds)
    if projection is not None:
        result.with_projection(projection)
    if predicate is not None:
        result.with_filter(predicate)
    return result


def _rows(builder, plan):
    reader = builder.new_read()
    with ExitStack() as stack:
        if isinstance(builder.table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                side_effect=AssertionError('Native read fell back')
            ))
        result = reader.to_arrow(plan.splits()).to_pylist()
    return sorted(result, key=repr)


def _frame(builder, snapshot=None):
    with ExitStack() as stack:
        if isinstance(builder.table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.read.streaming_table_scan.AsyncStreamingTableScan',
                side_effect=AssertionError('Native stream fell back')))
        scan = builder.new_streaming_scan()
    try:
        if isinstance(builder.table, RustTable):
            from pypaimon_rust import StreamTableScan
            assert isinstance(scan, StreamTableScan)
        if snapshot is not None:
            scan.restore(snapshot.id)
        return scan.plan()
    finally:
        scan.close()


@pytest.mark.parametrize('kinds', [False, True])
def test_initial_and_follow_up_masks_keep_hidden_filters_and_row_kind(source, kinds):
    plain, table, server, _ = source
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy()
    builder = _builder(table, ['name'], kinds=kinds)
    rows = _rows(builder, _frame(builder))
    expected = [{'name': 'BOB'}, {'name': 'CAROL'}]
    if kinds:
        expected = [dict(row, _row_kind='+I') for row in expected]
    assert rows == sorted(expected, key=repr)
    snapshot = _write(plain, [{'id': 4, 'name': 'dave', 'p': 'b'}, {'id': 5, 'name': 'erin', 'p': 'a'}])
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy('GREATER_OR_EQUAL', 5)
    builder = _builder(table, ['name'], kinds=kinds)
    assert _rows(builder, _frame(builder, snapshot)) == [
        dict(name='ERIN', **({'_row_kind': '+I'} if kinds else {}))]


def test_every_poll_refreshes_authorization_and_failed_frames_remain_retryable(source):
    plain, table, server, _ = source
    selections = []

    def authorize(select):
        selections.append(select)
        return _policy()

    server.table_query_auth_store[table.identifier.get_full_name()] = authorize
    builder = _builder(table, ['name'], PredicateBuilder(table.fields).equal('id', 2))
    scan = builder.with_consumer_id('auth-progress').new_streaming_scan()
    denied = server._mock_response(ErrorResponse('TABLE', 't', 'permission denied', 403), 403)
    with patch.object(server, '_table_query_auth_handle', return_value=denied):
        with pytest.raises(Exception, match='403|permission|denied'):
            scan.plan()
    assert scan.checkpoint() is None
    plan = scan.plan()
    assert _rows(builder, plan) == [{'_row_kind': '+I', 'name': 'BOB'}]
    assert scan.checkpoint() == 2
    assert selections and set(selections[-1]) == {'id', 'name'}
    consumer = table.consumer_manager()
    assert consumer.consumer('auth-progress') is None
    scan.notify_checkpoint_complete(2)
    assert consumer.consumer('auth-progress').next_snapshot == 2
    _write(plain, [{'id': 4, 'name': 'dave', 'p': 'a'}])
    with patch.object(server, '_table_query_auth_handle', return_value=denied):
        with pytest.raises(Exception, match='403|permission|denied'):
            scan.plan()
    assert scan.checkpoint() == 2
    assert consumer.consumer('auth-progress').next_snapshot == 2
    filtered = scan.plan()
    if filtered is not None:
        assert plan_snapshot_id(filtered) == 2
        assert _rows(builder, filtered) == []
    assert scan.checkpoint() == 3
    # No new data does not bypass a revoked permission.
    with patch.object(server, '_table_query_auth_handle', return_value=denied):
        with pytest.raises(Exception, match='403|permission|denied'):
            scan.plan()
    assert scan.checkpoint() == 3
    assert consumer.consumer('auth-progress').next_snapshot == 2


def test_a_native_frame_keeps_captured_rules_when_python_reads_it_later(source):
    _, table, server, _ = source
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy()
    builder = _builder(table, ['name'])
    plan = _frame(builder)
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse()
    assert _rows(builder, plan) == [
        {'_row_kind': '+I', 'name': 'BOB'}, {'_row_kind': '+I', 'name': 'CAROL'}]
    fallback = _builder(table, ['name'])
    assert _rows(fallback, plan) == _rows(builder, plan)


def test_pinned_incremental_worker_keeps_bounds_and_uses_current_grant(source):
    import pickle

    plain, table, server, _ = source
    name = table.identifier.get_full_name()
    _write(plain, [{'id': 4, 'name': 'dave', 'p': 'a'}])
    server.table_query_auth_store[name] = AuthTableQueryResponse()
    selected = table.copy({'incremental-between': '0,2', 'incremental-between-scan-mode': 'delta'})
    view = selected.pin_read_view()
    captured = pickle.dumps(view)
    _write(plain, [{'id': 5, 'name': 'erin', 'p': 'a'}])
    server.table_query_auth_store[name] = _policy('GREATER_THAN', 2)
    restored = pickle.loads(captured)
    builder = restored.new_read_builder().with_projection(['id', 'name'])
    plan = builder.new_scan().plan()
    assert plan_snapshot_id(plan) == 2
    rows = builder.new_read().to_arrow(pickle.loads(pickle.dumps(plan.splits()))).to_pylist()
    assert sorted(rows, key=lambda row: row['id']) == [{'id': 3, 'name': 'CAROL'}, {'id': 4, 'name': 'DAVE'}]


def test_combined_timestamp_events_apply_auth_and_masked_filter_before_limit(source):
    plain, table, server, _ = source
    _write(plain, [{'id': 4, 'name': 'dave', 'p': 'a'}])
    _write(plain, [{'id': 5, 'name': 'erin', 'p': 'b'}])
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy('GREATER_THAN', 3)
    for view in (python_table(table), table):
        selected = view.copy({'incremental-between-timestamp': '0,9223372036854775807'})
        builder = selected.new_read_builder().with_projection(['id']).with_limit(1).with_filter(
            PredicateBuilder(view.fields).equal('name', 'ERIN'))
        scan = builder.new_scan()
        with ExitStack() as stack:
            if view is table:
                stack.enter_context(patch(
                    'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                    side_effect=AssertionError('Native incremental plan fell back')))
            plan = scan.plan()
        reader = builder.new_read()
        with ExitStack() as stack:
            if view is table:
                stack.enter_context(patch(
                    'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                    side_effect=AssertionError('Native incremental read fell back')
                ))
            assert reader.to_arrow(plan.splits()).to_pylist() == [{'id': 5}]


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
@pytest.mark.parametrize('window', ['equal', 'future'])
def test_empty_timestamp_windows_cannot_bypass_authorization(source, plan_scan, window):
    _, table, server, _ = source
    timestamp = table.snapshot_manager().get_latest_snapshot().time_millis
    bounds = (timestamp, timestamp) if window == 'equal' else (timestamp + 1000, timestamp + 2000)
    denied = server._mock_response(ErrorResponse('TABLE', 't', 'permission denied', 403), 403)
    selected = table.copy({
        'incremental-between-timestamp': '{},{}'.format(*bounds),
    })
    with patch.object(server, '_table_query_auth_handle', return_value=denied):
        scan = selected.new_read_builder().new_scan()
        with patch('pypaimon.execution.python.read.table_scan.FileScanner',
                   side_effect=AssertionError('Python scanner ran')):
            with pytest.raises(Exception, match='403|permission|denied'):
                plan_scan(scan)


@pytest.mark.parametrize('custom_policy', ['subclass', 'instance'])
def test_custom_authorization_environment_keeps_its_python_policy(source, custom_policy):
    from pypaimon.execution.python.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    _, table, _, _ = source
    policy = TableQueryAuthResult([_filter('EQUAL', 2)], None)

    class CustomEnvironment(CatalogEnvironment):
        def table_query_auth(self, options, identifier):
            return lambda read_type: policy

    def install_policy(selected):
        custom = CustomEnvironment() if custom_policy == 'subclass' else CatalogEnvironment()
        custom.__dict__.update(vars(selected.catalog_environment))
        if custom_policy == 'instance':
            custom.table_query_auth = lambda options, identifier: lambda select: policy
        selected.catalog_environment = custom

    assert not hasattr(table, 'catalog_environment')
    context = table.catalog_context()
    python = CatalogFactory.create({**context.options.to_map(), 'native.enabled': False})
    selected = python.get_table(table.identifier)
    install_policy(selected)
    builder = selected.new_stream_read_builder().with_projection(['id'])
    scan = builder.new_streaming_scan()
    from pypaimon.execution.python.read.streaming_table_scan import AsyncStreamingTableScan
    assert isinstance(scan, AsyncStreamingTableScan)
    try:
        assert _rows(builder, scan.plan()) == [{'id': 2}]
    finally:
        scan.close()


def test_hidden_predicate_fields_are_authorized_in_initial_and_follow_up_frames(source):
    plain, table, server, _ = source
    selections = []

    def authorize(select):
        selections.append(select)
        # A policy for a hidden predicate operand must not disappear merely
        # because the caller projects another column.
        return AuthTableQueryResponse(column_masking={
            'name': json.dumps({'name': 'CONCAT', 'inputs': ['visible']})
        } if select is None or 'name' in select else None)

    server.table_query_auth_store[table.identifier.get_full_name()] = authorize
    builder = _builder(table, ['id'], PredicateBuilder(table.fields).equal('name', 'visible'))
    assert _rows(builder, _frame(builder)) == [
        {'_row_kind': '+I', 'id': 1}, {'_row_kind': '+I', 'id': 2}, {'_row_kind': '+I', 'id': 3}]
    snapshot = _write(plain, [{'id': 4, 'name': 'dave', 'p': 'a'}])
    assert _rows(builder, _frame(builder, snapshot)) == [{'_row_kind': '+I', 'id': 4}]
    assert selections and all(set(select) == {'id', 'name'} for select in selections)


@pytest.mark.parametrize('source', ['pk'], indirect=True)
@pytest.mark.parametrize('selector', ['slice', 'index'])
@pytest.mark.parametrize('native_reader', [False, True])
def test_selected_authorized_changelog_preserves_row_kind(source, selector, native_reader):
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.table.source.sliced_split import SlicedSplit
    from pypaimon.utils.range import Range

    plain, table, server, _ = source
    snapshot = _write(plain, [
        {'id': 1, 'name': 'alice', 'p': 'a'}, {'id': 1, 'name': 'zed', 'p': 'a'},
    ], [RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER])
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy('LESS_THAN', 3)
    builder = _builder(python_table(table), ['name'])
    authorized, = _frame(builder, snapshot).splits()
    if selector == 'slice':
        selected = SlicedSplit(authorized, {authorized.files[0].file_name: (0, 1)})
    else:
        selected = IndexedSplit(authorized, [Range(0, 0)])
    reader = (_builder(table, ['name']) if native_reader else builder).new_read()
    expected = [{'_row_kind': '-U', 'name': 'ALICE'}]
    assert reader.to_arrow([selected]).to_pylist() == expected
    with reader.to_arrow_batch_reader([selected]) as batches:
        reader = copy_reader(reader, include_row_kind=False)
        assert batches.read_all().to_pylist() == expected


@pytest.mark.parametrize('projection', [['name'], []])
def test_retractions_and_deletes_keep_their_kinds_after_authorization(source, projection):
    plain, table, server, mode = source
    if mode != 'pk':
        pytest.skip('physical primary-key change events')
    snapshot = _write(plain, [
        {'id': 1, 'name': 'alice', 'p': 'a'}, {'id': 1, 'name': 'zed', 'p': 'a'},
        {'id': 2, 'name': 'bob', 'p': 'b'},
    ], [RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER, RowKind.DELETE])
    server.table_query_auth_store[table.identifier.get_full_name()] = _policy('LESS_THAN', 3)
    builder = _builder(table, projection)
    rows = _rows(builder, _frame(builder, snapshot))
    expected = [{'_row_kind': '-U'}, {'_row_kind': '+U'}, {'_row_kind': '-D'}]
    if projection:
        for row, name in zip(expected, ['ALICE', 'ZED', 'BOB']):
            row['name'] = name
    assert rows == sorted(expected, key=repr)
    predicate = PredicateBuilder(table.fields).equal('name', 'ZED')
    builder = _builder(table, ['name'], predicate)
    assert _rows(builder, _frame(builder, snapshot)) == [
        {'_row_kind': '+U', 'name': 'ZED'}]
