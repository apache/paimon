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

"""Explicit partition selectors through REST Python and Native scan/read paths."""

import json
from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.table.source.split import is_native_split, split_partition
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.tests.table_utils import python_table
from pypaimon import Schema
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.native.table import (_native_table)
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.schema.schema_change import SchemaChange


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason='Rust planner required')]


@pytest.fixture(params=[(mode, auth) for mode in ('append', 'pk', 'de') for auth in (False, True)],
                ids=lambda case: '%s-%s' % (case[0], 'auth' if case[1] else 'plain'))
def source(rest_catalog, request):
    catalog, server = rest_catalog
    mode, auth = request.param
    schema = pa.schema([('id', pa.int32()), ('p', pa.string()),
                        ('value', pa.int32()), ('region', pa.string())])
    options = {'read.batch-size': '1'}
    if mode == 'pk':
        options['bucket'] = '1'
    elif mode == 'de':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['region', 'p'],
        primary_keys=['id', 'p', 'region'] if mode == 'pk' else [], options=options), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist([
            {'id': 1, 'p': 'a', 'value': 10, 'region': 'east'},
            {'id': 2, 'p': 'b', 'value': 20, 'region': 'east'},
            {'id': 3, 'p': 'a', 'value': 30, 'region': 'west'},
            {'id': 4, 'p': 'b', 'value': 40, 'region': 'west'},
        ], schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    if auth:
        catalog.alter_table(table.identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
        table = catalog.get_table('default.t')
    return table, server, auth


def _read(table, selector, predicate=None, limit=None, selector_first=False):
    builder = table.new_read_builder().with_projection(['id'])
    if selector_first:
        builder.with_partition_filter(selector)
    if predicate is not None:
        builder.with_filter(predicate)
    if not selector_first:
        builder.with_partition_filter(selector)
    if limit is not None:
        builder.with_limit(limit)
    scan = builder.new_scan()
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                side_effect=AssertionError('Native plan fell back')))
            stack.enter_context(patch(
                'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                side_effect=AssertionError('Native read fell back')
            ))
        plan = scan.plan()
        rows = builder.new_read().to_arrow(plan.splits()).to_pylist()
    if isinstance(table, RustTable):
        assert all(is_native_split(split) for split in plan.splits())
    return plan, sorted(row['id'] for row in rows)


@pytest.mark.parametrize('selector_first', [False, True])
def test_partition_selector_keeps_the_ordinary_predicate_on_hidden_columns(source, selector_first):
    table, _, _ = source
    predicates = PredicateBuilder(table.fields)
    for view in (python_table(table), table):
        plan, result = _read(view, predicates.equal('region', 'east'),
                             predicates.equal('p', 'a'), selector_first=selector_first)
        assert plan.splits()
        assert result == [1]


@pytest.mark.parametrize('limit', [None, 0, 1])
def test_conflicting_selectors_never_return_rows(source, limit):
    table, _, _ = source
    predicates = PredicateBuilder(table.fields)
    for view in (python_table(table), table):
        _, result = _read(view, predicates.equal('region', 'east'),
                          predicates.equal('region', 'west'), limit=limit)
        assert result == []


def test_limit_counts_only_rows_matching_the_ordinary_predicate(source):
    table, _, _ = source
    predicates = PredicateBuilder(table.fields)
    selector = predicates.is_in('region', ['east', 'west'])
    for view in (python_table(table), table):
        _, result = _read(view, selector, predicates.equal('region', 'west'), limit=1)
        assert len(result) == 1 and result[0] in (3, 4)


def test_replacing_and_clearing_partition_selector(source):
    table, _, _ = source
    predicates = PredicateBuilder(table.fields)
    builder = table.new_read_builder()
    builder.with_projection(['id']).with_filter(predicates.equal('p', 'a'))
    builder.with_partition_filter(predicates.equal('region', 'east'))
    builder.with_partition_filter(predicates.equal('region', 'west'))
    plan = builder.new_scan().plan()
    assert builder.new_read().to_arrow(plan.splits()).to_pylist() == [{'id': 3}]
    builder.with_partition_filter(None)
    plan = builder.new_scan().plan()
    assert sorted(row['id'] for row in builder.new_read().to_arrow(plan.splits()).to_pylist()) == [1, 3]


def test_clearing_file_selector_restores_derived_pruning_in_both_backends(source):
    table, _, _ = source
    predicates = PredicateBuilder(table.fields)
    for view in (python_table(table), table):
        selected = view
        builder = selected.new_read_builder().with_projection(['id'])
        builder.with_filter(predicates.equal('p', 'a'))
        builder.with_partition_filter(predicates.equal('region', 'west'))
        scan = builder.new_scan()
        scanner = scan.file_scanner
        # None removes the explicit selection; p=a still prunes partitions.
        scanner.partition_key_predicate = None
        with ExitStack() as stack:
            if view is table:
                stack.enter_context(patch(
                    'pypaimon.execution.python.read.table_scan.FileScanner',
                    side_effect=AssertionError('Native planning initialized Python')))
            plan = scan.plan()
            assert {tuple(split_partition(split).values) for split in plan.splits()} == {
                ('east', 'a'), ('west', 'a')}
            assert sorted(row['id'] for row in builder.new_read().to_arrow(plan.splits()).to_pylist()) == [1, 3]
            assert {tuple(entry.partition.values) for entry in scanner.plan_files()} == {
                ('east', 'a'), ('west', 'a')}


def test_unmasked_partition_selector_with_a_masked_row_predicate(source):
    table, server, auth = source
    if not auth:
        pytest.skip('requires query authorization')
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        column_masking={'p': json.dumps({'name': 'UPPER', 'inputs': [{'index': 1, 'name': 'p', 'type': 'STRING'}]})})
    predicates = PredicateBuilder(table.fields)
    for view in (python_table(table), table):
        _, result = _read(view, predicates.equal('region', 'east'),
                          predicates.equal('p', 'A'), limit=1)
        assert result == [1]
        # Masking p must not forbid a selector that references only region.
        _, result = _read(view, predicates.equal('region', 'west'))
        assert result == [3, 4]


def test_plan_rejects_masked_selector_before_any_data_is_read(source):
    table, server, auth = source
    if not auth:
        pytest.skip('requires query authorization')
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        column_masking={'p': json.dumps({'name': 'CONCAT', 'inputs': ['masked']})})
    for limit in (0, 1):
        with pytest.raises(NotImplementedError, match="partition key 'p' is masked"):
            builder = table.new_read_builder().with_projection(['id']).with_limit(limit)
            builder.with_partition_filter(PredicateBuilder(table.fields).equal('p', 'missing')).new_scan().plan()


def test_authorization_includes_scan_only_partition_operands(source):
    table, server, auth = source
    if not auth:
        pytest.skip('requires query authorization')
    selections = []

    def authorize(select):
        selections.append(select)
        return AuthTableQueryResponse()

    server.table_query_auth_store[table.identifier.get_full_name()] = authorize
    _read(table, PredicateBuilder(table.fields).equal('region', 'east'))
    assert selections and all(set(selection) == {'id', 'region'} for selection in selections)


def test_reader_rechecks_partition_filter_on_independently_planned_splits(source):
    table, _, _ = source
    native = _native_table(table)
    plan = native.new_read_builder().new_scan().plan()
    builder = native.new_read_builder().with_projection(['id']).with_filter(
        {'method': 'equal', 'field': 'region', 'literals': ['west']})
    rows = [row for batch in builder.new_read().read_arrow(plan.splits()) for row in batch.to_pylist()]
    assert sorted(row['id'] for row in rows) == [3, 4]


def test_partition_spec_is_typed_copied_and_independent_from_row_filter(rest_catalog):
    catalog, _ = rest_catalog
    schema = pa.schema([('id', pa.int32()), ('pt', pa.int32())])
    catalog.create_table('default.spec', Schema.from_pyarrow_schema(
        schema, partition_keys=['pt'], options={'partition.default-name': 'missing'}), False)
    table = catalog.get_table('default.spec')
    wb = table.new_batch_write_builder()
    writer, commit = wb.new_write(), wb.new_commit()
    try:
        writer.write_arrow(pa.table({'id': [1, 2, 3, 4], 'pt': [10, 10, 20, None]}, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    # The owner's null marker is an ordinary value on the receiving table.
    owner = python_table(table.copy({'partition.default-name': '20'}))
    scanner = owner.new_read_builder().with_partition_filter({'pt': '20'}).new_scan().file_scanner
    for view in (table, python_table(table)):
        scan = view.new_read_builder().new_scan()
        scan.file_scanner = scanner
        assert view.new_read_builder().new_read().to_arrow(scan.plan())['id'].to_pylist() == [3]
        assert _read(view, {'pt': '10'}, PredicateBuilder(view.fields).greater_than('id', 1))[1] == [2]
        assert _read(view, {'pt': 'missing'})[1] == [4]
        spec = {'pt': '10'}
        builder = view.new_read_builder().with_partition_filter(spec)
        spec['pt'] = '20'
        assert builder.new_read().to_arrow(builder.new_scan().plan()).num_rows == 2
        builder.with_partition_filter({})
        assert builder.new_read().to_arrow(builder.new_scan().plan()).num_rows == 4
        with pytest.raises(ValueError, match='partition'):
            view.new_read_builder().with_partition_filter({'id': '1'}).new_scan().plan()


def test_python_borrower_binds_native_partition_spec_on_each_plan(source):
    table, _, _ = source
    owner = table.new_read_builder().with_partition_filter({'p': 'a'}).new_scan()
    builder = python_table(table).new_read_builder().with_projection(['id'])
    scan = builder.new_scan()
    scan.file_scanner = owner.file_scanner
    read = builder.new_read()
    assert sorted(read.to_arrow(scan.plan())['id'].to_pylist()) == [1, 3]
    owner.partition_predicate['p'] = 'b'
    assert sorted(read.to_arrow(scan.scan_with_stats()[0])['id'].to_pylist()) == [2, 4]
    scan.partition_predicate = {'region': 'west', 'p': 'a'}
    assert read.to_arrow(scan.plan())['id'].to_pylist() == [3]
    assert owner.partition_predicate == {'p': 'b'}
