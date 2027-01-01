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

"""Index selection accepts immutable table and partition layout predicates."""

from contextlib import ExitStack, closing
from copy import deepcopy
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder
from pypaimon.globalindex.drop_global_index import GlobalIndexDropper


SCHEMA = pa.schema([('id', pa.int32()), ('first', pa.string()), ('second', pa.string())])


def _table(catalog, multipartition=False, data_evolution=True, last_partition="y"):
    catalog.create_table('default.index_predicates', Schema.from_pyarrow_schema(
        SCHEMA, partition_keys=['second', 'first'] if multipartition else ['second'], options={
            'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': str(data_evolution).lower(),
        }), False)
    table = catalog.get_table('default.index_predicates')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pydict({
            'id': [1, 2, 3], 'first': ['A', 'B', 'A'], 'second': ['x', 'x', last_partition],
        }, schema=SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


def _entries(table):
    return IndexManifestFile(table).read_snapshot(table.latest_snapshot())


def _partition_matches(table, entry, multipartition):
    values = dict(zip(table.partition_keys, entry.partition.values))
    return values['second'] == 'x' and (not multipartition or values['first'] == 'A')


@pytest.mark.parametrize('multipartition', [False, True], ids=['single', 'reordered'])
@pytest.mark.parametrize('layout', ['table', 'partition'])
@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_drop_rebinds_partition_selection_without_mutating_the_users_predicate(
        rest_client, multipartition, layout, kind):
    table = _table(rest_client, multipartition)
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.globalindex.create_global_index.PythonGlobalIndexBuilder.build',
                side_effect=AssertionError('Native index build used Python execution')))
        assert table.create_global_index('id', index_type=kind) > 0
        assert table.create_global_index('first', index_type=kind) > 0
    entries = _entries(table)
    target_id = table.field_dict['id'].id
    expected = {entry.index_file.file_name for entry in entries
                if entry.index_file.global_index_meta.index_field_id == target_id
                and _partition_matches(table, entry, multipartition)}
    assert expected
    builder = (table.new_read_builder().new_predicate_builder() if layout == 'table' else
               PredicateBuilder(table.partition_keys_fields))
    leaves = [builder.equal('second', 'x')]
    if multipartition:
        leaves.append(builder.equal('first', 'A'))
    selection = builder.and_predicates(leaves)
    original = deepcopy(selection)
    snapshot_id = table.snapshot_manager().get_latest_snapshot().id
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.globalindex.drop_global_index.build_global_index_drop',
                side_effect=AssertionError('Native index drop used Python execution')))
        assert table.drop_global_index('id', index_type=kind, partition_filter=selection, dry_run=True) == len(expected)
        assert table.snapshot_manager().get_latest_snapshot().id == snapshot_id
        assert {entry.index_file.file_name for entry in _entries(table)} == {
            entry.index_file.file_name for entry in entries}
        assert table.drop_global_index('id', index_type=kind, partition_filter=selection) == len(expected)
    assert table.snapshot_manager().get_latest_snapshot().id == snapshot_id + 1
    assert selection == original
    assert {entry.index_file.file_name for entry in _entries(table)} == {
        entry.index_file.file_name for entry in entries} - expected
    # Snapshots may still refer to these files; dropping only changes metadata.
    paths = table.path_factory()
    assert all(table.file_io.exists(paths.index_file_path(entry.index_file)) for entry in entries)


@pytest.mark.parametrize('invalid', ['non-partition', 'mixed', 'unknown', 'nested-alias', 'missing-children'])
def test_invalid_index_partition_filter_is_rejected_before_selecting_execution(tmp_path, invalid):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    table = _table(catalog)
    assert table.create_global_index('id') > 0
    builder = table.new_read_builder().new_predicate_builder()
    selection = {
        'non-partition': builder.equal('id', 1),
        'mixed': builder.and_predicates([builder.equal('second', 'x'), builder.equal('id', 1)]),
        'unknown': Predicate('equal', 99, 'absent', ['x']),
        'nested-alias': Predicate('equal', 0, 'second', ['x'], ['id', 'child']),
        'missing-children': Predicate('and', None, None),
    }[invalid]
    error = 'child list' if invalid == 'missing-children' else 'only partition keys'
    original = deepcopy(selection)
    before = table.snapshot_manager().get_latest_snapshot().id
    files = {entry.index_file.file_name for entry in _entries(table)}
    for request in (GlobalIndexBuilder(table, 'id', partition_filter=selection),
                    GlobalIndexDropper(table, 'id', partition_filter=selection)):
        with patch.object(table._write, 'build_global_index') as build, \
                patch.object(table._write, 'build_global_index_drop') as drop:
            with pytest.raises(ValueError, match=error):
                request.build()
            build.assert_not_called()
            drop.assert_not_called()
    assert selection == original
    assert table.snapshot_manager().get_latest_snapshot().id == before
    assert {entry.index_file.file_name for entry in _entries(table)} == files


def test_build_uses_the_same_partition_layout_normalization(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    table = _table(catalog, multipartition=True)
    builder = table.new_read_builder().new_predicate_builder()
    selection = builder.and_predicates([builder.equal('second', 'x'), builder.equal('first', 'A')])
    original = deepcopy(selection)
    count = table.create_global_index('id', partition_filter=selection)
    entries = _entries(table)
    assert count == len(entries) > 0
    assert all(_partition_matches(table, entry, True) for entry in entries)
    assert selection == original


def test_index_changes_require_the_branch_head(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    table = _table(catalog)
    original = table.latest_snapshot()
    table.create_tag('original')
    assert table.create_global_index('id') > 0
    before = table.latest_snapshot().id
    for mode in ('full', 'LATEST-FULL', 'latest-full'):
        assert table.copy({'scan.mode': mode}).drop_global_index('id', dry_run=True) > 0
    for view in (table.copy({'scan.snapshot-id': str(original.id)}),
                 table.copy({'scan.mode': 'latest-delta'}),
                 table.copy({'incremental-between': '1,2'}),
                 table.copy({'scan.tag-name': 'original'}),
                 table.copy_with_snapshot(original), table.copy_with_snapshot(None)):
        for operation in (lambda: view.create_global_index('first'), lambda: view.drop_global_index('id'),
                          lambda: view.drop_global_index('id', dry_run=True),
                          lambda: GlobalIndexBuilder(view, 'first').build(),
                          lambda: GlobalIndexDropper(view, 'id').build()):
            with pytest.raises(ValueError, match='branch head'):
                operation()
    assert table.latest_snapshot().id == before


def test_empty_index_selection_never_expands_to_the_whole_table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    table = _table(catalog)
    count = table.create_global_index('id')
    assert count > 0
    before = table.latest_snapshot().id
    assert table.drop_global_index('id', partitions=[], dry_run=True) == 0
    assert table.drop_global_index('id', partitions=[]) == 0
    assert table.create_global_index('first', partitions=[]) == 0
    historical = table.copy({'scan.snapshot-id': str(before)})
    for request in (GlobalIndexBuilder, GlobalIndexDropper):
        assert request(table, 'id', partitions=[]).build() == []
        with pytest.raises(ValueError, match='branch head'):
            request(historical, 'id', partitions=[]).build()
    predicate = table.new_read_builder().new_predicate_builder().equal('second', 'x')
    for kwargs in ({'partition_filter': {}}, {'partition_filter': {'second': 'x'}},
                   {'partitions': {}}, {'partitions': [None]}, {'partitions': [{'second': 'x'}, {}]},
                   {'partitions': [], 'partition_filter': predicate}):
        with pytest.raises(ValueError, match='partition'):
            table.drop_global_index('id', **kwargs)
        with pytest.raises(ValueError, match='partition'):
            table.create_global_index('first', **kwargs)
    assert table.drop_global_index('id', dry_run=True) == count
    assert table.latest_snapshot().id == before


@pytest.mark.parametrize('kind', ['fm', 'multivalue', 'rtree'])
def test_single_column_indexes_reject_composite_keys_before_partition_selection(tmp_path, kind):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    table = _table(catalog)
    before = table.latest_snapshot().id
    for operation in (table.create_global_index, table.drop_global_index):
        for partitions in ([], None):
            with pytest.raises(ValueError, match='exactly one index column'):
                operation(['id', 'first'], kind, partitions=partitions)
    assert table.latest_snapshot().id == before


def test_malformed_index_columns_never_target_a_different_index(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    table = _table(catalog)
    count = table.create_global_index('id')
    before = table.latest_snapshot().id
    for columns in ('id,', ',id', 'id, ,first', ['id', ''], ['id', None], ['id', 'id'], ('id', 1)):
        for operation in (table.create_global_index, table.drop_global_index):
            with pytest.raises(ValueError, match='column'):
                operation(columns)
    assert table.latest_snapshot().id == before
    assert table.drop_global_index('id', dry_run=True) == count > 0


@pytest.mark.execution_defaults
def test_python_drop_preserves_ordered_keys_for_external_index_types(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    table = _table(catalog)
    # Model a multi-column manifest produced by Spark or Flink. Drops only use metadata.
    messages = GlobalIndexBuilder(table, 'id', partitions={'second': 'x'}).build()
    for message in messages:
        for entry in message.index_adds:
            entry.index_file.index_type = 'es-index'
            entry.index_file.global_index_meta.extra_field_ids = [table.field_dict['first'].id]
    with closing(table.new_batch_write_builder().new_commit()) as commit:
        commit.commit(messages)
    assert table.drop_global_index('id', 'es-index', dry_run=True) == 0
    assert table.drop_global_index(['first', 'id'], 'es-index', dry_run=True) == 0
    assert table.drop_global_index('id, first', 'es-index', dry_run=True) == 1
    assert table.drop_global_index(['id', 'first'], 'es-index') == 1


def test_exact_name_takes_precedence_over_comma_shorthand(tmp_path):
    from pypaimon.tests.index import sorted_index_build_test as indexes

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([(name, pa.int32()) for name in ('id', 'value', 'id,value')])
    table = indexes._create(catalog, schema=schema)
    indexes._append(table, [{'id': 1, 'value': 2, 'id,value': 3}], schema)
    assert table.create_global_index('id,value') == 1
    meta = _entries(table)[0].index_file.global_index_meta
    assert meta.index_field_id == table.field_dict['id,value'].id
    assert table.drop_global_index(['id', 'value'], dry_run=True) == 0
    assert table.drop_global_index(['id,value']) == 1


def test_null_partition_specs_select_null_without_changing_sql_equality(rest_client):
    table = _table(rest_client, last_partition=None)
    null = pa.scalar(None, type=pa.string())
    assert table.create_global_index('id', partitions={'second': null}) == 1
    assert table.drop_global_index('id', partitions={'second': None}, dry_run=True) == 1
    predicate = table.new_read_builder().new_predicate_builder().equal('second', None)
    assert table.drop_global_index('id', partition_filter=predicate, dry_run=True) == 0
    assert table.drop_global_index('id', partitions={'second': pa.scalar(None)}) == 1


def test_local_native_index_actions_execute_in_rust(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    table = _table(catalog)
    if not isinstance(table, RustTable):
        pytest.skip('requires native execution')
    with patch.object(type(table), 'new_batch_write_builder', side_effect=AssertionError('Python commit')):
        count = table.create_global_index('id')
        assert count > 0
        before = table.latest_snapshot().id
        assert table.drop_global_index('id', dry_run=True) == count
        assert table.latest_snapshot().id == before
        assert table.drop_global_index('id') == count
        assert table.latest_snapshot().id == before + 1


def test_ordinary_append_rejects_indexes_after_source_rows_are_overwritten(rest_client):
    table = _table(rest_client, data_evolution=False)
    messages = GlobalIndexBuilder(table, 'id', partitions={'second': 'x'}).build()
    assert messages
    overwrite = table.new_batch_write_builder().overwrite({'second': 'x'})
    with closing(overwrite.new_write()) as writer, closing(overwrite.new_commit()) as commit:
        writer.write_arrow(pa.Table.from_pylist([dict(id=4, first='C', second='x')], schema=SCHEMA))
        commit.commit(writer.prepare_commit())
    before = table.latest_snapshot().id
    with closing(table.new_batch_write_builder().new_commit()) as commit:
        with pytest.raises(Exception, match='Global index row ID existence conflict'):
            commit.commit(messages)
    assert table.latest_snapshot().id == before
    assert _entries(table) == []


def test_index_changes_preserve_commit_prefix_and_empty_snapshot(rest_client):
    table = _table(rest_client).copy({'commit.user-prefix': 'loader'})
    empty = table.copy_with_snapshot(None)
    count = table.create_global_index('id')
    created = table.latest_snapshot()
    assert count > 0
    assert created.commit_user.startswith('loader_')
    assert _entries(table)
    assert IndexManifestFile(table).read_snapshot(empty.resolve_snapshot()) == []
    assert table.drop_global_index('id') == count
    dropped = table.latest_snapshot()
    assert dropped.commit_user.startswith('loader_') and dropped.commit_user != created.commit_user


def test_index_partition_specs_normalize_arrow_scalars_like_predicates(rest_client):
    table = _table(rest_client)
    value = pa.scalar('x')
    predicate = table.new_read_builder().new_predicate_builder().equal('second', value)
    count = table.create_global_index('id', partitions={'second': value})
    assert count > 0
    assert table.drop_global_index('id', partition_filter=predicate, dry_run=True) == count
    assert table.drop_global_index('id', partitions=[{'second': value}]) == count


@pytest.mark.execution_defaults
@pytest.mark.parametrize('operation', ['create', 'drop', 'conflict'])
def test_native_index_commit_rechecks_inputs_after_concurrent_write(rest_catalog, operation):
    catalog, server = rest_catalog
    table = _table(catalog)
    if not isinstance(table, RustTable):
        pytest.skip('requires native execution')
    if operation == 'drop':
        table.create_global_index('id')
    before = table.latest_snapshot().id
    publish = server._table_commit_handle

    def concurrent_write(method, data, identifier, branch=None):
        if attempts.call_count == 1:
            builder = server._get_file_table(identifier, branch).new_batch_write_builder()
            with closing(builder.new_commit()) as commit:
                if operation == 'conflict':
                    update = pa.table({'_ROW_ID': [0], 'id': pa.array([4], pa.int32())})
                    commit.commit(builder.new_update().update_by_arrow_with_row_id(update))
                else:
                    with closing(builder.new_write()) as writer:
                        writer.write_arrow(pa.Table.from_pylist([dict(id=4, first='C', second='y')], schema=SCHEMA))
                        commit.commit(writer.prepare_commit())
        return publish(method, data, identifier, branch)

    with patch.object(server, '_table_commit_handle', side_effect=concurrent_write) as attempts:
        if operation == 'conflict':
            with pytest.raises(Exception, match='Global index source conflict'):
                table.create_global_index('id')
            assert attempts.call_count == 1
            assert table.latest_snapshot().id == before + 1
            assert not _entries(table)
            return
        action = table.create_global_index if operation == 'create' else table.drop_global_index
        assert action('id', partitions={'second': 'x'}) == 1
    assert attempts.call_count == 2
    assert table.latest_snapshot().id == before + 2
    expected = 'x' if operation == 'create' else 'y'
    assert [e.partition.values[0] for e in _entries(table)] == [expected]
