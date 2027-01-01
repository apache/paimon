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

"""Real SDK coverage of the joined-batch MERGE boundary used by Ray workers."""

import pickle

import pyarrow as pa
import pytest

from pypaimon.execution.native.write import merge_transform as transforms
from pypaimon.execution.python.write.merge_inputs import _NormalizedClause
from pypaimon.table.data_evolution_merge_into import LiteralValue, SourceColumnRef

pytestmark = pytest.mark.execution_defaults


def _update(spec, condition=None):
    from pypaimon_rust.datafusion import WhenMatched
    return WhenMatched.update(transforms._adapt_spec(spec), condition)


def _insert(spec, condition=None):
    from pypaimon_rust.datafusion import WhenNotMatched
    return WhenNotMatched(transforms._adapt_spec(spec), condition)


def _project_value(rows):
    assert rows.column_names == ['value', '_ROW_ID']
    return rows.column('value')


def _table(tmp_path, schema, backend='native'):
    from pypaimon import CatalogFactory, Schema

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': backend == 'native'})
    catalog.create_database('default', True)
    catalog.create_table('default.target', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'deletion-vectors.enabled': 'true',
    }), False)
    return catalog.get_table('default.target')


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_merge_actions_validate_the_source_without_repeating_resolution(tmp_path, backend):
    from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched

    table = _table(tmp_path, pa.schema([('id', pa.int64()), ('k', pa.int64()), ('v', pa.int64())]), backend)
    actions = table._write.merge_transforms().resolve_merge(
        table, {'k': 'key', 'id': 'uid'}, [WhenMatched.update({'v': 's.delta'})],
        [WhenNotMatched({'v': 's.delta'})])
    assert actions.target_keys == ['k', 'id']
    assert actions.source_to_target == [('key', 'k'), ('uid', 'id')]
    with pytest.raises(ValueError, match='missing from source'):
        actions.plan(['uid', 'delta'])
    with pytest.raises(ValueError, match='missing columns'):
        actions.plan(['key', 'uid'])
    plan = actions.plan(['delta', 'uid', 'extra', 'key'])
    assert plan.source_projection == ['delta', 'uid', 'key']
    assert plan.updates.output_schema.names == ['_ROW_ID', 'v']
    assert plan.inserts.target_columns == ['k', 'id']


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_self_merge_requires_a_full_read_of_the_same_table(tmp_path, backend):
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    schema = pa.schema([('value', pa.int64())])
    target = _table(tmp_path / 'target', schema, backend)
    other = _table(tmp_path / 'other', schema, backend)

    def resolve(source):
        return target._write.merge_transforms().resolve_merge(
            target, iter(['_ROW_ID']), [WhenMatched.delete()], [], source_table=source)

    assert resolve(target.copy({})).self_merge
    assert not resolve(other).self_merge
    assert not resolve(target.copy_with_snapshot(None)).self_merge
    assert not resolve(target.copy({'scan.mode': 'latest-delta'})).self_merge
    assert not resolve(None).self_merge


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_prepared_self_merge_callback_preserves_read_columns_after_pickle(tmp_path, backend):
    import cloudpickle
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    schema = pa.schema([('value', pa.int64())])
    table = _table(tmp_path, schema, backend)
    actions = table._write.merge_transforms().resolve_merge(
        table, iter(['_ROW_ID']), [WhenMatched.update({'value': _project_value})], [],
        source_table=table, read_columns=['value'])
    plan = actions.plan()
    worker = cloudpickle.loads(cloudpickle.dumps(plan.self_merge_execution))
    batch = pa.record_batch({'_ROW_ID': [7], 'value': [88]})
    updates, deletes = worker(batch)
    assert updates.to_pydict() == {'_ROW_ID': [7], 'value': [88]}
    assert len(deletes) == 0


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_local_self_merge_preserves_qualified_aliases_without_read_columns(tmp_path, backend):
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    if backend == 'python':
        pytest.importorskip('datafusion')
    table = _table(tmp_path, pa.schema([('id', pa.int64()), ('value', pa.int64())]), backend)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.table({'id': [1, 2], 'value': [5, 6]}))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()

    def copy_id(rows):
        assert rows.column_names == ['s._ROW_ID', 's.id', 's.value', 't._ROW_ID', 't.id', 't.value']
        assert rows['s._ROW_ID'].equals(rows['t._ROW_ID'])
        return rows['s.id']

    builder = table.new_batch_write_builder()
    messages = builder.new_update().merge_into(table, on=['_ROW_ID'], when_matched=[
        WhenMatched.delete('s.id = 2'), WhenMatched.update({'value': copy_id})])
    builder.new_commit().commit(messages)
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pylist() == [{'id': 1, 'value': 1}]


def test_worker_uses_prepared_projection_for_identity_assignment(tmp_path):
    from pypaimon.table.data_evolution_merge_into import WhenMatched, target_col

    schema = pa.schema([('id', pa.int64()), ('value', pa.int64()), ('name', pa.string())])
    actions = transforms.resolve_merge(
        _table(tmp_path, schema), ['id'], [WhenMatched.update({'value': 's.value', 'name': target_col('name')})],
        [])
    plan = actions.plan(['id', 'value'])
    assert 'name' not in plan.updates.target_columns
    transform = transforms.for_updates(actions.matched, actions.source_to_target, plan.updates.output_schema)
    worker = pickle.loads(pickle.dumps(transform))
    batch = pa.table({'t._ROW_ID': [7], 't.id': [1], 's.value': [88]})
    assert worker(batch).to_pydict() == {'_ROW_ID': [7], 'value': [88]}


def test_matched_actions_preserve_clause_order_and_callable_view():
    from pypaimon_rust.datafusion import WhenMatched
    batch = pa.table({
        't._ROW_ID': pa.chunked_array([[0, 1], [2, 3]], type=pa.int64()),
        't.id': [10, 11, 12, 13],
        't.value': pa.array([90, 91, 92, 93], type=pa.int32()),
        't.other': ['a', 'b', 'c', 'd'],
        's.value': pa.array([None, 5, 15, 25], type=pa.int32()),
    })
    calls = []

    def fallback(rows):
        calls.append(rows.to_pydict())
        assert rows.column_names == ['s.key', 's.value', 't._ROW_ID', 't.id', 't.other', 't.value']
        return pa.chunked_array([[str(value)] for value in rows.column('s.key').to_pylist()])

    clauses = [
        WhenMatched.delete('s.value > 20'),
        _update({'value': SourceColumnRef('value')}, condition='s.value > 10'),
        _update({'other': fallback}),
    ]
    # Output order can differ from the first appearance of fields in clauses.
    schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False),
                        ('other', pa.string()), ('value', pa.int32())])
    transform = transforms.for_updates(clauses, [('key', 'id')], schema)
    actual = transform(batch)
    assert actual.schema == schema
    assert actual.to_pylist() == [
        {'_ROW_ID': 2, 'other': 'c', 'value': 15},
        {'_ROW_ID': 0, 'other': '10', 'value': 90},
        {'_ROW_ID': 1, 'other': '11', 'value': 91},
    ]
    assert len(calls) == 1
    assert calls[0]['t._ROW_ID'] == [0, 1]
    delete_schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False)])
    deletes = transforms.for_deletes(clauses, [('key', 'id')], delete_schema)
    assert deletes(batch).to_pylist() == [{'_ROW_ID': 3}]
    assert len(calls) == 1  # UPDATE assignments are irrelevant to the delete route.


def test_insert_actions_fill_typed_nulls_and_keep_chunk_order():
    schema = pa.schema([('value', pa.int32()), ('optional', pa.string())])
    clauses = [
        _insert({'value': LiteralValue(20)}, condition='s.value >= (SELECT 20)'),
        _insert({'value': LiteralValue(10)}, condition='s.value >= 10'),
        _insert({'value': SourceColumnRef('value')}),
    ]
    batch = pa.table({'s.value': pa.chunked_array([
        pa.array([None, 5], type=pa.int32()), pa.array([15, 25], type=pa.int32()),
    ])})
    transform = transforms.for_inserts(clauses, schema)
    actual = transform(batch)
    assert actual.schema == schema
    assert actual.to_pylist() == [
        {'value': 20, 'optional': None}, {'value': 10, 'optional': None},
        {'value': None, 'optional': None}, {'value': 5, 'optional': None},
    ]


@pytest.mark.parametrize('insert', [False, True])
def test_python_assignments_share_one_qualified_view(insert):
    from pypaimon.execution.python.write import merge_transform

    views = []

    def copy_key(rows):
        views.append(rows)
        return rows.column('s.key')

    clauses = [_NormalizedClause({'a': copy_key, 'b': copy_key})]
    schema = pa.schema([('a', pa.int64()), ('b', pa.int64())])
    if insert:
        transform = merge_transform.for_inserts(clauses, schema)
        batch = pa.table({'s.key': [7]})
    else:
        schema = schema.insert(0, pa.field('_ROW_ID', pa.int64(), nullable=False))
        transform = merge_transform.for_updates(clauses, [('key', 'id')], schema)
        batch = pa.table({'t._ROW_ID': [0], 't.id': [7]})
    result = transform(batch)
    assert result.select(['a', 'b']).to_pylist() == [{'a': 7, 'b': 7}]
    assert len(views) == 2 and views[0] is views[1]


def test_worker_transform_is_serializable_after_compilation():
    import cloudpickle

    schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False), ('value', pa.int32())])
    transform = transforms.for_updates(
        [_update({'value': SourceColumnRef('key')})], [('key', 'id')], schema,
    )
    batch = pa.table({'t._ROW_ID': [7], 't.id': pa.array([42], type=pa.int32())})
    assert transform(batch).to_pylist() == [{'_ROW_ID': 7, 'value': 42}]
    from pypaimon_rust.datafusion import MergeBatchExecution
    assert type(transform) is MergeBatchExecution
    restored = cloudpickle.loads(cloudpickle.dumps(transform))
    assert restored(batch).to_pylist() == [{'_ROW_ID': 7, 'value': 42}]


@pytest.mark.parametrize('name', ['_ROW_ID', 't._ROW_ID'])
def test_update_callback_can_read_row_id_only(name):
    def assignment(rows):
        assert rows.column_names == ['t._ROW_ID']
        assert rows.schema.metadata == {b'unit': b'kWh'}
        return rows['t._ROW_ID']

    output = pa.schema([('_ROW_ID', pa.int64()), ('v', pa.int64())])
    transform = transforms.for_updates([_update({'v': assignment})], [], output)
    for value in (3, 7):
        batch = pa.table({name: [value]}, metadata={'unit': 'kWh'})
        assert transform(batch).to_pydict() == {'_ROW_ID': [value], 'v': [value]}


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_self_update_callable_keeps_explicit_unqualified_projection(tmp_path, backend):
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    if backend == 'python':
        pytest.importorskip('datafusion')
    calls = []

    def assignment(rows):
        calls.append(rows.column_names)
        assert rows['id'].to_pylist() == [2]
        assert rows['_ROW_ID'].to_pylist() == [1]
        assert rows.schema.metadata == {b'unit': b'kWh'}
        return rows.column('value')

    schema = pa.schema([('id', pa.int64()), ('flag', pa.int64()), ('value', pa.int32()), ('unused', pa.string())])
    table = _table(tmp_path, schema, backend)
    actions = table._write.merge_transforms().resolve_merge(
        table, ['_ROW_ID'], [WhenMatched.delete('s.flag < 0'),
                             WhenMatched.update({'value': assignment}, condition='t.flag > 0')], [],
        source_table=table, read_columns=['value', 'id', 'value'])
    plan = actions.plan()
    assert plan.updates.target_columns == ['_ROW_ID', 'id', 'flag', 'value']
    assert not calls
    batch = pa.table({'_ROW_ID': [0, 1, 2], 'id': [1, 2, 3], 'flag': [0, 1, -1],
                      'value': pa.array([3, 4, 5], type=pa.int32())}, metadata={'unit': 'kWh'})
    updates, deletes = plan.self_merge_execution(batch)
    assert updates.to_pylist() == [{'_ROW_ID': 1, 'value': 4}]
    assert deletes.to_pylist() == [2]
    assert calls == [['value', 'id', '_ROW_ID']]


@pytest.mark.parametrize('backend', ['native', 'python'])
@pytest.mark.parametrize('condition,expected', [
    ('s.id = 1', [19]),
    ('EXISTS (SELECT 1 FROM (VALUES (99)) AS s(id) WHERE s.id = 1)', []),
    ('EXISTS (SELECT 1 FROM (VALUES (99)) AS _merge_batch("s.id") WHERE s.id = 99)', []),
    ('EXISTS (SELECT 1 FROM (VALUES (99)) AS x("s.id") WHERE s.id = 99)', []),
    ('EXISTS (SELECT 1 FROM (VALUES (99)) AS x("t.key") WHERE t.key = 99)', []),
    ('EXISTS (SELECT * FROM (SELECT 99 AS "s.id" UNION ALL SELECT 100) AS x WHERE "s.id" = 1)', []),
    ('EXISTS (SELECT 1 FROM (VALUES (99)) AS x("t.key") WHERE s.id = 99)', []),
])
def test_coalesced_key_preserves_subquery_scope(tmp_path, backend, condition, expected):
    if backend == 'python':
        pytest.importorskip('datafusion')
        from pypaimon.execution.python.write import merge_transform as execution
    else:
        execution = transforms
    from pypaimon.table.data_evolution_merge_into import WhenMatched
    schema = pa.schema([('key', pa.int64())])
    actions = execution.resolve_merge(
        _table(tmp_path, schema, backend), {'key': 'id'}, [WhenMatched.delete(condition)], [])
    plan = actions.plan(['id'])
    assert plan.deletes.target_columns == ['_ROW_ID', 'key']
    delete = execution.for_deletes(actions.matched, actions.source_to_target, plan.deletes.output_schema)
    batch = pa.table({'t._ROW_ID': [19, 23], 't.key': [1, 2]})
    assert delete(batch)['_ROW_ID'].to_pylist() == expected


@pytest.mark.parametrize('backend', ['native', 'python'])
def test_identity_update_consumes_rows_without_planning_column_files(tmp_path, backend):
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    if backend == 'python':
        pytest.importorskip('datafusion')
        from pypaimon.execution.python.write import merge_transform as execution
    else:
        execution = transforms
    schema = pa.schema([('value', pa.int64())])
    actions = execution.resolve_merge(
        _table(tmp_path, schema, backend), {'_ROW_ID': 'id'},
        [WhenMatched.update({'value': 't.value'}, 't.value = 1'), WhenMatched.delete()], [])
    plan = actions.plan(['id'])
    assert plan.updates is None
    assert plan.deletes.target_columns == ['_ROW_ID', 'value']
    delete = execution.for_deletes(actions.matched, actions.source_to_target, plan.deletes.output_schema)
    batch = pa.table({'t._ROW_ID': [10, 11], 't.value': [1, 2]})
    assert delete(batch).to_pylist() == [{'_ROW_ID': 11}]
