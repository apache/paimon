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

"""Transport and backend selection for distributed MERGE action batches."""

import pickle
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon.table.table_factory import is_rust_table
from pypaimon.tests.merge_sdk_test_support import MergeAssignment, WhenMatched, WhenNotMatched, merge_sdk_module
from pypaimon.execution.native.write import merge_transform as transforms
from pypaimon.execution.python.write.merge_inputs import _NormalizedClause
from pypaimon.table.data_evolution_merge_into import LiteralValue, SourceColumnRef, TargetColumnRef


@pytest.fixture
def native_protocol(monkeypatch, request):
    calls = []
    execute = Mock()

    class MergeBatchExecution:
        @classmethod
        def for_updates(cls, input_schema, output_schema, when_matched, *, on_pairs):
            assert all(isinstance(clause, WhenMatched) for clause in when_matched)
            return cls((input_schema, output_schema, when_matched, 'update'), on_pairs)

        @classmethod
        def for_deletes(cls, input_schema, when_matched, *, output_schema, on_pairs):
            assert all(isinstance(clause, WhenMatched) for clause in when_matched)
            return cls((input_schema, output_schema, when_matched, 'delete'), on_pairs)

        @classmethod
        def for_inserts(cls, input_schema, output_schema, when_not_matched):
            assert all(isinstance(clause, WhenNotMatched) for clause in when_not_matched)
            return cls((input_schema, output_schema, when_not_matched, 'insert'))

        def __init__(self, compiled, on_pairs=()):
            self.on_pairs = on_pairs
            self.compiled = compiled
            calls.append(compiled)

        def __call__(self, batch):
            from pypaimon.execution.python.write.merge_assignment import restore_join_keys
            return execute(restore_join_keys(batch, self.on_pairs), self.compiled)

    datafusion = merge_sdk_module()
    if request.node.get_closest_marker('execution_defaults'):
        import pypaimon_rust.datafusion as bindings
        datafusion.__getattr__ = lambda name: getattr(bindings, name)
    else:
        runtime = ModuleType('pypaimon_rust')
        runtime.__path__ = []
        monkeypatch.setitem(sys.modules, 'pypaimon_rust', runtime)
    datafusion.MergeBatchExecution = MergeBatchExecution
    monkeypatch.setitem(sys.modules, 'pypaimon_rust.datafusion', datafusion)
    return SimpleNamespace(calls=calls, execute=execute, module=datafusion)


def _joined_batch():
    return pa.table({
        't._ROW_ID': pa.array([7, 8], pa.int64()),
        't.id': pa.array([1, 2], pa.int32()),
        't.value': pa.array([10, 20], pa.int32()),
        's.value': pa.array([100, 200], pa.int32()),
        '_scratch': [0, 0],
    })


def _update_schema():
    return pa.schema([
        pa.field('_ROW_ID', pa.int64(), nullable=False),
        pa.field('value', pa.int32()),
    ])


def _native_update(clauses):
    typed = [WhenMatched.update(transforms._adapt_spec(c.spec), c.condition)
             for c in clauses]
    return transforms.for_updates(typed, [('source_id', 'id')], _update_schema())


def test_update_passes_the_original_callable_and_preserves_result_chunks(native_protocol):
    observed = []
    chunks = pa.chunked_array([
        pa.array([101], pa.int32()), pa.array([202], pa.int32()),
    ])

    def values(view):
        observed.append(view)
        return chunks

    transform = _native_update([_NormalizedClause(
        {'value': values}, '"t.id" > 0',
    )])
    batch = _joined_batch()
    result = pa.Table.from_arrays([
        batch['t._ROW_ID'], chunks,
    ], schema=_update_schema())

    def execute(rows, compiled):
        input_schema, output_schema, clauses, mode = compiled
        assert input_schema is None
        assert output_schema == _update_schema()
        assert mode == 'update'
        assert clauses[0].condition == '"t.id" > 0'
        assignment = clauses[0].assignments['value']
        assert assignment.kind == 'function'
        assert assignment.value is values
        assert values(rows).equals(result['value'])
        return result

    native_protocol.execute.side_effect = execute
    assert not observed
    actual = transform(batch)
    assert actual is result
    assert actual['value'].num_chunks == 2
    assert len(observed) == 1
    assert observed[0]['s.source_id'].equals(batch['t.id'])


@pytest.mark.execution_defaults
def test_self_update_keeps_explicit_callable_read_order():
    from pypaimon_rust.datafusion import MergePlan, WhenMatched

    observed = []

    def values(view):
        observed.append(view)
        return view['value']

    clause = WhenMatched.update(transforms._adapt_spec({'value': values}))
    batch = _joined_batch().select(['t._ROW_ID', 't.id', 't.value']).rename_columns(['_ROW_ID', 'id', 'value'])
    plan = MergePlan.for_self_merge(batch.schema, [clause], read_columns=['value', 'id'])
    assert not observed
    updates, deletes = plan.self_merge_execution(batch)
    assert updates.to_pylist() == [{'_ROW_ID': 7, 'value': 10}, {'_ROW_ID': 8, 'value': 20}]
    assert len(deletes) == 0
    assert observed[0].column_names == ['value', 'id', '_ROW_ID']


@pytest.mark.parametrize('operation', ['update', 'delete'])
def test_custom_row_id_preserves_aliases_and_output_schema(native_protocol, operation):
    observed = []

    def values(view):
        observed.append(view)
        return view['t.value']

    schema = pa.schema([pa.field('custom_id', pa.int64(), nullable=False)])
    if operation == 'update':
        schema = schema.append(pa.field('value', pa.int32()))
        transform = transforms.for_updates(
            [WhenMatched.update(transforms._adapt_spec({'value': values}), '"t.custom_id" > 0')], [], schema,
        )
    else:
        transform = transforms.for_deletes(
            [WhenMatched.delete('"t.custom_id" > 0')], [], schema,
        )
    batch = pa.table({'t.custom_id': pa.array([7, 8], pa.int64()), 't.value': pa.array([10, 20], pa.int32())})

    def execute(rows, compiled):
        assert 't._ROW_ID' not in rows.column_names
        assert compiled[2][0].condition == '"t.custom_id" > 0'
        assert compiled[1].names[0] == 'custom_id'
        columns = [rows['t.custom_id']]
        if operation == 'update':
            columns.append(compiled[2][0].assignments['value'].value(rows))
        return pa.Table.from_arrays(columns, schema=compiled[1])

    native_protocol.execute.side_effect = execute
    result = transform(batch)
    assert result.schema == schema
    assert result['custom_id'].to_pylist() == [7, 8]
    if operation == 'update':
        assert observed[0].column_names == ['t.custom_id', 't.value']


def test_transports_coalesced_and_missing_column_assignments(native_protocol):
    clauses = [_NormalizedClause({
        'key': SourceColumnRef('source_id'),
        'source': SourceColumnRef('value'),
        'target': TargetColumnRef('value'),
        'missing_source': SourceColumnRef('absent'),
        'missing_target': TargetColumnRef('absent'),
        'constant': LiteralValue(9),
    })]
    transform = _native_update(clauses)
    native_protocol.execute.return_value = _update_schema().empty_table()
    transform(_joined_batch())
    assert native_protocol.calls[0][2][0].assignments == {
        'key': MergeAssignment.source_column('source_id'),
        'source': MergeAssignment.source_column('value'),
        'target': MergeAssignment.target_column('value'),
        'missing_source': MergeAssignment.source_column('absent'),
        'missing_target': MergeAssignment.target_column('absent'),
        'constant': MergeAssignment.literal(9),
    }


@pytest.mark.execution_defaults
@pytest.mark.parametrize('stream', [False, True], ids=['batch', 'stream'])
def test_full_merge_uses_typed_branches_without_evaluating_callbacks(tmp_path, native_protocol, stream):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.table.data_evolution_merge_into import (
        WhenMatched as PublicWhenMatched, WhenNotMatched as PublicWhenNotMatched)
    from pypaimon.table.data_evolution_merge_into import lit, source_col, target_col

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.int32()), ('other', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'deletion-vectors.enabled': 'true',
    }), False)
    table = catalog.get_table('default.t')
    native_table = Mock()
    builder = (native_table.new_stream_write_builder.return_value if stream else
               native_table.new_batch_write_builder.return_value)
    builder.with_commit_user.return_value = builder
    writer = builder.new_update.return_value
    writer.merge_from.return_value = []
    callback = Mock(return_value=pa.array([11], pa.int32()))
    source = pa.table({'source_id': pa.array([1], pa.int32()), 'value': pa.array([11], pa.int32())})
    public_builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    with patch('pypaimon.execution.native.table._native_table',
               return_value=native_table):
        assert public_builder.new_update().merge_into(
            source, on={'id': 'source_id'}, when_matched=[
                PublicWhenMatched.delete('s.value < 0'),
                PublicWhenMatched.update({'value': callback}, 's.source_id > 0'),
                PublicWhenMatched.update({'value': source_col('value'), 'other': target_col('value')}),
            ], when_not_matched=[PublicWhenNotMatched(
                {'id': source_col('source_id'), 'value': lit(5)}, 's.value > 0')],
            **({'commit_identifier': 31} if stream else {})) == []
    callback.assert_not_called()
    args, kwargs = writer.merge_from.call_args
    assert args[0] is source
    assert kwargs['on'] == {'id': 'source_id'}
    assert set(kwargs) == {'on', 'when_matched', 'when_not_matched'}
    matched = kwargs['when_matched']
    assert [condition for condition, _ in matched] == ['s.value < 0', 's.source_id > 0', None]
    assert matched[0][1] is None
    assert matched[2][1] == {
        'value': MergeAssignment.source_column('value'), 'other': MergeAssignment.target_column('value'),
    }
    assert kwargs['when_not_matched'] == [('s.value > 0', {
        'id': MergeAssignment.source_column('source_id'), 'value': MergeAssignment.literal(5),
    })]
    assert matched[1][1]['value'].value is callback
    callback.assert_not_called()


def test_delete_restores_requested_field_and_schema_metadata(native_protocol):
    schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False, metadata={b'field': b'value'})],
                       metadata={b'schema': b'value'})
    transform = transforms.for_deletes([WhenMatched.delete()], [], schema)
    native_protocol.execute.side_effect = lambda batch, compiled: pa.Table.from_arrays(
        [batch['t._ROW_ID']], schema=compiled[1])
    result = transform(_joined_batch())
    assert result.schema.equals(schema, check_metadata=True)
    assert result['_ROW_ID'].to_pylist() == [7, 8]


@pytest.mark.execution_defaults
def test_insert_callback_retains_source_aliases_and_dictionary_types():
    from pypaimon_rust.datafusion import WhenNotMatched

    batch = pa.table({
        's.source_id': pa.array([1, 2], pa.int32()).dictionary_encode(),
        's.value': pa.array([10, 20], pa.int32()),
        '_scratch': [0, 0],
    })
    observed = []

    def values(view):
        observed.append(view)
        return view['s.value']

    schema = pa.schema([('value', pa.int32())])
    transform = transforms.for_inserts([WhenNotMatched(transforms._adapt_spec({'value': values}))], schema)

    assert transform(batch)['value'].to_pylist() == [10, 20]
    assert observed[0].column_names == ['s.source_id', 's.value']
    assert observed[0]['s.source_id'].type == batch['s.source_id'].type


@pytest.mark.parametrize('operation', ['update', 'delete', 'insert'])
def test_transform_returns_one_deferred_sdk_execution(native_protocol, operation):
    clauses = [_NormalizedClause({'value': SourceColumnRef('value')})]
    schema = _update_schema()
    if operation == 'update':
        transform = _native_update(clauses)
    elif operation == 'delete':
        schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False)])
        transform = transforms.for_deletes([WhenMatched.delete()], [('source_id', 'id')], schema)
    else:
        schema = pa.schema([pa.field('value', pa.int32())])
        transform = transforms.for_inserts([WhenNotMatched(transforms._adapt_spec(clauses[0].spec))], schema)
    batch = _joined_batch()
    assert isinstance(transform, native_protocol.module.MergeBatchExecution)
    native_protocol.execute.return_value = schema.empty_table()
    assert transform(batch).schema == schema
    assert transform(batch).num_rows == 0
    assert len(native_protocol.calls) == 1
    assert native_protocol.calls[0][3] == operation
    assert native_protocol.calls[0][0] is None


@pytest.mark.parametrize('phase', ['compile', 'execute', 'callable'])
def test_failure_preserves_exception_identity_without_python_replay(native_protocol, phase):
    failure = ValueError('MERGE failure after selecting native execution')

    def callback(rows):
        raise failure

    if phase == 'compile':
        native_protocol.module.MergeBatchExecution.for_updates = Mock(side_effect=failure)
    elif phase == 'execute':
        native_protocol.execute.side_effect = failure
    else:
        native_protocol.execute.side_effect = lambda rows, compiled: compiled[2][0].assignments['value'].value(rows)
    with patch('pypaimon.execution.python.write.merge_transform.for_updates') as python:
        with pytest.raises(ValueError) as caught:
            transform = _native_update([_NormalizedClause({'value': callback})])
            transform(_joined_batch())
        assert caught.value is failure
        python.assert_not_called()


@pytest.mark.parametrize('self_merge', [False, True])
def test_ray_merge_seals_table_backend_for_every_action(self_merge):
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.execution.python.write.merge_transform import MergeActions

    transforms = Mock()
    table = SimpleNamespace(_write=SimpleNamespace(merge_transforms=lambda: transforms))
    updates = SimpleNamespace(output_schema=_update_schema())
    deletes = SimpleNamespace(output_schema=pa.schema([('_ROW_ID', pa.int64())]))
    matched = [_NormalizedClause({'value': LiteralValue(1)}), _NormalizedClause({}, delete=True)]
    ctx = merge._PrepareCtx(
        target='default.t', table=table, source_ds=object(), base_snapshot=SimpleNamespace(id=3, total_record_count=1),
        actions=MergeActions(_update_schema(), [('id', 'source_id')], matched,
                             [_NormalizedClause({'value': LiteralValue(2)})],
                             self_merge=self_merge),
        plan=SimpleNamespace(updates=updates, deletes=deletes, inserts=None if self_merge else object(),
                             self_merge_execution=object()),
        catalog_options={'warehouse': '/tmp/merge'}, self_merge_scan_predicate=None,
    )
    names = (['build_self_merge_update_plan', 'build_self_merge_delete_ds'] if self_merge else
             ['build_matched_ds', 'build_not_matched_insert_ds'])
    builders = {name: Mock(return_value=object()) for name in names}
    with patch.multiple(merge, **builders):
        update_plan, delete_plan, _ = merge._build_datasets(ctx, 2, None)
    assert delete_plan is None
    if self_merge:
        builders['build_self_merge_delete_ds'].assert_not_called()
        builder = builders['build_self_merge_update_plan']
        builder.assert_called_once()
        assert builder.call_args.kwargs['table'] is table
        assert builder.call_args.kwargs['transform'] is ctx.plan.self_merge_execution
        transforms.for_matched.assert_not_called()
    else:
        builder = builders['build_matched_ds']
        builder.assert_called_once()
        assert builder.call_args.kwargs['projection'] is updates
        assert update_plan.transform is transforms.for_matched.return_value
        assert update_plan.joined is builder.return_value
        assert builders['build_not_matched_insert_ds'].call_args.kwargs['transforms'] is transforms


def test_native_merge_does_not_probe_the_runtime_again(native_protocol):
    with patch('pypaimon.execution.native.runtime.native_runtime_available', side_effect=AssertionError('probe')):
        _native_update([_NormalizedClause({'value': LiteralValue(5)})])


@pytest.mark.parametrize('operation', ['update', 'delete', 'insert', 'self-update', 'self-delete'])
@pytest.mark.execution_defaults
def test_ray_preparation_does_not_require_python_datafusion(
        tmp_path, monkeypatch, operation):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched

    catalog_options = {'warehouse': str(tmp_path), 'native.enabled': True}
    catalog = CatalogFactory.create(catalog_options)
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'deletion-vectors.enabled': 'true',
    }), False)
    source = Mock()
    source.schema.return_value = schema
    monkeypatch.setitem(sys.modules, 'datafusion', None)
    self_merge = operation.startswith('self-')
    operation = operation[5:] if self_merge else operation
    condition = 's.value > 0'
    matched = ([WhenMatched.delete(condition)] if operation == 'delete' else
               [WhenMatched.update({'value': 5}, condition)] if operation == 'update' else [])
    not_matched = ([WhenNotMatched({'value': 5}, condition)] if operation == 'insert' else [])
    with patch.object(merge, '_normalize_source', return_value=source):
        ctx = merge._prepare(
            'default.t', 'default.t' if self_merge else object(), catalog_options,
            matched, not_matched, ['_ROW_ID'] if self_merge else ['id'],
        )
    table = ctx.table
    matched, not_matched = ctx.actions.matched, ctx.actions.inserts
    assert is_rust_table(table)
    transforms = table._write.merge_transforms()
    assert ctx.is_self_merge is self_merge
    if self_merge:
        predicate = ctx.self_merge_scan_predicate
        assert (predicate['method'], predicate['field'], predicate['literals']) == ('greaterThan', 'value', [0])
        builder = table.new_read_builder().for_update().with_filter(predicate)
        with patch('pypaimon.execution.native.read.builder._predicate_to_native',
                   side_effect=AssertionError("rebuilt an SDK filter")):
            plan = builder.new_scan().plan()
            assert builder.new_read().to_arrow(plan).num_rows == 0
    else:
        assert ctx.self_merge_scan_predicate is None
    if self_merge:
        transform = ctx.plan.self_merge_execution
        output_schema = (ctx.plan.updates or ctx.plan.deletes).output_schema
    elif operation == 'update':
        output_schema = ctx.plan.updates.output_schema
        transform = transforms.for_updates(matched, ctx.actions.source_to_target, output_schema)
    elif operation == 'delete':
        output_schema = ctx.plan.deletes.output_schema
        transform = transforms.for_deletes(matched, [], output_schema)
    else:
        output_schema = ctx.plan.inserts.output_schema
        transform = transforms.for_inserts(not_matched, output_schema)
    batch = (pa.table({'s.id': pa.array([1, 2], pa.int32())}) if operation == 'insert'
             else _joined_batch().drop(['s.value']))
    batch = batch.append_column('s.value', pa.array([10, -1], pa.int32()))
    transform = pickle.loads(pickle.dumps(transform))
    if self_merge:
        batch = batch.select(['t._ROW_ID', 's.value']).rename_columns(['_ROW_ID', 'value'])
    result = transform(batch)
    if self_merge and operation == 'update':
        result, deletes = result
        assert len(deletes) == 0
    assert result.schema == output_schema
    assert result.num_rows == 1
    if operation != 'insert':
        assert result['_ROW_ID'].to_pylist() == [7]
    if operation != 'delete':
        assert result['value'].to_pylist() == [5]


@pytest.mark.parametrize('operation', ['update', 'delete', 'insert'])
def test_python_conditional_merge_requires_datafusion_before_batch_execution(
        monkeypatch, operation):
    from pypaimon.execution.python.write import merge_transform as transforms
    monkeypatch.setitem(sys.modules, 'datafusion', None)
    clauses = [_NormalizedClause(
        {} if operation == 'delete' else {'value': LiteralValue(5)},
        's.value > 0', delete=operation == 'delete',
    )]
    with pytest.raises(ImportError, match='require DataFusion'):
        if operation == 'update':
            transforms.for_updates(clauses, [], _update_schema())
        elif operation == 'delete':
            transforms.for_deletes(
                clauses, [], pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False)]),
            )
        else:
            transforms.for_inserts(clauses, pa.schema([('value', pa.int32())]))


def test_incompatible_installed_runtime_is_not_replayed_in_python(native_protocol):
    del native_protocol.module.MergeBatchExecution
    with patch('pypaimon.execution.python.write.merge_transform.for_updates') as python:
        with pytest.raises(ImportError):
            _native_update([_NormalizedClause({'value': LiteralValue(5)})])
        python.assert_not_called()


@pytest.mark.parametrize('native', [False, True])
def test_merge_transform_imports_only_its_selected_backend(native):
    source = r'''
import importlib.abc
import sys
from types import ModuleType
import pyarrow as pa

native = NATIVE
blocked = 'pypaimon.execution.python' if native else 'pypaimon.execution.native'
class RejectOtherBackend(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(blocked) or (not native and fullname.startswith('pypaimon_rust')):
            raise AssertionError('Loaded disabled backend: ' + fullname)
sys.meta_path.insert(0, RejectOtherBackend())
if native:
    class MergeBatchExecution:
        @classmethod
        def for_updates(cls, input_schema, output_schema, when_matched, *, on_pairs):
            return cls(output_schema)
        def __init__(self, output_schema):
            self.output_schema = output_schema
        def __call__(self, batch):
            return self.output_schema.empty_table()
    from pypaimon.tests.merge_sdk_test_support import merge_sdk_module
    module = merge_sdk_module()
    module.MergeBatchExecution = MergeBatchExecution
    sys.modules['pypaimon_rust.datafusion'] = module
if native:
    from pypaimon.execution.native.write.merge_transform import for_updates
    clauses = [module.WhenMatched.update({'value': module.MergeAssignment.literal(5)})]
else:
    from pypaimon.execution.python.write.merge_transform import for_updates
    from pypaimon.execution.python.write.merge_inputs import _NormalizedClause
    from pypaimon.table.data_evolution_merge_into import LiteralValue
    clauses = [_NormalizedClause({'value': LiteralValue(5)})]
schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False), pa.field('value', pa.int32())])
transform = for_updates(clauses, [], schema)
result = transform(pa.table({'t._ROW_ID': pa.array([7], pa.int64()), 't.value': pa.array([10], pa.int32())}))
assert result.schema == schema
assert result.num_rows == (0 if native else 1)
'''.replace('NATIVE', repr(native))
    result = subprocess.run([sys.executable, '-c', source], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize('source_mode', ['latest-full', 'latest-delta'])
def test_ray_merge_binds_condition_before_source_projection(tmp_path, source_mode):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    options = {'warehouse': str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database('default', True)
    for name, fields in [('t', ['id', 'value']), ('src', ['key', 'flag', 'unused'])]:
        schema = pa.schema([(field, pa.int32()) for field in fields])
        catalog.create_table('default.' + name, Schema.from_pyarrow_schema(schema, options={
            'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
            'scan.mode': source_mode if name == 'src' else 'latest-full',
        }), False)
    with patch('pypaimon.read.table_read.TableRead.to_ray', autospec=True) as load:
        ctx = merge._prepare(
            'default.t', 'default.src', options,
            [WhenMatched.update({'value': 5}, 's.key > 0 AND/*tag*/s.flag = 1 /* s.unused */')],
            [], {'id': 'key'})
    read = load.call_args.args[0]
    assert read.table.is_snapshot_pinned()
    assert read.update_read == (source_mode == 'latest-full')
    assert {f.name for f in read.read_type} == {'key', 'flag'}
    assert ctx.plan.updates.source_columns == ['key', 'flag']
    assert ctx.plan.updates.target_columns == ['_ROW_ID', 'id']


def test_ray_merge_projects_each_join_before_reading_source(tmp_path):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched

    options = {'warehouse': str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database('default', True)
    for name, fields in [('t', ['id', 'a', 'b', 'floor', 'unused']),
                         ('src', ['key', 'flag', 'val', 'new_val', 'unused'])]:
        schema = pa.schema([(field, pa.int32()) for field in fields])
        catalog.create_table('default.' + name, Schema.from_pyarrow_schema(schema, options={
            'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
            'deletion-vectors.enabled': 'true',
        }), False)

    with patch('pypaimon.read.table_read.TableRead.to_ray', autospec=True) as load:
        ctx = merge._prepare(
            'default.t', 'default.src', options,
            [WhenMatched.update({'b': SourceColumnRef('val')}, 's.key > t.floor AND s.flag = 1'),
             WhenMatched.delete('s.flag = 0'), WhenMatched.update({'a': 42})],
            [WhenNotMatched({'a': SourceColumnRef('new_val')}, 's.key > 0')], {'id': 'key'})

    assert [f.name for f in load.call_args.args[0].read_type] == ['key', 'flag', 'val', 'new_val']
    assert ctx.plan.updates.output_schema.names == ['_ROW_ID', 'a', 'b']
    assert ctx.plan.updates.target_columns == ['_ROW_ID', 'id', 'a', 'b', 'floor']
    assert ctx.plan.updates.source_columns == ['key', 'flag', 'val']
    assert ctx.plan.deletes.target_columns == ['_ROW_ID', 'id', 'floor']
    assert ctx.plan.deletes.source_columns == ['key', 'flag']
    assert ctx.plan.inserts.source_columns == ['key', 'new_val']


def test_ray_merge_uses_the_resolved_source_for_table_aliases(tmp_path):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    options = {'warehouse': str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('v', pa.int32())]), options={
            'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        }), False)
    tables = {name: catalog.get_table('default.t') for name in ('default.t', 'default.alias')}
    with patch.object(CatalogFactory, 'create', return_value=catalog), \
            patch.object(catalog, 'get_table', side_effect=tables.__getitem__), \
            patch('pypaimon.read.table_read.TableRead.to_ray', side_effect=AssertionError('unexpected source scan')):
        ctx = merge._prepare('default.t', 'default.alias', options,
                             [WhenMatched.update({'v': 5})], [], iter(['_ROW_ID']))
    assert ctx.is_self_merge
    assert ctx.source_ds is None


def test_ray_merge_validates_before_loading_source_and_respects_file_pruning(tmp_path):
    from pypaimon import CatalogFactory, Schema
    from pypaimon.ray import data_evolution_merge_into as merge
    from pypaimon.table.data_evolution_merge_into import WhenMatched

    options = {'warehouse': str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'deletion-vectors.enabled': 'true', 'data-evolution.merge-into.file-pruning': 'false',
    }), False)
    catalog.create_table('default.no_dv', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
    }), False)
    action = WhenMatched.delete('s.value = 1')
    with patch.object(merge, '_normalize_source', side_effect=AssertionError('loaded source')):
        with pytest.raises(ValueError, match="unknown target column 'missing'"):
            merge._prepare('default.t', object(), options, [action], [], {'missing': 'id'})
        with pytest.raises(ValueError, match='deletion-vectors.enabled'):
            merge._prepare('default.no_dv', object(), options, [action, WhenMatched.update('*')], [], ['id'])
        for clauses, error in [
            ([], 'At least one'),
            ([WhenMatched.update({'unknown': 3})], 'unknown target column'),
            ([WhenMatched.delete(), action], 'Only the last'),
        ]:
            with pytest.raises(ValueError, match=error):
                merge._prepare('default.t', object(), options, clauses, [], ['id'])
        with pytest.raises(ValueError, match='read_columns'):
            merge._prepare('default.t', object(), options, [action], [], ['id'], ['value'])
        ctx = merge._prepare('default.t', 'default.t', options, [action], [], ['_ROW_ID'])
        assert ctx.self_merge_scan_predicate is None


@pytest.mark.parametrize("condition", [
    "__merge_ordinal = 0", "__merge_position = 0", "s.__merge_position = (SELECT 0)", "COUNT(*) > 0",
])
def test_python_merge_rejects_invalid_delete_conditions(condition):
    pytest.importorskip("datafusion")
    from pypaimon.execution.python.write import merge_transform

    clauses = [_NormalizedClause({}, condition, delete=True), _NormalizedClause({'value': LiteralValue(3)})]
    transform = merge_transform.for_matched(clauses, [], _update_schema())
    with pytest.raises(ValueError, match="__merge_|Aggregate"):
        transform(pa.table({'t._ROW_ID': [7, 8], 's.v': [4, 5]}))


@pytest.mark.parametrize("condition", ["s.__merge_position < 0", "s.__merge_position < (SELECT 0)"])
def test_python_mixed_merge_evaluates_each_condition_once(condition):
    pytest.importorskip("datafusion")
    from pypaimon.execution.python.write import merge_condition, merge_transform

    clauses = [_NormalizedClause({}, condition, delete=True), _NormalizedClause({'value': LiteralValue(3)})]
    joined = pa.table({'t._ROW_ID': [1, 2, 3], 's.__merge_position': pa.chunked_array([[-1, None], [0]])})
    transform = merge_transform.for_matched(clauses, [], _update_schema())
    with patch.object(merge_condition, "_condition_mask", wraps=merge_condition._condition_mask) as evaluate:
        updates, deletes = transform(joined)
    evaluate.assert_called_once()
    assert updates.column(0).to_pylist() == [2, 3]
    assert deletes.to_pylist() == [1]
