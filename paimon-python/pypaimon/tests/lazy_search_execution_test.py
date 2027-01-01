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

"""Native search factories own no eagerly constructed Python executor."""

from contextlib import ExitStack
import json
import pickle
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.rust_table import RustTable


pytestmark = pytest.mark.execution_defaults


def _adapter_table(table):
    # Exercise the adapter against a stub SDK even in the pure Python test job.
    return RustTable(table.file_io, table.identifier, table.table_path, table.table_schema)


@pytest.fixture
def search_table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    catalog.create_table('default.search', Schema.from_pyarrow_schema(
        pa.schema([('embedding', pa.list_(pa.float32())), ('body', pa.string())]),
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
    return _adapter_table(catalog.get_table('default.search'))


def _builder(table, family):
    if family == 'text':
        return table.new_full_text_search_builder().with_query('body', 'needle').with_limit(2)
    if family == 'batch':
        return table.new_batch_vector_search_builder().with_vector_column('embedding').with_limit(2).with_query_vectors(
            [[1.0, 0.0], [0.0, 1.0]])
    return table.new_vector_search_builder().with_vector_column('embedding').with_limit(2).with_query_vector([1.0, 0.0])


@pytest.mark.parametrize('family,legacy', [
    ('vector', False), ('batch', False), ('text', False), ('hybrid', False), ('vector', True),
])
@pytest.mark.parametrize('configure_metric', [True, False])
def test_search_routes_use_shared_index_options(search_table, tmp_path, family, configure_metric, legacy):
    from pypaimon.execution.native.read import native_vector_search, native_full_text_search, native_hybrid_search
    from pypaimon.table.source.hybrid_search_builder import HybridSearchRoute

    declaration = ({'pk-vector.index.columns': 'embedding', 'fields.embedding.pk-vector.index.type': 'ivf-pq'}
                   if legacy else {'global-index.ivf-pq.index-columns': 'embedding'})
    options = dict(declaration, **{
        'global-index.full-text.index-column': 'body',
        'ivf-pq.dimension': '2',
        'fields.embedding.index-options': json.dumps(
            {'distance.metric': 'COSINE', 'refine_factor': 3} if configure_metric else {'refine_factor': 3}),
        'fields.body.index-options': '{"tokenizer":"raw","lower-case":false}',
    })
    if legacy:
        from pypaimon.tests.index.index_options_test import _table
        table = _adapter_table(_table(tmp_path / 'pk', True, options))
    else:
        table = search_table.copy(options)
    core = Mock()
    core.with_limit.return_value = core
    core.add_full_text_route.side_effect = HybridSearchRoute.full_text_route
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core,
                            new_batch_vector_search_builder=lambda: core,
                            new_full_text_search_builder=lambda: core,
                            new_hybrid_search_builder=lambda: core)
    module = native_hybrid_search if family == 'hybrid' else (
        native_full_text_search if family == 'text' else native_vector_search)
    with ExitStack() as stack:
        bridge = stack.enter_context(patch.object(module, '_native_table', return_value=proxy))
        if family in ('vector', 'batch'):
            module._native_vector_builder(_builder(table, family), family == 'batch')
        else:
            if family == 'text':
                module._native_full_text_builder(_builder(table, family))
            else:
                builder = (table.new_hybrid_search_builder().with_limit(2)
                           .add_vector_route('embedding', [1.0, 0.0], 2)
                           .add_full_text_route('body', '{}', 2))
                module._native_builder(builder)
        assert bridge.call_args[0][0] is table
        from pypaimon.execution.native.table import _resolved_schema_json
        wire = json.loads(_resolved_schema_json(table))['options']
        for key, value in options.items():
            assert wire[key] == value
        if family == 'hybrid':
            assert core.add_vector_route.call_args[0][-1] == {}
            assert core.add_full_text_route.call_args[0][-1] == {}
        elif family in ('vector', 'batch'):
            core.with_options.assert_called_once_with({})


@pytest.mark.parametrize('family', ['vector', 'batch', 'hybrid'])
@pytest.mark.parametrize('query_options', [
    {},
    {'fields.embedding.index-options': '{"metric":"COSINE","refine_factor":4}'},
    {'fields.embedding.pk-vector.index.options': '{"distance.metric":"COSINE","refine_factor":4}'},
    {'fields.embedding.metric': 'COSINE'},
    {'ivf-pq.distance.metric': 'COSINE'},
    {'metric': 'COSINE'},
    {'fields.embedding.index-options': '{"refine_factor":4}'},
])
def test_vector_query_options_preserve_explicit_metric_scope(search_table, family, query_options):
    from pypaimon.execution.native.read import native_vector_search, native_hybrid_search

    table = search_table.copy({'global-index.ivf-pq.index-columns': 'embedding',
                               'ivf-pq.dimension': '2', 'fields.embedding.distance.metric': 'l2',
                               'fields.embedding.refine_factor': '3'})
    core = Mock()
    core.with_limit.return_value = core
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core,
                            new_batch_vector_search_builder=lambda: core,
                            new_hybrid_search_builder=lambda: core)
    module = native_hybrid_search if family == 'hybrid' else native_vector_search
    original = dict(query_options)
    with ExitStack() as stack:
        bridge = stack.enter_context(patch.object(module, '_native_table', return_value=proxy))
        if family == 'hybrid':
            builder = (table.new_hybrid_search_builder().with_limit(2)
                       .add_vector_route('embedding', [1., 0.], 2, options=query_options))
            assert module._native_builder(builder) is not None
            actual = core.add_vector_route.call_args[0][-1]
        else:
            builder = _builder(table, family).with_options(query_options)
            assert module._native_vector_builder(builder, family == 'batch') is core
            actual = core.with_options.call_args[0][0]
    assert actual == original
    assert bridge.call_args[0][0] is table
    assert table.options.to_map()['fields.embedding.distance.metric'] == 'l2'
    assert query_options == original


@pytest.mark.parametrize('family,legacy', [
    ('vector', False), ('batch', False), ('hybrid', False), ('vector', True),
])
@pytest.mark.parametrize('configured', [True, False])
def test_configuration_needs_only_standard_builder_api(search_table, tmp_path, family, configured, legacy):
    from pypaimon.execution.native.read import native_vector_search, native_hybrid_search

    declaration = ({'pk-vector.index.columns': 'embedding', 'fields.embedding.pk-vector.index.type': 'ivf-flat'}
                   if legacy else {'global-index.ivf-flat.index-columns': 'embedding'})
    if legacy:
        from pypaimon.tests.index.index_options_test import _table
        table = _adapter_table(_table(tmp_path / 'pk', True, declaration if configured else {}))
    else:
        table = search_table.copy(declaration if configured else {})
    core = Mock(spec=['with_limit', 'with_ranker', 'with_options', 'with_vector_column',
                      'add_vector_route', 'execute', 'route_builders'])
    core.with_limit.return_value = core
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core,
                            new_batch_vector_search_builder=lambda: core,
                            new_hybrid_search_builder=lambda: core)
    module = native_hybrid_search if family == 'hybrid' else native_vector_search
    with ExitStack() as stack:
        stack.enter_context(patch.object(module, '_native_table', return_value=proxy))
        if family == 'hybrid':
            builder = table.new_hybrid_search_builder().with_limit(2).add_vector_route('embedding', [1., 0.], 2)
            result = module._native_builder(builder)
        else:
            result = module._native_vector_builder(_builder(table, family), family == 'batch')
    assert result is not None
    core.execute.assert_not_called()
    core.route_builders.assert_not_called()
    core.with_limit.assert_called_once_with(2)


@pytest.mark.parametrize('family,entry', [
    ('vector', 'execute'), ('vector', 'scan'), ('vector', 'read'),
    ('batch', 'execute'), ('batch', 'scan'), ('batch', 'read'),
    ('hybrid', 'execute'), ('hybrid', 'routes'),
])
def test_option_errors_never_select_python(search_table, family, entry):
    from pypaimon.execution.native.read import native_vector_search, native_hybrid_search

    table = search_table.copy({'global-index.ivf-flat.index-columns': 'embedding'})
    core = Mock()
    core.with_limit.return_value = core
    core.with_options.side_effect = ValueError('invalid native options')
    core.add_vector_route.side_effect = ValueError('invalid native options')
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core,
                            new_batch_vector_search_builder=lambda: core,
                            new_hybrid_search_builder=lambda: core)
    module = native_hybrid_search if family == 'hybrid' else native_vector_search
    with ExitStack() as stack:
        stack.enter_context(_forbid_python_execution())
        stack.enter_context(patch.object(module, '_native_table', return_value=proxy))
        if family == 'hybrid':
            builder = table.new_hybrid_search_builder().with_limit(2).add_vector_route('embedding', [1., 0.], 2)
            invoke = builder.execute_local if entry == 'execute' else builder.route_builders
        else:
            builder = _builder(table, family)
            if entry == 'execute':
                invoke = builder.execute_batch_local if family == 'batch' else builder.execute_local
            else:
                invoke = _factories(builder, family)[0 if entry == 'scan' else 1]
        with pytest.raises(ValueError, match='invalid native options'):
            invoke()
    core.execute.assert_not_called()
    core.route_builders.assert_not_called()


@pytest.mark.parametrize('family', ['vector', 'batch', 'hybrid'])
@pytest.mark.parametrize('key', ['index_type', 'index-type', 'vector.index-type', 'fields.embedding.index-type'])
def test_search_keeps_uninterpreted_options(search_table, family, key):
    from pypaimon.execution.native.read import native_vector_search, native_hybrid_search

    table = search_table.copy({key: 'diskann'})
    core = Mock()
    core.with_limit.return_value = core
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core,
                            new_batch_vector_search_builder=lambda: core,
                            new_hybrid_search_builder=lambda: core)
    module = native_hybrid_search if family == 'hybrid' else native_vector_search
    with ExitStack() as stack:
        stack.enter_context(patch.object(module, '_native_table', return_value=proxy))
        if family == 'hybrid':
            builder = (table.new_hybrid_search_builder().with_limit(2)
                       .add_vector_route('embedding', [1., 0.], 2, options={key: 'ivf-pq'}))
            assert module._native_builder(builder) is not None
            assert core.add_vector_route.call_args[0][-1][key] == 'ivf-pq'
        else:
            builder = _builder(table, family).with_option(key, 'ivf-pq')
            assert module._native_vector_builder(builder, family == 'batch') is core
            assert core.with_options.call_args[0][0][key] == 'ivf-pq'


@pytest.mark.parametrize('family', ['vector', 'batch', 'hybrid'])
def test_table_configuration_errors_propagate(search_table, family):
    from pypaimon.execution.native.read import native_vector_search, native_hybrid_search

    table = search_table.copy({'global-index.ivf-flat.index-columns': 'embedding'})
    core = Mock()
    module = native_hybrid_search if family == 'hybrid' else native_vector_search
    with ExitStack() as stack:
        stack.enter_context(patch.object(
            module, '_native_table', side_effect=ValueError('unsupported native index configuration')))
        stack.enter_context(pytest.raises(ValueError, match='unsupported native index configuration'))
        if family == 'hybrid':
            builder = table.new_hybrid_search_builder().with_limit(2).add_vector_route('embedding', [1., 0.], 2)
            module._native_builder(builder)
        else:
            module._native_vector_builder(_builder(table, family), family == 'batch')
    core.execute.assert_not_called()
    core.route_builders.assert_not_called()


def test_hybrid_vector_columns_keep_independent_types(tmp_path):
    from pypaimon.execution.native.read import native_hybrid_search

    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    catalog.create_table('default.search', Schema.from_pyarrow_schema(
        pa.schema([('embedding', pa.list_(pa.float32())), ('other', pa.list_(pa.float32()))]),
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                 'global-index.ivf-pq.index-columns': 'embedding',
                 'global-index.diskann.index-column': 'other'}), False)
    table = _adapter_table(catalog.get_table('default.search'))
    builder = (table.new_hybrid_search_builder().with_limit(2)
               .add_vector_route('other', [0., 1.], 2).add_vector_route('embedding', [1., 0.], 2))
    core = Mock()
    core.with_limit.return_value = core
    proxy = SimpleNamespace(new_hybrid_search_builder=lambda: core)
    with patch.object(native_hybrid_search, '_native_table', return_value=proxy) as bridge:
        assert native_hybrid_search._native_builder(builder) is not None
    assert bridge.call_args[0][0] is table
    assert table.table_schema.options['global-index.ivf-pq.index-columns'] == 'embedding'
    assert table.table_schema.options['global-index.diskann.index-column'] == 'other'
    assert [call[0][0] for call in core.add_vector_route.call_args_list] == ['other', 'embedding']


@pytest.mark.parametrize('same_analyzer', [True, False])
def test_hybrid_full_text_routes_preserve_each_field_analyzer(tmp_path, same_analyzer):
    from pypaimon.execution.native.read import native_hybrid_search
    from pypaimon.table.source.hybrid_search_builder import HybridSearchRoute

    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    catalog.create_table('default.search', Schema.from_pyarrow_schema(
        pa.schema([('body', pa.string()), ('title', pa.string())]),
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                 'fields.body.index-options': '{"tokenizer":"raw"}',
                 'fields.title.index-options': '{"tokenizer":"%s"}' % ('raw' if same_analyzer else 'jieba')}),
        False)
    table = _adapter_table(catalog.get_table('default.search'))
    builder = (table.new_hybrid_search_builder().with_limit(2)
               .add_full_text_route('body', '{}', 2).add_full_text_route('title', '{}', 2))
    core = Mock()
    core.with_limit.return_value = core
    core.add_full_text_route.side_effect = HybridSearchRoute.full_text_route
    proxy = SimpleNamespace(new_hybrid_search_builder=lambda: core)
    with patch.object(native_hybrid_search, '_native_table', return_value=proxy) as bridge:
        configured = native_hybrid_search._native_builder(builder)
    assert configured is not None
    assert bridge.call_args[0][0] is table
    assert table.table_schema.options['fields.body.index-options'] == '{"tokenizer":"raw"}'
    assert table.table_schema.options['fields.title.index-options'] == (
        '{"tokenizer":"%s"}' % ('raw' if same_analyzer else 'jieba'))
    assert core.add_full_text_route.call_count == 2
    assert all(call.args[-1] == {} for call in core.add_full_text_route.call_args_list)


def test_vector_passes_field_options_without_knowing_type(search_table):
    from pypaimon.execution.native.read import native_vector_search

    table = search_table.copy({'fields.embedding.index-options': '{"nlist":64}'})
    core = Mock(spec=['with_limit', 'with_options', 'with_vector_column'])
    core.with_limit.return_value = core
    proxy = SimpleNamespace(new_vector_search_builder=lambda: core)
    with patch.object(native_vector_search, '_native_table', return_value=proxy) as bridge:
        assert native_vector_search._native_vector_builder(_builder(table, 'vector')) is core
    bridge.assert_called_once_with(table)
    assert table.table_schema.options['fields.embedding.index-options'] == '{"nlist":64}'


def _factories(builder, family):
    if family == 'text':
        return builder.new_full_text_scan, builder.new_full_text_read
    if family == 'batch':
        return builder.new_vector_search_scan, builder.new_batch_vector_search_read
    return builder.new_vector_search_scan, builder.new_vector_search_read


def _native_builder(family):
    plan = SimpleNamespace(snapshot=lambda: None, splits=lambda: [], scalar_prefilter_ranges=lambda: [])
    result = pytest.importorskip('pypaimon_rust').GlobalIndexResult.from_scored_row_ids({7: 0.5})
    reader = SimpleNamespace(read_plan=Mock(return_value=result), read_batch_plan=Mock(return_value=[result, result]))
    scan = SimpleNamespace(scan=Mock(return_value=plan))
    builder = Mock()
    builder.with_query_vector.return_value = builder
    builder.with_query_vectors.return_value = builder
    builder.new_full_text_scan.return_value = scan
    builder.new_vector_search_scan.return_value = scan
    builder.new_full_text_read.return_value = reader
    builder.new_vector_search_read.return_value = reader
    builder.new_batch_vector_search_read.return_value = reader
    return builder, scan, reader


def _native_factory(family):
    return ('pypaimon.execution.native.read.native_full_text_search._native_full_text_builder'
            if family == 'text' else 'pypaimon.execution.native.read.native_vector_search._native_vector_builder')


def _forbid_python_execution():
    stack = ExitStack()
    for module, classes in (
            ('vector_search_scan', ['DataEvolutionVectorScan']),
            ('vector_search_read', ['DataEvolutionVectorRead', 'BatchVectorSearchReadImpl']),
            ('full_text_scan', ['DataEvolutionFullTextScan']),
            ('full_text_read', ['DataEvolutionFullTextRead'])):
        for cls in classes:
            stack.enter_context(patch(
                'pypaimon.execution.python.read.search.' + module + '.' + cls + '.__init__',
                side_effect=AssertionError('Native search initialized Python execution')))
    return stack


@pytest.mark.parametrize('family', ['vector', 'batch', 'text'])
def test_native_search_passes_sdk_handles_through_unchanged(search_table, family):
    builder = _builder(search_table, family)
    native, scan, reader = _native_builder(family)
    scan_factory, read_factory = _factories(builder, family)
    with _forbid_python_execution(), patch(_native_factory(family), return_value=native):
        assert scan_factory() is scan
        assert read_factory() is reader
        plan = scan.scan()
        read = reader.read_batch_plan if family == 'batch' else reader.read_plan
        assert read(plan) is read.return_value
        read.assert_called_once_with(plan)
        for method in (scan.scan, read):
            failure = OSError('SDK search failed')
            method.side_effect = failure
            with pytest.raises(OSError) as caught:
                if method is read:
                    read(plan)
                else:
                    scan.scan()
            assert caught.value is failure


@pytest.mark.parametrize('family', ['vector', 'batch', 'text'])
def test_sdk_handles_transport_without_importing_python_execution(search_table, family):
    sdk = pytest.importorskip('pypaimon_rust')
    request = _builder(search_table, family)
    scan_factory, read_factory = _factories(request, family)
    with _forbid_python_execution():
        scan, reader = pickle.loads(pickle.dumps((scan_factory(), read_factory())))
        restored = pickle.loads(pickle.dumps(request))
        assert restored._execution is None
        _, restored_read = _factories(restored, family)
        assert type(restored_read()) is type(reader)
        assert type(scan) is (sdk.FullTextScan if family == 'text' else sdk.VectorScan)
        assert type(reader) is {'text': sdk.FullTextRead, 'batch': sdk.BatchVectorRead,
                                'vector': sdk.VectorRead}[family]
        plan = pickle.loads(pickle.dumps(scan.scan()))
        assert type(plan) is (sdk.FullTextScanPlan if family == 'text' else sdk.VectorScanPlan)
        results = reader.read_batch_plan(plan) if family == 'batch' else [reader.read_plan(plan)]
        assert len(results) == (2 if family == 'batch' else 1)
        assert all(type(hit) is sdk.GlobalIndexResult and hit.is_empty() for hit in results)


@pytest.mark.parametrize('family', ['vector', 'batch', 'text', 'hybrid'])
@pytest.mark.parametrize('failure', [False, True])
def test_search_adapters_use_only_sdk_execute(search_table, family, failure):
    from pypaimon.execution.native.read import native_full_text_search, native_hybrid_search, native_vector_search

    expected = pytest.importorskip('pypaimon_rust').GlobalIndexResult.from_scored_row_ids({7: 0.75})
    error = OSError('Native execution started')

    class ExecuteOnlyBuilder:
        def is_primary_key_search(self):
            return False

        def __init__(self):
            self.execute = Mock(side_effect=error if failure else None,
                                return_value=[expected, expected] if family == 'batch' else expected)
            for method in ('with_query_vector', 'with_query_vectors', 'with_limit', 'with_ranker',
                           'add_vector_route', 'add_full_text_route'):
                setattr(self, method, Mock(return_value=self))

        def __getattr__(self, name):
            if name in ('execute_local', 'execute_batch_local'):
                raise AssertionError('Native adapter probed a removed SDK method: ' + name)
            raise AttributeError(name)

    core = ExecuteOnlyBuilder()
    with ExitStack() as stack:
        if family in ('vector', 'batch'):
            stack.enter_context(patch.object(native_vector_search, '_native_vector_builder', return_value=core))
            builder = _builder(search_table, family)
            operation = builder.execute_batch_local if family == 'batch' else builder.execute_local
        elif family == 'text':
            stack.enter_context(patch.object(native_full_text_search, '_native_full_text_builder', return_value=core))
            operation = _builder(search_table, 'text').execute_local
        else:
            stack.enter_context(patch.object(native_hybrid_search, '_native_table', return_value=SimpleNamespace(
                new_hybrid_search_builder=Mock(return_value=core))))
            builder = search_table.new_hybrid_search_builder().with_limit(2)
            builder.add_vector_route('embedding', [1.0, 0.0], 2)
            builder.add_full_text_route('body', '{"match":{"query":"needle"}}', 2)
            operation = lambda: native_hybrid_search.native_hybrid_search(builder)
        if failure:
            with pytest.raises(OSError) as caught:
                operation()
            assert caught.value is error
        else:
            results = operation()
            if family != 'batch':
                results = [results]
            assert [{row: result.score_getter()(row) for row in result.results()} for result in results] == (
                [{7: 0.75}] * (2 if family == 'batch' else 1))
    core.execute.assert_called_once_with()


@pytest.mark.parametrize('family', ['vector', 'batch', 'text'])
def test_native_search_reuses_builder_until_configuration_changes(search_table, family):
    request = _builder(search_table, family)
    scan_factory, read_factory = _factories(request, family)
    first, first_scan, first_read = _native_builder(family)
    second, next_scan, next_read = _native_builder(family)
    with patch(_native_factory(family), side_effect=[first, second]) as bind:
        assert scan_factory() is first_scan
        assert read_factory() is first_read
        assert bind.call_count == 1
        request.with_limit(8)
        assert read_factory() is next_read
        assert scan_factory() is next_scan
        assert bind.call_count == 2
