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

"""Backend selection and public contracts for independently executed hybrid phases."""

import pickle
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
import pyarrow as pa

from pypaimon.tests.table_utils import python_table
from pypaimon import CatalogFactory, Schema
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult, ScoredGlobalIndexResult
from pypaimon.execution.common.search_builders import HybridSearchBuilderImpl
from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilder, HybridSearchRoute, HybridSearchRouteBuilder


@pytest.fixture
def search_table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    catalog.create_table('default.search', Schema.from_pyarrow_schema(
        pa.schema([('embedding', pa.list_(pa.float32())), ('body', pa.string())]),
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                 'vector-index.search-mode': 'full', 'full-text-index.search-mode': 'full'}), False)
    from pypaimon.execution.native.rust_table import RustTable
    table = catalog.get_table('default.search')
    return RustTable(table.file_io, table.identifier, table.table_path, table.table_schema)


def _builder(table):
    return (HybridSearchBuilderImpl(table).with_limit(2)
            .add_vector_route('embedding', [1.0, 0.0], 3, options={'ivf.nprobe': '2'})
            .add_full_text_route('body', 'query', 4, weight=2.0))


@pytest.mark.parametrize('phase', ['routes', 'rank'])
def test_phase_uses_dispatch_without_python_execution(search_table, phase):
    builder = _builder(search_table)
    expected = object()
    target = 'native_hybrid_routes' if phase == 'routes' else 'rank_hybrid_results'
    with patch('pypaimon.execution.native.read.native_hybrid_search.' + target, return_value=expected) as native, \
            patch('pypaimon.execution.python.read.search.hybrid_search.route_builders',
                  side_effect=AssertionError('Python route planning')), \
            patch('pypaimon.execution.python.read.search.hybrid_search.rank',
                  side_effect=AssertionError('Python fusion')):
        actual = builder.route_builders() if phase == 'routes' else builder.rank([])
    assert actual is expected
    native.assert_called_once()


@pytest.mark.parametrize('phase', ['routes', 'rank'])
def test_phase_failure_is_not_replayed_in_python(search_table, phase):
    failure = RuntimeError('selected Native phase failed')
    target = 'native_hybrid_routes' if phase == 'routes' else 'rank_hybrid_results'
    builder = _builder(search_table)
    with patch('pypaimon.execution.native.read.native_hybrid_search.' + target, side_effect=failure), \
            patch('pypaimon.execution.python.read.search.hybrid_search.route_builders') as routes, \
            patch('pypaimon.execution.python.read.search.hybrid_search.rank') as rank:
        with pytest.raises(RuntimeError) as caught:
            builder.route_builders() if phase == 'routes' else builder.rank([])
    assert caught.value is failure
    routes.assert_not_called()
    rank.assert_not_called()


def test_route_capture_delegates_authorization_to_rust(search_table):
    builder = _builder(search_table.copy({'query-auth.enabled': 'true'}))
    with patch('pypaimon.execution.native.read.native_hybrid_search.native_hybrid_routes',
               side_effect=PermissionError('denied')) as native:
        with pytest.raises(PermissionError, match='denied'):
            builder.route_builders()
    native.assert_called_once()


@pytest.mark.parametrize('captured', [False, True])
def test_routes_return_sdk_builders_and_captured_metadata(search_table, captured):
    from pypaimon.execution.native.read.native_hybrid_search import native_hybrid_routes

    builder = _builder(search_table)
    predicate = search_table.new_read_builder().new_predicate_builder().equal('body', 'keep')
    builder.with_filter(predicate)
    snapshot = object() if captured else None
    native = Mock()
    native.route_builders.return_value = [SimpleNamespace(snapshot=lambda: snapshot) for _ in range(2)]
    with patch('pypaimon.execution.native.read.native_hybrid_search._native_builder',
               return_value=native), \
            patch('pypaimon.execution.python.snapshot.time_travel_util.TimeTravelUtil.resolve_snapshot',
                  side_effect=AssertionError('Resolved a captured snapshot again')):
        routes = native_hybrid_routes(builder)
    assert routes is native.route_builders.return_value
    assert [route.snapshot() for route in routes] == [snapshot, snapshot]
    assert not search_table.is_snapshot_pinned()
    native.route_builders.assert_called_once_with()


def test_captured_routes_keep_reconfigured_queries_on_workers(search_table):
    builder = _builder(search_table)
    routes = builder.route_builders()
    assert [r.route().field_name() for r in routes] == [r.field_name for r in builder._routes]
    vector, text = routes
    assert vector.search_builder().with_limit(1).with_query_vector([0., 1.]) is vector.search_builder()
    text.search_builder().with_query('body', 'changed')
    write = search_table.new_batch_write_builder()
    writer = write.new_write()
    writer.write_arrow(pa.table({'embedding': pa.array([[0., 1.]], pa.list_(pa.float32())), 'body': ['changed']}))
    write.new_commit().commit(writer.prepare_commit())
    restored = pickle.loads(pickle.dumps(routes))
    for route in restored:
        assert not route.execute().row_ids()
    assert builder.route_builders()[0].execute().row_ids()


def test_result_conversion_is_shared_validation_without_selecting_a_backend():
    builder = HybridSearchBuilderImpl(None)  # No routes, valid limit, or table is required.
    route = HybridSearchRoute.full_text_route('unused', '', 1)
    route_builder = HybridSearchRouteBuilder(route, None)
    result = DictBasedScoredIndexResult({7: 0.5})
    with patch('pypaimon.execution.native.runtime.native_runtime_available',
               side_effect=AssertionError('Discovered an executor during validation')):
        converted = builder.to_route_result(route_builder, result)
        empty = builder.to_route_result(route_builder, GlobalIndexResult.create_empty())
        with pytest.raises(ValueError, match='requires scored'):
            builder.to_route_result(route_builder, GlobalIndexResult.create(result.results()))
    assert converted.route is route
    assert converted.result is result
    assert isinstance(empty.result, ScoredGlobalIndexResult)
    assert empty.result.results().is_empty()


def test_python_phases_do_not_load_native(search_table):
    builder = _builder(python_table(search_table))
    with patch('pypaimon.execution.native.read.native_hybrid_search.native_hybrid_routes',
               side_effect=AssertionError('Loaded disabled route backend')), \
            patch('pypaimon.execution.native.read.native_hybrid_search.rank_hybrid_results',
                  side_effect=AssertionError('Loaded disabled fusion backend')):
        routes = builder.route_builders()
        assert len(routes) == 2
        ranked = builder.rank([builder.to_route_result(routes[0], DictBasedScoredIndexResult({7: 1.0}))])
    assert list(ranked.results()) == [7]


@pytest.mark.parametrize('keep_table', [False, True])
@pytest.mark.parametrize('entry_point', ['execute_local', 'execute'])
def test_abstract_builder_executes_public_hooks(search_table, keep_table, entry_point):
    from pypaimon.execution.native.read import native_hybrid_search

    result = DictBasedScoredIndexResult({7: 0.5})
    calls = []

    def execute_route():
        calls.append('execute route')
        return result

    class CustomHybridSearch(HybridSearchBuilder):
        def _configure(self, *args, **kwargs):
            return self

        with_limit = with_ranker = with_filter = with_partition_filter = add_route = _configure

        def route_builders(self):
            calls.append('build routes')
            return [HybridSearchRouteBuilder(None, SimpleNamespace(execute_local=execute_route))]

        def to_route_result(self, route, result):
            calls.append('convert result')
            return result

        def rank(self, results):
            calls.append('rank')
            return results[0]

    builder = CustomHybridSearch()
    if keep_table:
        builder._table = search_table
    with patch.object(native_hybrid_search, 'native_hybrid_search',
                      wraps=native_hybrid_search.native_hybrid_search) as native:
        if keep_table:
            with pytest.raises(NotImplementedError, match='native.enabled=false'):
                getattr(builder, entry_point)()
            assert not calls
            native.assert_not_called()
            return
        assert getattr(builder, entry_point)() is result
    native.assert_not_called()
    assert calls == ['build routes', 'execute route', 'convert result', 'rank']
