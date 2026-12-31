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

"""Whole operations keep their selected backend without leaking execution state."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon.tests.split_utils import SCAN_PLANS
from pypaimon.table.table_factory import is_rust_table
from pypaimon.execution.python.read.search import hybrid_search
from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl, HybridSearchRouteBuilder
from pypaimon.table.source.search_execution import SearchTaskExecutor
from pypaimon.tests import read_backend_retention_test as retention
from pypaimon.execution.common.row_id import create_shard_update_execution

search_table = retention.search_table
_forbid_native = retention._forbid_native

pytestmark = pytest.mark.python_only


class _InlineExecutor(SearchTaskExecutor):
    concurrency = 2

    def map(self, tasks, ordered=False):
        for ordinal, task in enumerate(tasks):
            yield ordinal, task.execute()


def _hybrid(table, routes):
    builder = table.new_hybrid_search_builder().with_limit(2)
    builder.add_vector_route('embedding', [0., 0.], 2, options={'metric': 'l2', 'vector-index.search-mode': 'full'})
    if routes == 2:
        builder.add_vector_route('embedding', [1., 0.], 2, options={'metric': 'l2', 'vector-index.search-mode': 'full'})
    return builder


@pytest.mark.parametrize('routes', [1, 2])
@pytest.mark.parametrize('distributed', [False, True])
def test_python_hybrid_keeps_routes_and_fusion_in_python(search_table, routes, distributed):
    table = search_table._copy_with_snapshot(search_table.snapshot_manager().get_latest_snapshot())
    python_table = table.copy_without_time_travel({})
    executor = _InlineExecutor() if distributed else None
    expected = _hybrid(python_table, routes).execute(executor)
    original_execute = hybrid_search.execute

    def python_only(builder, executor=None):
        with _forbid_native():
            return original_execute(builder, executor)

    with patch.object(hybrid_search, 'execute', side_effect=python_only) as selected:
        actual = _hybrid(table, routes).execute(executor)
    assert selected.call_count == 1
    assert actual.results().to_list() == expected.results().to_list() == [0, 1]
    assert {row: actual.score_getter()(row) for row in actual.results()} == pytest.approx({
        row: expected.score_getter()(row) for row in expected.results()})
    assert not is_rust_table(table)
    assert table._read_snapshot is python_table._read_snapshot


@pytest.mark.parametrize('subclass', [False, True])
def test_custom_hybrid_hooks_keep_the_original_instance(search_table, subclass):
    calls = []
    expected = object()

    def routes(self):
        calls.append(('routes', self))
        return [HybridSearchRouteBuilder(None, SimpleNamespace(execute_local=lambda: expected))]

    def convert(self, route, result):
        calls.append(('convert', self))
        assert result is expected
        return result

    def fuse(self, results):
        calls.append(('rank', self))
        assert results == [expected]
        return results[0]

    if subclass:
        class CustomBuilder(HybridSearchBuilderImpl):
            route_builders = routes
            to_route_result = convert
            rank = fuse
        builder = CustomBuilder(search_table)
    else:
        from types import MethodType
        builder = HybridSearchBuilderImpl(search_table)
        builder.route_builders = MethodType(routes, builder)
        builder.to_route_result = MethodType(convert, builder)
        builder.rank = MethodType(fuse, builder)
    with patch('pypaimon.execution.native.read.native_hybrid_search.native_hybrid_search',
               side_effect=AssertionError('Native bypassed custom hooks')):
        assert builder.execute_local() is expected
    assert [name for name, _ in calls] == ['routes', 'convert', 'rank']
    assert all(owner is builder for _, owner in calls)


def test_shard_state_stays_in_the_executor_through_a_real_update(search_table):
    table = search_table.copy_without_time_travel({})
    with _forbid_native():
        updater = create_shard_update_execution(table, ['id'], ['id'], 'shard', 0, 1)
        try:
            from pypaimon.execution.python.write.table_update import ShardTableUpdator
            assert isinstance(updater, ShardTableUpdator)
            for batch in updater.arrow_reader():
                updater.update_by_arrow_batch(pa.record_batch(
                    [pa.array([value + 10 for value in batch.column('id').to_pylist()], pa.int32())], names=['id']))
            messages = updater.prepare_commit()
            commit = table.new_batch_write_builder().new_commit()
            try:
                commit.commit(messages)
            finally:
                commit.close()
        finally:
            updater.close()
        builder = table.new_read_builder().with_projection(['id'])
        assert builder.new_read().to_arrow(builder.new_scan().plan().splits())['id'].to_pylist() == [11, 12]


@pytest.mark.parametrize('hook', ['to_route_result', 'rank', 'route_builders'])
def test_partial_hybrid_hook_does_not_reenable_default_native_phases(search_table, hook):
    from types import MethodType
    from pypaimon.execution.python.read.search import hybrid_search
    builder = _hybrid(search_table, 1)
    calls = []

    def convert(self, route, result):
        calls.append(self)
        return HybridSearchBuilderImpl.to_route_result(self, route, result)

    def fuse(self, results):
        calls.append(self)
        return hybrid_search.rank(self, results)

    def routes(self):
        calls.append(self)
        # Standalone user hooks may construct ordinary public routes. Their
        # default built-in child execution still belongs to the Python query.
        return hybrid_search.route_builders(self)

    builder.__dict__[hook] = MethodType({
        'to_route_result': convert, 'rank': fuse, 'route_builders': routes}[hook], builder)
    with _forbid_native():
        result = builder.execute_local()
    assert result.results().to_list() == [0, 1]
    assert calls == [builder]
    assert not is_rust_table(search_table)


@pytest.mark.parametrize('hook', ['rank', 'route_builders'])
@pytest.mark.parametrize('distributed', [False, True])
def test_hybrid_bound_hook_keeps_its_own_builder_configuration(search_table, hook, distributed):
    table = search_table.copy_without_time_travel({})
    builder = _hybrid(table, 1)
    owner = _hybrid(table, 1)
    if hook == 'rank':
        builder.with_limit(1)
    else:
        owner = table.new_hybrid_search_builder().with_limit(2)
        owner.add_vector_route('embedding', [1., 0.], 2, options={
            'metric': 'l2', 'vector-index.search-mode': 'full'})
    setattr(builder, hook, getattr(owner, hook))
    executor = _InlineExecutor() if distributed else None
    with _forbid_native():
        expected = owner.execute(executor)
        actual = builder.execute(executor)
    assert actual.results().to_list() == expected.results().to_list() == [0, 1]
    assert {row: actual.score_getter()(row) for row in actual.results()} == pytest.approx({
        row: expected.score_getter()(row) for row in expected.results()})
    if hook == 'route_builders':
        assert actual.score_getter()(1) > actual.score_getter()(0)


def test_hybrid_route_bound_execution_hook_keeps_its_own_builder(search_table):
    table = search_table.copy_without_time_travel({})
    builder = _hybrid(table, 1)
    other = table.new_hybrid_search_builder().with_limit(2)
    other.add_vector_route('embedding', [1., 0.], 2, options={
        'metric': 'l2', 'vector-index.search-mode': 'full'})
    route = builder.route_builders()[0]
    route.execute_local = other.route_builders()[0].execute_local
    builder.route_builders = lambda: [route]
    with _forbid_native():
        result = builder.execute_local()
    assert result.results().to_list() == [0, 1]
    assert result.score_getter()(1) > result.score_getter()(0)


def test_disabled_native_row_id_plan_and_python_liveness_never_import_native(search_table):
    from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId
    from pypaimon.execution.common.row_id import capture_row_id_plan
    from pypaimon.write.table_update_by_row_id import TableUpdateByRowId
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER

    table = search_table.copy_without_time_travel({})
    row_ids = pa.array([0, 1], type=pa.int64())
    with _forbid_native():
        captured = capture_row_id_plan(table)
        assert captured.route(row_ids).to_pylist() == [0, 0]
        assert captured.select(row_ids).snapshot_id == captured.snapshot_id()
        updater = TableUpdateByRowId(table, 'row-id', BATCH_COMMIT_IDENTIFIER, captured)
        assert isinstance(updater._execution, PythonTableUpdateByRowId)


@pytest.mark.parametrize('operation', [
    *SCAN_PLANS,
    pytest.param(lambda scan: scan.list_partition_entries(), id='list_partition_entries'),
    pytest.param(lambda scan: scan.file_group_ranges(), id='file_group_ranges'),
])
def test_unauthorized_scan_never_opens_manifests(search_table, operation):
    from pypaimon.catalog.catalog_exception import TableNoPermissionException

    scan = search_table.new_read_builder().new_scan()
    scan._execution._query_auth_fn = Mock(side_effect=TableNoPermissionException(search_table.identifier))
    with patch.object(scan._execution, '_file_scanner', side_effect=AssertionError('Unauthorized file access')), \
            pytest.raises(TableNoPermissionException):
        operation(scan)


@pytest.mark.parametrize('plan_scan', SCAN_PLANS)
@pytest.mark.parametrize('mutation', ['endpoint', 'append', 'clear'])
def test_python_plan_captures_reconfigured_ranges_without_selecting_native(search_table, plan_scan, mutation):
    from pypaimon.utils.range import Range

    table = search_table.copy_without_time_travel({})
    builder = table.new_read_builder().with_projection(['id'])
    ranges = [Range(0, 0 if mutation == 'append' else 1)]
    scan = builder.new_scan().with_row_ranges(ranges)

    before = plan_scan(scan)
    assert builder.new_read().to_arrow(before.splits())['id'].to_pylist() == (
        [1] if mutation == 'append' else [1, 2])
    execution = scan._execution
    if mutation == 'endpoint':
        ranges[0].to = 0
        expected = [1]
    elif mutation == 'append':
        ranges.append(Range(1, 1))
        expected = [1, 2]
    else:
        ranges.clear()
        expected = []
    with _forbid_native():
        reader = builder.new_read()
        assert reader.to_arrow(plan_scan(scan).splits()).equals(reader.to_arrow(before.splits()))
        scan.with_row_ranges(ranges)
        after = plan_scan(scan)
        actual = builder.new_read().to_arrow(after.splits())
    assert actual['id'].to_pylist() == expected
    assert scan._execution is execution
    assert after.snapshot_id == before.snapshot_id
