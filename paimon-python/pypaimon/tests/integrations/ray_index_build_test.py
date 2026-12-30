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

"""Native Ray tasks build captured shards without Python materialization or replay."""

import sys
import subprocess
import textwrap
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder


class _Reference:
    def __init__(self, function, args):
        self.function, self.args, self.done = function, args, False

    def get(self):
        if not self.done:
            self.done = True
            try:
                self.value, self.error = self.function(*self.args), None
            except BaseException as error:
                self.error = error
        if self.error is not None:
            raise self.error
        return self.value


class _Ray(ModuleType):
    def __init__(self):
        super().__init__('ray')
        self.submitted, self.remote_options, self.delivery_failure = [], None, None

    def put(self, value):
        return value

    def remote(self, function):
        owner = self

        class Remote:
            def options(self, **options):
                owner.remote_options = options
                return self

            def remote(self, *args):
                ref = _Reference(function, args)
                owner.submitted.append(ref)
                return ref

        return Remote()

    def wait(self, refs, num_returns):
        return [refs[-1]], refs[:-1]

    def get(self, ref):
        value = ref.get()
        if self.delivery_failure is not None and ref is self.submitted[0]:
            raise self.delivery_failure
        return value


def _request(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
    catalog.create_table('default.vectors', Schema.from_pyarrow_schema(schema, options={
        'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
    }), False)
    return GlobalIndexBuilder(catalog.get_table('default.vectors'), 'embedding', 'ivf-flat', options={
        'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'global-index.row-count-per-shard': '2'})


@pytest.fixture
def native_protocol(monkeypatch):
    module = 'pypaimon.execution.native.write.native_index_build'
    core = Mock()
    shards = [SimpleNamespace(ordinal=ordinal) for ordinal in range(3)]
    core.plan.return_value = SimpleNamespace(shards=lambda: shards, replacement_messages=lambda: [])
    core.build_shard.side_effect = lambda shard: ['message-' + str(shard.ordinal)]
    native_table = SimpleNamespace(new_global_index_build_builder=lambda: core)
    scheduler = _Ray()
    # Retain lazy imports between cases instead of restoring all of sys.modules,
    # which leaves stale package attributes for Python 3.10's mock resolver.
    monkeypatch.setitem(sys.modules, 'ray', scheduler)
    with patch(module + '._native_table', return_value=native_table), \
            patch(module + '.from_native_commit_messages', side_effect=lambda table, messages: messages), \
            patch('pypaimon.execution.python.globalindex.create_global_index.PythonGlobalIndexBuilder',
                  side_effect=AssertionError('Python index execution')):
        yield core, shards, scheduler


def test_ray_build_plans_once_and_builds_only_selected_shards(tmp_path, native_protocol):
    core, _, scheduler = native_protocol
    assert _request(tmp_path).build(execution='ray', concurrency=2) == ['message-0', 'message-1', 'message-2']
    core.plan.assert_called_once_with()
    core.build.assert_not_called()
    assert len(scheduler.submitted) == 3
    assert sorted(call[0][0].ordinal for call in core.build_shard.call_args_list) == [0, 1, 2]
    assert scheduler.remote_options['max_retries'] == 0
    assert scheduler.remote_options['retry_exceptions'] is False


def test_ray_delivery_failure_preserves_outputs_and_never_replays(tmp_path, native_protocol):
    core, _, scheduler = native_protocol
    request = _request(tmp_path)
    failure = RuntimeError('result delivery failed after the worker wrote its file')
    scheduler.delivery_failure = failure
    with patch.object(request._table.file_io, 'delete_quietly') as delete:
        with pytest.raises(RuntimeError) as raised:
            request.build(execution='ray', concurrency=2)
        assert raised.value is failure
        delete.assert_not_called()
    core.build.assert_not_called()
    assert len(core.build_shard.call_args_list) == 3
    assert all(ref.done for ref in scheduler.submitted)


def test_ray_plan_permission_failure_does_not_select_python(tmp_path, native_protocol):
    core, _, scheduler = native_protocol
    failure = PermissionError('index build denied')
    core.plan.side_effect = failure
    with pytest.raises(PermissionError) as raised:
        _request(tmp_path).build(execution='ray', concurrency=2)
    assert raised.value is failure
    core.build_shard.assert_not_called()
    assert not scheduler.submitted


def test_ray_empty_plan_does_not_submit_or_select_python(tmp_path, native_protocol):
    core, _, scheduler = native_protocol
    core.plan.return_value = SimpleNamespace(shards=lambda: [], replacement_messages=lambda: [])
    assert _request(tmp_path).build(execution='ray', concurrency=2) == []
    core.plan.assert_called_once_with()
    core.build.assert_not_called()
    core.build_shard.assert_not_called()
    assert not scheduler.submitted


@pytest.mark.parametrize('execution', ['local', 'ray'])
def test_vector_index_authorization_belongs_to_rust(tmp_path, native_protocol, execution):
    core, _, scheduler = native_protocol
    request = _request(tmp_path)
    request._table = request._table.copy({'query-auth.enabled': 'true'})
    with patch('pypaimon.execution.python.catalog.catalog_environment.CatalogEnvironment.table_query_auth',
               side_effect=AssertionError('unexpected Python authorization')):
        if execution == 'ray':
            assert request.build(execution='ray', concurrency=2) == ['message-0', 'message-1', 'message-2']
            core.plan.assert_called_once_with()
            assert len(scheduler.submitted) == core.build_shard.call_count == 3
            core.build.assert_not_called()
        else:
            core.build.return_value = ['local']
            assert request.build() == ['local']
            core.build.assert_called_once_with()
            core.plan.assert_not_called()
            assert not scheduler.submitted


def test_ray_worker_failure_stops_admission_and_retains_outputs(tmp_path, native_protocol):
    core, _, scheduler = native_protocol
    failure = PermissionError('worker authorization changed')

    def build(shard):
        if shard.ordinal == 1:
            raise failure
        return ['message-' + str(shard.ordinal)]

    core.build_shard.side_effect = build
    request = _request(tmp_path)
    with patch.object(request._table.file_io, 'delete_quietly') as delete:
        with pytest.raises(PermissionError) as raised:
            request.build(execution='ray', concurrency=2)
        assert raised.value is failure
        delete.assert_not_called()
    core.build.assert_not_called()
    assert sorted(call[0][0].ordinal for call in core.build_shard.call_args_list) == [0, 1]
    assert len(scheduler.submitted) == 2
    assert all(ref.done for ref in scheduler.submitted)


def test_ray_scheduler_import_does_not_load_python_execution():
    script = """
        import importlib.abc
        import sys

        class RejectPythonExecution(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname.startswith('pypaimon.execution.python'):
                    raise AssertionError('Python execution imported: ' + fullname)

        sys.meta_path.insert(0, RejectPythonExecution())
        from pypaimon.ray.global_index_build import build_native_index
        assert callable(build_native_index)
    """
    subprocess.run([sys.executable, '-c', textwrap.dedent(script)], check=True)


@pytest.mark.parametrize('kind, columns', [
    ('btree', ['id', 'name']), ('bitmap', ['id']), ('fm', ['name']), ('full-text', ['name']),
])
def test_distributed_scalar_index_build(tmp_path, monkeypatch, kind, columns):
    from pypaimon.tests.index import sorted_index_build_test as indexes
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    table = indexes._create(catalog)
    indexes._append(table, indexes.ROWS)
    monkeypatch.setitem(sys.modules, 'ray', _Ray())
    request = GlobalIndexBuilder(table, columns, kind)
    messages = request.build(execution='ray', concurrency=2)
    assert messages and not indexes._files(table)
    indexes._commit(table, messages)
    assert indexes._files(table)
    assert request.build(execution='ray') == []
    assert table.drop_global_index(columns, kind) > 0
