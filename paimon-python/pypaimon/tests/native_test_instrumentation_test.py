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

"""Native CI instrumentation preserves the public mutation API."""

import importlib.util
import inspect
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.table_commit import BatchTableCommit, TableCommit

pytestmark = [pytest.mark.python_plan, pytest.mark.python_read,
              pytest.mark.python_write, pytest.mark.python_commit]


@pytest.mark.execution_defaults
@pytest.mark.parametrize('execution', ['python', 'native', ''])
@pytest.mark.parametrize('python_markers', [False, True])
def test_execution_lane_preserves_explicit_table_options(monkeypatch, execution, python_markers):
    from pypaimon.common.options.config import CatalogOptions
    from pypaimon.common.options.core_options import CoreOptions
    from pypaimon.common.options.options import Options

    path = Path(__file__).resolve().parents[2] / 'conftest.py'
    spec = importlib.util.spec_from_file_location('execution_instrumentation', str(path))
    instrumentation = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(instrumentation)
    monkeypatch.setenv('PYPAIMON_TEST_EXECUTION', execution)
    for key in ('PLAN', 'READ', 'WRITE', 'COMMIT', 'UPDATE'):
        monkeypatch.delenv('PYPAIMON_TEST_NATIVE_' + key, raising=False)
    request = SimpleNamespace(
        node=SimpleNamespace(
            get_closest_marker=lambda name: True if name == 'mixed_execution' or (
                python_markers and name.startswith('python_')) else None,
            location=('table_read_test.py', 0, 'test_roundtrip')))
    fixture = instrumentation.enable_native_backends.__wrapped__(request, monkeypatch, CatalogOptions.NATIVE_ENABLED)
    next(fixture)
    try:
        for key, accessor in (
                ('scan.native-plan.enabled', 'native_plan_enabled'),
                ('read.native.enabled', 'native_read_enabled'),
                ('write.native.enabled', 'native_write_enabled'),
                ('commit.native.enabled', 'native_commit_enabled')):
            assert getattr(CoreOptions(Options({})), accessor)() == (execution != 'python' and not python_markers)
            for value in (True, False):
                assert getattr(CoreOptions(Options({key: str(value).lower()})), accessor)() == value
    finally:
        with pytest.raises(StopIteration):
            next(fixture)


def test_native_write_tracking_preserves_signature_and_forwards_bucket(monkeypatch):
    from pypaimon.execution.native.write.native_write import NativeTableWrite

    path = Path(__file__).resolve().parents[2] / 'conftest.py'
    spec = importlib.util.spec_from_file_location('native_write_instrumentation', str(path))
    instrumentation = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(instrumentation)
    for key in ('PLAN', 'READ', 'COMMIT', 'UPDATE'):
        monkeypatch.setenv('PYPAIMON_TEST_NATIVE_' + key, '0')
    monkeypatch.setenv('PYPAIMON_TEST_NATIVE_WRITE', '1')
    calls = []
    result = object()

    def write_arrow_batch(self, data, bucket=None):
        calls.append((data, bucket))
        return result

    monkeypatch.setattr(NativeTableWrite, 'write_arrow_batch', write_arrow_batch)
    instrumentation.pytest_configure(Mock())
    instrumentation._force_native_write_for_test = True
    assert inspect.signature(NativeTableWrite.write_arrow_batch) == inspect.signature(write_arrow_batch)
    data = SimpleNamespace(num_rows=1)
    writer = SimpleNamespace(_native_writer=object())
    assert NativeTableWrite.write_arrow_batch(writer, data, bucket=7) is result
    assert calls == [(data, 7)]
    assert instrumentation._native_write_count == 1


@pytest.mark.parametrize('operation,args', [
    ('truncate_table', ()), ('truncate_partitions', ([{'pt': 'a'}],)),
])
@pytest.mark.parametrize('fail', [False, True])
def test_native_commit_tracking_forwards_batch_truncate(monkeypatch, operation, args, fail):
    # Load the actual CI hook in isolation. Its patches are scoped to this test
    # and must not replace the surrounding pytest session's counters.
    path = Path(__file__).resolve().parents[2] / 'conftest.py'
    spec = importlib.util.spec_from_file_location('native_instrumentation', str(path))
    instrumentation = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(instrumentation)
    for key in ('PLAN', 'READ', 'WRITE', 'UPDATE'):
        monkeypatch.setenv('PYPAIMON_TEST_NATIVE_' + key, '0')
    monkeypatch.setenv('PYPAIMON_TEST_NATIVE_COMMIT', '1')
    backend = Mock()
    calls = []

    def prepare(self, messages, *, batch=False):
        calls.append((messages, batch))
        return backend, []

    monkeypatch.setattr(TableCommit, '_prepare_native_commit', prepare)
    instrumentation.pytest_configure(Mock())
    instrumentation._force_native_commit_for_test = True
    commit = object.__new__(BatchTableCommit)
    commit._batch_committed = False
    commit.overwrite_partition = None
    commit._python_commit = Mock()
    error = RuntimeError('snapshot may already have published')
    if fail:
        getattr(backend, operation).side_effect = error
        with pytest.raises(RuntimeError) as raised:
            getattr(commit, operation)(*args)
        assert raised.value is error
    else:
        getattr(commit, operation)(*args)
    assert calls == [([], True)]
    assert instrumentation._native_commit_count == 1
    getattr(backend, operation).assert_called_once_with(*args, BATCH_COMMIT_IDENTIFIER)
    commit._python_commit.truncate_table.assert_not_called()
    commit._python_commit.truncate_partitions.assert_not_called()
