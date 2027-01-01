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

from pypaimon.execution.native.write.native_commit import NativeBatchTableCommit


@pytest.fixture
def instrumentation(monkeypatch):
    path = Path(__file__).resolve().parents[2] / 'conftest.py'
    spec = importlib.util.spec_from_file_location('test_instrumentation', str(path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Keep changes to instrumented methods local to each test.
    original = module._track

    def track(cls, method, *args):
        monkeypatch.setattr(cls, method, getattr(cls, method))
        original(cls, method, *args)

    monkeypatch.setattr(module, '_track', track)
    return module


@pytest.mark.parametrize('execution', ['python', 'native'])
def test_execution_selects_catalog_and_respects_explicit_options(tmp_path, monkeypatch, instrumentation, execution):
    from pypaimon import CatalogFactory
    from pypaimon.execution.native.catalog.rust_catalog import RustCatalog

    monkeypatch.setenv('PYPAIMON_TEST_EXECUTION', execution)
    fixture = instrumentation.catalog_execution_default.__wrapped__()
    next(fixture)
    try:
        options = {'warehouse': str(tmp_path)}
        assert isinstance(CatalogFactory.create(options), RustCatalog) == (execution == 'native')
        for value in (True, False):
            options['native.enabled'] = value
            assert isinstance(CatalogFactory.create(options), RustCatalog) == value
    finally:
        fixture.close()


@pytest.mark.parametrize('stream,method,operation', [
    (False, 'update_by_arrow_with_row_id', 'update.row_id'),
    (True, 'update_by_arrow_with_row_id', 'update.row_id'),
    (False, 'update_by_arrow_batches_with_row_id', 'update.grouped'),
])
def test_row_update_tracking_counts_only_nonempty_native_results(
        monkeypatch, instrumentation, stream, method, operation):
    from pypaimon_rust import BatchTableUpdate, StreamTableUpdate

    cls = StreamTableUpdate if stream else BatchTableUpdate
    args = (7,) if stream else ()
    monkeypatch.setattr(cls, method, lambda self, messages, *args: messages)
    instrumentation._track_operations()
    update = getattr(cls, method)
    owner = object()
    messages = [object()]
    assert update(owner, messages, *args) is messages
    assert update(owner, [], *args) == []
    assert instrumentation._counts == {operation: 1}


def test_merge_tracking_forwards_request(monkeypatch, instrumentation):
    from pypaimon_rust import BatchTableUpdate

    request = object()
    messages = [object()]

    def merge(owner):
        assert owner is request
        return messages

    monkeypatch.setattr(BatchTableUpdate, 'merge_from', merge)
    instrumentation._track_operations()
    assert BatchTableUpdate.merge_from(request) is messages
    assert instrumentation._counts == {'update.merge': 1}


def test_write_tracking_preserves_signature_and_forwards_bucket(monkeypatch, instrumentation):

    from pypaimon_rust import BatchTableWrite
    calls = []
    result = object()

    def write_arrow_batch(self, data, bucket=None):
        calls.append((data, bucket))
        return result

    monkeypatch.setattr(BatchTableWrite, 'write_arrow_batch', write_arrow_batch)
    instrumentation._track_operations()
    assert inspect.signature(BatchTableWrite.write_arrow_batch) == inspect.signature(write_arrow_batch)
    data = SimpleNamespace(num_rows=1)
    writer = SimpleNamespace()
    assert BatchTableWrite.write_arrow_batch(writer, data, bucket=7) is result
    assert calls == [(data, 7)]
    assert instrumentation._counts['write'] == 1


@pytest.mark.parametrize('operation,args', [
    ('truncate_table', ()), ('truncate_partitions', ([{'pt': 'a'}],)),
])
@pytest.mark.parametrize('fail', [False, True])
def test_commit_tracking_forwards_batch_truncate(monkeypatch, instrumentation, operation, args, fail):
    backend = Mock()
    calls = []

    def prepare(owner):
        calls.append(owner)
        return backend

    monkeypatch.setattr(NativeBatchTableCommit, 'publisher', prepare)
    instrumentation._track_operations()
    commit = NativeBatchTableCommit(Mock(), 'user')
    error = RuntimeError('snapshot may already have published')
    if fail:
        getattr(backend, operation).side_effect = error
        with pytest.raises(RuntimeError) as raised:
            getattr(commit, operation)(*args)
        assert raised.value is error
    else:
        getattr(commit, operation)(*args)
    assert calls == [commit]
    assert not instrumentation._counts.get('commit')  # No SDK commit() on truncate.
    getattr(backend, operation).assert_called_once_with(*args)
