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

"""Both commit executors implement the same publication and lifecycle protocol."""

from unittest.mock import Mock

import pytest

from pypaimon.execution.native.write.builder import publish
from pypaimon.execution.python.write.table_commit import PythonTableCommit
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.common.commit_message import CommitMessage
from pypaimon.write.table_commit import BatchTableCommit, StreamTableCommit


def _publish(backend, core, overwrite, messages, identifier, properties=None):
    if backend == 'native':
        owner = Mock(spec=BatchTableCommit if overwrite is not None else StreamTableCommit)
        return publish(owner, core, messages, identifier, properties)
    return PythonTableCommit(core, overwrite_partition=overwrite).commit(messages, identifier, properties)


@pytest.mark.parametrize('backend', ['python', 'native'])
@pytest.mark.parametrize('overwrite', [None, {}, {'pt': 'a'}])
@pytest.mark.parametrize('properties', [None, {'source': 'protocol'}])
def test_commit_executor_preserves_scope_messages_identifier_and_properties(
        backend, overwrite, properties):
    core = Mock()
    messages = [object()]
    identifier = BATCH_COMMIT_IDENTIFIER if overwrite is not None else 17
    _publish(backend, core, overwrite, messages, identifier, properties)
    kwargs = {} if properties is None else {'snapshot_properties': properties}
    if backend == 'native':
        if overwrite is None:
            core.commit.assert_called_once_with(identifier, messages, **kwargs)
        else:
            core.commit.assert_called_once_with(messages, **kwargs)
    else:
        kwargs.update(commit_messages=messages, commit_identifier=identifier)
        if overwrite is None:
            core.commit.assert_called_once_with(**kwargs)
            core.overwrite.assert_not_called()
        else:
            core.overwrite.assert_called_once_with(overwrite_partition=overwrite, **kwargs)
            core.commit.assert_not_called()
    core.abort.assert_not_called()


@pytest.mark.parametrize('backend', ['python', 'native'])
@pytest.mark.parametrize('overwrite', [None, {}])
def test_commit_executor_preserves_prepared_files_when_publication_outcome_is_unknown(
        tmp_path, backend, overwrite):
    prepared = tmp_path / 'prepared.parquet'
    prepared.write_bytes(b'prepared')
    failure = TimeoutError('publication response was lost')
    core = Mock()
    getattr(core, 'overwrite' if backend == 'python' and overwrite is not None else 'commit').side_effect = failure
    with pytest.raises(TimeoutError) as caught:
        _publish(backend, core, overwrite, [object()], BATCH_COMMIT_IDENTIFIER)
    assert caught.value is failure
    assert prepared.read_bytes() == b'prepared'
    core.abort.assert_not_called()


@pytest.mark.parametrize('backend', ['python', 'native'])
def test_partition_truncate_does_not_consume_the_append_commit(backend):
    core = Mock()
    executor = core if backend == 'native' else PythonTableCommit(core)
    partitions = [{'pt': 'a'}]
    executor.truncate_partitions(partitions)
    _publish(backend, core, {} if backend == "native" else None, [], BATCH_COMMIT_IDENTIFIER)
    if backend == 'native':
        core.truncate_partitions.assert_called_once_with(partitions)
        core.commit.assert_called_once_with([])
    else:
        core.drop_partitions.assert_called_once_with(partitions, BATCH_COMMIT_IDENTIFIER)
        core.commit.assert_called_once_with(
            commit_messages=[], commit_identifier=BATCH_COMMIT_IDENTIFIER, allow_empty_commit=True)


@pytest.mark.parametrize('backend', ['python', 'native'])
@pytest.mark.parametrize('failure', [False, True])
def test_public_commit_calls_one_executor_protocol_without_replay(monkeypatch, backend, failure):
    options = Mock()
    options.get.return_value = False
    table = Mock(options=options, identifier='default.test')
    owner = BatchTableCommit(table, 'user', None)
    executor = Mock()
    message = CommitMessage((), 0, [], deleted_files=[Mock()])
    messages = [message]
    prepared = messages if backend == 'python' else ['wire-message']
    from pypaimon.execution.native.write import builder as native_builder
    from pypaimon.execution.python.write import builder as python_builder
    table._write = native_builder if backend == "native" else python_builder
    if backend == 'python':
        owner._execution = executor
    else:
        owner._execution = executor
        owner._callbacks_registered = False
        monkeypatch.setattr(native_builder, "prepare_commit", lambda owner, messages: (executor, prepared))
    if failure:
        executor.commit.side_effect = TimeoutError('outcome unknown')
        with pytest.raises(TimeoutError, match='outcome unknown'):
            owner.commit(messages)
    else:
        owner.commit(messages, snapshot_properties={'checkpoint': 'batch'})
    args = (prepared, BATCH_COMMIT_IDENTIFIER) if backend == 'python' else (prepared,)
    kwargs = {} if backend == 'native' and failure else {
        'snapshot_properties': None if failure else {'checkpoint': 'batch'}}
    executor.commit.assert_called_once_with(*args, **kwargs)
    table.new_snapshot_commit.assert_not_called()
    executor.abort.assert_not_called()
    with pytest.raises(RuntimeError, match='one-time'):
        owner.commit(messages)
