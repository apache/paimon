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


def python_commit(owner):
    """Access a Python publisher only in tests that explicitly select it."""
    from pypaimon.execution.python.write.table_commit import PythonTableCommit
    commit, _ = owner._prepare([])
    assert isinstance(commit, PythonTableCommit)
    return commit


def callback_snapshot(context):
    """Compare a callback snapshot with the published Python metadata."""
    from pypaimon.write.commit_callback import CommitCallbackContext
    if isinstance(context, CommitCallbackContext):
        return context.snapshot
    from pypaimon.execution.native.metadata import _snapshot as decode
    return decode(context.snapshot)


def message_files(message):
    """Inspect file metadata without replacing the message sent to the committer."""
    from pypaimon.write.commit_message import CommitMessage
    if isinstance(message, CommitMessage):
        return message.new_files

    from pypaimon.execution.native.file_metadata import data_file
    path = message.bucket_path()
    return [data_file(file, bucket_path=path) for file in message.new_files_increment().new_files()]


def python_message(message):
    """Make an editable Python fixture from the Java body of a native message."""
    from pypaimon.write.commit_message import CommitMessage
    if isinstance(message, CommitMessage):
        return message

    from pypaimon.schema.data_types import DataField
    from pypaimon.utils.path import to_file_io_path
    from pypaimon.write.commit_message_serializer import deserialize_commit_message

    increment = message.new_files_increment()
    files = increment.new_files() or increment.deleted_files() or increment.changelog_files()
    keys = files[0].key_stats.fields if files else None
    result = deserialize_commit_message(
        message.serialize(), [DataField.from_dict(field) for field in message.partition_fields()],
        [DataField.from_dict(field) for field in keys or ()])
    for file in result.new_files + result.changelog_files:
        file.file_path = to_file_io_path(file.external_path or message.bucket_path() + '/' + file.file_name)
    return result


def python_messages(messages):
    return [python_message(message) for message in messages]


def is_native_writer(writer):
    try:
        from pypaimon_rust import BatchTableWrite, StreamTableWrite
    except ImportError:
        return False
    return isinstance(writer._execution, (BatchTableWrite, StreamTableWrite))


def is_native_commit(execution):
    try:
        from pypaimon_rust import BatchTableCommit, StreamTableCommit
    except ImportError:
        return False
    return isinstance(execution, (BatchTableCommit, StreamTableCommit))


def writer_with_core(table, core, partition=None, *, stream=False, fixed=False, plan=None):
    """Inject a test SDK writer at the builder boundary."""
    from unittest.mock import Mock
    from pypaimon.write.postpone_batch_table_write import PostponeFixedBucketBatchTableWrite
    from pypaimon.write.table_write import BatchTableWrite, StreamTableWrite

    context = Mock()
    context.builder.new_write.return_value = core
    if fixed:
        return PostponeFixedBucketBatchTableWrite(table, 'job', partition, plan, _context=context)
    if stream:
        return StreamTableWrite(table, 'job', _context=context)
    return BatchTableWrite(table, 'job', partition, _context=context)
