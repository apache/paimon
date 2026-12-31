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


def callback_snapshot(context):
    """Compare either engine's callback against the published Python snapshot."""
    from pypaimon.write.commit_callback import CommitCallbackContext
    if isinstance(context, CommitCallbackContext):
        return context.snapshot
    from pypaimon.execution.native.metadata import _snapshot
    return _snapshot(context.snapshot)


def python_commit(owner):
    """Access a Python publisher only in tests that explicitly select it."""
    from pypaimon.execution.python.write.table_commit import PythonBatchTableCommit, PythonStreamTableCommit
    assert isinstance(owner, (PythonBatchTableCommit, PythonStreamTableCommit))
    return owner.publisher()


def callback_snapshot(context):
    """Compare a callback snapshot with the published Python metadata."""
    from pypaimon.write.commit_callback import CommitCallbackContext
    if isinstance(context, CommitCallbackContext):
        return context.snapshot
    from pypaimon.execution.native.metadata import _snapshot as decode
    return decode(context.snapshot)


def message_files(message):
    """Inspect file metadata without replacing the message sent to the committer."""
    from pypaimon.execution.common.commit_message import CommitMessage
    if isinstance(message, CommitMessage):
        return message.new_files

    from pypaimon.execution.native.file_metadata import data_file
    path = message.bucket_path()
    return [data_file(file, bucket_path=path) for file in message.new_files_increment().new_files()]


def python_message(message):
    """Make an editable Python fixture from the Java body of a native message."""
    from pypaimon.execution.common.commit_message import CommitMessage
    if isinstance(message, CommitMessage):
        return message

    from pypaimon.schema.data_types import DataField
    from pypaimon.utils.path import to_file_io_path
    from pypaimon.execution.python.write.commit_message_serializer import deserialize_commit_message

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


def bucket_plan(table, counts):
    """Construct the backend's worker input without reading manifests."""
    from pypaimon.table.table_factory import is_rust_table
    if not is_rust_table(table):
        return dict(counts)
    import pyarrow as pa
    from pypaimon.schema.data_types import PyarrowFieldParser
    schema = PyarrowFieldParser.from_paimon_schema([table.field_dict[name] for name in table.partition_keys])
    columns = [pa.array([key[i] for key in counts], type=field.type) for i, field in enumerate(schema)]
    schema = schema.append(pa.field('total_buckets', pa.int32(), nullable=False))
    return pa.RecordBatch.from_arrays(columns + [pa.array(list(counts.values()), type=pa.int32())], schema=schema)


def plan_counts(batch):
    if isinstance(batch, dict):
        return batch
    return {tuple(row[:-1]): row[-1] for row in zip(*(column.to_pylist() for column in batch.columns))}


def partition_stats(batch):
    return {tuple(row[:-2]): row[-2:] for row in zip(*(column.to_pylist() for column in batch.columns))}


def is_native_writer(writer):
    try:
        from pypaimon_rust import BatchTableWrite, StreamTableWrite
    except ImportError:
        return False
    return isinstance(getattr(writer, '_execution', None), (BatchTableWrite, StreamTableWrite))


def is_native_commit(execution):
    try:
        from pypaimon_rust import BatchTableCommit, StreamTableCommit
    except ImportError:
        return False
    return isinstance(execution, (BatchTableCommit, StreamTableCommit))


def writer_with_core(table, core):
    """Inject a test SDK writer at the builder boundary."""
    from pypaimon.execution.native.write.builder import NativeBatchTableWrite
    return NativeBatchTableWrite(table, 'job', None, core)
