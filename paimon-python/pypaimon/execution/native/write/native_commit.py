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

"""Publish native messages and import explicitly constructed Python messages."""

from pypaimon.common.json_util import JSON
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.table import _native_table
from pypaimon.utils.file_store_path_factory import canonical_data_file_path
from pypaimon.write.commit_message_serializer import serialize_commit_message


def validate_file_store_messages(table, messages):
    for message in messages:
        if (message.compact_before or message.compact_after
                or message.compact_changelog_files
                or message.compact_index_adds or message.compact_index_deletes):
            unsupported_native("compaction commit messages")
        partition = tuple(message.partition)
        for file in message.new_files + message.changelog_files:
            if file.external_path:
                continue
            expected = canonical_data_file_path(
                table, partition, message.bucket, file.file_name)
            if file.file_path and str(file.file_path) != expected:
                unsupported_native("non-canonical data file path")


def create_native_commit(table, commit_user, overwrite_partition=None, *, batch=False):
    """Use the same table and snapshot publisher as the native writer."""
    native_table = _native_table(table)
    if batch or overwrite_partition is not None:
        builder = native_table.new_batch_write_builder().with_commit_user(commit_user)
        if overwrite_partition is not None:
            builder = builder.with_overwrite(overwrite_partition)
        return builder.new_commit()
    return native_table.new_stream_write_builder().with_commit_user(commit_user).new_commit()


def to_native_commit_messages(table, messages):
    from pypaimon_rust import CommitMessage as NativeCommitMessage, TableType

    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import staged_files
        return staged_files(messages)

    def convert(message):
        if isinstance(message, NativeCommitMessage):
            return message
        validate_file_store_messages(table, [message])
        payload = serialize_commit_message(message, table.partition_keys_fields)
        return NativeCommitMessage.deserialize(payload, version=14)

    return [convert(message) for message in messages]


def native_commit_error(error):
    """Keep retry classification structured; never infer it from error text."""
    try:
        import pypaimon_rust
    except ImportError:
        return error
    from pypaimon.write.row_id_conflict import RowIdExistenceConflict

    if not isinstance(error, pypaimon_rust.RowIdExistenceConflict):
        return error
    return RowIdExistenceConflict._from_fields(
        file_name=error.file_name, first_row_id=error.first_row_id,
        row_count=error.row_count, bucket=error.bucket,
        current_first_row_id=error.current_first_row_id,
        current_row_count=error.current_row_count)


def prepare_native_row_id_conflict_check(table, messages):
    """Prepare a check without creating Python publication or conflict state."""
    from pypaimon.execution.native.write.commit import NativeTableCommit

    native = create_native_commit(table, 'row-id-conflict-check', batch=True)
    try:
        converted = to_native_commit_messages(table, messages)
    except BaseException:
        try:
            native.close()
        except BaseException:
            pass
        raise
    return NativeTableCommit(native, is_batch=True), converted


def native_commit_callback(table, callbacks):
    """Translate the native notification into the existing Python context."""
    from pypaimon.execution.native.read.file_scan import manifest_entries
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.write.commit_callback import CommitCallbackContext

    def notify(native_context):
        entries = manifest_entries(table, native_context.commit_entries)
        context = CommitCallbackContext(
            JSON.from_json(native_context._snapshot_json(), Snapshot), entries, native_context.identifier)
        for callback in callbacks:
            callback.call(context)

    return notify
