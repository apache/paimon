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

from contextlib import contextmanager
from functools import cached_property

from pypaimon.write.commit_callback import CommitCallbackContext
from pypaimon.execution.common.commit import conflict_baseline
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.table import _native_table
from pypaimon.utils.path import to_file_io_path
from pypaimon.write.commit_message_serializer import VERSION, serialize_commit_message


def _check_compaction(message):
    if (message.compact_before or message.compact_after
            or message.compact_changelog_files
            or message.compact_index_adds or message.compact_index_deletes):
        unsupported_native("compaction commit messages")


def _validate_file_paths(message, bucket_path):
    parent = None
    for file in message.new_files + message.changelog_files:
        if file.external_path or not file.file_path:
            continue
        if parent is None:
            parent = bucket_path()
        if str(file.file_path) != to_file_io_path(parent + "/" + file.file_name):
            unsupported_native("non-canonical data file path")


def validate_file_store_messages(table, messages):
    for message in messages:
        _check_compaction(message)
        _validate_file_paths(message, lambda: table.path_factory().bucket_path(
            message.partition, message.bucket))


@contextmanager
def commit_errors():
    try:
        yield
    except Exception as error:
        converted = native_commit_error(error)
        if converted is error:
            raise
        raise converted from error


def prepare_native_commit(owner, messages):
    """Prepare the wire bridge before any snapshot mutation starts."""
    from pypaimon.table.sink import BatchTableCommit

    if owner._execution is None:
        batch = isinstance(owner, BatchTableCommit)
        owner._execution = create_native_commit(
            owner.table, owner.commit_user, owner.overwrite_partition, batch=batch,
            context=vars(owner).get('_write_context'))
        owner._callbacks_registered = False
    native_messages = to_native_commit_messages(owner.table, messages)
    # Callbacks may be registered after the native committer is created.
    # The public commit lifecycle owns callback closure in either execution path.
    if owner._commit_callbacks and not owner._callbacks_registered:
        owner._execution.add_commit_callback(native_commit_callback(
            owner.table.partition_keys_fields, owner._commit_callbacks))
        owner._callbacks_registered = True
    return owner._execution, native_messages


def create_native_commit(table, commit_user, overwrite_partition=None, *, batch=False, context=None):
    """Use the same table and snapshot publisher as the native writer."""
    if context is None:
        from pypaimon.execution.native.write.builder import _WriteContext
        context = _WriteContext(_native_table(table), not batch and overwrite_partition is None,
                                commit_user, overwrite_partition)
    return context.builder.new_commit()


def to_native_commit_messages(table, messages, *, conflict_check=False):
    from pypaimon_rust import CommitMessage as NativeCommitMessage, TableType

    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import staged_files
        return staged_files(messages)

    from pypaimon.execution.common.commit import NativeIncrements
    if isinstance(messages, NativeIncrements):
        return messages

    def convert(message):
        if isinstance(message, NativeCommitMessage):
            return message
        if conflict_check:
            conflict_baseline(message)
        validate_file_store_messages(table, [message])
        payload = serialize_commit_message(message, table.partition_keys_fields)
        return NativeCommitMessage.deserialize(payload, version=VERSION)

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
    converted = to_native_commit_messages(table, messages, conflict_check=True)
    native = create_native_commit(table, 'row-id-conflict-check', batch=True)
    return native, converted


class _NativeCommitContext(CommitCallbackContext):
    """All listeners share the same lazily converted notification."""

    def __init__(self, partition_fields, context):
        self._partition_fields = partition_fields
        self._context = context
        self.identifier = context.identifier

    @property
    def snapshot_id(self):
        return self._context.snapshot_id

    @cached_property
    def snapshot(self):
        from pypaimon.snapshot.snapshot import Snapshot
        return JSON.from_json(self._context._snapshot_json(), Snapshot)

    @cached_property
    def commit_entries(self):
        from pypaimon.execution.native.file_metadata import data_file
        from pypaimon.manifest.schema.manifest_entry import ManifestEntry
        from pypaimon.table.row.generic_row import GenericRowDeserializer

        entries = []
        for entry, path in self._context._commit_entries_with_paths():
            partition = GenericRowDeserializer.from_bytes(entry.partition, self._partition_fields)
            file = data_file(entry.file, file_path=path)
            entries.append(ManifestEntry(entry.kind, partition, entry.bucket, entry.total_buckets, file))
        return entries


def native_commit_callback(partition_fields, callbacks):
    def notify(native_context):
        context = _NativeCommitContext(partition_fields, native_context)
        for callback in callbacks:
            callback.call(context)

    return notify
