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
from pypaimon.execution.common.commit import BatchCommit, StreamCommit, conflict_baseline
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.table import _native_table
from pypaimon.utils.path import to_file_io_path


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


class _NativeCommit:
    _callbacks_registered = False

    def __init__(self, table, commit_user, *args, context=None):
        super().__init__(table, commit_user, *args)
        self._context = context

    def publisher(self):
        from pypaimon.execution.native.write.builder import prepare_native
        if self._execution is None:
            self._execution = prepare_native(
                create_native_commit, self.table, self.commit_user, self.overwrite_partition,
                batch=isinstance(self, BatchCommit), context=self._context)
        if self._commit_callbacks and not self._callbacks_registered:
            self._execution.add_commit_callback(native_commit_callback(self.table, self._commit_callbacks))
            self._callbacks_registered = True
        return self._execution

    def _messages(self, messages, *, abort=False):
        from pypaimon.execution.native.write.builder import prepare_native
        if not abort and isinstance(messages, (list, tuple)) and not messages:
            return []
        return prepare_native(to_native_commit_messages, self.table, messages, publication=not abort)


class NativeBatchTableCommit(_NativeCommit, BatchCommit):
    def _publish(self, messages, identifier, snapshot_properties):
        kwargs = {} if snapshot_properties is None else dict(snapshot_properties=snapshot_properties)
        with commit_errors():
            self.publisher().commit(messages, **kwargs)

    def truncate_table(self):
        self._claim_batch()
        return self.publisher().truncate_table()

    def truncate_partitions(self, partitions):
        return self.publisher().truncate_partitions(partitions)


class NativeStreamTableCommit(_NativeCommit, StreamCommit):
    def _publish(self, messages, identifier, snapshot_properties):
        kwargs = {} if snapshot_properties is None else dict(snapshot_properties=snapshot_properties)
        with commit_errors():
            self.publisher().commit(identifier, messages, **kwargs)


def create_native_commit(table, commit_user, overwrite_partition=None, *, batch=False, context=None):
    """Use the same table and snapshot publisher as the native writer."""
    if context is None:
        from pypaimon.execution.native.write.builder import _WriteContext
        context = _WriteContext(_native_table(table), not batch and overwrite_partition is None,
                                commit_user, overwrite_partition)
    return context.builder.new_commit()


def to_native_commit_messages(table, messages, *, conflict_check=False, publication=False):
    from pypaimon_rust import CommitMessage as NativeCommitMessage, TableType

    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import staged_files
        return staged_files(messages)

    if publication:
        # Keep original SDK objects and their origin. Materialize a one-shot
        # iterator only once in case it also contains Python messages.
        if not isinstance(messages, (list, tuple)):
            messages = list(messages)
        retained = NativeCommitMessage.non_empty(messages)
        if retained is not None:
            return retained
        messages = (message for message in messages if not message.is_empty())

    def convert(message):
        if isinstance(message, NativeCommitMessage):
            return message
        if conflict_check:
            conflict_baseline(message)
        validate_file_store_messages(table, [message])
        from pypaimon.execution.common.commit_message import VERSION
        from pypaimon.execution.common.commit_rows import serialize_commit_message
        payload = serialize_commit_message(message, table.partition_keys_fields)
        return NativeCommitMessage.deserialize(payload, version=VERSION)

    return [convert(message) for message in messages]


def native_commit_error(error):
    """Keep retry classification structured; never infer it from error text."""
    try:
        import pypaimon_rust
    except ImportError:
        return error
    from pypaimon.execution.common.row_id import RowIdExistenceConflict

    if not isinstance(error, pypaimon_rust.RowIdExistenceConflict):
        return error
    return RowIdExistenceConflict(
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

    def __init__(self, table, context):
        self._table = table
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
        from pypaimon.execution.native.read.file_scan import manifest_entries
        return manifest_entries(self._table, self._context.commit_entries)


def native_commit_callback(table, callbacks):
    def notify(native_context):
        context = _NativeCommitContext(table, native_context)
        for callback in callbacks:
            callback.call(context)

    return notify
