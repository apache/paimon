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

from functools import cached_property

from pypaimon.write.commit_callback import CommitCallbackContext
from pypaimon.execution.common.commit import conflict_baseline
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
    return NativeTableCommit(native, is_batch=True), converted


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


class NativeTableCommit:
    """Adapt prepared Rust messages to the common commit execution protocol."""

    def __init__(self, native_commit, is_batch=False, *, table=None, callbacks=None):
        self._native_commit = native_commit
        self._is_batch = is_batch
        self._table = table
        self._callbacks = callbacks
        self._callbacks_registered = False

    def _messages(self, messages):
        if self._table is None:
            return messages
        return to_native_commit_messages(self._table, messages)

    def commit(self, messages, commit_identifier, snapshot_properties=None):
        messages = self._messages(messages)
        self._register_callbacks()
        kwargs = ({} if snapshot_properties is None else
                  {'snapshot_properties': snapshot_properties})
        try:
            if self._is_batch:
                return self._native_commit.commit(messages, **kwargs)
            return self._native_commit.commit(commit_identifier, messages, **kwargs)
        except Exception as error:
            self._raise_commit_error(error)

    def plan_row_id_rewrite(self, messages, snapshot):
        try:
            return self._native_commit.plan_row_id_rewrite(messages, snapshot)
        except Exception as error:
            self._raise_commit_error(error)

    def check_row_id_conflicts(self, messages, latest_snapshot_id, check_from_snapshot):
        try:
            return self._native_commit.check_row_id_conflicts(messages, latest_snapshot_id, check_from_snapshot)
        except Exception as error:
            self._raise_commit_error(error)

    @staticmethod
    def _raise_commit_error(error):
        converted = native_commit_error(error)
        if converted is error:
            raise error
        raise converted from error

    def abort(self, messages):
        return self._native_commit.abort(self._messages(messages))

    def truncate_table(self, commit_identifier):
        # The public batch API supplies the batch identifier. The Rust batch
        # binding owns that same identifier for both truncate operations.
        self._register_callbacks()
        return self._native_commit.truncate_table()

    def truncate_partitions(self, partitions, commit_identifier):
        self._register_callbacks()
        return self._native_commit.truncate_partitions(partitions)

    def close(self):
        return self._native_commit.close()

    def _register_callbacks(self):
        if self._callbacks and not self._callbacks_registered:
            self._native_commit.add_commit_callback(native_commit_callback(self._table, self._callbacks))
            self._callbacks_registered = True


def prepare_native_commit(owner):
    from pypaimon.table.sink import BatchTableCommit

    batch = isinstance(owner, BatchTableCommit)
    native = create_native_commit(owner.table, owner.commit_user, owner.overwrite_partition, batch=batch,
                                  context=vars(owner).get('_write_context'))
    return NativeTableCommit(native, is_batch=batch, table=owner.table, callbacks=owner._commit_callbacks)
