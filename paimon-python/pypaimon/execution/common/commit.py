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

"""Commit identity, coordinator notifications and shared message contracts."""

from pypaimon.execution.common.commit_options import SNAPSHOT_IGNORE_EMPTY_COMMIT
from pypaimon.snapshot.snapshot import validate_commit_identifier
from pypaimon.write.commit_callback import CommitCallback


class _SnapshotIdRecorder(CommitCallback):
    """Coordinator result for the exact snapshot acknowledged by the publisher."""

    def __init__(self):
        self.snapshot_id = None

    def call(self, context):
        self.snapshot_id = getattr(context, 'snapshot_id', None)
        if self.snapshot_id is None:
            self.snapshot_id = context.snapshot.id


def conflict_baseline(message):
    # Java v14 stores a nullable long. Reject values a Python encoder could
    # silently coerce, including bool, before a publisher or reader is opened.
    value = message.check_from_snapshot
    if value is not None and (type(value) is not int or not 0 <= value < 1 << 63):
        raise ValueError('Invalid row-ID conflict check snapshot')
    return value


class _NonEmptyIncrements(list):
    """File-store increments already filtered by a coordinator such as Ray."""


class NativeIncrements(_NonEmptyIncrements):
    """SDK messages already filtered and type-checked together by Rust."""


def commit_index_changes(table, messages, *, drop=False, dry_run=False) -> int:
    if not messages:
        return 0
    count = sum(m.deleted_index_count() if drop else m.added_index_count() for m in messages)
    if not dry_run:
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.commit(messages)
        finally:
            commit.close()
    return count


def messages_for_commit(table, messages):
    # Format committers validate every message before an overwrite can clear a partition.
    from pypaimon.table.table import Table
    if table._table_type_name == Table.FORMAT_TABLE:
        return list(messages)
    if isinstance(messages, _NonEmptyIncrements):
        return messages
    if not isinstance(messages, (list, tuple)):
        messages = list(messages)
    if messages:
        bulk = getattr(type(messages[0]), 'non_empty', None)
        if bulk is not None:
            retained = bulk(messages)
            if retained is not None:
                return NativeIncrements(retained)
    return _NonEmptyIncrements(message for message in messages if not message.is_empty())


def prepare_publication(owner, messages):
    """Skip empty batch appends before constructing a committer.

    A static overwrite can remove files without adding any. Stream commits
    can advance a checkpoint even if the writer emitted no data.
    """
    from pypaimon.table.sink import BatchTableCommit
    messages = messages_for_commit(owner.table, messages)
    if (not messages and isinstance(owner, BatchTableCommit) and owner.overwrite_partition is None
            and owner.table.options.get(SNAPSHOT_IGNORE_EMPTY_COMMIT, True)):
        return None
    return messages


def initialize_commit(owner):
    """Prepare a publisher before truncation or a coordinated multi-table write."""
    execution, _ = owner.table._write.prepare_commit(owner, [])
    return execution


class Commit:
    """Own a lazy publisher and the lifetime of its Python callbacks."""

    def __init__(self, table, commit_user, static_partition=None):
        self.table = table
        self.commit_user = commit_user
        self.overwrite_partition = static_partition
        self._commit_callbacks = []
        self._execution = None
        self._closed = False

    def add_commit_callback(self, callback: CommitCallback) -> None:
        """Register a callback to be invoked after each successful commit."""
        self._commit_callbacks.append(callback)

    def _publish(self, messages, identifier, snapshot_properties):
        identifier = validate_commit_identifier(identifier)
        messages = prepare_publication(self, messages)
        if messages is not None:
            # A failed response can follow publication. Never abort here.
            execution, prepared = self.table._write.prepare_commit(self, messages)
            self.table._write.publish(self, execution, prepared, identifier, snapshot_properties)

    def abort(self, commit_messages):
        """Delete only explicitly abandoned files known to be uncommitted."""
        execution, prepared = self.table._write.prepare_commit(self, commit_messages)
        return execution.abort(prepared)

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            if self._execution is not None:
                self._execution.close()
        finally:
            for callback in self._commit_callbacks:
                try:
                    callback.close()
                except Exception:
                    pass


class BatchCommit(Commit):
    _batch_committed = False

    def _claim_batch(self):
        # Consume the attempt even on empty input or failed publication.
        if self._batch_committed:
            raise RuntimeError("BatchTableCommit only supports one-time committing.")
        self._batch_committed = True
