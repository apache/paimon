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
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER, validate_commit_identifier
from pypaimon.table import sink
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

    def abort(self, commit_messages):
        """Delete only explicitly abandoned files known to be uncommitted."""
        return self.publisher().abort(self._messages(commit_messages, abort=True))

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


class BatchCommit(Commit, sink.BatchTableCommit):
    _batch_committed = False

    def _claim_batch(self):
        # Consume the attempt even on empty input or failed publication.
        if self._batch_committed:
            raise RuntimeError("BatchTableCommit only supports one-time committing.")
        self._batch_committed = True

    def commit(self, commit_messages, snapshot_properties=None):
        self._claim_batch()
        messages = self._messages(commit_messages)
        if (not messages and self.overwrite_partition is None
                and self.table.options.get(SNAPSHOT_IGNORE_EMPTY_COMMIT, True)):
            return
        self._publish(messages, BATCH_COMMIT_IDENTIFIER, snapshot_properties)

    def truncate_table(self):
        self._claim_batch()
        return self.publisher().truncate_table()

    def truncate_partitions(self, partitions):
        return self.publisher().truncate_partitions(partitions)


class StreamCommit(Commit):
    def __init__(self, table, commit_user):
        super().__init__(table, commit_user)

    def commit(self, commit_messages, commit_identifier, snapshot_properties=None):
        identifier = validate_commit_identifier(commit_identifier)
        self._publish(self._messages(commit_messages), identifier, snapshot_properties)
