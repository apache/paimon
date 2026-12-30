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

from typing import Dict, List, Optional

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.table import Table, sink
from pypaimon.write.commit_identifier import validate_commit_identifier
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.commit_callback import CommitCallback
from pypaimon.write.commit_message import CommitMessage


class TableCommit:
    """Common base for batch and stream table commits.

    Coordinates prepared commit messages through an execution backend.
    The concrete subclasses differ only in
    their public ``commit`` signature and lifecycle constraints:

    * :class:`BatchTableCommit` accepts no ``commit_identifier`` and may be
      committed at most once.
    * :class:`StreamTableCommit` requires an explicit ``commit_identifier``
      on every call and may be reused for many commits.
    """

    def __init__(self, table: Table, commit_user: str, static_partition: Optional[dict]):
        self.table = table
        self.commit_user = commit_user
        self.overwrite_partition = static_partition

        self._commit_callbacks: List[CommitCallback] = []
        self._execution = None
        self._closed = False

    def add_commit_callback(self, callback: CommitCallback) -> None:
        """Register a callback to be invoked after each successful commit."""
        self._commit_callbacks.append(callback)

    def _commit(
            self,
            commit_messages: List[CommitMessage],
            commit_identifier: int = BATCH_COMMIT_IDENTIFIER,
            snapshot_properties: Optional[Dict[str, str]] = None):
        """Publish prepared messages while preserving files on any failure."""
        identifier = validate_commit_identifier(commit_identifier)
        messages = messages_for_commit(self.table, commit_messages)
        # Static overwrites can remove a partition even without new files.
        if (isinstance(self, BatchTableCommit) and self.overwrite_partition is None and not messages
                and self.table.options.get(CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT, True)):
            return
        # Publication may already have succeeded when commit raises. Never abort on error.
        execution, messages = self._prepare(messages)
        return execution.commit(messages, identifier, snapshot_properties=snapshot_properties)

    def _prepare(self, messages):
        return self.table._write.prepare_commit(self, messages)

    def abort(self, commit_messages: List[CommitMessage]):
        """Delete explicitly abandoned, known-uncommitted files.

        Never call after a commit whose outcome is unknown. Publication may
        have succeeded before its response failed. Internal failure paths
        must preserve prepared files instead of calling this method.
        """
        execution, messages = self._prepare(commit_messages)
        return execution.abort(messages)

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


class BatchTableCommit(TableCommit, sink.BatchTableCommit):
    """Batch-mode commit; supports at most one commit per instance."""

    def __init__(self, table: Table, commit_user: str, static_partition: Optional[dict]):
        super().__init__(table, commit_user, static_partition)
        self._batch_committed = False

    def commit(
            self,
            commit_messages: List[CommitMessage],
            snapshot_properties: Optional[Dict[str, str]] = None):
        """Commit once, attaching optional properties to the snapshot."""
        self._check_committed()
        self._commit(
            commit_messages,
            BATCH_COMMIT_IDENTIFIER,
            snapshot_properties=snapshot_properties)

    def truncate_table(self) -> None:
        """Truncate the entire table, deleting all data."""
        self._check_committed()
        return self._prepare([])[0].truncate_table(BATCH_COMMIT_IDENTIFIER)

    def truncate_partitions(self, partitions: List[Dict[str, str]]) -> None:
        return self._prepare([])[0].truncate_partitions(partitions, BATCH_COMMIT_IDENTIFIER)

    def _check_committed(self):
        if self._batch_committed:
            raise RuntimeError("BatchTableCommit only supports one-time committing.")
        self._batch_committed = True


class StreamTableCommit(TableCommit):
    """Stream-mode commit; reusable across many commit rounds.

    Each call must be tagged with a monotonically increasing
    ``commit_identifier`` — analogous to
    :meth:`StreamTableWrite.prepare_commit`.
    """

    def __init__(self, table: Table, commit_user: str):
        super().__init__(table, commit_user, None)

    def commit(
            self,
            commit_messages: List[CommitMessage],
            commit_identifier: int,
            snapshot_properties: Optional[Dict[str, str]] = None):
        """Commit a stream checkpoint with optional snapshot properties."""
        self._commit(
            commit_messages,
            commit_identifier,
            snapshot_properties=snapshot_properties)


class _NonEmptyIncrements(list):
    """File-store increments already filtered by a coordinator such as Ray."""


def messages_for_commit(table, messages):
    # Format committers must validate even empty messages before an overwrite
    # can clear a partition.
    from pypaimon.table.table import Table
    if table._table_type_name == Table.FORMAT_TABLE:
        return list(messages)
    if isinstance(messages, _NonEmptyIncrements):
        return messages
    return _NonEmptyIncrements(msg for msg in messages if not msg.is_empty())
