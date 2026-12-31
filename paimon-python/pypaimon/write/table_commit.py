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

from pypaimon.table import Table, sink
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.commit_callback import CommitCallback
from pypaimon.table.sink import BatchCommitMessage


def messages_for_commit(table, messages):
    from pypaimon.execution.common.commit import messages_for_commit as prepare
    return prepare(table, messages)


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

    def _prepare(self, messages):
        return self.table._write.prepare_commit(self, messages)

    def abort(self, commit_messages: List[BatchCommitMessage]):
        """Delete explicitly abandoned, known-uncommitted files.

        Never call after a commit whose outcome is unknown. Publication may
        have succeeded before its response failed. Internal failure paths
        must preserve prepared files instead of calling this method.
        """
        execution, messages = self._prepare(commit_messages)
        return execution.abort(messages)

    def close(self):
        from pypaimon.execution.common.commit import close_commit
        close_commit(self)


class BatchTableCommit(TableCommit, sink.BatchTableCommit):
    """Batch-mode commit; supports at most one commit per instance."""

    def __init__(self, table: Table, commit_user: str, static_partition: Optional[dict]):
        super().__init__(table, commit_user, static_partition)
        self._batch_committed = False

    def commit(
            self,
            commit_messages: List[BatchCommitMessage],
            snapshot_properties: Optional[Dict[str, str]] = None):
        """Commit once, attaching optional properties to the snapshot."""
        from pypaimon.execution.common.commit import claim_batch, publish
        claim_batch(self)
        publish(self, commit_messages, BATCH_COMMIT_IDENTIFIER, snapshot_properties)

    def truncate_table(self) -> None:
        """Truncate the entire table, deleting all data."""
        from pypaimon.execution.common.commit import claim_batch
        claim_batch(self)
        return self._prepare([])[0].truncate_table(BATCH_COMMIT_IDENTIFIER)

    def truncate_partitions(self, partitions: List[Dict[str, str]]) -> None:
        return self._prepare([])[0].truncate_partitions(partitions, BATCH_COMMIT_IDENTIFIER)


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
            commit_messages: List[BatchCommitMessage],
            commit_identifier: int,
            snapshot_properties: Optional[Dict[str, str]] = None):
        """Commit a stream checkpoint with optional snapshot properties."""
        from pypaimon.execution.common.commit import publish
        publish(self, commit_messages, commit_identifier, snapshot_properties)
