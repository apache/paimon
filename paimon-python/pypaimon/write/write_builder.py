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

from abc import ABC
from typing import Optional

from pypaimon.table import Table, sink
from pypaimon.write.table_commit import (BatchTableCommit, StreamTableCommit,
                                         TableCommit)
from pypaimon.write.table_update import (BatchTableUpdate, StreamTableUpdate,
                                         TableUpdate)
from pypaimon.write.table_write import BatchTableWrite, StreamTableWrite, TableWrite


class WriteBuilder(ABC):
    _stream = False
    _fixed_bucket = False
    static_partition = None

    def __init__(self, table: Table):
        self.table = table
        self.restore_snapshot_id = None
        self.commit_user, self._context = table._write.init_builder(self)

    def _bind(self, operation):
        operation._write_context = self.table._write.write_context(self, update=isinstance(operation, TableUpdate))
        return operation

    def new_write(self) -> TableWrite:
        """Returns a table write."""

    def new_update(self) -> TableUpdate:
        """Returns a table update."""

    def new_commit(self) -> TableCommit:
        """Returns a table commit."""

    def with_restore_snapshot(self, snapshot_id: int):
        """Restore dynamic-bucket data and HASH state from a snapshot; 0 is empty."""
        if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int) or snapshot_id < 0:
            raise ValueError('Restore snapshot id must be a nonnegative integer')
        self.table._write.validate_restore_snapshot(self, snapshot_id)
        self.restore_snapshot_id = snapshot_id
        return self

    def with_commit_user(self, commit_user: str):
        """Set the identity shared by new writers, updates and committers.

        The default is a generated UUID. Reuse the same identity when restoring
        a stream application, and use different identities for independent
        applications. Configure it before creating operations; existing
        operations retain the identity they were created with.
        """
        if not isinstance(commit_user, str):
            raise TypeError('commit_user must be a string')
        self.commit_user = commit_user
        return self


class BatchWriteBuilder(WriteBuilder, sink.BatchWriteBuilder):

    def validate_input_columns(self, names):
        if self.table._table_type_name == Table.FORMAT_TABLE:
            self.table.validate_write_columns(names)

    def overwrite(self, static_partition: Optional[dict] = None):
        self.static_partition = dict(static_partition or {})
        return self

    def new_write(self) -> sink.BatchTableWrite:
        return BatchTableWrite(self.table, self.commit_user, self.static_partition,
                               restore_snapshot_id=self.restore_snapshot_id,
                               _context=self.table._write.write_context(self))

    def new_update(self) -> BatchTableUpdate:
        """Create a batch updater. Updates cannot use an overwrite builder."""
        if self.static_partition is not None:
            raise ValueError('BatchTableUpdate does not support overwrite')
        return self._bind(BatchTableUpdate(self.table, self.commit_user))

    def new_commit(self) -> BatchTableCommit:
        return self._bind(BatchTableCommit(self.table, self.commit_user, self.static_partition))


class StreamWriteBuilder(WriteBuilder):
    _stream = True

    def new_write(self) -> StreamTableWrite:
        return StreamTableWrite(self.table, self.commit_user, restore_snapshot_id=self.restore_snapshot_id,
                                _context=self.table._write.write_context(self))

    def new_update(self) -> StreamTableUpdate:
        return self._bind(StreamTableUpdate(self.table, self.commit_user))

    def new_commit(self) -> StreamTableCommit:
        return self._bind(StreamTableCommit(self.table, self.commit_user))
