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

import uuid
from abc import ABC
from typing import Optional

from pypaimon.table import Table, sink
from pypaimon.write import table_write
from pypaimon.write.table_commit import (BatchTableCommit, StreamTableCommit,
                                         TableCommit)
from pypaimon.write.table_update import (BatchTableUpdate, StreamTableUpdate,
                                         TableUpdate)
from pypaimon.write.table_write import StreamTableWrite, TableWrite


class WriteBuilder(ABC):
    def __init__(self, table: Table):
        self.table = table
        self._writer = (table_write.new_native_write if table.options.native_write_enabled()
                        else table_write.create_python_write)
        self.commit_user = self._create_commit_user()
        self.restore_snapshot_id = None

    def new_write(self) -> TableWrite:
        """Returns a table write."""

    def new_update(self) -> TableUpdate:
        """Returns a table update."""

    def new_commit(self) -> TableCommit:
        """Returns a table commit."""

    def with_restore_snapshot(self, snapshot_id: int):
        """Restore dynamic-bucket data and HASH state from a snapshot; 0 is empty."""
        from pypaimon.table.bucket_mode import BucketMode
        if BucketMode.from_table(self.table) != BucketMode.HASH_DYNAMIC:
            raise ValueError('Restore snapshots are only valid for HASH_DYNAMIC tables')
        if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int) or snapshot_id < 0:
            raise ValueError('Restore snapshot id must be a nonnegative integer')
        self.restore_snapshot_id = snapshot_id
        return self

    def with_commit_user(self, commit_user: str):
        """Set the identity shared by new writers, updates and committers.

        The default is a generated UUID. Reuse the same identity when restoring
        a stream application, and use different identities for independent
        applications. Configure it before creating operations; existing
        operations retain the identity they were created with.
        """
        self.commit_user = commit_user
        return self

    def _create_commit_user(self):
        commit_user_prefix = self.table.options.commit_user_prefix()
        if commit_user_prefix is not None:
            return f"{commit_user_prefix}_{uuid.uuid4()}"
        else:
            return str(uuid.uuid4())

    def _new_writer(self, *args, **kwargs):
        from pypaimon.read.merge_engine_support import check_sequence_field_supported
        check_sequence_field_supported(self.table)
        return self._writer(self.table, self.commit_user, *args, **kwargs)


class BatchWriteBuilder(WriteBuilder, sink.BatchWriteBuilder):

    def __init__(self, table: Table):
        super().__init__(table)
        self.static_partition = None

    def validate_input_columns(self, names):
        from pypaimon.table.table_factory import is_rust_table
        if is_rust_table(self.table):
            self.table.validate_write_columns(names)

    def overwrite(self, static_partition: Optional[dict] = None):
        self.static_partition = static_partition if static_partition is not None else {}
        return self

    def new_write(self) -> sink.BatchTableWrite:
        return self._new_writer(self.static_partition, restore_snapshot_id=self.restore_snapshot_id)

    def new_update(self) -> BatchTableUpdate:
        return BatchTableUpdate(self.table, self.commit_user)

    def new_commit(self) -> BatchTableCommit:
        return BatchTableCommit(self.table, self.commit_user, self.static_partition)


class StreamWriteBuilder(WriteBuilder):

    def new_write(self) -> StreamTableWrite:
        return self._new_writer(stream=True, restore_snapshot_id=self.restore_snapshot_id)

    def new_update(self) -> StreamTableUpdate:
        return StreamTableUpdate(self.table, self.commit_user)

    def new_commit(self) -> StreamTableCommit:
        return StreamTableCommit(self.table, self.commit_user)


def _new_update_by_row_id(
        table, commit_user: str, commit_identifier: int,
        _precomputed_files_info=None):
    """Build an internal updater with an operation's existing commit identity."""
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER

    if commit_identifier == BATCH_COMMIT_IDENTIFIER:
        return (table.new_batch_write_builder()
                .with_commit_user(commit_user)
                .new_update()
                .new_update_by_row_id(_precomputed_files_info))
    return (table.new_stream_write_builder()
            .with_commit_user(commit_user)
            .new_update()
            .new_update_by_row_id(
                commit_identifier, _precomputed_files_info))
