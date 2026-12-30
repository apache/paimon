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

class NativeTableCommit:
    """Adapt prepared Rust messages to the common commit execution protocol."""

    def __init__(self, native_commit, is_batch=False):
        self._native_commit = native_commit
        self._is_batch = is_batch
        self._callbacks_registered = False

    def commit(self, messages, commit_identifier, snapshot_properties=None):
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
        from pypaimon.execution.native.write.native_commit import native_commit_error

        converted = native_commit_error(error)
        if converted is error:
            raise error
        raise converted from error

    def abort(self, messages):
        return self._native_commit.abort(messages)

    def truncate_table(self, commit_identifier):
        # The public batch API supplies the batch identifier. The Rust batch
        # binding owns that same identifier for both truncate operations.
        return self._native_commit.truncate_table()

    def truncate_partitions(self, partitions, commit_identifier):
        return self._native_commit.truncate_partitions(partitions)

    def close(self):
        return self._native_commit.close()

    def _register_callbacks(self, table, callbacks):
        if callbacks and not self._callbacks_registered:
            from pypaimon.execution.common.commit import _SnapshotIdRecorder
            from pypaimon.execution.native.write.native_commit import native_commit_callback

            if self._is_batch and len(callbacks) == 1 and type(callbacks[0]) is _SnapshotIdRecorder:
                self._native_commit._add_snapshot_id_callback(callbacks[0].record)
            else:
                self._native_commit.add_commit_callback(native_commit_callback(table, callbacks))
            self._callbacks_registered = True


def prepare_native_commit(owner, messages):
    """Prepare the wire bridge before any snapshot mutation starts."""
    from pypaimon.execution.native.write.native_commit import (
        create_native_commit, to_native_commit_messages,
    )
    from pypaimon.table.sink import BatchTableCommit

    if owner._execution is None:
        batch = isinstance(owner, BatchTableCommit)
        native = create_native_commit(owner.table, owner.commit_user, owner.overwrite_partition, batch=batch)
        owner._execution = NativeTableCommit(native, is_batch=batch)
    native_messages = to_native_commit_messages(owner.table, messages)
    # Callbacks may be registered after the native committer is created.
    # The public commit lifecycle owns callback closure in either execution path.
    owner._execution._register_callbacks(owner.table, owner._commit_callbacks)
    return owner._execution, native_messages
