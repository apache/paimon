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


from pypaimon.execution.common.commit import BatchCommit, StreamCommit
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER


class _PythonCommit:
    def publisher(self):
        if self._execution is None:
            self._execution = create_python_commit(self)
        return self._execution

    def _messages(self, messages, *, abort=False):
        return messages if abort else [m for m in messages if not m.is_empty()]

    def _publish(self, messages, identifier, snapshot_properties):
        commit = self.publisher()
        kwargs = dict(commit_messages=messages, commit_identifier=identifier)
        if snapshot_properties is not None:
            kwargs['snapshot_properties'] = snapshot_properties
        if self.overwrite_partition is not None:
            return commit.overwrite(overwrite_partition=self.overwrite_partition, **kwargs)
        # Ignored batches were already skipped. Publish empty stream checkpoints.
        if not messages:
            kwargs['allow_empty_commit'] = True
        return commit.commit(**kwargs)


class PythonBatchTableCommit(_PythonCommit, BatchCommit):
    def truncate_table(self):
        self._claim_batch()
        return self.publisher().truncate_table(BATCH_COMMIT_IDENTIFIER)

    def truncate_partitions(self, partitions):
        return self.publisher().drop_partitions(partitions, BATCH_COMMIT_IDENTIFIER)


class PythonStreamTableCommit(_PythonCommit, StreamCommit):
    pass


def snapshot_commit(environment, manager):
    if environment.catalog_loader is not None and environment.supports_version_management:
        from pypaimon.execution.python.snapshot.catalog_snapshot_commit import CatalogSnapshotCommit
        return CatalogSnapshotCommit(environment.catalog_loader.load(), environment.identifier, environment.uuid)
    from pypaimon.execution.python.snapshot.renaming_snapshot_commit import RenamingSnapshotCommit
    return RenamingSnapshotCommit(manager)


def create_python_commit(owner):
    """Allocate snapshot publication and conflict checks for Python execution."""
    from pypaimon.execution.python.write.file_store_commit import FileStoreCommit

    snapshot_commit = owner.table.new_snapshot_commit()
    if snapshot_commit is None:
        raise RuntimeError("Table does not provide a SnapshotCommit instance")
    try:
        return FileStoreCommit(
            snapshot_commit, owner.table, owner.commit_user,
            commit_callbacks=owner._commit_callbacks, close_commit_callbacks=False)
    except Exception:
        close = getattr(snapshot_commit, 'close', None)
        if close is not None:
            try:
                close()
            except Exception:
                pass
        raise
