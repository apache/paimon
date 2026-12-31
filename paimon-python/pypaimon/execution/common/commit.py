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

import sys
from datetime import timedelta

from pypaimon.write.commit_callback import CommitCallback


class _SnapshotIdRecorder(CommitCallback):
    """Coordinator result for the exact snapshot acknowledged by the publisher."""

    def __init__(self):
        self.snapshot_id = None

    def call(self, context):
        self.snapshot_id = getattr(context, 'snapshot_id', None)
        if self.snapshot_id is None:
            self.snapshot_id = context.snapshot.id


def new_files_row_count(message):
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    return sum(file.row_count for file in message.written_files()
               if not DataFileMeta.is_blob_file(file.file_name) and not DataFileMeta.is_vector_file(file.file_name))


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
    from pypaimon.write import commit_options
    messages = messages_for_commit(owner.table, messages)
    if (not messages and isinstance(owner, BatchTableCommit) and owner.overwrite_partition is None
            and owner.table.options.get(commit_options.SNAPSHOT_IGNORE_EMPTY_COMMIT, True)):
        return None
    return messages


def claim_batch(owner):
    """Consume the one batch attempt even on an empty or failed publication."""
    if owner._batch_committed:
        raise RuntimeError("BatchTableCommit only supports one-time committing.")
    owner._batch_committed = True


def publish(owner, messages, identifier, snapshot_properties):
    from pypaimon.write.commit_identifier import validate_commit_identifier
    identifier = validate_commit_identifier(identifier)
    messages = prepare_publication(owner, messages)
    if messages is None:
        return
    # A failed response can follow a successful publication. Never abort here.
    execution, messages = owner._prepare(messages)
    return owner.table._write.publish(owner, execution, messages, identifier, snapshot_properties)


def close_commit(owner):
    if owner._closed:
        return
    owner._closed = True
    try:
        if owner._execution is not None:
            owner._execution.close()
    finally:
        for callback in owner._commit_callbacks:
            try:
                callback.close()
            except Exception:
                pass


def _millis(duration: timedelta) -> int:
    # Avoid a float round trip and keep truncation toward zero for sub-millisecond inputs.
    millis = abs(duration) // timedelta(milliseconds=1)
    return -millis if duration.days < 0 else millis


def commit_timeout(options) -> int:
    from pypaimon.write import commit_options
    timeout = options.get(commit_options.COMMIT_TIMEOUT)
    if timeout is None:
        return sys.maxsize
    return _millis(timeout)


def min_retry_wait(options):
    from pypaimon.write import commit_options
    return _millis(options.get(commit_options.COMMIT_MIN_RETRY_WAIT))


def max_retry_wait(options):
    from pypaimon.write import commit_options
    return _millis(options.get(commit_options.COMMIT_MAX_RETRY_WAIT))


def rewrite_max_size(options):
    from pypaimon.write import commit_options
    return options.get(commit_options.DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE).get_bytes()
