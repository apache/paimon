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

from itertools import compress
import uuid

from pypaimon.write import commit_options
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


def messages_for_commit(table, messages):
    # Format committers validate every message before an overwrite can clear a partition.
    from pypaimon.table.table import Table
    if table._table_type_name == Table.FORMAT_TABLE:
        return list(messages)
    if isinstance(messages, _NonEmptyIncrements):
        return messages
    if not isinstance(messages, (list, tuple)):
        messages = list(messages)
    if len(messages) > 1:
        message_type = type(messages[0])
        bulk = getattr(message_type, '_non_empty_mask', None)
        if bulk is not None and all(message_type is type(m) for m in messages):
            return _NonEmptyIncrements(compress(messages, bulk(messages)))
    return _NonEmptyIncrements(message for message in messages if not message.is_empty())


def new_commit_user(table):
    """Create one identity for the whole builder, including distributed workers."""
    prefix = table.options.get(commit_options.COMMIT_USER_PREFIX)
    user = str(uuid.uuid4())
    return user if prefix is None else f"{prefix}_{user}"


def prepare_publication(owner, messages):
    """Skip empty batch appends before constructing a committer.

    A static overwrite can remove files without adding any. Stream commits
    can advance a checkpoint even if the writer emitted no data.
    """
    from pypaimon.table.sink import BatchTableCommit
    messages = messages_for_commit(owner.table, messages)
    if (not messages and isinstance(owner, BatchTableCommit) and owner.overwrite_partition is None
            and owner.table.options.get(commit_options.SNAPSHOT_IGNORE_EMPTY_COMMIT, True)):
        return None
    return messages
