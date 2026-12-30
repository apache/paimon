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

"""Ray worker and driver callbacks for the public Paimon datasink."""

import logging

from ray.data.block import BlockAccessor

from pypaimon.ray.write_schema import _cast_to_table_schema
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.table.table import Table
from pypaimon.write.commit_callback import CommitCallback
from pypaimon.write.table_commit import messages_for_commit

logger = logging.getLogger(__name__)


class _SnapshotIdRecorder(CommitCallback):

    def __init__(self):
        self.snapshot_id = None

    def call(self, context):
        self.snapshot_id = context.snapshot.id


class _TaskCommitMessages(list):
    """Commit messages plus the logical rows written by one Ray task."""

    def __init__(self, messages=(), row_count=0):
        super().__init__(messages)
        self.row_count = row_count


def write_blocks(table, builder, blocks):
    writer = builder.new_write()
    try:
        writer.prepare_for_task()
        schema = read_arrow_schema(table.fields)
        row_count = 0
        for block in blocks:
            data = BlockAccessor.for_block(block).to_arrow()
            if data.num_rows:
                writer.write_arrow(_cast_to_table_schema(data, schema))
                row_count += data.num_rows
            elif data.num_columns:
                builder.validate_input_columns(data.column_names)
        messages = _TaskCommitMessages(writer.prepare_commit(), row_count)
        writer.close()
        return messages
    except Exception:
        # Abort only this worker's active writer. Prepared files may
        # already belong to another attempt and must be retained.
        try:
            writer.abort()
        except Exception:
            logger.warning("Error aborting worker-side table write", exc_info=True)
        raise


def commit_results(sink, result):
    from pypaimon.write.ray_datasink import PaimonWriteResult

    returns = sink._extract_write_returns(result)
    messages = messages_for_commit(sink.table, (message for batch in returns for message in batch))
    if not messages and not sink._is_overwrite():
        return

    # Ray may skip on_write_start for an empty overwrite.
    if sink._writer_builder is None:
        sink.on_write_start()
    commit = sink._writer_builder.new_commit()
    try:
        recorder = _SnapshotIdRecorder()
        if sink.table._table_type_name != Table.FORMAT_TABLE and hasattr(commit, "add_commit_callback"):
            commit.add_commit_callback(recorder)
        commit.commit(messages)
        if recorder.snapshot_id is not None:
            sink.commit_result = PaimonWriteResult(
                row_count=sink._extract_row_count(result, returns), snapshot_id=recorder.snapshot_id)
    finally:
        try:
            commit.close()
        except Exception:
            logger.warning("Error closing commit for %s", sink._table_name, exc_info=True)
