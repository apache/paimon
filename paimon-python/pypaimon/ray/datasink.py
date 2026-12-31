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

"""Ray datasink, worker writes and coordinator commits."""

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from ray.data.block import BlockAccessor
from ray.data.datasource.datasink import Datasink

from pypaimon.execution.common.commit import _SnapshotIdRecorder
from pypaimon.execution.common.commit_options import SNAPSHOT_IGNORE_EMPTY_COMMIT
from pypaimon.execution.common.write import require_format_columns
from pypaimon.ray.write_schema import _cast_to_table_schema
from pypaimon.common.read_projection import table_arrow_schema
from pypaimon.table.table import Table

logger = logging.getLogger(__name__)


class _TaskCommitMessages(list):
    """Commit messages plus the logical rows written by one Ray task."""

    def __init__(self, messages=(), row_count=0):
        super().__init__(messages)
        self.row_count = row_count


if TYPE_CHECKING:
    from pypaimon.table.sink import BatchCommitMessage, BatchWriteBuilder


@dataclass(frozen=True)
class PaimonWriteResult:
    """Metadata reported by the exact coordinator commit."""

    row_count: int
    snapshot_id: int


# Python 3.8 / Ray 2.10: Datasink is not subscriptable at runtime
try:
    _DatasinkBase = Datasink[List["BatchCommitMessage"]]
except TypeError:
    _DatasinkBase = Datasink


class PaimonDatasink(_DatasinkBase):
    def __init__(
        self,
        table: "Table",
        overwrite: bool = False,
        static_partition: Optional[Dict[str, Any]] = None,
        postpone_bucket_plan=None,
    ):
        self.table = table
        self.overwrite = overwrite
        self.static_partition = static_partition
        self._postpone_bucket_plan = postpone_bucket_plan
        self._table_name = table.identifier.get_full_name()
        self._writer_builder: Optional["BatchWriteBuilder"] = None
        self.commit_result: Optional[PaimonWriteResult] = None

    def on_write_start(self, schema=None) -> None:
        logger.info(f"Starting write job for table {self._table_name}")

        if schema is not None and self.table._table_type_name == Table.FORMAT_TABLE:
            require_format_columns(self.table, schema.names)
        self._writer_builder = self._new_builder()

    def write(self, blocks, ctx):
        builder = self._writer_builder
        if builder is None or self._postpone_bucket_plan is not None:
            builder = self._new_builder(bucket_plan=self._postpone_bucket_plan)
        return write_blocks(self.table, builder, blocks)

    def on_write_complete(self, write_result):
        commit_results(self, write_result)

    def on_write_failed(self, error: Exception) -> None:
        logger.error(
            f"Write job failed for table {self._table_name}. Error: {error}",
            exc_info=error
        )
        # Do not abort files returned by completed write tasks. Ray or an outer
        # scheduler may replay those commit messages in another attempt.

    def _is_overwrite(self) -> bool:
        return self.overwrite or self.static_partition is not None

    def _new_builder(self, bucket_plan=None):
        if bucket_plan is None:
            builder = self.table.new_batch_write_builder()
        else:
            builder = self.table._write.postpone_write_builder(self.table, bucket_plan)
        return builder.overwrite(self.static_partition) if self._is_overwrite() else builder

    @staticmethod
    def _extract_write_returns(write_result: Any):
        """Normalize WriteResult.write_returns (Ray 2.44+) vs list of returns
        (older Ray) into a list of per-task commit-message lists."""
        if hasattr(write_result, "write_returns"):
            return write_result.write_returns
        if isinstance(write_result, list):
            return write_result
        raise TypeError(
            f"Unexpected write_result type {type(write_result).__name__}: "
            "expected object with .write_returns or list of commit message "
            "lists. Refusing to proceed to avoid silent data loss."
        )

    @staticmethod
    def _extract_row_count(write_result: Any, write_returns) -> int:
        if hasattr(write_result, "num_rows"):
            return int(write_result.num_rows)
        return sum(
            int(getattr(messages, "row_count", 0))
            for messages in write_returns
        )


def write_blocks(table, builder, blocks):
    writer = builder.new_write()
    try:
        writer.prepare_for_task()
        schema = table_arrow_schema(table, runtime=True)
        row_count = 0
        for block in blocks:
            data = BlockAccessor.for_block(block).to_arrow()
            if data.num_rows:
                writer.write_arrow(_cast_to_table_schema(data, schema))
                row_count += data.num_rows
            elif data.num_columns and table._table_type_name == Table.FORMAT_TABLE:
                require_format_columns(table, data.column_names)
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
    returns = sink._extract_write_returns(result)
    messages = [message for batch in returns for message in batch]
    if not sink._is_overwrite():
        if not messages:
            return
        # Ray skips empty appends even on tables configured to publish them.
        # Otherwise the committer filters the full batch in its own backend.
        if (sink.table._table_type_name != Table.FORMAT_TABLE
                and not sink.table.options.get(SNAPSHOT_IGNORE_EMPTY_COMMIT, True)
                and all(message.is_empty() for message in messages)):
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
