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

"""
Module to write a Paimon table from a Ray Dataset, by using the Ray Datasink API.
"""

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional

from ray.data.datasource.datasink import Datasink

from ray.util.annotations import DeveloperAPI
from ray.data.block import BlockAccessor, Block
from ray.data._internal.execution.interfaces import TaskContext

from pypaimon.ray.write import write_paimon_dataset
from pypaimon.ray.write_schema import _cast_to_table_schema
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.write.commit_callback import CommitCallback

if TYPE_CHECKING:
    from pypaimon.table.table import Table
    from pypaimon.table.sink import BatchCommitMessage, BatchWriteBuilder

__all__ = ['PaimonDatasink', 'PaimonWriteResult', 'write_paimon_dataset']

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PaimonWriteResult:
    """Metadata reported by the exact coordinator commit."""

    row_count: int
    snapshot_id: int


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


# Python 3.8 / Ray 2.10: Datasink is not subscriptable at runtime
try:
    _DatasinkBase = Datasink[List["BatchCommitMessage"]]
except TypeError:
    _DatasinkBase = Datasink


@DeveloperAPI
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

    def _is_overwrite(self) -> bool:
        return self.overwrite or self.static_partition is not None

    def __getstate__(self) -> dict:
        return self.__dict__.copy()

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)
        writer_builder = getattr(self, '_writer_builder', None)
        if writer_builder is not None and not hasattr(writer_builder, 'table'):
            self._writer_builder = None
        if not hasattr(self, '_table_name'):
            self._table_name = self.table.identifier.get_full_name()
        if not hasattr(self, 'static_partition'):
            self.static_partition = None
        if not hasattr(self, '_postpone_bucket_plan'):
            self._postpone_bucket_plan = None

    def on_write_start(self, schema=None) -> None:
        logger.info(f"Starting write job for table {self._table_name}")

        self._writer_builder = self.table.new_batch_write_builder()
        if schema is not None:
            self._writer_builder.validate_input_columns(schema.names)
        if self._is_overwrite():
            self._writer_builder = self._writer_builder.overwrite(self.static_partition)

    def write(
        self,
        blocks: Iterable[Block],
        ctx: TaskContext,
    ) -> List["BatchCommitMessage"]:
        # Postpone workers have a per-task bucket plan. Other tasks share
        # the driver's builder and its commit user when available.
        builder = self._writer_builder
        if self._postpone_bucket_plan is not None or builder is None:
            if self._postpone_bucket_plan is None:
                builder = self.table.new_batch_write_builder()
            else:
                builder = self.table.new_postpone_fixed_bucket_write_builder()
                builder.with_bucket_plan(self._postpone_bucket_plan)
            if self._is_overwrite():
                builder = builder.overwrite(self.static_partition)

        writer = builder.new_write()
        try:
            writer.prepare_for_task()
            schema = read_arrow_schema(self.table.fields)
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

    def on_write_complete(
        self, write_result: Any
    ):
        table_commit = None
        try:
            write_returns = self._extract_write_returns(write_result)
            from pypaimon.write.table_commit import messages_for_commit
            messages = messages_for_commit(self.table, (msg for batch in write_returns for msg in batch))

            if not messages and not self._is_overwrite():
                logger.info("No data to commit (all commit messages are empty)")
                return

            # Ray does not call on_write_start when the input has no blocks.
            if self._writer_builder is None:
                self.on_write_start()

            logger.info(
                f"Committing {len(messages)} commit messages "
                f"for table {self._table_name}"
            )

            table_commit = self._writer_builder.new_commit()
            recorder = _SnapshotIdRecorder()
            # Only snapshot-producing commits report a snapshot ID.
            from pypaimon.table.table import Table
            if (self.table._table_type_name != Table.FORMAT_TABLE
                    and hasattr(table_commit, "add_commit_callback")):
                table_commit.add_commit_callback(recorder)
            table_commit.commit(messages)
            if recorder.snapshot_id is not None:
                self.commit_result = PaimonWriteResult(
                    row_count=self._extract_row_count(
                        write_result, write_returns),
                    snapshot_id=recorder.snapshot_id,
                )

            logger.info(f"Successfully committed write job for table {self._table_name}")
        except Exception as e:
            logger.error(
                f"Error committing write job for table {self._table_name}: {e}",
                exc_info=e
            )
            raise
        finally:
            if table_commit is not None:
                try:
                    table_commit.close()
                except Exception as e:
                    logger.warning(
                        f"Error closing table_commit: {e}",
                        exc_info=e
                    )

    def on_write_failed(self, error: Exception) -> None:
        logger.error(
            f"Write job failed for table {self._table_name}. Error: {error}",
            exc_info=error
        )
        # Do not abort files returned by completed write tasks. Ray or an outer
        # scheduler may replay those commit messages in another attempt.
