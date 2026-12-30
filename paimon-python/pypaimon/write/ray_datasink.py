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
from ray.data.block import Block
from ray.data._internal.execution.interfaces import TaskContext

from pypaimon.ray.write import write_paimon_dataset
from pypaimon.ray.write_task import commit_results, write_blocks
from pypaimon.ray.write_task import _TaskCommitMessages  # noqa: F401 - unpickle existing worker results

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

        self._writer_builder = self._new_builder(schema=schema)

    def _new_builder(self, schema=None, bucket_plan=None):
        if bucket_plan is None:
            builder = self.table.new_batch_write_builder()
        else:
            builder = self.table.new_postpone_fixed_bucket_write_builder()
            builder.with_bucket_plan(bucket_plan)
        if schema is not None:
            builder.validate_input_columns(schema.names)
        return builder.overwrite(self.static_partition) if self._is_overwrite() else builder

    def write(self, blocks: Iterable[Block], ctx: TaskContext) -> List["BatchCommitMessage"]:
        builder = self._writer_builder
        if builder is None or self._postpone_bucket_plan is not None:
            builder = self._new_builder(bucket_plan=self._postpone_bucket_plan)
        return write_blocks(self.table, builder, blocks)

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

    def on_write_complete(self, write_result: Any):
        commit_results(self, write_result)

    def on_write_failed(self, error: Exception) -> None:
        logger.error(
            f"Write job failed for table {self._table_name}. Error: {error}",
            exc_info=error
        )
        # Do not abort files returned by completed write tasks. Ray or an outer
        # scheduler may replay those commit messages in another attempt.
