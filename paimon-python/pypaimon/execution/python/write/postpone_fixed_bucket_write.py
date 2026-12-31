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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from typing import Any, Dict, List, Optional

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.common.commit_message import CommitMessage
from pypaimon.execution.python.write.file_store_write import PostponeFixedBucketFileStoreWrite
from pypaimon.execution.python.write.table_write import PythonBatchTableWrite
from pypaimon.execution.python.write.builder import PythonBatchWriteBuilder
from pypaimon.execution.python.write.row_key_extractor import PostponeFixedBucketRowKeyExtractor
from pypaimon.execution.python.write.row_utils import (
    normalize_inline_blob_row, require_columns, row_values_to_arrow_table,
)


class PythonPostponeFixedBucketWriteBuilder(PythonBatchWriteBuilder):
    def __init__(self, table, bucket_plan=None):
        from pypaimon.table.bucket_mode import BucketMode
        if BucketMode.from_table(table) != BucketMode.POSTPONE_MODE:
            raise ValueError("Postpone fixed-bucket write requires a postpone-bucket table")
        super().__init__(table)
        self._bucket_plan = bucket_plan

    def with_bucket_plan(self, bucket_plan):
        self._bucket_plan = bucket_plan.as_dict(self.table)
        return self

    def new_write(self):
        return PythonPostponeFixedBucketWrite(
            self.table, self.commit_user, self.static_partition, self._bucket_plan)


class PythonPostponeFixedBucketWrite(PythonBatchTableWrite):
    """Batch writer which plans postpone rows before routing new partitions."""

    def __init__(
        self,
        table,
        commit_user,
        static_partition: Optional[dict] = None,
        bucket_plan=None,
    ):
        # A worker with a resolved plan only needs the counts to route its rows.
        self._planner = None
        if bucket_plan is None:
            self._planner = table._write.create_postpone_bucket_planner(
                table, overwrite=static_partition is not None)
            bucket_plan = self._planner.current_plan()
        self._bucket_plan = bucket_plan
        self._pending_inputs = []
        super().__init__(table, commit_user, static_partition)

    def _create_file_store_write(self, commit_user):
        return PostponeFixedBucketFileStoreWrite(self.table, commit_user)

    def _create_row_key_extractor(self, static_partition):
        return PostponeFixedBucketRowKeyExtractor(
            self.table, self._bucket_plan)

    def _write_partition_bucket_batch(self, partition, bucket, data):
        self.file_store_write.write(
            partition,
            bucket,
            data,
            self.row_key_extractor.num_buckets(partition),
        )

    def _write_partition_bucket_row(
        self, partition, bucket, row, values_by_name
    ):
        self.file_store_write.write_row(
            partition,
            bucket,
            row,
            values_by_name,
            self.row_key_extractor.num_buckets(partition),
        )

    def _buffer_input(self, data) -> bool:
        if self._planner is None:
            return False
        return any(
            partition not in self._bucket_plan
            for partition in self._planner.input_partition_stats(data)
        )

    def write_arrow(self, data: pa.Table, bucket=None):
        if bucket is not None:
            raise ValueError('Precomputed bucket writes require HASH_FIXED or HASH_DYNAMIC tables')
        data = self._prepare_arrow_data(data)
        if not self._buffer_input(data):
            return super().write_arrow(data)
        self._pending_inputs.extend(
            ("batch", batch, self.file_store_write.write_cols) for batch in data.to_batches())

    def write_arrow_batch(self, data: pa.RecordBatch, bucket=None):
        if bucket is not None:
            raise ValueError('Precomputed bucket writes require HASH_FIXED or HASH_DYNAMIC tables')
        data = self._prepare_arrow_data(data)
        if not self._buffer_input(data):
            return super().write_arrow_batch(data)
        self._pending_inputs.append(("batch", data, self.file_store_write.write_cols))

    def write_row(self, row):
        if self._planner is None:
            return super().write_row(row)

        values_by_name = self._row_input_values(row)
        column_names = (
            self.file_store_write.write_cols
            if self.file_store_write.write_cols is not None
            else list(self.table.field_names)
        )
        require_columns(values_by_name, column_names, "write_row")
        require_columns(values_by_name, self.table.partition_keys, "write_row")
        from pypaimon.execution.python.write.row_kind import skip_write_row

        if skip_write_row(self.table, values_by_name, row.get_row_kind(), self.file_store_write.write_cols):
            return
        partition = tuple(
            values_by_name[key] for key in self.table.partition_keys)
        if partition in self._bucket_plan:
            return super().write_named_row(row, values_by_name)

        row, values_by_name = normalize_inline_blob_row(
            self.table, row, values_by_name, column_names,
            CoreOptions.blob_descriptor_fields(self.table.options),
            CoreOptions.blob_view_fields(self.table.options),
        )
        arrow_row = row_values_to_arrow_table(self.table, values_by_name, column_names)
        size = self._planner.input_partition_stats(arrow_row)[partition][1]
        self._pending_inputs.append(
            ("row", ((row, values_by_name), partition, size), self.file_store_write.write_cols))

    def _flush_pending_inputs(self):
        if not self._pending_inputs:
            return

        partition_stats = {}
        for input_type, value, _ in self._pending_inputs:
            if input_type == "batch":
                stats_by_partition = (
                    self._planner.input_partition_stats(value))
            else:
                _, partition, size = value
                stats_by_partition = {partition: (1, size)}
            for partition, stats in stats_by_partition.items():
                rows, size = partition_stats.get(partition, (0, 0))
                partition_stats[partition] = (
                    rows + stats[0], size + stats[1])

        self._bucket_plan = self._planner.plan(
            partition_stats,
        )
        self.row_key_extractor.with_bucket_plan(self._bucket_plan)
        inputs = self._pending_inputs
        self._pending_inputs = []
        # A sparse writer can change its projection while new partitions wait for their bucket plan.
        write_cols = self.file_store_write.write_cols
        try:
            for input_type, value, input_cols in inputs:
                self.file_store_write.write_cols = input_cols
                if input_type == "batch":
                    super().write_arrow_batch(value)
                else:
                    super().write_named_row(*value[0])
        finally:
            self.file_store_write.write_cols = write_cols

    def _prepare_commit(self, commit_identifier) -> List[CommitMessage]:
        self._flush_pending_inputs()
        return super()._prepare_commit(commit_identifier)

    def _distributed_write_options(self, *, overwrite=False) -> Dict[str, Any]:
        if self._planner is None:
            return {"postpone_bucket_plan": self._bucket_plan}
        planner = self._planner
        if overwrite:
            planner = self.table._write.create_postpone_bucket_planner(self.table, overwrite=True)
        return {"postpone_bucket_planner": planner}
