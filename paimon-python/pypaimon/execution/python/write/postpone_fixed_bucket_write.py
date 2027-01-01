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
from pypaimon.execution.common.write import validate_bucket_plan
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

    def with_bucket_plan(self, bucket_plan: Dict[tuple, int]):
        """Set the bucket count for each partition tuple in partition key order."""
        validate_bucket_plan(self.table, bucket_plan)
        self._bucket_plan = dict(bucket_plan)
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
        self._partition_stats = {}
        self._closed = False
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

    def _check_open(self):
        if self._closed:
            raise RuntimeError("TableWrite is closed")
        if self._batch_committed:
            raise RuntimeError("BatchTableWrite only supports one prepare_commit")

    def write_arrow(self, data, bucket=None):
        self._check_open()
        if bucket is not None:
            raise ValueError('Precomputed bucket writes require HASH_FIXED or HASH_DYNAMIC tables')
        # Validate every chunk before routing or buffering any rows from this call.
        data = self._prepare_arrow_data(data)
        for batch in (data,) if isinstance(data, pa.RecordBatch) else data.to_batches():
            self.write_prepared_arrow_batch(batch)

    def write_prepared_arrow_batch(self, data: pa.RecordBatch):
        self._check_open()
        if self._planner is None:
            return super().write_prepared_arrow_batch(data)

        # Route known partitions immediately, even in a mixed batch. Replaying an
        # older row after a later write to the same key would reverse their order.
        pending = self._planner.accumulate(data, self._partition_stats)
        if not any(pending):
            return super().write_prepared_arrow_batch(data)
        if not all(pending):
            mask = pa.array(pending)
            super().write_prepared_arrow_batch(data.filter(pa.compute.invert(mask)))
            data = data.filter(mask)
        self._pending_inputs.append((data, self.file_store_write.write_cols))

    def write_named_row(self, row, values_by_name):
        self._check_open()
        if self._planner is None:
            return super().write_named_row(row, values_by_name)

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
        self._planner.accumulate(arrow_row, self._partition_stats)
        self._pending_inputs.append(((row, values_by_name), self.file_store_write.write_cols))

    def _flush_pending_inputs(self):
        if not self._pending_inputs:
            return
        self._bucket_plan = self._planner.plan(self._partition_stats)
        self.row_key_extractor.with_bucket_plan(self._bucket_plan)
        # A sparse writer can change its projection while new partitions wait for a plan.
        write_cols = self.file_store_write.write_cols
        try:
            for value, input_cols in self._pending_inputs:
                self.file_store_write.write_cols = input_cols
                if isinstance(value, pa.RecordBatch):
                    super().write_prepared_arrow_batch(value)
                else:
                    super().write_named_row(*value)
        finally:
            self.file_store_write.write_cols = write_cols
            self._pending_inputs.clear()
            self._partition_stats.clear()

    def _prepare_commit(self, commit_identifier) -> List[CommitMessage]:
        if self._closed:
            raise RuntimeError("TableWrite is closed")
        self._flush_pending_inputs()
        return super()._prepare_commit(commit_identifier)

    def _discard_pending(self):
        self._closed = True
        self._pending_inputs.clear()
        self._partition_stats.clear()

    def abort(self):
        self._discard_pending()
        super().abort()

    def close(self):
        self._discard_pending()
        super().close()

    def _distributed_write_options(self, *, overwrite=False) -> Dict[str, Any]:
        if self._planner is None:
            return {"postpone_bucket_plan": self._bucket_plan}
        planner = self._planner
        if overwrite:
            planner = self.table._write.create_postpone_bucket_planner(self.table, overwrite=True)
        return {"postpone_bucket_planner": planner}
