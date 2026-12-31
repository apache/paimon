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

from typing import TYPE_CHECKING, Any, Dict, List, Optional

import pyarrow as pa

from pypaimon.table.row.blob import BlobConsumer
from pypaimon.table import sink
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.commit_identifier import validate_commit_identifier

if TYPE_CHECKING:
    from ray.data import Dataset


class TableWrite:
    """Public writer API backed by the selected execution implementation."""

    _stream = False
    _fixed_bucket = False
    _bucket_plan = None

    def __init__(self, table, commit_user, static_partition: Optional[dict] = None, *,
                 restore_snapshot_id=None, _context=None):
        self.table = table
        self.commit_user = commit_user
        self.static_partition = None if static_partition is None else dict(static_partition)
        self._execution = table._write.create_write_execution(self, restore_snapshot_id, _context)

    def write_arrow(self, data, bucket: Optional[int] = None):
        """Write Arrow data, optionally to a bucket assigned upstream."""
        from pypaimon.execution.common.row_input import batch_callback
        callback = batch_callback(self, TableWrite.write_arrow_batch)
        if callback is None:
            return self._execution.write_arrow(data, bucket)
        return self.table._write.write_batches(self._execution, data, bucket, callback)

    def write_arrow_batch(self, data: pa.RecordBatch, bucket: Optional[int] = None):
        return self._execution.write_arrow_batch(data, bucket)

    def roll_before_group_if_needed(self, row_count: int):
        """Roll current files before the next logical write group if needed."""
        if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count <= 0:
            raise ValueError("Group row count must be a positive integer.")
        # Writers which roll at actual payload boundaries need no group estimate.
        roll = getattr(self._execution, 'roll_before_group_if_needed', None)
        if roll is not None:
            return roll(row_count)

    def write_row(self, row):
        return self._execution.write_row(row)

    def write_pandas(self, dataframe):
        return self.table._write.write_pandas(self._execution, dataframe, self.write_arrow_batch)

    def with_write_type(self, write_cols: List[str]):
        self._execution.with_write_type(list(write_cols))
        return self

    def with_blob_consumer(self, blob_consumer: BlobConsumer):
        self.table._write.with_blob_consumer(self._execution, blob_consumer)
        return self

    def with_blob_uri_reader_factory(self, uri_reader_factory):
        if uri_reader_factory is not None and not callable(getattr(uri_reader_factory, 'create', None)):
            raise TypeError('URI reader factory must provide callable create')
        self._execution.with_blob_uri_reader_factory(uri_reader_factory)
        return self

    def write_ray(
        self,
        dataset: "Dataset",
        overwrite: bool = False,
        concurrency: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        hash_fixed_precluster: str = "auto",
        static_partition: Optional[dict] = None,
    ):
        """
        Write a Ray Dataset to Paimon table.

        Args:
            dataset: Ray Dataset to write. This is a distributed data collection
                from Ray Data (ray.data.Dataset).
            overwrite: Whether to overwrite existing data. Defaults to False.
                Builder-level or static_partition overwrite mode takes precedence.
            concurrency: Optional max number of Ray tasks to run concurrently.
                By default, dynamically decided based on available resources.
            ray_remote_args: Optional kwargs passed to :func:`ray.remote` in write tasks.
                For example, ``{"num_cpus": 2, "max_retries": 3}``.
            hash_fixed_precluster: Pre-clustering mode. ``"auto"`` follows
                table options, ``"off"`` disables it, and ``"map_groups"``
                explicitly enables HASH_FIXED grouping.
            static_partition: Optional partition spec to overwrite. When set,
                the Ray write runs in overwrite mode for this partition and
                overrides any builder-level partition spec.
        """
        from pypaimon.ray.write import _write_ray
        return _write_ray(self, dataset, overwrite, concurrency, ray_remote_args,
                          hash_fixed_precluster, static_partition)

    def close(self):
        return self._execution.close()

    def abort(self):
        return self._execution.abort()

    def _distributed_write_options(self, *, overwrite=False):
        return {}

    def _prepare_commit(self, commit_identifier):
        return self.table._write.prepare_write(self, commit_identifier)


class BatchTableWrite(TableWrite, sink.BatchTableWrite):
    def prepare_commit(self) -> List[sink.BatchCommitMessage]:
        return self._prepare_commit(BATCH_COMMIT_IDENTIFIER)


class StreamTableWrite(TableWrite):
    _stream = True

    def __init__(self, table, commit_user, *, restore_snapshot_id=None, _context=None):
        super().__init__(table, commit_user, restore_snapshot_id=restore_snapshot_id, _context=_context)

    def prepare_commit(self, commit_identifier) -> List[sink.BatchCommitMessage]:
        return self._prepare_commit(validate_commit_identifier(commit_identifier))
