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
from pypaimon.common.native_support import prepare_native
from pypaimon.write.commit_identifier import validate_commit_identifier
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.row_utils import validate_write_columns

if TYPE_CHECKING:
    from ray.data import Dataset


class TableWrite:
    """Public writer API backed by the selected execution implementation."""

    def __init__(self, table, commit_user, static_partition: Optional[dict] = None, *, restore_snapshot_id=None):
        initialize_write(self, table, commit_user, static_partition,
                         restore_snapshot_id=restore_snapshot_id)

    def write_arrow(self, data, bucket: Optional[int] = None):
        """Write Arrow data, optionally to a bucket assigned upstream."""
        return self._execution.write_arrow(data, bucket)

    def write_arrow_batch(self, data: pa.RecordBatch, bucket: Optional[int] = None):
        return self._execution.write_arrow_batch(data, bucket)

    def roll_before_group_if_needed(self, row_count: int):
        """Roll current files before the next logical write group if needed."""
        return self._execution.roll_before_group_if_needed(row_count)

    def write_row(self, row):
        return self._execution.write_row(row)

    def write_pandas(self, dataframe):
        return self._execution.write_pandas(dataframe)

    def with_write_type(self, write_cols: List[str]):
        write_cols = validate_write_columns(write_cols)
        self._execution.with_write_type(write_cols)
        return self

    def with_blob_consumer(self, blob_consumer: BlobConsumer):
        self._execution.with_blob_consumer(blob_consumer)
        return self

    def with_blob_uri_reader_factory(self, uri_reader_factory):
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
    ) -> None:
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
        from pypaimon.write.input_adapter import _write_ray
        return _write_ray(self, dataset, overwrite, concurrency, ray_remote_args,
                          hash_fixed_precluster, static_partition)

    def close(self):
        return self._execution.close()

    def abort(self):
        return self._execution.abort()

    def _distributed_write_options(self, *, overwrite=False):
        return {}

    def _prepare_commit(self, commit_identifier):
        if isinstance(self._execution, sink.BatchTableWrite):
            return self._execution.prepare_commit()
        return self._execution.prepare_commit(commit_identifier)


class BatchTableWrite(TableWrite, sink.BatchTableWrite):
    def __init__(self, table, commit_user, static_partition: Optional[dict] = None,
                 *, restore_snapshot_id=None):
        super().__init__(table, commit_user, static_partition,
                         restore_snapshot_id=restore_snapshot_id)

    def prepare_commit(self) -> List[CommitMessage]:
        if isinstance(self._execution, sink.BatchTableWrite):
            return self._execution.prepare_commit()
        if self._batch_committed:
            raise RuntimeError('BatchTableWrite only supports one-time committing.')
        self._batch_committed = True
        return self._prepare_commit(BATCH_COMMIT_IDENTIFIER)


class StreamTableWrite(TableWrite):

    def __init__(self, table, commit_user, *, restore_snapshot_id=None):
        initialize_write(self, table, commit_user, stream=True,
                         restore_snapshot_id=restore_snapshot_id)

    def prepare_commit(self, commit_identifier) -> List[CommitMessage]:
        return self._prepare_commit(validate_commit_identifier(commit_identifier))


def create_python_write(table, commit_user, static_partition=None, stream=False,
                        restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    if fixed_bucket:
        from pypaimon.write.postpone_batch_table_write import PostponeFixedBucketBatchTableWrite
        writer_type = PostponeFixedBucketBatchTableWrite
    else:
        writer_type = StreamTableWrite if stream else BatchTableWrite
    writer = object.__new__(writer_type)
    _initialize_python_write(writer, table, commit_user, static_partition, stream,
                             restore_snapshot_id, fixed_bucket, bucket_plan)
    return writer


def _initialize_python_write(owner, table, commit_user, static_partition, stream,
                             restore_snapshot_id, fixed_bucket, bucket_plan):
    if fixed_bucket:
        from pypaimon.execution.python.write.postpone_batch_table_write import PythonPostponeFixedBucketWrite
        execution = PythonPostponeFixedBucketWrite(owner)
        execution.initialize(table, commit_user, static_partition, bucket_plan)
    else:
        from pypaimon.execution.python.write.table_write import PythonTableWrite
        execution = PythonTableWrite(owner)
        execution.initialize(table, commit_user, static_partition,
                             restore_snapshot_id=restore_snapshot_id)
    owner.table = table
    owner.commit_user = commit_user
    owner.static_partition = static_partition
    owner._execution = execution
    if isinstance(owner, BatchTableWrite):
        owner._batch_committed = False


def new_native_write(table, commit_user, static_partition=None, stream=False, *,
                     restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    from pypaimon.execution.native.write.native_write import create_native_write
    return prepare_native('table write', create_native_write, table, commit_user, static_partition, stream,
                          restore_snapshot_id=restore_snapshot_id, fixed_bucket=fixed_bucket, bucket_plan=bucket_plan)


def initialize_write(owner, table, commit_user, static_partition=None, stream=False,
                     restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    # Direct public constructors and subclasses keep their own hooks.
    from pypaimon.read.merge_engine_support import check_sequence_field_supported
    check_sequence_field_supported(table)
    if not table.options.native_write_enabled():
        return _initialize_python_write(owner, table, commit_user, static_partition, stream,
                                        restore_snapshot_id, fixed_bucket, bucket_plan)
    owner.table = table
    owner.commit_user = commit_user
    owner.static_partition = static_partition
    owner._execution = new_native_write(table, commit_user, static_partition, stream,
                                        restore_snapshot_id=restore_snapshot_id,
                                        fixed_bucket=fixed_bucket, bucket_plan=bucket_plan)
    owner._execution._public_writer = owner
