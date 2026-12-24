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

"""Writer backend selection and lifecycle, outside either execution backend."""

from typing import List

import pyarrow as pa

from pypaimon.table import sink
from pypaimon.write.commit_identifier import validate_commit_identifier
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.commit_message import CommitMessage


class NativeTableWrite:
    """Keep one writer and configure supported capabilities before mutation."""

    def __new__(cls, *args, **kwargs):
        if cls is NativeTableWrite:
            stream = kwargs.get('stream', args[3] if len(args) > 3 else False)
            cls = NativeStreamTableWrite if stream else NativeBatchTableWrite
        return object.__new__(cls)

    def __init__(self, table, commit_user, static_partition, stream, native_writer,
                 restore_snapshot_id=None):
        from pypaimon.execution.native.write.native_write import NativeTableWrite as NativeWrite

        self._initialize(NativeWrite(table, commit_user, static_partition, stream,
                                     native_writer, restore_snapshot_id))

    def _initialize(self, execution):
        self._execution = execution
        self.table = execution.table
        self.commit_user = execution.commit_user
        self.static_partition = execution.static_partition
        self.stream = execution.stream
        self._public_writer = self

    @classmethod
    def from_native(cls, native):
        from pypaimon.execution.native.write.native_write import (
            NativePostponeFixedBucketTableWrite as NativePostponeWrite,
        )

        if isinstance(native, NativePostponeWrite):
            selected = NativePostponeFixedBucketTableWrite
        else:
            selected = NativeStreamTableWrite if native.stream else NativeBatchTableWrite
        result = object.__new__(selected)
        result._initialize(native)
        return result

    @property
    def _native_writer(self):
        return self._execution._native_writer

    @_native_writer.setter
    def _native_writer(self, writer):
        self._execution._native_writer = writer

    @property
    def _written(self):
        return self._execution._written

    def with_write_type(self, write_cols):
        self._execution.with_write_type(write_cols)
        return self

    def with_blob_consumer(self, blob_consumer):
        self._execution.with_blob_consumer(blob_consumer)
        return self

    def with_blob_uri_reader_factory(self, uri_reader_factory):
        self._execution.with_blob_uri_reader_factory(uri_reader_factory)
        return self

    def write_arrow(self, data, bucket=None):
        data = self._execution._prepare_native_arrow_data(data)
        if isinstance(data, pa.RecordBatch):
            return self._public_writer.write_arrow_batch(data, bucket)
        for batch in data.to_batches():
            self._public_writer.write_arrow_batch(batch, bucket)

    def write_arrow_batch(self, data, bucket=None):
        return self._execution.write_arrow_batch(data, bucket)

    def write_pandas(self, dataframe):
        from pypaimon.write.input_adapter import _pandas_write_batch

        return self._public_writer.write_arrow_batch(_pandas_write_batch(
            self.table, dataframe, self._execution._schema, self._execution._table_schema))

    def write_row(self, row):
        return self._execution.write_row(row)

    def write_ray(self, dataset, overwrite=False, concurrency=None, ray_remote_args=None,
                  hash_fixed_precluster='auto', static_partition=None):
        from pypaimon.write.input_adapter import _write_ray

        _write_ray(self, dataset, overwrite, concurrency, ray_remote_args,
                   hash_fixed_precluster, static_partition)

    def _distributed_write_options(self, *, overwrite=False):
        return {}

    def roll_before_group_if_needed(self, row_count):
        return self._execution.roll_before_group_if_needed(row_count)

    def close(self):
        return self._execution.close()

    def abort(self):
        return self._execution.abort()


class NativeBatchTableWrite(NativeTableWrite, sink.BatchTableWrite):
    """Batch facade with the same zero-argument prepare boundary as Python."""

    def prepare_commit(self) -> List[CommitMessage]:
        if self._execution._batch_committed:
            raise RuntimeError('BatchTableWrite only supports one-time committing.')
        return self._execution.prepare_commit(BATCH_COMMIT_IDENTIFIER)


class NativeStreamTableWrite(NativeTableWrite):
    """Stream facade requiring an explicit signed commit identifier."""

    def prepare_commit(self, commit_identifier) -> List[CommitMessage]:
        commit_identifier = validate_commit_identifier(commit_identifier)
        return self._execution.prepare_commit(commit_identifier)


class NativePostponeFixedBucketTableWrite(NativeBatchTableWrite):
    """Share postpone planning without coupling either backend to the other."""

    def __init__(self, table, commit_user, static_partition, bucket_plan, native_writer):
        from pypaimon.execution.native.write.native_write import (
            NativePostponeFixedBucketTableWrite as NativePostponeWrite,
        )

        self._initialize(NativePostponeWrite(
            table, commit_user, static_partition, bucket_plan, native_writer))

    def _distributed_write_options(self, *, overwrite=False):
        from pypaimon.write.input_adapter import postpone_distributed_write_options

        return postpone_distributed_write_options(self.table, self._execution._bucket_plan, overwrite)
