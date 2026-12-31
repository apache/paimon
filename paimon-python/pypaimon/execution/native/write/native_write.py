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

"""Optional Rust data writer behind PyPaimon's batch and stream builders."""

from functools import cached_property
from typing import List

import pyarrow as pa

from pypaimon.table import sink
from pypaimon.schema.data_types import is_blob_file_field
from pypaimon.snapshot.snapshot import validate_commit_identifier
from pypaimon.execution.common.write import DistributedWrite


def create_native_write(table, context, bucket_plan=None):
    """Wrap one writer from the configured Rust builder."""
    if context.fixed_bucket:
        return NativePostponeFixedBucketTableWrite(
            table, context.user, context.overwrite, bucket_plan, context.builder.new_write(bucket_plan=bucket_plan))
    writer = NativeStreamTableWrite if context.stream else NativeBatchTableWrite
    return writer(table, context.user, context.overwrite, context.builder.new_write())


class NativeTableWrite(DistributedWrite):
    """Adapt Python inputs and commit messages to one Rust writer."""

    def __init__(self, table, commit_user, static_partition, native_writer):
        self.table = table
        self.commit_user = commit_user
        self.static_partition = static_partition
        self._native_writer = native_writer
        self._blob_rows = None
        self._blob_fields = [field.name for field in table.table_schema.fields if is_blob_file_field(field)]
        if self._blob_fields:
            from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
            self._blob_rows = NativeBlobRows(table.file_io)
            self._native_writer.with_blob_uri_reader_factory(self._blob_rows)

    def with_write_type(self, write_cols):
        self._native_writer.with_write_type(list(write_cols))
        self.__dict__.pop('_input_schema', None)
        return self

    def with_blob_consumer(self, blob_consumer):
        if blob_consumer is None:
            self._native_writer.with_blob_consumer(None)
            return self
        if not callable(blob_consumer):
            raise TypeError('blob_consumer must be callable')
        from pypaimon.table.row.blob import BlobDescriptor

        def consume(field_name, encoded):
            descriptor = None if encoded is None else BlobDescriptor.deserialize(encoded)
            return blob_consumer(field_name, descriptor)

        self._native_writer.with_blob_consumer(consume)
        return self

    def with_blob_uri_reader_factory(self, uri_reader_factory):
        if uri_reader_factory is not None and not callable(getattr(uri_reader_factory, 'create', None)):
            raise TypeError('URI reader factory must provide callable create')
        if self._blob_rows is not None:
            # Only core knows whether RowKind filtering accepted any rows or a
            # postpone writer buffered data. Validate before changing the live
            # bridge's fallback, including when clearing the application factory.
            self._native_writer.with_blob_uri_reader_factory(self._blob_rows)
            self._blob_rows.fallback = uri_reader_factory
        else:
            self._native_writer.with_blob_uri_reader_factory(uri_reader_factory)
        return self

    def write_arrow(self, data, bucket=None):
        return self._native_writer.write_arrow(data, bucket)

    def write_arrow_batch(self, data, bucket=None):
        self._native_writer.write_arrow(data, bucket)

    @cached_property
    def _input_schema(self):
        return self._native_writer.input_schema()

    def write_pandas(self, dataframe):
        self.write_arrow_batch(pa.RecordBatch.from_pandas(dataframe, schema=self._input_schema))

    def roll_before_group_if_needed(self, row_count):
        if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count <= 0:
            raise ValueError('Group row count must be a positive integer.')
        # Core detects payload changes across Arrow batches and rolls at the
        # actual video boundary, independently of a caller's group estimates.

    def _encode_blobs(self, values):
        for name in self._blob_fields:
            if values.get(name) is not None:
                values[name] = self._blob_rows.column(self.table, name, values[name])

    def write_row(self, row):
        if self._blob_rows is None:
            return self._native_writer.write_internal_row(row)
        pending = len(self._blob_rows.readers)
        try:
            self._native_writer.write_internal_row(row, blob_encoder=self._encode_blobs)
        except BaseException:
            # Validation may reject this row after encoding its descriptors.
            # Keep sources belonging to previously buffered rows.
            while len(self._blob_rows.readers) > pending:
                self._blob_rows.readers.popitem()
            raise
        finally:
            # The writer may still need unconsumed sources for automatic
            # bucket planning. Release each source when Rust actually reads it.
            self._blob_rows.release_consumed()

    def close(self):
        if self._native_writer is not None:
            self._native_writer.close()
            self._native_writer = None
        if self._blob_rows is not None:
            self._blob_rows.clear()

    def abort(self):
        # Rust cleans only files still owned by its writer. Prepared commit
        # messages must survive failures whose publication outcome is unknown.
        self.close()


class NativeBatchTableWrite(NativeTableWrite, sink.BatchTableWrite):
    def prepare_commit(self) -> List[sink.BatchCommitMessage]:
        try:
            messages = self._native_writer.prepare_commit()
        finally:
            if self._blob_rows is not None:
                self._blob_rows.clear()
        from pypaimon_rust import TableType
        if self.table.table_type is TableType.FORMAT_TABLE:
            from pypaimon.execution.native.file_table import format_messages
            return format_messages(messages)
        return messages


class NativeStreamTableWrite(NativeTableWrite):
    def prepare_commit(self, commit_identifier) -> List[sink.BatchCommitMessage]:
        return self._native_writer.prepare_commit(True, validate_commit_identifier(commit_identifier))


class NativePostponeFixedBucketTableWrite(NativeBatchTableWrite):
    """Fixed-bucket batches retain the standard native ownership contract.

    The Rust planner resolves bucket counts and passes its Arrow plan to
    the router and each worker through Ray.
    """

    def __init__(self, table, commit_user, static_partition, bucket_plan, native_writer):
        super().__init__(table, commit_user, static_partition, native_writer)
        self._bucket_plan = bucket_plan

    def _distributed_write_options(self, *, overwrite=False):
        planner = self.table._write.create_postpone_bucket_planner(
            self.table, self._bucket_plan, overwrite=overwrite)
        return {'postpone_bucket_planner': planner}
