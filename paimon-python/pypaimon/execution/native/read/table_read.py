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

"""Native reads and adaptation to the public Arrow and row contracts."""

from typing import List, Optional

import pyarrow as pa

from pypaimon.common.read_projection import ROW_KIND_COLUMN
from pypaimon.common.read_support import MAX_TOTAL_BLOB_WORKERS, _resolve_blob_parallelism, close_read_source
from pypaimon.execution.native import runtime
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.table.source.plan import SplitPlan
from pypaimon.table.source.split import PlannedSplit
from pypaimon.execution.native.schema import arrow_schema
from pypaimon.schema.data_types import AtomicType


def read_builder(read, *, internal_rows=False):
    from pypaimon_rust import TableType
    # Object metadata has a fixed schema, including the required path and size.
    objects = read.table.table_type is TableType.OBJECT_TABLE
    # Missing columns and casts can produce NULL even for required fields.
    # Nested fields also need the runtime projection to widen their children.
    read_type = read.read_type
    if objects or (read_type is read.table.fields and
                   all(isinstance(f.type, AtomicType) and f.type.nullable for f in read_type)):
        read_type = None
    return native_builder._configure_native_read_builder(
        native_builder._native_read_builder(read.table, update_read=read.update_read), read.predicate, read.limit,
        [field.name for field in read.read_type] if objects else None,
        read_type=read_type,
        include_row_kind=internal_rows or read.include_row_kind)


def _table_reader(read, blob_parallelism=None, *, internal_rows=False):
    builder = read_builder(read, internal_rows=internal_rows)
    if blob_parallelism is not None:
        builder = builder.with_blob_parallelism(blob_parallelism)
    return builder.new_read()


def native_read(read, splits, *, parallelism=1, ordered=False, blob_parallelism=None, internal_rows=False):
    """Apply the public read configuration once and stream from Rust."""
    from pypaimon.execution.native.read.split_adapter import read_splits

    reader = _table_reader(read, blob_parallelism, internal_rows=internal_rows)
    batches = reader.read_arrow(read_splits(read.table, splits), parallelism=parallelism, ordered=ordered)
    return project_reader(batches, read, internal_rows=internal_rows)


def output_projection(read, *, internal_rows=False):
    if read.output_projection is None:
        return None
    include_row_kind = internal_rows or read.include_row_kind
    columns = read.output_projection.columns
    if all(path == [name] for name, path in columns):
        names = [name for name, _ in columns]
        return ['rowkind', *names] if include_row_kind else names

    aliases = {name: path[0] if len(path) == 1 else tuple(path) for name, path in columns}
    if include_row_kind:
        # The leading transport field must not overwrite a user's alias.
        kind = 'rowkind' if internal_rows else ROW_KIND_COLUMN
        while kind in aliases:
            kind = '_' + kind
        aliases = {kind: 'rowkind', **aliases}
    return aliases


def project_reader(reader, read, *, internal_rows=False):
    projection = output_projection(read, internal_rows=internal_rows)
    return reader if projection is None else reader.project(projection)


def arrow_reader(reader, read):
    if read.include_row_kind:
        # Row kind is positional, even when a projection repeats field names.
        names = reader.schema.names
        if names[0] != ROW_KIND_COLUMN:
            reader.rename_columns([ROW_KIND_COLUMN, *names[1:]])
    return pa.RecordBatchReader.from_stream(reader)


class NativeTableRead:
    """Adapt one configured read to Core without constructing Python readers."""

    @staticmethod
    def rebatch(batches, batch_size):
        from pypaimon_rust.data import rebatch
        return rebatch(batches, batch_size)

    @staticmethod
    def shuffle_batches(batches, buffer_size, seed, *, batch_size=None):
        from pypaimon_rust.data import shuffle_batches
        return shuffle_batches(batches, buffer_size, seed, batch_size=batch_size)

    @staticmethod
    def shuffle_rows(rows, buffer_size, seed):
        from pypaimon_rust.data import shuffle_rows
        return shuffle_rows(rows, buffer_size, seed)

    @staticmethod
    def lookup_index(read, splits):
        from pypaimon_rust import RowIdReadIndex
        from pypaimon.execution.native.read.split_adapter import read_splits
        return RowIdReadIndex.for_lookup(read_splits(read.table, splits))

    @staticmethod
    def preload_torch_descriptors(dataset, max_bytes):
        from pypaimon_rust import Plan
        from pypaimon.table.source.split import DataSplit, is_native_split
        from pypaimon.schema.data_types import is_blob_type

        read = dataset.table_read
        projection = read.output_projection
        if projection and (projection.named or projection.columns != [(f.name, [f.name]) for f in read.read_type]):
            raise ValueError("cache_blob_descriptors requires a flat projection")
        if not isinstance(dataset.splits, Plan) and any(
                (s.row_ranges() is not None or s.auth_result() is not None)
                if is_native_split(s) else not isinstance(s, DataSplit) for s in dataset.splits):
            raise ValueError("cache_blob_descriptors requires unrestricted splits")
        data = _table_reader(read).preload_blob_descriptors(dataset._row_id_index, max_bytes)
        name = next(field.name for field in read.read_type if is_blob_type(field.type))
        return data.combine_chunks(), name, data.nbytes

    @staticmethod
    def read_cached_blobs(dataset, refs):
        limit = min(MAX_TOTAL_BLOB_WORKERS, dataset._blob_parallelism or 1)
        return dataset.table_read.table._native_table().file_io().read_blobs(refs, parallelism=limit)

    def read_row_ids(self, index, row_ids, *, blob_parallelism=None):
        read = self.request
        reader = _table_reader(read, blob_parallelism).read_row_ids(index, pa.array(row_ids, type=pa.int64()))
        with arrow_reader(project_reader(reader, read), read) as batches:
            return batches.read_all()

    @staticmethod
    def read_torch_rows(dataset, row_ids):
        batch = dataset._row_id_read._execution.read_row_ids(
            dataset._row_id_index, row_ids, blob_parallelism=dataset._blob_parallelism)
        return batch.remove_column(batch.num_columns - 1).to_pylist()

    def __init__(self, read):
        self.request = read

    def _materialize(self, splits, parallelism=None, blob_parallelism=None):
        with self._arrow_reader(splits, parallelism, blob_parallelism, ordered=True) as reader:
            return reader.read_all()

    def to_arrow_batch_reader(self, splits, parallelism=None, blob_parallelism=None):
        return self._arrow_reader(splits, parallelism, blob_parallelism, ordered=False)

    managed_arrow_batch_reader = to_arrow_batch_reader

    def _arrow_reader(self, splits, parallelism, blob_parallelism, *, ordered):
        reader = self.read_batches(splits, parallelism=parallelism, blob_parallelism=blob_parallelism,
                                   ordered=ordered)
        return arrow_reader(reader, self.request)

    def read_batches(
            self,
            splits: List[PlannedSplit],
            parallelism: Optional[int] = None,
            blob_parallelism=1,
            ordered: bool = False, *, internal_rows=False):
        """Read batches using the selected Rust table."""
        read = self.request
        _resolve_blob_parallelism(blob_parallelism)
        if parallelism is not None and parallelism < 1:
            raise ValueError(f"parallelism must be >= 1, got: {parallelism}")
        # Python adapts the public configuration; Core owns split grouping,
        # bounded concurrency, the row quota and cancellation of every stream.
        try:
            return native_read(
                read, splits, parallelism=parallelism,
                ordered=ordered, blob_parallelism=blob_parallelism, internal_rows=internal_rows)
        except Exception as error:
            runtime.propagate_fork_safety_error(error)
            raise

    def read_rows(self, splits):
        return self.prefetch_rows(splits, 1)

    def prefetch_rows(self, splits, parallelism):
        read = self.request
        from pypaimon.execution.native.read.row_iterator import native_rows
        from pypaimon.common.read_projection import output_fields

        fields = output_fields(read.read_type, read.output_projection)
        if not splits or (isinstance(splits, SplitPlan) and not splits.splits()):
            return iter(())
        # InternalRow carries row kind separately from projected fields.
        batches = self.read_batches(splits, parallelism=parallelism, ordered=True, internal_rows=True)

        def rows():
            failure = None
            try:
                yield from native_rows(batches, read.table, fields)
            except BaseException as error:
                failure = error
                raise
            finally:
                close_read_source(batches, failure)

        return rows()

    def schema_for_read(self, fields):
        from pypaimon_rust import TableType
        return arrow_schema(fields, runtime=self.request.table.table_type is not TableType.OBJECT_TABLE)

    def configure_lance_export(self, columns, validate):
        # Core never expands legacy video descriptors in ordinary BLOB columns.
        pass
