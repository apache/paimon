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


from pypaimon.read.read_support import close_read_source, read_row_ids
from pypaimon.execution.native import runtime
from pypaimon.execution.native.table import validate_native_blob_view
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.split import Split


def _table_reader(read, blob_parallelism=None):
    from pypaimon_rust import TableType
    # Object metadata has a fixed schema, including the required path and size.
    objects = read.table.table_type is TableType.OBJECT_TABLE
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(read.table), read.predicate, read.limit,
        [field.name for field in read.read_type] if objects else None,
        read_type=None if objects else read.read_type, include_row_kind=read.include_row_kind)
    if blob_parallelism is not None:
        builder = builder.with_blob_parallelism(blob_parallelism)
    return builder._new_merge_read() if vars(read).get('_for_merge') else builder.new_read()


def native_read(read, splits, *, parallelism=1, ordered=False, blob_parallelism=None):
    """Apply the public read configuration once and stream from Rust."""
    batches = _table_reader(read, blob_parallelism).read_arrow(splits, parallelism=parallelism, ordered=ordered)
    return project_reader(batches, read)


def project_reader(reader, read):
    if read.output_projection is None:
        return reader
    columns = read.output_projection.columns
    if all(path == [name] for name, path in columns):
        names = [name for name, _ in columns]
        return reader.project(['rowkind', *names] if read.include_row_kind else names)

    aliases = {name: path[0] if len(path) == 1 else tuple(path) for name, path in columns}
    if read.include_row_kind:
        # The leading transport field must not overwrite a user's alias.
        kind = read._row_kind_column
        while kind in aliases:
            kind = '_' + kind
        aliases = {kind: 'rowkind', **aliases}
    return reader.project(aliases)


class NativeTableRead:
    """Adapt one configured read to Core without constructing Python readers."""

    @staticmethod
    def shuffle_batches(batches, buffer_size, seed, *, batch_size=None):
        from pypaimon_rust.data import shuffle_batches
        return shuffle_batches(batches, buffer_size, seed, batch_size=batch_size)

    @staticmethod
    def shuffle_rows(rows, buffer_size, seed):
        from pypaimon_rust.data import shuffle_rows
        return shuffle_rows(rows, buffer_size, seed)

    @staticmethod
    def plan_input(plan):
        from pypaimon.execution.native.read.plan import captured_plan
        captured = captured_plan(plan)
        return captured if captured is not None else plan.splits()

    @staticmethod
    def supports_row_id_projection(read):
        return True

    @staticmethod
    def preload_torch_descriptors(dataset, max_bytes):
        from pypaimon.read.plan import Plan
        from pypaimon.read.split import DataSplit
        from pypaimon.schema.data_types import is_blob_type

        read = dataset.table_read
        projection = read.output_projection
        if projection and (projection.named or projection.columns != [(f.name, [f.name]) for f in read.read_type]):
            raise ValueError("cache_blob_descriptors requires a flat projection")
        if not isinstance(dataset.splits, Plan) and any(not isinstance(s, DataSplit) for s in dataset.splits):
            raise ValueError("cache_blob_descriptors requires unrestricted splits")
        data = dataset._row_id_index.preload_blob_descriptors(_table_reader(read), max_bytes)
        name = next(field.name for field in read.read_type if is_blob_type(field.type))
        return data.combine_chunks(), name, data.nbytes

    @staticmethod
    def read_cached_blobs(dataset, refs):
        limit = min(dataset.table_read._MAX_TOTAL_BLOB_WORKERS, dataset._blob_parallelism or 1)
        return dataset.table_read.table._native_table().file_io().read_blobs(refs, parallelism=limit)

    @staticmethod
    def read_torch_rows(dataset, row_ids):
        batch, take = read_row_ids(dataset._row_id_read, dataset._row_id_index, row_ids, -1,
                                   blob_parallelism=dataset._blob_parallelism, exact=True)
        return batch.remove_column(batch.num_columns - 1).take(take).to_pylist()

    @staticmethod
    def requires_batch_iterator_cleanup(read, splits, parallelism):
        # A serial Rust stream also needs to be closed when iteration stops early.
        return True

    def __init__(self, read):
        self._read = read

    def _materialize(self, splits, parallelism=None, blob_parallelism=None):
        from pypaimon.read.read_support import _batches_to_arrow
        schema, batches = self.arrow_batches(splits, parallelism, blob_parallelism, ordered=True)
        return _batches_to_arrow(batches, schema)

    def arrow_batches(self, splits, parallelism=None, blob_parallelism=None, ordered=False):
        reader = self.read_batches(splits, parallelism=parallelism, blob_parallelism=blob_parallelism,
                                   ordered=ordered)
        schema = reader.schema
        if self._read.include_row_kind and schema.names[0] != self._read._row_kind_column:
            # Row kind is positional, even when a projection repeats field names.
            reader.rename_columns([self._read._row_kind_column, *schema.names[1:]])
            schema = reader.schema
        return schema, reader

    def read_batches(
            self,
            splits: List[Split],
            parallelism: Optional[int] = None,
            blob_parallelism=1,
            ordered: bool = False):
        """Read batches using the selected Rust table."""
        read = self._read
        import os
        read._resolve_blob_parallelism(blob_parallelism)
        effective = read._resolve_parallelism(parallelism, len(splits))
        # Core sizes its worker pool by independent file groups, not just split count.
        parallelism = (os.cpu_count() or 1) if parallelism is None and read._read_parallelism is None else effective
        from pypaimon.read.push_down_utils import predicate_field_names
        names = {field.name for field in read.read_type}
        if read.predicate is not None:
            names.update(predicate_field_names(read.predicate))
        validate_native_blob_view(read.table, names)
        from pypaimon_rust import Plan
        if not isinstance(splits, Plan):
            from pypaimon.execution.native.read.split_adapter import read_split
            use_ids = read.table.options.row_tracking_enabled() or read.table.options.data_evolution_enabled()
            splits = [read_split(split, use_ids) for split in splits]
        # Python adapts the public configuration; Core owns split grouping,
        # bounded concurrency, the row quota and cancellation of every stream.
        try:
            return native_read(
                read, splits, parallelism=parallelism,
                ordered=ordered, blob_parallelism=blob_parallelism)
        except Exception as error:
            runtime._raise_if_native_fork_safety_error(error)
            raise

    def read_rows(self, splits):
        read = self._read
        from copy import copy
        from pypaimon.execution.native.read.row_iterator import native_rows
        from pypaimon.read.read_type import output_fields

        # InternalRow carries row kind separately from projected fields.
        read = copy(read)
        read.include_row_kind = True
        read._row_kind_column = 'rowkind'
        fields = output_fields(read.read_type, read.output_projection)
        if not splits:
            return iter(())
        batches = NativeTableRead(read).read_batches(splits, parallelism=1, ordered=True)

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
