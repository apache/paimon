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

import pyarrow

from pypaimon.read.read_support import close_read_source
from pypaimon.execution.native import runtime
from pypaimon.execution.native.table import validate_native_blob_view
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.split import Split


def _table_reader(read, blob_parallelism=None):
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(read.table), read.predicate, read.limit, None,
        read_type=read.read_type, include_row_kind=read.include_row_kind)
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
    def plan_input(plan):
        from pypaimon.execution.native.read.plan import captured_plan
        return captured_plan(plan)

    @staticmethod
    def supports_row_id_projection(read):
        return True

    @staticmethod
    def preload_torch_descriptors(dataset, max_bytes):
        from pypaimon.read.split import DataSplit
        from pypaimon.schema.data_types import is_blob_type

        read = dataset.table_read
        projection = read.output_projection
        if projection and (projection.named or projection.columns != [(f.name, [f.name]) for f in read.read_type]):
            raise ValueError("cache_blob_descriptors requires a flat projection")
        if any(not isinstance(split, DataSplit) for split in dataset.splits):
            raise ValueError("cache_blob_descriptors requires unrestricted splits")
        data = dataset._row_id_index.preload_blob_descriptors(_table_reader(read), max_bytes)
        name = next(field.name for field in read.read_type if is_blob_type(field.type))
        return data.combine_chunks(), name, data.nbytes

    @staticmethod
    def read_cached_blobs(dataset, refs):
        ranges = [None if ref is None else (ref['file'], ref['offset'], ref['length']) for ref in refs]
        limit = min(dataset.table_read._MAX_TOTAL_BLOB_WORKERS, dataset._blob_parallelism or 1)
        return dataset.table_read.table.file_io.read_ranges_coalesced(ranges, limit)

    @staticmethod
    def read_torch_rows(dataset, row_ids):
        from pypaimon.read.read_type import OutputProjection
        from pypaimon.read.table_read import TableRead
        from pypaimon.table.special_fields import SpecialFields

        read = dataset.table_read
        index = dataset._row_id_index
        fields = list(read.read_type)
        names = [field.name for field in fields]
        row_id = SpecialFields.ROW_ID
        if row_id.name not in names:
            fields.append(row_id)
        columns = ([(name, [name]) for name in names] if read.output_projection is None
                   else list(read.output_projection.columns))
        # Keep the physical ID separate even if a projection aliases another field to _ROW_ID.
        hidden = row_id.name
        aliases = {name for name, _ in columns}
        while hidden in aliases:
            hidden = '_' + hidden
        columns.append((hidden, [row_id.name]))
        selected = TableRead(read.table, read.predicate, fields, include_row_kind=read.include_row_kind,
                             output_projection=OutputProjection(columns, named=True))
        batch = selected.to_arrow(index.select(row_ids), blob_parallelism=dataset._blob_parallelism)
        positions = index.take_indices(batch.column(-1), row_ids)
        return batch.remove_column(batch.num_columns - 1).take(positions).to_pylist()

    @staticmethod
    def requires_batch_iterator_cleanup(read, splits, parallelism):
        # A serial Rust stream also needs to be closed when iteration stops early.
        return True

    def __init__(self, read):
        self._read = read

    def _materialize(self, splits, schema, parallelism=None, blob_parallelism=None):
        from pypaimon.read.read_support import _batches_to_arrow
        return _batches_to_arrow(self.read_batches(
            splits, schema, parallelism, blob_parallelism, ordered=True), schema)

    def read_batches(
            self,
            splits: List[Split],
            schema: pyarrow.Schema,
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
        if not splits:
            return []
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
            batches = native_read(
                read, splits, parallelism=parallelism,
                ordered=ordered, blob_parallelism=blob_parallelism)
        except Exception as error:
            runtime._raise_if_native_fork_safety_error(error)
            raise
        return self.convert_batches(batches, schema)

    def convert_batches(self, batches, schema):
        read = self._read
        failure = None
        try:
            for batch in batches:
                if batch.num_rows == 0:
                    continue
                if read.include_row_kind and batch.schema.field(0).name != read._row_kind_column:
                    batch = batch.rename_columns([read._row_kind_column, *batch.schema.names[1:]])
                yield read._try_to_pad_batch_by_schema(batch, schema)
        except BaseException as error:
            failure = error
            raise
        finally:
            close_read_source(batches, failure)

    def read_rows(self, splits):
        read = self._read
        from copy import copy
        from pypaimon.execution.native.read.row_iterator import native_rows
        from pypaimon.read.read_type import output_fields

        # InternalRow carries row kind separately from projected fields.
        read = copy(read)
        read.include_row_kind = True
        read._row_kind_column = 'rowkind'
        schema = read._add_row_kind_to_schema(read._output_arrow_schema(splits), read._row_kind_column)
        fields = output_fields(read.read_type, read.output_projection)
        batches = NativeTableRead(read).read_batches(splits, schema, parallelism=1, ordered=True)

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
