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

from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.read.read_support import close_read_source
from pypaimon.execution.native import runtime
from pypaimon.execution.native.table import validate_native_blob_view
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.read_type import OutputProjection, adapter_output_paths, extract_array, output_schema
from pypaimon.read.split import Split


def native_read(read, splits, *, parallelism=1, ordered=False, blob_parallelism=None):
    """Apply the public read configuration once and stream from Rust."""
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(read.table), read.predicate, read.limit, None,
        read_type=read.read_type, include_row_kind=read.include_row_kind)
    if blob_parallelism is not None:
        builder = builder.with_blob_parallelism(blob_parallelism)
    reader = builder._new_merge_read() if vars(read).get('_for_merge') else builder.new_read()
    return reader.read_arrow(splits, parallelism=parallelism, ordered=ordered)


class NativeTableRead:
    """Adapt one configured read to Core without constructing Python readers."""

    @staticmethod
    def read_torch_rows(dataset, splits, row_ids):
        return dataset._read_selected_rows(splits, row_ids)

    @staticmethod
    def requires_batch_iterator_cleanup(read, splits, effective):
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
        validate_native_blob_view(read.table, (field.name for field in read._scan_read_type))
        from pypaimon.execution.native.read.split_adapter import native_split_from_python
        rust_splits = []
        for split in splits:
            rust_split = getattr(split, '_native_split', None)
            if rust_split is None:
                rust_split = native_split_from_python(split, ranges_use_row_ids=(
                    read.table.options.row_tracking_enabled() or read.table.options.data_evolution_enabled()))
            rust_splits.append(rust_split)
        # Python adapts the public configuration; Core owns split grouping,
        # bounded concurrency, the row quota and cancellation of every stream.
        try:
            batches = native_read(
                read, rust_splits, parallelism=parallelism, ordered=ordered, blob_parallelism=blob_parallelism)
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
                batch = self._prepare_batch(batch)
                batch = read._project_batch_to_output(batch)
                yield read._try_to_pad_batch_by_schema(batch, schema)
        except BaseException as error:
            failure = error
            raise
        finally:
            close_read_source(batches, failure)

    def _prepare_batch(self, batch):
        read = self._read
        if read.include_row_kind and 'rowkind' in batch.schema.names:
            index = batch.schema.get_field_index('rowkind')
            batch = batch.rename_columns([
                read._row_kind_column if position == index else name
                for position, name in enumerate(batch.schema.names)
            ])
        if read.nested_name_paths:
            batch = self._flatten_nested_batch(batch)
        return batch

    def _flatten_nested_batch(self, batch):
        read = self._read
        _, paths = read._reader_adapter()
        # Rust already evaluated the complete predicate and projected away
        # filter-only fields. Flatten just the user output dependencies; the
        # Python split reader retains the additional adapter inputs internally.
        outputs = adapter_output_paths(read.output_projection, read._adapter_read_type, paths)
        needed = {path[0] for _, path in outputs}
        fields_and_paths = [(field, path) for field, path in zip(read._adapter_read_type, paths)
                            if field.name in needed]
        adapter_fields = [field for field, _ in fields_and_paths]
        paths = [path for _, path in fields_and_paths]
        arrays = [extract_array(batch, path) for path in paths]
        fields = list(read_arrow_schema(adapter_fields))
        # Authorization can mask a NOT NULL field. Keep the captured source
        # nullability when flattening, including whole-parent/MAP projections.
        projected = output_schema(batch.schema, OutputProjection([
            (field.name, path) for field, path in zip(fields, paths)]))
        fields = [field.with_nullable(field.nullable or projected[i].nullable) for i, field in enumerate(fields)]
        if read.include_row_kind:
            arrays.insert(0, batch.column(read._row_kind_column))
            fields.insert(0, batch.schema.field(read._row_kind_column))
        return pyarrow.RecordBatch.from_arrays(arrays, schema=pyarrow.schema(fields))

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
