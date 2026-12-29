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

"""Shared Arrow output adaptation, stream ownership and offset accounting."""

import os
import struct
from typing import List, Optional

import pyarrow

from pypaimon.read.constants import ROW_KIND_COLUMN
from pypaimon.utils.arrow_utils import cast_arrow, zero_column_batch

_RECORD_BATCH_READER_FROM_STREAM = getattr(pyarrow.ipc.RecordBatchReader, 'from_stream', None)


def read_row_ids(read, index, row_ids, id_column, *, blob_parallelism=None, exact=False):
    """Read the selected rows once and map their positions back to the request."""
    requested = pyarrow.array(row_ids, type=pyarrow.int64())
    data = read.to_arrow(index.select(requested, exact=exact), blob_parallelism=blob_parallelism)
    return data, index.take_indices(data.column(id_column), requested)


class _ClosableArrowBatchReader:

    def __init__(self, reader, batch_iterator):
        self._reader = reader
        self._batch_iterator = batch_iterator

    def __getattr__(self, name):
        return getattr(self._reader, name)

    def __iter__(self):
        return self

    def __next__(self):
        return self._reader.read_next_batch()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self):
        iterator, self._batch_iterator = self._batch_iterator, None
        try:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()
        finally:
            close = getattr(self._reader, "close", None)
            if close is not None:
                close()


def to_arrow_batch_reader(self, splits, blob_parallelism=None, parallelism=None, *, managed=False):
    """Keep ownership of the batch iterator when early close needs to reach the backend."""
    reader, iterator = self._new_arrow_batch_reader(splits, blob_parallelism, parallelism)
    if self._reader_type.requires_batch_iterator_cleanup(self, splits, parallelism):
        return _ClosableArrowBatchReader(reader, iterator)
    if not managed:
        return reader
    if _RECORD_BATCH_READER_FROM_STREAM is not None and hasattr(reader, "close"):
        return _RECORD_BATCH_READER_FROM_STREAM(reader)
    return _ClosableArrowBatchReader(reader, iterator)


def _add_row_kind_to_schema(schema: pyarrow.Schema, column_name=ROW_KIND_COLUMN) -> pyarrow.Schema:
    """Prepend the row-kind transport column, normally named _row_kind."""
    row_kind_field = pyarrow.field(column_name, pyarrow.string())
    return pyarrow.schema([row_kind_field] + list(schema))


def _try_to_pad_batch_by_schema(
        batch: pyarrow.RecordBatch,
        target_schema,
        allow_type_cast: bool = False):
    """Align a batch with the requested schema.

    Native batches stay strict so an outdated Rust BLOB representation
    cannot be silently converted. Python query-auth masking is allowed
    to cast internal dependency columns because masking intentionally may
    change their logical type.
    """
    if batch.schema.equals(target_schema, check_metadata=True):
        return batch
    if target_schema and batch.schema.equals(target_schema, check_metadata=False):
        # Attach the requested field metadata without projecting or casting any columns.
        return pyarrow.RecordBatch.from_arrays(batch.columns, schema=target_schema)
    if not target_schema and batch.num_rows:
        return pyarrow.Table.from_batches(
            [zero_column_batch(batch.num_rows)], schema=target_schema).to_batches()[0]

    columns = []
    num_rows = batch.num_rows
    names = batch.schema.names
    same_order = names == target_schema.names
    available_names = set(names)

    for index, field in enumerate(target_schema):
        if field.name in available_names:
            # Result projections may repeat a column. A name lookup is
            # ambiguous even when the batch already has the correct order.
            col = batch.column(index if same_order else field.name)
            if col.type != field.type:
                if not allow_type_cast:
                    raise TypeError(
                        "Batch field '%s' has type %s, expected %s" % (
                            field.name, col.type, field.type))
                col = cast_arrow(col, field.type)
        else:
            col = pyarrow.nulls(num_rows, type=field.type)
        columns.append(col)

    return pyarrow.RecordBatch.from_arrays(columns, schema=target_schema)


def close_read_source(source, primary_error=None):
    """Close a stream without replacing a failure from reading or adapting it."""
    try:
        close = getattr(source, 'close', None)
        if close is not None:
            close()
    except BaseException:
        # GeneratorExit is ordinary early cancellation, rather than a read
        # failure: an explicit close must still surface its own cleanup error.
        if primary_error is None or isinstance(primary_error, GeneratorExit):
            raise


def _arrow_stream(batches):
    if isinstance(batches, pyarrow.RecordBatchReader):
        return batches
    if _RECORD_BATCH_READER_FROM_STREAM is not None and hasattr(type(batches), "__arrow_c_stream__"):
        return _RECORD_BATCH_READER_FROM_STREAM(batches)
    return None


def _batches_to_arrow(batches, schema):
    """Both readers yield aligned batches. Retain the schema for empty streams."""
    failure = None
    try:
        reader = _arrow_stream(batches)
        if reader is not None:
            with reader:
                return reader.read_all()
        return pyarrow.Table.from_batches(batches, schema=schema)
    except BaseException as error:
        failure = error
        raise
    finally:
        close_read_source(batches, failure)


def _resolve_parallelism(self, runtime: Optional[int], num_splits: int) -> int:
    """Pick the effective parallelism and reject illegal values.

    Priority: explicit ``parallelism`` argument > ``read.parallelism``
    table option > auto. When neither the argument nor the option is set
    the read auto-scales to ``min(num_splits, CPU count)``. A value >= 1
    caps the thread pool; ``1`` forces serial reads. The validation
    message names whichever source produced the offending value.
    """
    if runtime is not None:
        value, source = runtime, "parallelism"
    elif self._read_parallelism is not None:
        value, source = self._read_parallelism, "read.parallelism"
    else:
        # os.cpu_count() may return None on exotic platforms; fall back
        # to 1. min() with num_splits avoids more workers than work.
        return max(1, min(num_splits, os.cpu_count() or 1))
    if value < 1:
        raise ValueError(f"{source} must be >= 1, got {value}")
    return value


def _resolve_blob_parallelism(runtime: Optional[int]) -> int:
    if runtime is None:
        return 1
    if runtime < 1:
        raise ValueError(f"blob_parallelism must be >= 1, got {runtime}")
    return runtime


def _cap_blob_parallelism(cls, workers: int, blob_parallelism: int) -> int:
    """Reduce per-split concurrency toward the budget, keeping at least one."""
    if blob_parallelism <= 1 or workers * blob_parallelism <= cls._MAX_TOTAL_BLOB_WORKERS:
        return blob_parallelism
    return max(1, cls._MAX_TOTAL_BLOB_WORKERS // workers)


def convert_rows_to_arrow_batch(row_tuples: List[tuple], schema: pyarrow.Schema) -> pyarrow.RecordBatch:
    columns_data = zip(*row_tuples)
    pydict = {name: list(column) for name, column in zip(schema.names, columns_data)}
    return pyarrow.RecordBatch.from_pydict(pydict, schema=schema)


_MAX_ARROW_OFFSET = (1 << 31) - 1


def _offset_bounds(array, width=4):
    offsets = array.buffers()[1]
    if offsets is None:
        return 0, 0
    value_format = "=i" if width == 4 else "=q"
    start = struct.unpack_from(
        value_format, offsets, array.offset * width)[0]
    end = struct.unpack_from(
        value_format, offsets, (array.offset + len(array)) * width)[0]
    return start, end


def _collect_offset_usage(array, path, usage):
    data_type = array.type
    if pyarrow.types.is_string(data_type) or pyarrow.types.is_binary(data_type):
        start, end = _offset_bounds(array)
        usage[path] = end - start
        return

    if pyarrow.types.is_list(data_type) or pyarrow.types.is_map(data_type):
        start, end = _offset_bounds(array)
        usage[path] = end - start
        if pyarrow.types.is_map(data_type):
            _collect_offset_usage(
                array.keys.slice(start, end - start), path + ("key",), usage)
            _collect_offset_usage(
                array.items.slice(start, end - start), path + ("item",), usage)
        else:
            _collect_offset_usage(
                array.values.slice(start, end - start), path + ("item",), usage)
        return

    if pyarrow.types.is_large_list(data_type):
        start, end = _offset_bounds(array, 8)
        _collect_offset_usage(
            array.values.slice(start, end - start), path + ("item",), usage)
        return

    if pyarrow.types.is_fixed_size_list(data_type):
        size = data_type.list_size
        start = array.offset * size
        _collect_offset_usage(
            array.values.slice(start, len(array) * size), path + ("item",), usage)
        return

    if pyarrow.types.is_struct(data_type):
        for index in range(data_type.num_fields):
            _collect_offset_usage(
                array.field(index), path + ("field", index), usage)


def _batch_offset_usage(batch):
    usage = {}
    for index in range(batch.num_columns):
        _collect_offset_usage(batch.column(index), (index,), usage)
    return usage
