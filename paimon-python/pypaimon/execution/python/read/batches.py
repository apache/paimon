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

"""Python reader schema adaptation and Arrow batch sizing."""

import struct
from typing import Iterator, List, Optional

import pyarrow

from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.execution.python.utils.arrow_utils import zero_column_batch


def _try_to_pad_batch_by_schema(
        batch: pyarrow.RecordBatch,
        target_schema,
        allow_type_cast: bool = False):
    """Align a batch, allowing casts only for internal query masking dependencies."""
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


def _concat_record_batches(batches: List[pyarrow.RecordBatch]) -> pyarrow.RecordBatch:
    if len(batches) == 1:
        return batches[0]
    if not batches[0].num_columns:
        return zero_column_batch(sum(batch.num_rows for batch in batches), batches[0].schema.metadata)
    return pyarrow.RecordBatch.from_arrays(
        [
            pyarrow.concat_arrays([batch.column(i) for batch in batches])
            for i in range(batches[0].num_columns)
        ],
        schema=batches[0].schema,
    )


def _sized_record_batches(
    batches: Iterator[pyarrow.RecordBatch],
    batch_size: Optional[int],
) -> Iterator[pyarrow.RecordBatch]:
    if batch_size is None:
        yield from batches
        return

    pending: List[pyarrow.RecordBatch] = []
    pending_rows = 0
    offset_usage = {}
    for batch in batches:
        offset = 0
        while offset < batch.num_rows:
            take = min(batch_size - pending_rows, batch.num_rows - offset)
            piece = batch.slice(offset, take)
            piece_usage = _batch_offset_usage(piece)
            if pending and any(
                offset_usage.get(path, 0) + value > _MAX_ARROW_OFFSET
                for path, value in piece_usage.items()
            ):
                yield _concat_record_batches(pending)
                pending = []
                pending_rows = 0
                offset_usage = {}
                continue

            pending.append(piece)
            pending_rows += take
            offset += take
            for path, value in piece_usage.items():
                offset_usage[path] = offset_usage.get(path, 0) + value
            if pending_rows == batch_size or any(
                value >= _MAX_ARROW_OFFSET for value in offset_usage.values()
            ):
                yield _concat_record_batches(pending)
                pending = []
                pending_rows = 0
                offset_usage = {}

    if pending:
        yield _concat_record_batches(pending)
