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

"""Shared Arrow schema validation for multimodal format importers."""

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.utils.arrow_utils import cast_arrow


def strict_arrow_table(
        data,
        target_schema,
        source_path,
        batch_index,
        format_name):
    """Validate one Arrow batch against the exact target table schema.

    Reject missing, extra, or reordered columns, validate nested nullability,
    and apply only Arrow safe casts before returning a ``pyarrow.Table``.
    """
    if isinstance(data, pa.RecordBatch):
        table = pa.Table.from_batches([data])
    elif isinstance(data, pa.Table):
        table = data
    else:
        raise ValueError(
            "%s transform must return Arrow data or an iterable of Arrow data."
            % format_name)

    missing = [
        name for name in target_schema.names if name not in table.column_names
    ]
    if missing:
        raise ValueError(
            "%s batch %d from %s is missing columns: %s"
            % (format_name, batch_index, source_path, missing))
    extra = [
        name for name in table.column_names if name not in target_schema.names
    ]
    if extra:
        raise ValueError(
            "%s batch %d from %s has unexpected columns: %s"
            % (format_name, batch_index, source_path, extra))
    if table.column_names != target_schema.names:
        raise ValueError(
            "%s batch %d from %s has columns in the wrong order: %s; "
            "expected %s."
            % (format_name, batch_index, source_path, table.column_names,
               target_schema.names))
    try:
        _validate_nested_nullability(table, target_schema)
        if table.schema.equals(target_schema, check_metadata=False):
            return table
        casted = cast_arrow(table, target_schema)
        _validate_nested_nullability(casted, target_schema)
        return casted
    except (ValueError, TypeError, NotImplementedError) as error:
        raise ValueError(
            "%s batch %d from %s cannot be converted to the table schema: %s"
            % (format_name, batch_index, source_path, error)) from error


def _validate_nested_nullability(table, schema):
    for field, column in zip(schema, table.columns):
        for chunk in column.chunks:
            _validate_array_nullability(chunk, field, field.name)


def _validate_array_nullability(array, field, path):
    if not field.nullable and array.null_count:
        raise ValueError(
            "non-nullable field %s contains %d null value(s)"
            % (path, array.null_count))

    target_type = field.type
    source_type = array.type
    if (pa.types.is_list(target_type)
            or pa.types.is_large_list(target_type)
            or pa.types.is_fixed_size_list(target_type)):
        if not (pa.types.is_list(source_type)
                or pa.types.is_large_list(source_type)
                or pa.types.is_fixed_size_list(source_type)):
            return
        _validate_array_nullability(
            pc.list_flatten(array),
            target_type.value_field,
            "%s.%s" % (path, target_type.value_field.name),
        )
        return

    if pa.types.is_map(target_type):
        if not pa.types.is_map(source_type):
            return
        start = array.offsets[0].as_py()
        stop = array.offsets[-1].as_py()
        length = stop - start
        offsets = pc.subtract(
            array.offsets,
            pa.scalar(start, type=array.offsets.type),
        )
        entries = pa.StructArray.from_arrays(
            [array.keys.slice(start, length),
             array.items.slice(start, length)],
            fields=[source_type.key_field, source_type.item_field],
        )
        logical_entries = pc.list_flatten(pa.ListArray.from_arrays(
            offsets,
            entries,
            mask=pc.is_null(array),
        ))
        _validate_array_nullability(
            logical_entries.field(0), target_type.key_field,
            "%s.%s" % (path, target_type.key_field.name))
        _validate_array_nullability(
            logical_entries.field(1), target_type.item_field,
            "%s.%s" % (path, target_type.item_field.name))
        return

    if pa.types.is_struct(target_type):
        if not pa.types.is_struct(source_type):
            return
        parent_valid = pc.is_valid(array) if array.null_count else None
        for index, child_field in enumerate(target_type):
            child = array.field(index)
            if parent_valid is not None:
                child = pc.filter(child, parent_valid)
            _validate_array_nullability(
                child,
                child_field,
                "%s.%s" % (path, child_field.name),
            )


def reader_from_generator(schema, batches):
    """Own a Python generator so that closing a multimodal reader releases its input."""
    if not hasattr(pa.RecordBatchReader, 'from_stream'):
        # Older PyArrow releases on Python 3.6 and 3.7 cannot import C streams.
        from pypaimon.execution.python.read.arrow_batch_reader import _ClosableArrowBatchReader
        return _ClosableArrowBatchReader.from_batches(schema, batches)
    # from_batches alone retains the generator after close(). Importing its
    # C stream makes close() release the generator even if the reader is kept.
    return pa.RecordBatchReader.from_stream(pa.RecordBatchReader.from_batches(schema, batches))
