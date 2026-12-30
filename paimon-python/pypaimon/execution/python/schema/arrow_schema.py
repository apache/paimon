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

"""Physical Arrow layouts and batch conversion for Python file writers."""

import pyarrow as pa

from pypaimon.schema.arrow_schema import _normalize_string_type
from pypaimon.utils.arrow_utils import cast_arrow


def parquet_storage_schema(schema):
    """Represent vectors as variable-size lists while preserving Arrow metadata.

    Paimon carries vector dimensions in its table schema. PyArrow cannot
    reliably restore nullable fixed-size lists from Parquet's Arrow metadata.
    """
    def physical_type(data_type):
        if pa.types.is_struct(data_type):
            return pa.struct([field.with_type(physical_type(field.type)) for field in data_type])
        if (pa.types.is_list(data_type) or pa.types.is_large_list(data_type)
                or pa.types.is_fixed_size_list(data_type)):
            field = data_type.value_field.with_type(physical_type(data_type.value_type))
            return pa.large_list(field) if pa.types.is_large_list(data_type) else pa.list_(field)
        if pa.types.is_map(data_type):
            sorted_keys = data_type == pa.map_(data_type.key_field, data_type.item_field, keys_sorted=True)
            return pa.map_(
                data_type.key_field.with_type(physical_type(data_type.key_type)),
                data_type.item_field.with_type(physical_type(data_type.item_type)),
                keys_sorted=sorted_keys)
        return data_type

    return pa.schema([field.with_type(physical_type(field.type)) for field in schema],
                     metadata=schema.metadata)


def normalize_arrow_strings(data):
    """Safely normalize large_string input before routing or buffering rows.

    Only STRING layouts change. Keep all other types, names, nullability and
    metadata. Conversion limits and nested cast support belong to PyArrow;
    unsupported inputs fail before reaching a data writer.
    """
    schema = pa.schema([
        field.with_type(_normalize_string_type(field.type)) for field in data.schema
    ], metadata=data.schema.metadata)
    if data.schema.equals(schema, check_metadata=False):
        return data
    try:
        if isinstance(data, pa.RecordBatch):
            # RecordBatch.cast is unavailable in Arrow 6/12. Casting through
            # Table produces one chunk per column, or no chunks for empty input.
            table = cast_arrow(pa.Table.from_batches([data]), schema)
            arrays = [column.chunk(0) if column.num_chunks else pa.array([], type=field.type)
                      for column, field in zip(table.columns, schema)]
            return pa.RecordBatch.from_arrays(arrays, schema=schema)
        return cast_arrow(data, schema)
    except (ValueError, TypeError, NotImplementedError) as error:
        raise ValueError(
            "Cannot convert large_string input to string with PyArrow %s: %s"
            % (pa.__version__, error)) from error


def project_arrow_batch(data, column_names):
    """Project batch fields in order while retaining field/schema metadata."""
    indices = [data.schema.get_field_index(name) for name in column_names]
    missing = [name for name, index in zip(column_names, indices) if index < 0]
    if missing:
        raise KeyError('Columns not found in record batch: %s' % missing)
    if not indices:
        # With no child arrays, from_arrays cannot infer the batch row count.
        rows = pa.StructArray.from_buffers(pa.struct([]), data.num_rows, [None])
        return pa.RecordBatch.from_struct_array(rows).replace_schema_metadata(data.schema.metadata)
    schema = pa.schema([data.schema.field(index) for index in indices], metadata=data.schema.metadata)
    return pa.RecordBatch.from_arrays([data.column(index) for index in indices], schema=schema)
