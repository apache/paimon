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

from collections.abc import Mapping
from itertools import chain
from typing import Any, Dict, Iterable, List

import pyarrow as pa

from pypaimon.schema.data_types import DataField, is_blob_file_field
from pypaimon.table.row.blob import Blob, BlobView
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.table.row.vector import Vector
from pypaimon.write.row_input import RowIdInput


def batch_callback(writer, default):
    """Keep per-batch hooks only for callers overriding write_arrow_batch."""
    callback = writer.write_arrow_batch
    return None if getattr(callback, '__func__', None) is default else callback


def validate_write_columns(write_cols):
    """Validate field selections before changing a live writer's configuration."""
    names = list(write_cols)
    if not names:
        raise ValueError('write columns must not be empty')
    seen = set()
    for name in names:
        if name in seen:
            raise ValueError("Duplicate write column '%s'" % name)
        seen.add(name)
    return names


def row_to_named_values(row: InternalRow, table_fields: List[DataField], selected=None) -> Dict[str, Any]:
    fields = getattr(row, 'fields', None)
    if fields is None:
        if len(row) != len(table_fields):
            raise ValueError(
                "Rows without field metadata must have the same arity as the "
                f"table schema: {len(row)} != {len(table_fields)}.")
        fields = table_fields
    return {field.name: row.get_field(i) for i, field in enumerate(fields)
            if selected is None or field.name in selected}


def require_columns(
        values_by_name: Dict[str, Any],
        column_names: Iterable[str],
        context: str) -> None:
    missing = [
        column_name
        for column_name in column_names
        if column_name not in values_by_name
    ]
    if missing:
        raise ValueError(
            f"{context} requires row field(s) {missing}, "
            f"but row only contains {list(values_by_name.keys())}."
        )


def inline_blob_value(value: Any, descriptor: bool, view: bool) -> Any:
    """Serialize row objects to inline references without opening payloads."""
    if descriptor and isinstance(value, Blob):
        try:
            return value.to_descriptor().serialize()
        except Exception as error:
            raise ValueError(
                "blob-descriptor-field row values must be serialized "
                "BlobDescriptor bytes or a Blob with a descriptor."
            ) from error
    if view and isinstance(value, BlobView):
        return value.view_struct.serialize()
    return value


def value_for_arrow(value: Any, field: DataField) -> Any:
    if isinstance(value, Vector):
        return value.to_list()
    if isinstance(value, Blob) or (
        is_blob_file_field(field)
        and _contains_blob_value(value)
    ):
        raise ValueError(
            "Blob values cannot be converted to Arrow without materializing "
            "the stream. Use a Row-aware blob write path."
        )
    return value


def _contains_blob_value(value: Any) -> bool:
    if isinstance(value, Blob):
        return True
    if isinstance(value, Mapping):
        return any(_contains_blob_value(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_blob_value(item) for item in value)
    return False


def normalize_row_ids(row_ids: RowIdInput):
    """Validate IDs without turning Arrow buffers into Python objects.

    Keep chunk boundaries for Arrow consumers. Only integer Arrow layouts
    have a row-ID identity; floating, Boolean and untyped NULL arrays must not
    be silently converted. Existing sequence callers retain integer coercion.
    """
    if isinstance(row_ids, (pa.Array, pa.ChunkedArray)):
        if not pa.types.is_integer(row_ids.type):
            raise TypeError('_ROW_ID input must be an integer Arrow array')
        if row_ids.null_count:
            raise ValueError('_ROW_ID value must not be null.')
        return row_ids.cast(pa.int64(), safe=True)
    values = []
    for row_id in row_ids:
        if row_id is None:
            raise ValueError('_ROW_ID value must not be null.')
        values.append(int(row_id))
    return values


def row_update_values(table, rows, row_ids_by_row, column_names):
    """Keep one named value map per source row, independent of its target count."""
    if not column_names:
        raise ValueError("column_names cannot be empty")
    if len(rows) != len(row_ids_by_row):
        raise ValueError(
            f"rows and row_ids_by_row must have the same length: {len(rows)} != {len(row_ids_by_row)}")
    selected = set(column_names)
    values = [row_to_named_values(row, table.fields, selected) for row in rows]
    for row in values:
        require_columns(row, column_names, "update_rows_columns")
    return values


def upsert_input(data, update_cols):
    """Inspect one item for dispatch and keep one-shot inputs iterable."""
    if update_cols == []:
        raise ValueError('column_names cannot be empty')
    if isinstance(data, pa.Table):
        return data, data
    if isinstance(data, (InternalRow, pa.RecordBatch, dict)):
        first, data = data, [data]
    else:
        items = iter(data)
        try:
            first = next(items)
        except StopIteration:
            raise ValueError('rows must not be empty.') from None
        if not isinstance(data, (list, tuple)):
            data = chain((first,), items)
    return first, data
