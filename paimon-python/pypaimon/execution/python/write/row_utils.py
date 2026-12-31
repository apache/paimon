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

"""Prepare individual rows for Python file writers and bucket planning."""

import pyarrow as pa

from typing import Any, Dict, List

from pypaimon.schema.data_types import DataField, PyarrowFieldParser
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.execution.common.row_input import inline_blob_value, value_for_arrow


def row_to_named_values(row: InternalRow, table_fields: List[DataField], selected=None) -> Dict[str, Any]:
    fields = getattr(row, 'fields', None)
    if fields is None:
        if len(row) != len(table_fields):
            raise ValueError(
                "Rows without field metadata must have the same arity as the "
                f"table schema: {len(row)} != {len(table_fields)}.")
        fields = table_fields
    values = {}
    for i, field in enumerate(fields):
        if selected is not None and field.name not in selected:
            continue
        if field.name in values:
            raise ValueError(f"duplicate row field: {field.name}")
        values[field.name] = row.get_field(i)
    return values


def normalize_inline_blob_row(table, row, values, columns, descriptors, views):
    """Serialize inline references while preserving live BLOBs and the row kind."""
    inline = [name for name in columns if name in descriptors or name in views]
    if not inline:
        return row, values
    values = dict(values)
    for name in inline:
        values[name] = inline_blob_value(values[name], name in descriptors, name in views)
    return GenericRow(
        [values[name] for name in columns],
        [table.field_dict[name] for name in columns],
        row.get_row_kind(),
    ), values


def row_values_to_arrow_table(table, values, columns):
    """Build a single-row Arrow table in the selected write order."""
    fields = [table.field_dict[name] for name in columns]
    schema = PyarrowFieldParser.from_paimon_schema(fields)
    data = {field.name: [value_for_arrow(values[field.name], field)] for field in fields}
    return pa.Table.from_pydict(data, schema=schema)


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
