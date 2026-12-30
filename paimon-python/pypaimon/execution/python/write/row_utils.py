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

"""Convert Python row values for the file-store writer."""

from typing import Any, Dict, Iterable, List

import pyarrow as pa

from pypaimon.schema.data_types import DataField, PyarrowFieldParser
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.write.row_utils import inline_blob_value, value_for_arrow


def normalize_inline_blob_row(
        row: InternalRow,
        values_by_name: Dict[str, Any],
        field_dict: Dict[str, DataField],
        column_names: List[str],
        descriptor_fields: Iterable[str],
        view_fields: Iterable[str]):
    """Normalize inline BLOB reference fields in a row and value map to bytes."""
    descriptor_set = set(descriptor_fields)
    view_set = set(view_fields)
    inline_columns = [
        name for name in column_names
        if name in descriptor_set or name in view_set
    ]
    if not inline_columns:
        return row, values_by_name
    values_by_name = dict(values_by_name)
    for name in inline_columns:
        values_by_name[name] = inline_blob_value(
            values_by_name[name],
            name in descriptor_set,
            name in view_set,
        )
    from pypaimon.table.row.generic_row import GenericRow
    row = GenericRow(
        [values_by_name[name] for name in column_names],
        [field_dict[name] for name in column_names],
        row.get_row_kind(),
    )
    return row, values_by_name


def row_values_to_arrow_table(
        values_by_name: Dict[str, Any],
        fields: List[DataField],
        column_names: List[str]) -> pa.Table:
    field_by_name = {field.name: field for field in fields}
    selected_fields = [field_by_name[name] for name in column_names]
    schema = PyarrowFieldParser.from_paimon_schema(selected_fields)
    data = {
        name: [value_for_arrow(values_by_name[name], field_by_name[name])]
        for name in column_names
    }
    return pa.Table.from_pydict(data, schema=schema)
