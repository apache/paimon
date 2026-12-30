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

from typing import Sequence, Union

import pyarrow as pa

from pypaimon.write.row_utils import require_columns, row_to_named_values


RowIdInput = Union[Sequence[int], pa.Array, pa.ChunkedArray]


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
