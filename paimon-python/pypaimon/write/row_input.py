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


RowIdInput = Union[Sequence[int], pa.Array, pa.ChunkedArray]


def prepare_delete_row_ids(row_ids: RowIdInput):
    """Coerce Python sequences once and let the backend consume Arrow chunks directly."""
    if isinstance(row_ids, (pa.Array, pa.ChunkedArray)):
        return row_ids
    return normalize_row_ids(row_ids)


def normalize_row_ids(row_ids: RowIdInput):
    from pypaimon.execution.common.row_input import normalize_row_ids as normalize
    return normalize(row_ids)


def row_update_values(table, rows, row_ids_by_row, column_names):
    from pypaimon.execution.common.row_input import row_update_values as values
    return values(table, rows, row_ids_by_row, column_names)
