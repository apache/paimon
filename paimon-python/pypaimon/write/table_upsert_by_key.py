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

from typing import List, Optional

import pyarrow as pa

from pypaimon.table.table import Table
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.commit_identifier import validate_commit_identifier


class TableUpsertByKey:
    """Upsert append-table rows using one or more user-selected key columns."""

    def __init__(self, table: Table, commit_user: str, commit_identifier: int):
        commit_identifier = validate_commit_identifier(commit_identifier)
        self.table = table
        self.commit_user = commit_user
        self.commit_identifier = commit_identifier

    def upsert(self, data: pa.Table, upsert_keys: List[str],
               update_cols: Optional[List[str]] = None) -> List[CommitMessage]:
        """
        Upsert rows into an append-only table by the specified key columns.

        Execution is driven partition-by-partition:
          1. Group input rows by their partition values.
          2. For each partition, scan only that partition to build the
             key -> _ROW_ID map.
          3. Split the partition's input rows into matched (update) and
             unmatched (append).
          4. Perform updates and appends.

        This keeps memory usage proportional to a single partition's key set
        and avoids scanning the entire table.

        Args:
            data: Input Arrow table containing rows to upsert.
                  Must contain all upsert_keys columns.
            upsert_keys: One or more column names used together as a composite
                         match key.
            update_cols: Columns to update for matched rows.
                         If None, all columns in the table schema are updated.

        Returns:
            List of CommitMessages to be committed.
        """
        self._validate_inputs(data, upsert_keys, update_cols)
        return self._upsert(data, upsert_keys, update_cols)

    def upsert_rows(self, rows, upsert_keys: List[str], update_cols: Optional[List[str]] = None) -> List[CommitMessage]:
        from pypaimon.write.row_utils import row_to_named_values
        row_list = self._normalize_rows(rows)
        if not row_list:
            raise ValueError('rows must not be empty.')
        if update_cols == []:
            raise ValueError('column_names cannot be empty')
        row_items = [(row, row_to_named_values(row, self.table.fields)) for row in row_list]
        for _, values_by_name in row_items:
            self._validate_row_inputs(values_by_name, upsert_keys, update_cols)
        return self._upsert(row_items, upsert_keys, update_cols, rows=True)

    def _upsert(self, data, upsert_keys, update_cols, *, rows=False):
        if update_cols is not None and len(update_cols) == len(self.table.field_names):
            update_cols = None
        if self.table.options.native_write_enabled():
            columns = list(update_cols if update_cols is not None else self.table.field_names)
            operation = self._create_native_upsert(
                [values for _, values in data] if rows else data, upsert_keys, columns)
        else:
            from pypaimon.execution.python.write.table_upsert_by_key import PythonTableUpsert
            operation = PythonTableUpsert(self, data, upsert_keys, update_cols, rows=rows)
        return operation.upsert()

    def _create_native_upsert(self, data, upsert_keys, columns):
        from pypaimon.common.native_support import prepare_native
        from pypaimon.execution.native.write.native_update import create_native_upsert
        return prepare_native('upsert', create_native_upsert, self.table, self.commit_user, data, upsert_keys, columns)

    @staticmethod
    def _normalize_rows(rows):
        from pypaimon.write.update_validation import _normalize_rows
        return _normalize_rows(rows)

    def _validate_inputs(self, data, upsert_keys, update_cols):
        from pypaimon.write.update_validation import _validate_inputs
        return _validate_inputs(self, data, upsert_keys, update_cols)

    def _validate_row_inputs(self, values_by_name, upsert_keys, update_cols):
        from pypaimon.write.update_validation import _validate_row_inputs
        return _validate_row_inputs(self, values_by_name, upsert_keys, update_cols)
