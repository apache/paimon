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

from typing import List

import pyarrow as pa

from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.commit_identifier import validate_commit_identifier


class TableUpdateByRowId:
    """Incrementally prepare updates addressed by stable row IDs."""

    FIRST_ROW_ID_COLUMN = '_FIRST_ROW_ID'

    def __init__(self, table, commit_user: str, commit_identifier: int,
                 _precomputed_files_info=None):
        self.table = table
        self.commit_user = commit_user
        self.commit_identifier = validate_commit_identifier(commit_identifier)
        self._execution = create_row_id_update_execution(
            table, commit_user, self.commit_identifier, _precomputed_files_info)

    @property
    def commit_messages(self):
        """Messages accumulated by the selected row-ID execution backend."""
        return self._execution.commit_messages

    def update_columns(self, data: pa.Table, column_names: List[str]) -> List[CommitMessage]:
        """Stage column updates from an Arrow table containing ``_ROW_ID``."""
        return self._execution.update_columns(data, column_names)

    def update_row_columns(self, row, row_ids: List[int], column_names: List[str]) -> List[CommitMessage]:
        """Apply the same values to every target row ID."""
        return self.update_rows_columns([row], [row_ids], column_names)

    def update_rows_columns(self, rows: List, row_ids_by_row: List[List[int]],
                            column_names: List[str]) -> List[CommitMessage]:
        """Stage one set of column values per group of target row IDs."""
        return self._execution.update_rows_columns(rows, row_ids_by_row, column_names)


def create_row_id_update_execution(table, commit_user, commit_identifier, precomputed=None):
    """Select one incremental updater before capturing target files."""
    from pypaimon.write.row_id_plan import CapturedRowIdPlan, _validate_captured_row_id_plan
    if isinstance(precomputed, CapturedRowIdPlan):
        _validate_captured_row_id_plan(table, precomputed)
    return table._write.create_row_id_update(table, commit_user, commit_identifier, precomputed)
