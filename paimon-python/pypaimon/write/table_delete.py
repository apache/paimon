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

from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.row_input import RowIdInput, normalize_row_ids


class TableDeleteByRowId:
    """Prepare row deletion messages for a table."""

    def __init__(self, table, _precomputed_anchor_ranges=None):
        self.table = table
        self._execution = create_row_id_delete_execution(table, _precomputed_anchor_ranges)

    def delete(self, row_ids: RowIdInput) -> List[CommitMessage]:
        """Delete sequence or integer Arrow IDs; duplicate IDs are idempotent."""
        return self._execution.delete(normalize_row_ids(row_ids))


def create_row_id_delete_execution(table, precomputed=None):
    """Select one deleter, reusing captured metadata when supplied."""
    from pypaimon.write.row_id_plan import CapturedRowIdPlan, _validate_captured_row_id_plan
    if isinstance(precomputed, CapturedRowIdPlan):
        _validate_captured_row_id_plan(table, precomputed)
    return table._write.create_row_id_delete(table, precomputed)
