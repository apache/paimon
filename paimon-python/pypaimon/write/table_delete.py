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

from pypaimon.common.native_support import prepare_native, unsupported_native
from typing import TYPE_CHECKING, List, Optional

from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.row_input import RowIdInput, normalize_row_ids

if TYPE_CHECKING:
    from pypaimon.execution.python.write.table_delete import _AnchorRangesInfo


class TableDeleteByRowId:
    """Prepare row deletion messages for a table."""

    def __init__(self, table, _precomputed_anchor_ranges: Optional['_AnchorRangesInfo'] = None):
        self.table = table
        self._execution = create_row_id_delete_execution(table, _precomputed_anchor_ranges)

    @classmethod
    def _from_python(cls, table, _precomputed_anchor_ranges=None):
        """Create within an operation that has already selected Python execution."""
        owner = cls.__new__(cls)
        owner.table = table
        owner._execution = create_python_row_id_delete(table, _precomputed_anchor_ranges)
        return owner

    def delete(self, row_ids: RowIdInput) -> List[CommitMessage]:
        """Delete sequence or integer Arrow IDs; duplicate IDs are idempotent."""
        return self._execution.delete(normalize_row_ids(row_ids))

    def _snapshot_anchor_ranges(self):
        # Ray's metadata coordinator selects _from_python explicitly. Native
        # writers must never initialize Python's anchor planner on demand.
        return self._execution._snapshot_anchor_ranges()


def create_python_row_id_delete(table, precomputed=None):
    """Create a deleter without preparing another execution backend."""
    from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
    return PythonTableDeleteByRowId().initialize(table, precomputed)


def create_row_id_delete_execution(table, precomputed=None):
    """Select one deleter, reusing captured metadata when supplied."""
    from pypaimon.write.row_id_plan import CapturedRowIdPlan, _validate_captured_row_id_plan
    if isinstance(precomputed, CapturedRowIdPlan):
        _validate_captured_row_id_plan(table, precomputed)
    elif precomputed is not None and table.options.native_write_enabled():
        unsupported_native('row ID delete with Python file metadata')
    if table.options.native_write_enabled():
        from pypaimon.execution.native.write.native_update import create_native_row_id_delete
        return prepare_native('row ID delete', create_native_row_id_delete, table, precomputed)
    from pypaimon.write.update_validation import _authorize_update
    _authorize_update(table)
    return create_python_row_id_delete(table, precomputed)
