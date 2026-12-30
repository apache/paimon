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

"""Bind file groups to their original table and snapshot before dispatching mutations."""


def capture_row_id_plan(table, plan=None):
    """Use the selected planner unless the caller already supplied a scan."""
    if plan is None:
        return table._write.capture_row_id_plan(table)
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    snapshot = table.resolve_snapshot()
    from pypaimon.read.plan import plan_snapshot_id
    if (snapshot.id if snapshot is not None else None) != plan_snapshot_id(plan):
        raise ValueError('Row-ID plan does not belong to the captured snapshot')
    view = table.copy_with_snapshot(snapshot)
    return CapturedRowIdPlan(view, view._write.create_row_id_plan(plan))


def validate_captured_row_id_plan(table, captured):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    if not isinstance(captured, CapturedRowIdPlan):
        return
    from pypaimon.table.table_factory import is_rust_table
    if is_rust_table(table) != is_rust_table(captured.table):
        raise ValueError('Captured row-ID plan and table must use the same execution backend')
    if (table.location() != captured.table.location()
            or table.identifier.get_branch_name_or_default() != captured.table.identifier.get_branch_name_or_default()
            or table.schema().id != captured.table.schema().id
            or table.fields != captured.table.fields):
        raise ValueError('Captured row-ID plan belongs to a different table, branch or schema')


def create_shard_update_execution(table, projection, columns, commit_user, shard, shard_count, *,
                                  stream=False, plan=None, configured=None):
    """Validate builder, direct and worker requests before capturing files."""
    if not 0 <= shard < shard_count:
        raise ValueError('Shard index must be smaller than a positive shard count')
    if columns == []:
        raise ValueError('Shard update columns must not be empty')
    return table._write.shard_update(table, projection, columns, commit_user, shard, shard_count,
                                     stream=stream, plan=plan, configured=configured)


def create_row_id_update_execution(table, commit_user, commit_identifier, precomputed=None, *, stream=None):
    """Select one incremental updater before capturing target files."""
    validate_captured_row_id_plan(table, precomputed)
    return table._write.create_row_id_update(table, commit_user, commit_identifier, precomputed, stream=stream)


def create_row_id_delete_execution(table, precomputed=None):
    """Select one deleter, reusing captured metadata when supplied."""
    validate_captured_row_id_plan(table, precomputed)
    return table._write.create_row_id_delete(table, precomputed)
