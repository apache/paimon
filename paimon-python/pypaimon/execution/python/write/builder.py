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

"""Construct writers and mutation operations for FileStoreTable."""

from pypaimon.execution.python.read.auth_support import _authorize_update


def new_writer(table, commit_user, static_partition=None, stream=False,
               restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    from pypaimon.write.table_write import BatchTableWrite, StreamTableWrite
    execution = create_write_execution(table, commit_user, static_partition, stream,
                                       restore_snapshot_id=restore_snapshot_id, fixed_bucket=fixed_bucket,
                                       bucket_plan=bucket_plan)
    if fixed_bucket:
        from pypaimon.write.postpone_batch_table_write import PostponeFixedBucketBatchTableWrite
        return PostponeFixedBucketBatchTableWrite._from_execution(execution)
    writer = StreamTableWrite if stream else BatchTableWrite
    return writer._from_execution(execution)


def create_write_execution(table, commit_user, static_partition=None, stream=False, *,
                           restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    if fixed_bucket:
        from pypaimon.execution.python.write.postpone_batch_table_write import PythonPostponeFixedBucketWrite
        execution = PythonPostponeFixedBucketWrite()
        execution.initialize(table, commit_user, static_partition, bucket_plan)
    else:
        from pypaimon.execution.python.write.table_write import PythonTableWrite
        execution = PythonTableWrite()
        execution.initialize(table, commit_user, static_partition, restore_snapshot_id=restore_snapshot_id)
    return execution


def prepare_commit(owner, messages):
    if owner._execution is None:
        from pypaimon.execution.python.write.table_commit import create_python_commit
        owner._execution = create_python_commit(owner)
    return owner._execution, messages


def configure_update(owner, columns):
    table = owner.table
    names = list(dict.fromkeys(columns))
    for name in names:
        if name not in table.field_dict:
            raise ValueError(f"Column {name} is not in table schema.")
    return (None if len(names) == len(table.field_names) else names), None


def validate_restore_snapshot(table, snapshot_id):
    from pypaimon.table.bucket_mode import BucketMode
    if BucketMode.from_table(table) != BucketMode.HASH_DYNAMIC:
        raise ValueError('Restore snapshots are only valid for HASH_DYNAMIC tables')


def row_update(update, commit_identifier):
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(update, commit_identifier)


def predicate_update(request, predicate, assignments, commit_identifier, read_columns):
    import pyarrow as pa
    from pypaimon.execution.python.write.update_validation import _validate_predicate_update
    has_callable = any(callable(value) for value in assignments.values())
    has_array = any(isinstance(value, (pa.Array, pa.ChunkedArray)) for value in assignments.values())
    _validate_predicate_update(request, assignments, read_columns, has_callable, has_array)
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(request, commit_identifier, predicate,
                             has_callable=has_callable, has_array=has_array)


def predicate_delete(request, predicate, commit_identifier):
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(request, commit_identifier, predicate)


def row_id_delete(request, commit_identifier):
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(request, commit_identifier)


def shard_update(table, projection, columns, commit_user, shard, count, *, stream, plan, configured=None):
    from pypaimon.execution.python.write.table_update import ShardTableUpdator
    _authorize_update(table)
    if plan is not None:
        _check_row_id_plan(table, plan)
    return ShardTableUpdator(table, projection, columns, commit_user, shard, count,
                             splits=None if plan is None else plan.plan().splits())


def update_columns_by_row_id(operation, table, source, columns):
    import pyarrow.compute as pc
    from pypaimon.multimodal.columns import _validate_row_ids
    from pypaimon.table.special_fields import SpecialFields

    row_id = SpecialFields.ROW_ID.name
    row_ids = source[row_id]
    _validate_row_ids(row_ids)
    read = table.new_read_builder().with_projection([row_id])
    plan = read.new_scan().with_row_ranges(row_ids).plan_all()
    visible = read.new_read().to_arrow(plan)[row_id]
    missing = pc.is_null(pc.index_in(row_ids, value_set=visible))
    if pc.any(missing).as_py():
        raise ValueError("Row IDs not found or deleted: %s" % row_ids.filter(missing).to_pylist())
    return operation.write_columns(table, source, columns)


def _check_row_id_plan(table, plan):
    from pypaimon.execution.python.write.row_id_plan import PythonRowIdPlan
    if not isinstance(plan, PythonRowIdPlan):
        raise ValueError('Row-ID plan and table must use the same execution backend')
    plan.check_table(table)


def create_row_id_update(table, commit_user, commit_identifier, precomputed):
    from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId
    _authorize_update(table)
    from pypaimon.execution.python.write.row_id_file_index import RowIdFileIndex
    if precomputed is not None and not isinstance(precomputed, RowIdFileIndex):
        _check_row_id_plan(table, precomputed)
        precomputed = RowIdFileIndex.from_captured_plan(precomputed)
    return PythonTableUpdateByRowId(table, commit_user, commit_identifier, precomputed)


def create_row_id_delete(table, precomputed):
    from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
    _authorize_update(table)
    if precomputed is not None:
        _check_row_id_plan(table, precomputed)
    return PythonTableDeleteByRowId(table, precomputed).delete


def upsert(request, data, upsert_keys, update_cols, *, configured=None):
    from pypaimon.execution.python.write.table_upsert_by_key import PythonTableUpsert
    from pypaimon.execution.python.write.update_validation import _validate_inputs, _validate_row_inputs
    import pyarrow as pa
    from pypaimon.execution.common.row_input import row_to_named_values, upsert_input
    first, data = upsert_input(data, update_cols)
    if isinstance(first, pa.RecordBatch):
        data = pa.Table.from_batches(data)
    rows = not isinstance(data, pa.Table)
    if rows:
        if isinstance(first, dict):
            from pypaimon.table.row.generic_row import GenericRow

            def named_row(row):
                unknown = row.keys() - request.table.field_dict.keys()
                if unknown:
                    raise ValueError(f"Unknown upsert columns: {sorted(unknown)}")
                return GenericRow(list(row.values()), [request.table.field_dict[name] for name in row]), row
            data = [named_row(row) for row in data]
        else:
            data = [(row, row_to_named_values(row, request.table.fields)) for row in data]
        for _, values in data:
            _validate_row_inputs(request, values, upsert_keys, update_cols)
    else:
        _validate_inputs(request, data, upsert_keys, update_cols)
    return PythonTableUpsert(request, data, upsert_keys, update_cols, rows=rows)


def create_postpone_bucket_planner(table, known_num_buckets=None):
    from pypaimon.execution.python.write.postpone_bucket import PythonPostponeBucketPlanner
    return PythonPostponeBucketPlanner(table, known_num_buckets=known_num_buckets)


def create_input_router(table, bucket_plan=None):
    if bucket_plan is not None:
        from pypaimon.execution.python.write.input_routing import PostponeFixedBucketInputRouter
        return PostponeFixedBucketInputRouter(table, bucket_plan)
    from pypaimon.execution.python.write.input_routing import FixedBucketInputRouter
    return FixedBucketInputRouter(table.schema())


def create_dynamic_bucket_assigner_router(table, num_channels, num_assigners):
    from pypaimon.execution.python.write.input_routing import PythonDynamicBucketAssignerRouter
    return PythonDynamicBucketAssignerRouter(table, num_channels, num_assigners)


def create_dynamic_bucket_assigner(table, num_channels, num_assigners, assign_id,
                                   ignore_existing=False, base_snapshot_id=None):
    from pypaimon.execution.python.write.input_routing import PythonDynamicBucketAssigner
    return PythonDynamicBucketAssigner(
        table, num_channels, num_assigners, assign_id, ignore_existing, base_snapshot_id)


def create_row_id_plan(table, plan):
    from pypaimon.execution.python.write.row_id_plan import PythonRowIdPlan
    return PythonRowIdPlan.capture(table, plan)


def plan_row_id_rewrite(table, messages, snapshot):
    from pypaimon.execution.python.write.row_id_rewrite import plan_row_id_rewrite as plan_rewrite
    return plan_rewrite(table, messages, snapshot)


def check_row_id_conflicts(table, messages, latest_snapshot_id, check_from_snapshot):
    from pypaimon.execution.python.write.commit.row_id_conflict import check_row_id_conflicts as check
    check(table, messages, latest_snapshot_id, check_from_snapshot)


def check_update_access(table):
    _authorize_update(table)


def _index_partition_filter(request, predicate):
    if predicate is None:
        return None
    from pypaimon.common.predicate_utils import rewrite_predicate_indices
    return rewrite_predicate_indices(predicate, request._table.partition_keys_fields)


def build_global_index(request, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
    from pypaimon.execution.python.globalindex.create_global_index import PythonGlobalIndexBuilder
    return PythonGlobalIndexBuilder(request).build(
        _index_partition_filter(request, partition_filter), execution=execution, concurrency=concurrency,
        ray_remote_args=ray_remote_args)


def build_global_index_drop(request, partition_filter):
    from pypaimon.execution.python.globalindex.drop_global_index import build_global_index_drop as execute
    return execute(request, _index_partition_filter(request, partition_filter))


def execute_global_index(request, partition_filter):
    from pypaimon.globalindex.index_request import commit_index_changes
    return commit_index_changes(request._table, build_global_index(request, partition_filter))


def execute_global_index_drop(request, partition_filter, *, dry_run):
    from pypaimon.globalindex.index_request import commit_index_changes
    messages = build_global_index_drop(request, partition_filter)
    return commit_index_changes(request._table, messages, drop=True, dry_run=dry_run)


def merge_into(table, source, on, when_matched, when_not_matched, commit_user, commit_identifier):
    from pypaimon.execution.python.write.merge_into import PythonTableMergeInto
    return PythonTableMergeInto(
        table, source, on=on, when_matched=when_matched, when_not_matched=when_not_matched,
        commit_user=commit_user, commit_identifier=commit_identifier)


def merge_transforms():
    from pypaimon.execution.python.write import merge_transform
    return merge_transform
