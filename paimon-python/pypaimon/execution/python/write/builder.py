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

import uuid

from pypaimon.execution.common.write import BatchWriteBuilder, WriteBuilder

from pypaimon.execution.python.read.auth_support import _authorize_update
from pypaimon.execution.python.common import table_options


class PythonBatchWriteBuilder(BatchWriteBuilder):
    def __init__(self, table):
        self.table = table
        self.commit_user = new_commit_user(table)
        self.static_partition = None
        self.restore_snapshot_id = None

    def new_write(self):
        return new_writer(self.table, self.commit_user, self.static_partition,
                          restore_snapshot_id=self.restore_snapshot_id)

    def new_update(self):
        from pypaimon.write.table_update import BatchTableUpdate
        if self.static_partition is not None:
            raise ValueError('BatchTableUpdate does not support overwrite')
        return BatchTableUpdate(self.table, self.commit_user)

    def new_commit(self):
        from pypaimon.write.table_commit import BatchTableCommit
        return BatchTableCommit(self.table, self.commit_user, self.static_partition)


class PythonStreamWriteBuilder(WriteBuilder):
    def __init__(self, table):
        self.table = table
        self.commit_user = new_commit_user(table)
        self.restore_snapshot_id = None

    def new_write(self):
        return new_writer(self.table, self.commit_user, stream=True, restore_snapshot_id=self.restore_snapshot_id)

    def new_update(self):
        from pypaimon.write.table_update import StreamTableUpdate
        return StreamTableUpdate(self.table, self.commit_user)

    def new_commit(self):
        from pypaimon.write.table_commit import StreamTableCommit
        return StreamTableCommit(self.table, self.commit_user)


def new_commit_user(table):
    """Create one identity for the builder, including distributed workers."""
    prefix = table.options.get(table_options.COMMIT_USER_PREFIX)
    user = str(uuid.uuid4())
    return user if prefix is None else f"{prefix}_{user}"


def stream_write_builder(table):
    return PythonStreamWriteBuilder(table)


def postpone_write_builder(table, bucket_plan=None):
    from pypaimon.execution.python.write.postpone_fixed_bucket_write import PythonPostponeFixedBucketWriteBuilder
    return PythonPostponeFixedBucketWriteBuilder(table, bucket_plan)


def new_writer(table, commit_user, static_partition=None, stream=False, restore_snapshot_id=None):
    from pypaimon.execution.python.write.table_write import PythonBatchTableWrite, PythonStreamTableWrite
    writer = PythonStreamTableWrite if stream else PythonBatchTableWrite
    return writer(table, commit_user, static_partition, restore_snapshot_id=restore_snapshot_id)


def publish(owner, execution, messages, identifier, snapshot_properties):
    return execution.commit(messages, identifier, snapshot_properties=snapshot_properties)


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
    return None if len(names) == len(table.field_names) else names


def validate_restore_snapshot(owner, snapshot_id):
    from pypaimon.table.bucket_mode import BucketMode
    if BucketMode.from_table(owner.table) != BucketMode.HASH_DYNAMIC:
        raise ValueError('Restore snapshots are only valid for HASH_DYNAMIC tables')


def row_update(update):
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(update)


def predicate_update(request, predicate, assignments, commit_identifier, read_columns):
    import pyarrow as pa
    from pypaimon.execution.python.write.update_validation import _validate_predicate_update
    has_callable = any(callable(value) for value in assignments.values())
    has_array = any(isinstance(value, (pa.Array, pa.ChunkedArray)) for value in assignments.values())
    _validate_predicate_update(request, assignments, read_columns, has_callable, has_array)
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    operation = PythonTableUpdate(request, commit_identifier, predicate,
                                  has_callable=has_callable, has_array=has_array)
    return operation.update(assignments, read_columns)


def predicate_delete(request, predicate, commit_identifier):
    from pypaimon.execution.python.write.table_update import PythonTableUpdate
    return PythonTableUpdate(request, commit_identifier, predicate).delete()


def shard_update(request, shard, count, plan):
    from pypaimon.execution.python.write.table_update import ShardTableUpdator
    table = request.table
    _authorize_update(table)
    if plan is not None:
        _check_row_id_plan(table, plan)
    return ShardTableUpdator(table, request.projection, request.update_cols, request.commit_user, shard, count,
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


def row_id_update(request, commit_identifier):
    return create_row_id_update(request.table, request.commit_user, commit_identifier)


def create_row_id_update(table, commit_user, commit_identifier, precomputed=None):
    from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId
    _authorize_update(table)
    from pypaimon.execution.python.write.row_id_file_index import RowIdFileIndex
    if precomputed is not None and not isinstance(precomputed, RowIdFileIndex):
        _check_row_id_plan(table, precomputed)
        precomputed = RowIdFileIndex.from_captured_plan(precomputed)
    if commit_user is None:
        commit_user = new_commit_user(table)
    return PythonTableUpdateByRowId(table, commit_user, commit_identifier, precomputed)


def delete_by_row_id(owner, row_ids, commit_identifier=None):
    return row_update(owner).delete_by_row_id(row_ids)


def delete_planned_rows(table, plan, row_ids):
    from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
    _authorize_update(table)
    _check_row_id_plan(table, plan)
    return PythonTableDeleteByRowId(table, plan).delete(row_ids)


def upsert(request, data, upsert_keys, commit_identifier):
    from pypaimon.execution.python.write.table_upsert_by_key import PythonTableUpsert
    return PythonTableUpsert(request.table, request.commit_user, commit_identifier).upsert(
        data, upsert_keys, request.update_cols)


def create_postpone_bucket_planner(table, bucket_plan=None, *, overwrite=False):
    from pypaimon.execution.python.write.postpone_bucket import PythonPostponeBucketPlanner
    if overwrite and bucket_plan is None:
        bucket_plan = {}
    return PythonPostponeBucketPlanner(table, known_num_buckets=bucket_plan)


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


def build_global_index(request, partition_filter, *, execute, **kwargs):
    from pypaimon.execution.python.globalindex.create_global_index import PythonGlobalIndexBuilder
    from pypaimon.execution.common.commit import commit_index_changes
    messages = PythonGlobalIndexBuilder(request).build(_index_partition_filter(request, partition_filter), **kwargs)
    return commit_index_changes(request._table, messages) if execute else messages


def build_global_index_drop(request, partition_filter, *, execute, dry_run=False):
    from pypaimon.execution.python.globalindex.drop_global_index import build_global_index_drop as build
    from pypaimon.execution.common.commit import commit_index_changes
    messages = build(request, _index_partition_filter(request, partition_filter))
    return commit_index_changes(request._table, messages, drop=True, dry_run=dry_run) if execute else messages


def merge_into(request, source, on, when_matched, when_not_matched, commit_identifier):
    from pypaimon.execution.python.write.merge_into import PythonTableMergeInto
    return PythonTableMergeInto(
        request.table, source, on=on, when_matched=when_matched, when_not_matched=when_not_matched,
        commit_user=request.commit_user, commit_identifier=commit_identifier).prepare_commit()


def merge_transforms():
    from pypaimon.execution.python.write import merge_transform
    return merge_transform
