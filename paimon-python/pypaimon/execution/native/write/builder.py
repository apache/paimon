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

"""Construct writers and mutation operations for RustTable."""

from pypaimon.common.native_support import propagate_fork_safety_error, require_native, unsupported_native
from pypaimon.write.write_builder import BatchWriteBuilder


class NativeBatchWriteBuilder(BatchWriteBuilder):
    def validate_input_columns(self, names):
        self.table.validate_write_columns(names)


def prepare_native(operation, factory, *args, **kwargs):
    try:
        return require_native(factory(*args, **kwargs), operation)
    except Exception as error:
        propagate_fork_safety_error(error)
        raise


def new_writer(table, commit_user, static_partition=None, stream=False, *,
               restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    from pypaimon.execution.native.write.native_write import create_native_write
    return prepare_native('table write', create_native_write, table, commit_user, static_partition, stream,
                          restore_snapshot_id=restore_snapshot_id, fixed_bucket=fixed_bucket, bucket_plan=bucket_plan)


def initialize_write(owner, table, commit_user, static_partition, stream,
                     restore_snapshot_id, fixed_bucket, bucket_plan):
    owner.table = table
    owner.commit_user = commit_user
    owner.static_partition = static_partition
    owner._execution = new_writer(table, commit_user, static_partition, stream,
                                  restore_snapshot_id=restore_snapshot_id,
                                  fixed_bucket=fixed_bucket, bucket_plan=bucket_plan)


def prepare_commit(owner, messages):
    from pypaimon.execution.native.write.commit import prepare_native_commit
    return prepare_native('table commit', prepare_native_commit, owner, messages)


def row_id_updater(table, commit_user, commit_identifier, precomputed):
    from pypaimon.write.table_update_by_row_id import create_row_id_update_execution
    return create_row_id_update_execution(table, commit_user, commit_identifier, precomputed)


def new_shard_updator(update, shard, count, stream):
    from pypaimon.execution.native.write.native_update import create_native_shard_updator
    return prepare_native('shard_update', create_native_shard_updator, update.table, update.commit_user,
                          update.projection, update.update_cols, shard, count, stream=stream)


def row_update(update, columns, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_update
    return prepare_native('update', create_native_update, update.table, update.commit_user, columns)


def predicate_update(request, predicate, assignments, commit_identifier, has_callable, has_array):
    from pypaimon.execution.native.write.native_update import create_native_predicate_update
    return prepare_native('predicate_update', create_native_predicate_update, request.table,
                          request.commit_user, predicate, list(assignments))


def predicate_delete(request, predicate, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_predicate_delete
    return prepare_native('predicate_delete', create_native_predicate_delete, request.table,
                          request.commit_user, predicate)


def row_id_delete(request, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_delete
    return prepare_native('delete', create_native_delete, request.table, request.commit_user)


def shard_update(table, projection, columns, commit_user, shard, count, plan):
    from pypaimon.execution.native.write.native_update import create_native_shard_updator
    return prepare_native('shard_update', create_native_shard_updator, table, commit_user,
                          projection, columns, shard, count, plan=plan)


def create_row_id_update(table, commit_user, commit_identifier, precomputed):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    if precomputed is not None and not isinstance(precomputed, CapturedRowIdPlan):
        unsupported_native('row ID update with Python file metadata')
    from pypaimon.execution.native.write.native_update import create_native_update_by_row_id
    return prepare_native(
        'row ID update', create_native_update_by_row_id, table, commit_user, commit_identifier, precomputed)


def create_row_id_delete(table, precomputed):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    if precomputed is not None and not isinstance(precomputed, CapturedRowIdPlan):
        unsupported_native('row ID delete with Python file metadata')
    from pypaimon.execution.native.write.native_update import create_native_row_id_delete
    return prepare_native('row ID delete', create_native_row_id_delete, table, precomputed)


def upsert(request, data, upsert_keys, update_cols, rows):
    from pypaimon.execution.native.write.native_update import create_native_upsert
    columns = list(update_cols if update_cols is not None else request.table.field_names)
    values = [values for _, values in data] if rows else data
    return prepare_native(
        'upsert', create_native_upsert, request.table, request.commit_user, values, upsert_keys, columns)


def create_postpone_bucket_planner(table, known_num_buckets=None):
    from pypaimon.execution.native.write.postpone_bucket import NativePostponeBucketPlanner
    return NativePostponeBucketPlanner(table, known_num_buckets)


def create_input_router(table, bucket_plan=None):
    from pypaimon.execution.native.write.input_routing import NativeInputRouter
    router = NativeInputRouter(table, bucket_plan)
    router._prepare()
    return router


def create_dynamic_bucket_assigner_router(table, num_channels, num_assigners):
    from pypaimon.execution.native.write.input_routing import NativeDynamicBucketAssignerRouter
    router = NativeDynamicBucketAssignerRouter(table, num_channels, num_assigners)
    router._prepare()
    return router


def create_dynamic_bucket_assigner(table, num_channels, num_assigners, assign_id,
                                   ignore_existing=False, base_snapshot_id=None):
    from pypaimon.execution.native.write.input_routing import NativeDynamicBucketAssigner
    assigner = NativeDynamicBucketAssigner(
        table, num_channels, num_assigners, assign_id, ignore_existing, base_snapshot_id)
    assigner._prepare()
    return assigner


def create_row_id_plan_execution(table, plan):
    from pypaimon.execution.native.write.row_id_plan import create_native_row_id_plan, NativeRowIdPlan
    return NativeRowIdPlan(table, plan, native=create_native_row_id_plan(table, plan))


def plan_row_id_rewrite(table, messages, snapshot):
    from contextlib import closing
    from pypaimon.execution.native.metadata import _native_snapshot
    from pypaimon.execution.native.read.plan import _from_native_plan
    from pypaimon.execution.native.write.native_commit import (
        from_native_commit_messages, prepare_native_row_id_conflict_check)
    from pypaimon.write.row_id_conflict import RowIdRewriteGroup, RowIdRewritePlan

    commit, converted = prepare_native_row_id_conflict_check(table, messages)
    with closing(commit):
        plan = commit.plan_row_id_rewrite(converted, _native_snapshot(snapshot))
    if plan is None:
        return None
    groups = [RowIdRewriteGroup(group.columns, _from_native_plan(table, group.staged),
                                _from_native_plan(table, group.current)) for group in plan.groups]
    return RowIdRewritePlan(from_native_commit_messages(table, plan.remaining_messages),
                            plan.rewritten_file_count, groups)


def check_row_id_conflicts(table, messages, latest_snapshot_id, check_from_snapshot):
    from pypaimon.execution.native.write.native_commit import prepare_native_row_id_conflict_check
    commit, native_messages = prepare_native_row_id_conflict_check(table, messages)
    failure = None
    try:
        commit.check_row_id_conflicts(native_messages, latest_snapshot_id, check_from_snapshot)
    except BaseException as error:
        failure = error
        raise
    finally:
        try:
            commit.close()
        except BaseException:
            if failure is None:
                raise
    return


def check_update_access(table):
    table._native_table()._authorize_update()


def _index_messages(operation, prepare, request, partition_filter, **kwargs):
    try:
        messages = prepare(request, partition_filter, **kwargs)
    except NotImplementedError as error:
        unsupported_native(str(error))
    return require_native(messages, 'global index {} for {}'.format(operation, request._index_type))


def build_global_index(request, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
    from pypaimon.execution.native.write.native_index_build import build_native_global_index
    return _index_messages(
        'build', build_native_global_index, request, partition_filter,
        execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args)


def build_global_index_drop(request, partition_filter):
    from pypaimon.execution.native.write.native_index_drop import build_native_global_index_drop
    return _index_messages('drop', build_native_global_index_drop, request, partition_filter)


def merge_into(table, source, on, when_matched, when_not_matched, commit_user, commit_identifier):
    from pypaimon.execution.native.write.native_merge_into import create_native_merge_into
    return require_native(create_native_merge_into(
        table, source, on, when_matched, when_not_matched, commit_user, commit_identifier), 'MERGE INTO')


def merge_transforms():
    from pypaimon.execution.native.write import merge_transform
    return merge_transform
