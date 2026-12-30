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

from functools import cached_property

from pypaimon.execution.native.runtime import propagate_fork_safety_error, unsupported_native
from pypaimon.write.postpone_batch_table_write import PostponeFixedBucketWriteBuilder
from pypaimon.write.write_builder import BatchWriteBuilder, StreamWriteBuilder


class _WriteContext:
    """One SDK builder per configuration. Never transport a native handle to workers."""

    def __init__(self, native, stream, user=None, overwrite=None, restore=None, *, fixed_bucket=False):
        self.native = native
        self.stream = stream
        self.fixed_bucket = fixed_bucket
        self.overwrite = None if overwrite is None else dict(overwrite)
        self.restore = restore
        self.user = user
        if user is None:
            self.user = self.builder.commit_user()

    @cached_property
    def builder(self):
        # Capture the configuration at new_commit(), but validate partition
        # values only when a writer or publisher actually uses the builder.
        if self.fixed_bucket:
            builder = self.native.new_postpone_fixed_bucket_write_builder()
        elif self.stream:
            builder = self.native.new_stream_write_builder()
        else:
            builder = self.native.new_batch_write_builder()
        if self.user is not None:
            builder = builder.with_commit_user(self.user)
        if self.overwrite is not None:
            builder.with_overwrite(self.overwrite)
        if self.restore is not None:
            builder.with_restore_snapshot(self.restore)
        return builder

    def __reduce__(self):
        return type(None), ()


class _NativeWriteBuilder:
    _fixed_bucket = False
    _bucket_plan = None

    def __init__(self, table):
        from pypaimon.execution.native.table import _native_table
        self.table = table
        self.static_partition = None
        self.restore_snapshot_id = None
        self._context = _WriteContext(_native_table(table), isinstance(self, StreamWriteBuilder),
                                      fixed_bucket=self._fixed_bucket)
        self.commit_user = self._context.user

    def _configured_builder(self):
        from pypaimon.execution.native.table import _native_table
        native = _native_table(self.table)
        ctx = self._context
        if (ctx is None or ctx.native is not native or ctx.user != self.commit_user
                or ctx.overwrite != self.static_partition or ctx.restore != self.restore_snapshot_id):
            self._context = _WriteContext(native, isinstance(self, StreamWriteBuilder), self.commit_user,
                                          self.static_partition, self.restore_snapshot_id,
                                          fixed_bucket=self._fixed_bucket)
        return self._context

    def new_write(self):
        from pypaimon.execution.native.write.native_write import create_native_write
        context = prepare_native(self._configured_builder)
        return prepare_native(create_native_write, self.table, context.user, context.overwrite,
                              context.stream, context=context, fixed_bucket=self._fixed_bucket,
                              bucket_plan=self._bucket_plan)

    def new_update(self):
        from pypaimon.execution.native.write.native_update import ConfiguredUpdate
        from pypaimon.write.table_update import BatchTableUpdate, StreamTableUpdate
        context = prepare_native(self._configured_builder)
        update_type = StreamTableUpdate if context.stream else BatchTableUpdate
        update = update_type(self.table, context.user)
        update._configured = prepare_native(ConfiguredUpdate, context)
        return update

    def new_commit(self):
        context = prepare_native(self._configured_builder)
        commit = super().new_commit()
        commit.overwrite_partition = context.overwrite
        commit._write_context = context
        return commit


class NativeStreamWriteBuilder(_NativeWriteBuilder, StreamWriteBuilder):
    pass


class NativeBatchWriteBuilder(_NativeWriteBuilder, BatchWriteBuilder):
    def validate_input_columns(self, names):
        self.table.validate_write_columns(names)


class NativePostponeFixedBucketWriteBuilder(_NativeWriteBuilder, PostponeFixedBucketWriteBuilder):
    _fixed_bucket = True
    # The specialized SDK builder only creates writers and committers.
    new_update = BatchWriteBuilder.new_update

    def with_bucket_plan(self, bucket_plan):
        if self._bucket_plan is not None:
            self._context = None
        return super().with_bucket_plan(bucket_plan)


def prepare_native(factory, *args, **kwargs):
    """Preserve SDK fork errors even when an adapter wraps them."""
    try:
        return factory(*args, **kwargs)
    except Exception as error:
        propagate_fork_safety_error(error)
        if isinstance(error, NotImplementedError) and 'native.enabled=false' not in str(error):
            unsupported_native(str(error))
        raise


def new_commit_user(table):
    """Supply an SDK identity for direct and postpone builder constructors."""
    return table._native_table().new_batch_write_builder().commit_user()


def new_writer(table, commit_user, static_partition=None, stream=False, *,
               restore_snapshot_id=None, fixed_bucket=False, bucket_plan=None):
    from pypaimon.execution.native.write.native_write import create_native_write
    return prepare_native(create_native_write, table, commit_user, static_partition, stream,
                          restore_snapshot_id=restore_snapshot_id, fixed_bucket=fixed_bucket, bucket_plan=bucket_plan)


# Builder calls can return the Rust adapter directly. Direct Python
# constructors bind the same adapter behind their overridable methods.
create_write_execution = new_writer


def prepare_commit(owner, messages):
    from pypaimon.execution.native.write.commit import prepare_native_commit
    return prepare_native(prepare_native_commit, owner, messages)


def configure_update(owner, columns):
    from pypaimon.execution.native.write.native_update import ConfiguredUpdate
    from pypaimon.execution.native.table import _native_table
    from pypaimon.write.table_update import StreamTableUpdate
    native = _native_table(owner.table)
    stream = isinstance(owner, StreamTableUpdate)
    current = owner._configured
    if current is None or not current.matches(native, owner.commit_user, stream):
        context = _WriteContext(native, stream, owner.commit_user)
        configured = prepare_native(ConfiguredUpdate, context, columns=columns)
    else:
        configured = prepare_native(ConfiguredUpdate, current.context, base=current.base, columns=columns)
    return None if configured.columns is None else configured.columns.copy(), configured


def validate_restore_snapshot(owner, snapshot_id):
    if isinstance(owner, _NativeWriteBuilder) and not owner._fixed_bucket:
        context = owner._configured_builder()
        context.builder.with_restore_snapshot(snapshot_id)
        context.restore = snapshot_id
    else:
        from pypaimon.execution.native.table import _native_table
        _native_table(owner.table).new_stream_write_builder().with_restore_snapshot(snapshot_id)


def _stream_identifier(request, commit_identifier):
    from pypaimon.write.table_update import StreamTableUpdate
    return commit_identifier if isinstance(request, StreamTableUpdate) else None


def row_update(update, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_update
    return prepare_native(create_native_update, update.table, update.commit_user, update.update_cols,
                          configured=update._configured,
                          commit_identifier=_stream_identifier(update, commit_identifier))


def predicate_update(request, predicate, assignments, commit_identifier, read_columns):
    operation = _predicate_operation(request, predicate, commit_identifier)
    return operation.update(assignments, read_columns)


def predicate_delete(request, predicate, commit_identifier):
    return _predicate_operation(request, predicate, commit_identifier).delete()


def _predicate_operation(request, predicate, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_predicate_update
    return prepare_native(create_native_predicate_update, request.table, request.commit_user, predicate,
                          configured=request._configured,
                          commit_identifier=_stream_identifier(request, commit_identifier))


def row_id_delete(request, row_ids, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_delete
    operation = prepare_native(create_native_delete, request.table, request.commit_user,
                               configured=request._configured,
                               commit_identifier=_stream_identifier(request, commit_identifier))
    return operation.delete_by_row_id(row_ids)


def shard_update(table, projection, columns, commit_user, shard, count, *, stream, plan, configured=None):
    from pypaimon.execution.native.write.native_update import create_native_shard_updator
    return prepare_native(create_native_shard_updator, table, commit_user,
                          projection, columns, shard, count, stream=stream, plan=plan, configured=configured)


def update_columns_by_row_id(operation, table, source, columns):
    from pypaimon.multimodal.columns import _InvalidRowId

    try:
        return operation.write_columns(table, source, columns)
    except ValueError as error:
        code = getattr(error, 'paimon_error_code', None)
        if code == 'PAIMON_INVALID_ROW_ID':
            raise _InvalidRowId(str(error)) from error
        if code == 'PAIMON_ROW_ID_NOT_FOUND':
            operation.phase = "validate"
        raise


def create_row_id_update(table, commit_user, commit_identifier, precomputed, *, stream=None, configured=None):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    if precomputed is not None and not isinstance(precomputed, CapturedRowIdPlan):
        unsupported_native('row ID update with Python file metadata')
    from pypaimon.execution.native.write.native_update import create_native_update_by_row_id
    return prepare_native(create_native_update_by_row_id, table, commit_user, commit_identifier, precomputed,
                          stream=stream, configured=configured)


def create_row_id_delete(table, precomputed):
    from pypaimon.write.row_id_plan import CapturedRowIdPlan
    if precomputed is not None and not isinstance(precomputed, CapturedRowIdPlan):
        unsupported_native('row ID delete with Python file metadata')
    from pypaimon.execution.native.write.native_update import create_native_row_id_delete
    return prepare_native(create_native_row_id_delete, table, precomputed).delete_by_row_id


def upsert(request, data, upsert_keys, update_cols, *, commit_identifier, configured=None):
    from pypaimon.execution.native.write.native_update import create_native_upsert
    return prepare_native(create_native_upsert, request.table, request.commit_user, data, upsert_keys,
                          update_cols, configured=configured,
                          stream=_stream_identifier(request, commit_identifier) is not None).upsert()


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


def capture_row_id_plan(table):
    from pypaimon.execution.native.read.plan import native_plan
    from pypaimon.write.row_id_plan import CapturedRowIdPlan

    table._require_file_store("snapshots")
    plan = native_plan(table, all_files=True)
    return CapturedRowIdPlan(table._with_captured_head(plan.snapshot()), create_row_id_plan(plan))


def create_row_id_plan(plan):
    from pypaimon_rust import RowIdPlan
    return RowIdPlan(plan)


def plan_row_id_rewrite(table, messages, snapshot):
    from contextlib import closing
    from pypaimon.execution.native.metadata import _native_snapshot
    from pypaimon.execution.native.write.native_commit import prepare_native_row_id_conflict_check
    from pypaimon.write.row_id_conflict import RowIdRewriteGroup, RowIdRewritePlan

    commit, converted = prepare_native_row_id_conflict_check(table, messages)
    with closing(commit):
        plan = commit.plan_row_id_rewrite(converted, _native_snapshot(snapshot))
    if plan is None:
        return None
    groups = [RowIdRewriteGroup(group.columns, group.staged, group.current) for group in plan.groups]
    return RowIdRewritePlan(plan.remaining_messages, plan.rewritten_file_count, groups)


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


def build_global_index(request, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
    from pypaimon.execution.native.write.native_index_build import build_native_global_index
    return prepare_native(build_native_global_index, request, partition_filter,
                          execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args)


def build_global_index_drop(request, partition_filter):
    from pypaimon.execution.native.write.native_index_drop import build_native_global_index_drop
    return prepare_native(build_native_global_index_drop, request, partition_filter)


def merge_into(table, source, on, when_matched, when_not_matched, commit_user, commit_identifier, *,
               stream, configured=None):
    from pypaimon.execution.native.write.native_merge_into import create_native_merge_into
    return create_native_merge_into(
        table, source, on, when_matched, when_not_matched, commit_user, commit_identifier,
        stream=stream, configured=configured)


def merge_transforms():
    from pypaimon.execution.native.write import merge_transform
    return merge_transform
