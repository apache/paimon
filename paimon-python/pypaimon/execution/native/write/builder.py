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

from copy import copy
from functools import cached_property, partial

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
        self._update = None
        self._projected = None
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

    def update(self, columns=None):
        # Only unbound templates may be shared. Keep the last validated
        # projection as well as the default used by predicates and MERGE.
        if self._update is None:
            self._update = self.builder.new_update()
        if columns is None:
            return self._update
        projected = self._projected
        if projected is not None and projected[0] == columns:
            return projected[1]
        update = copy(self._update)
        update.with_update_type(columns)
        self._projected = (update.update_columns, update)
        return update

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
        from pypaimon.write.table_update import BatchTableUpdate, StreamTableUpdate
        context = prepare_native(self._configured_builder)
        update_type = StreamTableUpdate if context.stream else BatchTableUpdate
        update = update_type(self.table, context.user)
        # Let the SDK validate the builder (including overwrite) at creation.
        prepare_native(context.update)
        update._write_context = context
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
    pass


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


def prepare_commit(owner, messages):
    from pypaimon.execution.native.write.commit import prepare_native_commit
    return prepare_native(prepare_native_commit, owner, messages)


def configure_update(owner, columns):
    from pypaimon.execution.native.write.native_update import create_native_update
    return prepare_native(create_native_update, owner.table, owner.commit_user, list(columns), owner=owner,
                          stream=owner._stream).update_columns


def validate_restore_snapshot(owner, snapshot_id):
    if isinstance(owner, _NativeWriteBuilder) and not owner._fixed_bucket:
        context = owner._configured_builder()
        context.builder.with_restore_snapshot(snapshot_id)
        context.restore = snapshot_id
    else:
        from pypaimon.execution.native.table import _native_table
        _native_table(owner.table).new_stream_write_builder().with_restore_snapshot(snapshot_id)


def row_update(update):
    from pypaimon.execution.native.write.native_update import create_native_update
    return prepare_native(create_native_update, update.table, update.commit_user, update.update_cols,
                          stream=update._stream, owner=update)


def _predicate_writer(request, predicate):
    from pypaimon.execution.native.write.native_update import create_native_predicate_update
    return prepare_native(create_native_predicate_update, request.table, request.commit_user, predicate,
                          stream=request._stream, owner=request)


def predicate_update(request, predicate, assignments, commit_identifier, read_columns):
    writer, predicate = _predicate_writer(request, predicate)
    columns = list(read_columns or ())
    if request._stream:
        return writer.update_by_predicate(predicate, dict(assignments), commit_identifier, read_columns=columns)
    return writer.update_by_predicate(predicate, dict(assignments), read_columns=columns)


def predicate_delete(request, predicate, commit_identifier):
    writer, predicate = _predicate_writer(request, predicate)
    if request._stream:
        return writer.delete_by_predicate(predicate, commit_identifier)
    return writer.delete_by_predicate(predicate)


def shard_update(table, projection, columns, commit_user, shard, count, *, stream, plan, owner=None):
    from pypaimon.execution.native.write.native_update import create_native_shard_updator
    return prepare_native(create_native_shard_updator, table, commit_user,
                          projection, columns, shard, count, stream=stream, plan=plan, owner=owner)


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


def create_row_id_update(table, commit_user, commit_identifier, precomputed, *, stream=None, owner=None):
    from pypaimon.execution.native.write.native_update import create_native_update_by_row_id
    return prepare_native(create_native_update_by_row_id, table, commit_user, commit_identifier, precomputed,
                          stream=stream, owner=owner)


def create_row_id_delete(table, precomputed):
    from pypaimon.execution.native.write.native_update import create_native_update
    update = prepare_native(create_native_update, table, None, plan=precomputed)
    return partial(update.delete_by_row_id, coerce_sequence=True)


def delete_by_row_id(owner, row_ids, commit_identifier=None):
    update = row_update(owner)
    if owner._stream:
        return update.delete_by_row_id(row_ids, commit_identifier, coerce_sequence=True)
    return update.delete_by_row_id(row_ids, coerce_sequence=True)


def upsert(request, data, upsert_keys, update_cols, *, commit_identifier):
    from pypaimon.execution.native.write.native_update import upsert_by_key
    from pypaimon.write.table_update import StreamTableUpdate
    return prepare_native(upsert_by_key, request.table, request.commit_user, data, upsert_keys,
                          update_cols, owner=request,
                          stream=isinstance(request, StreamTableUpdate))


def create_postpone_bucket_planner(table, known_num_buckets=None):
    from pypaimon.execution.native.write.postpone_bucket import NativePostponeBucketPlanner
    return NativePostponeBucketPlanner(table, known_num_buckets)


def create_input_router(table, bucket_plan=None):
    from pypaimon_rust.datafusion import BucketRouter
    from pypaimon.execution.native.table import _native_table
    router = BucketRouter(_native_table(table).schema())
    return router if bucket_plan is None else router.with_bucket_plan(bucket_plan.to_arrow(table))


def create_dynamic_bucket_assigner_router(table, num_channels, num_assigners):
    from pypaimon_rust.datafusion import DynamicBucketAssignerRouter
    from pypaimon.execution.native.table import _native_table
    return DynamicBucketAssignerRouter(_native_table(table).schema(), num_channels, num_assigners)


def create_dynamic_bucket_assigner(table, num_channels, num_assigners, assign_id,
                                   ignore_existing=False, base_snapshot_id=None):
    from pypaimon_rust.datafusion import DynamicBucketAssigner
    from pypaimon.execution.native.table import _native_table
    return DynamicBucketAssigner(_native_table(table), num_channels, num_assigners, assign_id,
                                 restore_snapshot_id=base_snapshot_id, overwrite=ignore_existing)


def create_row_id_plan(table, plan):
    from pypaimon_rust import RowIdPlan
    if plan is None:
        from pypaimon.execution.native.read.plan import native_plan
        table._require_file_store("snapshots")
        plan = native_plan(table, all_files=True)
    return RowIdPlan(plan)


def plan_row_id_rewrite(table, messages, snapshot):
    from contextlib import closing
    from pypaimon.execution.native.metadata import _native_snapshot
    from pypaimon.execution.native.write.native_commit import prepare_native_row_id_conflict_check

    commit, converted = prepare_native_row_id_conflict_check(table, messages)
    with closing(commit):
        return commit.plan_row_id_rewrite(converted, _native_snapshot(snapshot))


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


def build_global_index(request, partition_filter, **kwargs):
    from pypaimon.execution.native.write.native_index_build import build_native_global_index
    return prepare_native(build_native_global_index, request, partition_filter, **kwargs)


def build_global_index_drop(request, partition_filter, **kwargs):
    from pypaimon.execution.native.write.native_index_drop import build_native_global_index_drop
    return prepare_native(build_native_global_index_drop, request, partition_filter, **kwargs)


def merge_into(table, source, on, when_matched, when_not_matched, commit_user, commit_identifier, *,
               stream, owner=None):
    from pypaimon.execution.native.write.native_merge_into import create_native_merge_into
    return create_native_merge_into(
        table, source, on, when_matched, when_not_matched, commit_user, commit_identifier,
        stream=stream, owner=owner)


def merge_transforms():
    from pypaimon.execution.native.write import merge_transform
    return merge_transform
