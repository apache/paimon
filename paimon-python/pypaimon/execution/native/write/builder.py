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

from pypaimon.execution.native.write.native_commit import commit_errors
from pypaimon.execution.native.runtime import propagate_fork_safety_error, unsupported_native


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


def init_builder(owner):
    from pypaimon.execution.native.table import _native_table
    context = _WriteContext(_native_table(owner.table), owner._stream, fixed_bucket=owner._fixed_bucket)
    return context.user, context


def write_context(owner, *, update=False):
    """Capture one SDK builder per configuration. Workers rebuild it lazily."""
    from pypaimon.execution.native.table import _native_table
    if update and owner._fixed_bucket:
        return None
    native = _native_table(owner.table)
    ctx = owner._context
    if (ctx is None or ctx.native is not native or ctx.user != owner.commit_user
            or ctx.overwrite != owner.static_partition or ctx.restore != owner.restore_snapshot_id):
        ctx = _WriteContext(native, owner._stream, owner.commit_user, owner.static_partition,
                            owner.restore_snapshot_id, fixed_bucket=owner._fixed_bucket)
        owner._context = ctx
    if update:
        from pypaimon.execution.native.write.native_update import _UpdateContext
        return prepare_native(_UpdateContext, owner.table, ctx)
    return ctx


def prepare_native(factory, *args, **kwargs):
    """Preserve SDK fork errors even when an adapter wraps them."""
    try:
        return factory(*args, **kwargs)
    except Exception as error:
        propagate_fork_safety_error(error)
        if isinstance(error, NotImplementedError) and 'native.enabled=false' not in str(error):
            unsupported_native(str(error))
        raise


def create_write_execution(owner, restore_snapshot_id, context):
    from pypaimon.execution.native.table import _native_table
    if context is None:
        context = _WriteContext(_native_table(owner.table), owner._stream, owner.commit_user, owner.static_partition,
                                restore_snapshot_id, fixed_bucket=owner._fixed_bucket)
    return prepare_native(create_writer, owner, context)


def create_writer(owner, context):
    builder = context.builder
    if owner._bucket_plan is not None:
        builder.with_bucket_plan(_bucket_plan_batch(owner.table, owner._bucket_plan))
    return builder.new_write()


def write_batches(writer, data, bucket, callback):
    import pyarrow as pa
    if isinstance(data, pa.RecordBatch):
        return callback(data, bucket)
    for batch in data.to_batches():
        callback(batch, bucket)


def write_pandas(writer, dataframe, callback):
    import pyarrow as pa
    return callback(pa.RecordBatch.from_pandas(dataframe, schema=writer.input_schema()))


def with_blob_consumer(writer, consumer):
    from pypaimon.table.row.blob import BlobDescriptor
    if consumer is None:
        return writer.with_blob_consumer(None)
    if not callable(consumer):
        raise TypeError('blob_consumer must be callable')

    def consume(field_name, encoded):
        return consumer(field_name, None if encoded is None else BlobDescriptor.deserialize(encoded))

    return writer.with_blob_consumer(consume)


def prepare_write(owner, identifier):
    from pypaimon.table import Table
    if owner._stream:
        return owner._execution.prepare_commit(identifier)
    messages = owner._execution.prepare_commit()
    if owner.table._table_type_name == Table.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import format_messages
        return format_messages(messages)
    return messages


def distributed_write_options(owner, overwrite):
    from pypaimon.ray.write import postpone_distributed_write_options
    return postpone_distributed_write_options(owner.table, owner._bucket_plan, overwrite)


def prepare_commit(owner, messages):
    from pypaimon.execution.native.write.native_commit import prepare_native_commit
    return prepare_native(prepare_native_commit, owner, messages)


def publish(owner, execution, messages, identifier, snapshot_properties):
    from pypaimon.table.sink import BatchTableCommit
    args = (messages,) if isinstance(owner, BatchTableCommit) else (identifier, messages)
    with commit_errors():
        if snapshot_properties is None:
            return execution.commit(*args)
        return execution.commit(*args, snapshot_properties=snapshot_properties)


def configure_update(owner, columns):
    return prepare_native(row_update(owner).with_update_type, list(columns)).update_columns


def validate_restore_snapshot(owner, snapshot_id):
    if not owner._fixed_bucket:
        context = write_context(owner)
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


def normalize_column(array, field):
    import pyarrow as pa
    from pypaimon_rust.data import normalize_array_for_write
    from pypaimon.schema.arrow_schema import _check_write_nullability, arrow_schemas_compatible

    # Column updates may restore child nullability, but never coerce physical types.
    if not arrow_schemas_compatible(pa.schema([field.with_type(array.type)]), pa.schema([field]),
                                    check_nested_nullability=False):
        return array

    def normalize(chunk):
        try:
            return normalize_array_for_write(chunk, field.type)
        except ValueError:
            # Recover the public error's full field path only on invalid input.
            _check_write_nullability(chunk, field.with_nullable(True), field.name)
            raise

    if isinstance(array, pa.ChunkedArray):
        return pa.chunked_array([normalize(chunk) for chunk in array.chunks], type=field.type)
    return normalize(array)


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
    return prepare_native(create_native_update, table, None, plan=precomputed).delete_by_row_id


def upsert(request, data, upsert_keys, update_cols, *, commit_identifier):
    from pypaimon.execution.native.write.native_update import upsert_by_key
    from pypaimon.write.table_update import StreamTableUpdate
    return prepare_native(upsert_by_key, request.table, request.commit_user, data, upsert_keys,
                          update_cols, owner=request,
                          stream=isinstance(request, StreamTableUpdate))


def _bucket_plan_batch(table, plan):
    import pyarrow as pa
    from pypaimon.write.bucket_plan import PostponeBucketPlan
    if isinstance(plan, pa.RecordBatch):
        return plan
    if not isinstance(plan, PostponeBucketPlan):
        plan = PostponeBucketPlan(plan)
    return plan.to_arrow(table)


def create_postpone_bucket_planner(table, known_num_buckets=None):
    from pypaimon_rust.datafusion import PostponeBucketPlanner
    from pypaimon.execution.native.table import _native_table

    native = _native_table(table)
    if known_num_buckets is None:
        known = native.new_postpone_fixed_bucket_write_builder().resolve_bucket_plan()
    else:
        known = _bucket_plan_batch(table, known_num_buckets)
    return PostponeBucketPlanner(native.schema(), known)


def create_input_router(table, bucket_plan=None):
    from pypaimon_rust.datafusion import BucketRouter
    from pypaimon.execution.native.table import _native_table
    router = BucketRouter(_native_table(table).schema())
    return router if bucket_plan is None else router.with_bucket_plan(_bucket_plan_batch(table, bucket_plan))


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
    with closing(commit), commit_errors():
        return commit.plan_row_id_rewrite(converted, _native_snapshot(snapshot))


def check_row_id_conflicts(table, messages, latest_snapshot_id, check_from_snapshot):
    from pypaimon.execution.native.write.native_commit import prepare_native_row_id_conflict_check
    commit, native_messages = prepare_native_row_id_conflict_check(table, messages)
    failure = None
    try:
        with commit_errors():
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
