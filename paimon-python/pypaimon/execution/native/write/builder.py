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
from typing import Dict, List

from pypaimon.execution.native.runtime import propagate_fork_safety_error, unsupported_native
from pypaimon.execution.common.write import BatchWriteBuilder, DistributedWrite, WriteBuilder, validate_bucket_plan
from pypaimon.execution.native.write.native_commit import commit_errors
from pypaimon.snapshot.snapshot import validate_commit_identifier
from pypaimon.table import sink


def new_builder(table, stream, user=None, overwrite=None, restore=None, *, fixed_bucket=False):
    from pypaimon.execution.native.table import _native_table
    native = _native_table(table)
    if fixed_bucket:
        builder = native.new_postpone_fixed_bucket_write_builder()
    elif stream:
        builder = native.new_stream_write_builder()
    else:
        builder = native.new_batch_write_builder()
    if user is not None:
        builder = builder.with_commit_user(user)
    if overwrite is not None:
        builder.with_overwrite(overwrite)
    if restore is not None:
        builder.with_restore_snapshot(restore)
    return builder


class _NativeWriteBuilder:
    _stream = False
    _fixed_bucket = False
    _bucket_plan = None

    def __init__(self, table):
        self.table = table
        self.static_partition = None
        self.restore_snapshot_id = None
        self._context = new_builder(table, self._stream, fixed_bucket=self._fixed_bucket)
        self.commit_user = self._context.commit_user()

    def with_commit_user(self, commit_user):
        super().with_commit_user(commit_user)
        self._context = None
        return self

    def _configured_builder(self):
        if self._context is None:
            self._context = prepare_native(new_builder, self.table, self._stream, self.commit_user,
                                           self.static_partition, self.restore_snapshot_id,
                                           fixed_bucket=self._fixed_bucket)
        return self._context

    def new_write(self):
        return prepare_native(create_native_write, self, self._configured_builder())

    def new_update(self):
        from pypaimon.execution.native.write.native_update import NativeBatchTableUpdate, NativeStreamTableUpdate
        update = NativeStreamTableUpdate if self._stream else NativeBatchTableUpdate
        return prepare_native(update, self.table, self.commit_user, self._configured_builder())

    def new_commit(self):
        from pypaimon.execution.native.write.native_commit import NativeBatchTableCommit, NativeStreamTableCommit
        if self._stream:
            return NativeStreamTableCommit(self.table, self.commit_user, context=self._configured_builder())
        return NativeBatchTableCommit(self.table, self.commit_user, self.static_partition,
                                      context=self._configured_builder())


class NativeStreamWriteBuilder(_NativeWriteBuilder, WriteBuilder):
    _stream = True


class NativeBatchWriteBuilder(_NativeWriteBuilder, BatchWriteBuilder):
    def overwrite(self, static_partition=None):
        super().overwrite(static_partition)
        self._context = None
        return self


class NativePostponeFixedBucketWriteBuilder(NativeBatchWriteBuilder):
    _fixed_bucket = True

    def new_update(self):
        # The specialized SDK builder only creates writers and committers.
        builder = NativeBatchWriteBuilder(self.table).with_commit_user(self.commit_user)
        if self.static_partition is not None:
            builder.overwrite(self.static_partition)
        return builder.new_update()

    def __init__(self, table, bucket_plan=None):
        super().__init__(table)
        self._bucket_plan = bucket_plan

    def with_bucket_plan(self, bucket_plan: Dict[tuple, int]):
        """Set the bucket count for each partition tuple in partition key order."""
        import pyarrow as pa
        from pypaimon.common.read_projection import table_arrow_schema

        validate_bucket_plan(self.table, bucket_plan)
        fields = [self.table.field_dict[name] for name in self.table.partition_keys]
        schema = table_arrow_schema(self.table, fields)
        # The count is positional because a partition may also be named total_buckets.
        columns = [pa.array([key[i] for key in bucket_plan], type=field.type) for i, field in enumerate(schema)]
        columns.append(pa.array(list(bucket_plan.values()), type=pa.int32()))
        self._bucket_plan = pa.RecordBatch.from_arrays(
            columns, schema=schema.append(pa.field('total_buckets', pa.int32(), nullable=False)))
        return self


def stream_write_builder(table):
    return NativeStreamWriteBuilder(table)


def postpone_write_builder(table, bucket_plan=None):
    return NativePostponeFixedBucketWriteBuilder(table, bucket_plan)


def prepare_native(factory, *args, preserve_user_errors=False, **kwargs):
    """Unwrap SDK fork errors without translating exceptions from user callbacks."""
    try:
        return factory(*args, **kwargs)
    except Exception as error:
        propagate_fork_safety_error(error)
        if (not preserve_user_errors and isinstance(error, NotImplementedError)
                and 'native.enabled=false' not in str(error)):
            unsupported_native(str(error))
        raise


def validate_restore_snapshot(owner, snapshot_id):
    if owner._fixed_bucket:
        owner.table._native_table().new_stream_write_builder().with_restore_snapshot(snapshot_id)
    else:
        owner._context = new_builder(owner.table, owner._stream, owner.commit_user,
                                     owner.static_partition, snapshot_id)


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


def create_row_id_update(table, commit_user, commit_identifier, precomputed=None):
    from pypaimon.execution.native.write.native_update import worker_update
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
    stream = commit_identifier != BATCH_COMMIT_IDENTIFIER
    update = prepare_native(worker_update, table, commit_user, precomputed, stream=stream)
    return update.new_update_by_row_id(commit_identifier) if stream else update.new_update_by_row_id()


def create_shard_update(table, projection, columns, commit_user, shard, count, plan):
    from pypaimon.execution.native.write.native_update import shard_updator, worker_update
    update = prepare_native(worker_update, table, commit_user, plan, columns=columns)
    return prepare_native(shard_updator, table, update, projection, shard, count)


def delete_planned_rows(table, plan, row_ids):
    from pypaimon.execution.native.write.native_update import worker_update
    update = prepare_native(worker_update, table, None, plan)
    return update.delete_by_row_id(row_ids)


def create_postpone_bucket_planner(table, bucket_plan=None, *, overwrite=False):
    from pypaimon.execution.native.table import _native_table
    builder = _native_table(table).new_postpone_fixed_bucket_write_builder()
    if bucket_plan is not None:
        builder.with_bucket_plan(bucket_plan)
    elif overwrite:
        builder.with_overwrite()
    return builder.new_bucket_planner()


def create_input_router(table, bucket_plan=None):
    from pypaimon_rust.datafusion import BucketRouter
    from pypaimon.execution.native.table import _native_table
    router = BucketRouter(_native_table(table).schema())
    return router if bucket_plan is None else router.with_bucket_plan(bucket_plan)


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
        from pypaimon.execution.native.table import new_read_builder
        table._require_file_store("snapshots")
        plan = new_read_builder(table).new_scan().plan(all_files=True)
    return RowIdPlan(plan)


def plan_row_id_rewrite(table, messages, snapshot):
    from contextlib import closing
    from pypaimon.execution.native.write.native_commit import prepare_native_row_id_conflict_check

    commit, converted = prepare_native_row_id_conflict_check(table, messages)
    with closing(commit), commit_errors():
        return commit.plan_row_id_rewrite(converted, snapshot)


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


def build_global_index(request, partition_filter, *, execute, execution, concurrency, ray_remote_args):
    from pypaimon.execution.native.write.native_index_build import build_native_global_index
    return prepare_native(build_native_global_index, request, partition_filter, execute=execute,
                          execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args)


def build_global_index_drop(request, partition_filter, *, execute, dry_run=False):
    from pypaimon.execution.native.write.native_index_build import build_native_global_index_drop
    return prepare_native(build_native_global_index_drop, request, partition_filter, execute=execute, dry_run=dry_run)


def merge_transforms():
    from pypaimon.execution.native.write import merge_transform
    return merge_transform


def create_native_write(owner, builder):
    if owner._fixed_bucket:
        return NativePostponeFixedBucketTableWrite(
            owner.table, owner.commit_user, owner.static_partition, owner._bucket_plan,
            builder.new_write(bucket_plan=owner._bucket_plan))
    writer = NativeStreamTableWrite if owner._stream else NativeBatchTableWrite
    return writer(owner.table, owner.commit_user, owner.static_partition, builder.new_write())


class NativeTableWrite(DistributedWrite):
    """Adapt Python inputs and commit messages to one Rust writer."""

    def __init__(self, table, commit_user, static_partition, native_writer):
        self.table = table
        self.commit_user = commit_user
        self.static_partition = static_partition
        self._execution = native_writer

    def with_write_type(self, write_cols):
        self._execution.with_write_type(list(write_cols))
        self.__dict__.pop('_input_schema', None)
        return self

    def with_blob_consumer(self, blob_consumer):
        if blob_consumer is None:
            self._execution.with_blob_consumer(None)
            return self
        if not callable(blob_consumer):
            raise TypeError('blob_consumer must be callable')
        from pypaimon.table.row.blob import BlobDescriptor

        def consume(field_name, encoded):
            descriptor = None if encoded is None else BlobDescriptor.deserialize(encoded)
            return blob_consumer(field_name, descriptor)

        self._execution.with_blob_consumer(consume)
        return self

    def with_blob_uri_reader_factory(self, uri_reader_factory):
        if uri_reader_factory is not None and not callable(getattr(uri_reader_factory, 'create', None)):
            raise TypeError('URI reader factory must provide callable create')
        self._execution.with_blob_uri_reader_factory(uri_reader_factory)
        return self

    def write_arrow(self, data, bucket=None):
        from pypaimon.schema.arrow_schema import normalize_arrow_times
        return self._execution.write_arrow(normalize_arrow_times(data), bucket)

    def write_arrow_batch(self, data, bucket=None):
        from pypaimon.schema.arrow_schema import normalize_arrow_times
        return self._execution.write_arrow_batch(normalize_arrow_times(data), bucket)

    @cached_property
    def _input_schema(self):
        return self._execution.input_schema()

    def write_pandas(self, dataframe):
        import pyarrow as pa
        self.write_arrow_batch(pa.RecordBatch.from_pandas(dataframe, schema=self._input_schema))

    def roll_before_group_if_needed(self, row_count):
        if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count <= 0:
            raise ValueError('Group row count must be a positive integer.')
        # Core detects payload changes across Arrow batches and rolls at the
        # actual video boundary, independently of a caller's group estimates.

    def write_row(self, row):
        return self._execution.write_row(row)

    def close(self):
        return self._execution.close()

    def abort(self):
        return self._execution.abort()


class NativeBatchTableWrite(NativeTableWrite, sink.BatchTableWrite):
    def prepare_commit(self) -> List[sink.BatchCommitMessage]:
        return self._execution.prepare_commit()


class NativeStreamTableWrite(NativeTableWrite):
    def prepare_commit(self, commit_identifier) -> List[sink.BatchCommitMessage]:
        return self._execution.prepare_commit(validate_commit_identifier(commit_identifier))


class NativePostponeFixedBucketTableWrite(NativeBatchTableWrite):
    """Fixed-bucket batches retain the standard native ownership contract.

    The Rust planner resolves bucket counts and passes its Arrow plan to
    the router and each worker through Ray.
    """

    def __init__(self, table, commit_user, static_partition, bucket_plan, native_writer):
        super().__init__(table, commit_user, static_partition, native_writer)
        self._bucket_plan = bucket_plan

    def _distributed_write_options(self, *, overwrite=False):
        if self._bucket_plan is not None:
            return {'postpone_bucket_plan': self._bucket_plan}
        planner = self.table._write.create_postpone_bucket_planner(self.table, overwrite=overwrite)
        return {'postpone_bucket_planner': planner}
