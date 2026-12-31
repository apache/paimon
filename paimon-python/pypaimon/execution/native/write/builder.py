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
from functools import cached_property
from typing import List

from pypaimon.execution.native.runtime import propagate_fork_safety_error, unsupported_native
from pypaimon.execution.common.write import BatchWriteBuilder, DistributedWrite, WriteBuilder
from pypaimon.execution.native.write.native_commit import commit_errors
from pypaimon.snapshot.snapshot import validate_commit_identifier
from pypaimon.table import sink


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
    _stream = False
    _fixed_bucket = False
    _bucket_plan = None

    def __init__(self, table):
        from pypaimon.execution.native.table import _native_table
        self.table = table
        self.static_partition = None
        self.restore_snapshot_id = None
        self._context = _WriteContext(_native_table(table), self._stream,
                                      fixed_bucket=self._fixed_bucket)
        self.commit_user = self._context.user

    def _configured_builder(self):
        from pypaimon.execution.native.table import _native_table
        native = _native_table(self.table)
        ctx = self._context
        if (ctx is None or ctx.native is not native or ctx.user != self.commit_user
                or ctx.overwrite != self.static_partition or ctx.restore != self.restore_snapshot_id):
            self._context = _WriteContext(native, self._stream, self.commit_user,
                                          self.static_partition, self.restore_snapshot_id,
                                          fixed_bucket=self._fixed_bucket)
        return self._context

    def new_write(self):
        context = prepare_native(self._configured_builder)
        return prepare_native(create_native_write, self.table, context, self._bucket_plan)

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
        from pypaimon.write.table_commit import BatchTableCommit, StreamTableCommit
        commit = (StreamTableCommit(self.table, context.user) if context.stream else
                  BatchTableCommit(self.table, context.user, context.overwrite))
        commit._write_context = context
        return commit


class NativeStreamWriteBuilder(_NativeWriteBuilder, WriteBuilder):
    _stream = True


class NativeBatchWriteBuilder(_NativeWriteBuilder, BatchWriteBuilder):
    pass


class NativePostponeFixedBucketWriteBuilder(_NativeWriteBuilder, BatchWriteBuilder):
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


def stream_write_builder(table):
    return NativeStreamWriteBuilder(table)


def postpone_write_builder(table, bucket_plan=None):
    return NativePostponeFixedBucketWriteBuilder(table, bucket_plan)


def prepare_native(factory, *args, **kwargs):
    """Preserve SDK fork errors even when an adapter wraps them."""
    try:
        return factory(*args, **kwargs)
    except Exception as error:
        propagate_fork_safety_error(error)
        if isinstance(error, NotImplementedError) and 'native.enabled=false' not in str(error):
            unsupported_native(str(error))
        raise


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
    from pypaimon.execution.native.write.native_update import update_template
    return prepare_native(update_template, owner, list(columns)).update_columns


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
    return prepare_native(create_native_update, update, update.update_cols)


def _predicate_writer(request, predicate):
    from pypaimon.execution.native.write.native_update import create_native_predicate_update
    return prepare_native(create_native_predicate_update, request, predicate)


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


def shard_update(request, shard, count, plan):
    from pypaimon.execution.native.write.native_update import create_native_shard_updator
    return prepare_native(create_native_shard_updator, request, shard, count, plan)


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


def row_id_update(request, commit_identifier, plan=None):
    from pypaimon.execution.native.write.native_update import create_native_update_by_row_id
    return prepare_native(create_native_update_by_row_id, request, commit_identifier, plan)


def create_row_id_update(table, commit_user, commit_identifier, precomputed=None):
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
    from pypaimon.write.table_update import BatchTableUpdate, StreamTableUpdate
    update = BatchTableUpdate if commit_identifier == BATCH_COMMIT_IDENTIFIER else StreamTableUpdate
    return row_id_update(update(table, commit_user), commit_identifier, precomputed)


def delete_planned_rows(table, plan, row_ids):
    from pypaimon.execution.native.write.native_update import create_native_update
    from pypaimon.write.table_update import BatchTableUpdate
    update = prepare_native(create_native_update, BatchTableUpdate(table, None), plan=plan)
    return update.delete_by_row_id(row_ids, coerce_sequence=True)


def delete_by_row_id(owner, row_ids, commit_identifier=None):
    update = row_update(owner)
    if owner._stream:
        return update.delete_by_row_id(row_ids, commit_identifier, coerce_sequence=True)
    return update.delete_by_row_id(row_ids, coerce_sequence=True)


def upsert(request, data, upsert_keys, commit_identifier):
    from pypaimon.execution.native.write.native_update import upsert_by_key
    # As for MERGE, the stream committer attaches the validated identifier.
    return prepare_native(upsert_by_key, request, data, upsert_keys)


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


def merge_into(request, source, on, when_matched, when_not_matched, commit_identifier):
    from pypaimon.execution.native.write.native_update import create_native_merge_into
    return create_native_merge_into(request, source, on, when_matched, when_not_matched, commit_identifier)


def merge_transforms():
    from pypaimon.execution.native.write import merge_transform
    return merge_transform


def create_native_write(table, context, bucket_plan=None):
    """Wrap one writer from the configured Rust builder."""
    if context.fixed_bucket:
        return NativePostponeFixedBucketTableWrite(
            table, context.user, context.overwrite, bucket_plan, context.builder.new_write(bucket_plan=bucket_plan))
    writer = NativeStreamTableWrite if context.stream else NativeBatchTableWrite
    return writer(table, context.user, context.overwrite, context.builder.new_write())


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
        return self._execution.write_arrow(data, bucket)

    def write_arrow_batch(self, data, bucket=None):
        return self._execution.write_arrow_batch(data, bucket)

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
        messages = self._execution.prepare_commit()
        from pypaimon_rust import TableType
        if self.table.table_type is TableType.FORMAT_TABLE:
            from pypaimon.execution.native.file_table import format_messages
            return format_messages(messages)
        return messages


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
        planner = self.table._write.create_postpone_bucket_planner(
            self.table, self._bucket_plan, overwrite=overwrite)
        return {'postpone_bucket_planner': planner}
