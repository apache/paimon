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

"""Keep prepared commits in Rust until Python accesses their mutable fields."""

from functools import cached_property

from pypaimon.common.json_util import JSON
from pypaimon.write.commit_callback import CommitCallbackContext
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.table import _native_table
from pypaimon.utils.file_store_path_factory import canonical_data_file_path
from pypaimon.utils.path import resolve_path
from pypaimon.write.commit_message import CommitMessage
from pypaimon.common.data_file_meta_serializer import serialize_data_file_meta as _file_row
from pypaimon.execution.common.commit import conflict_baseline
from pypaimon.execution.common.commit_rows import _index_row, partition_row


def validate_file_store_messages(table, messages):
    for message in messages:
        if (message.compact_before or message.compact_after
                or message.compact_changelog_files
                or message.compact_index_adds or message.compact_index_deletes):
            unsupported_native("compaction commit messages")
        partition = tuple(message.partition)
        for file in message.new_files + message.changelog_files:
            if file.external_path:
                continue
            expected = canonical_data_file_path(
                table, partition, message.bucket, file.file_name)
            if file.file_path and str(file.file_path) != expected:
                unsupported_native("non-canonical data file path")


def create_native_commit(table, commit_user, overwrite_partition=None, *, batch=False):
    """Use the same table and snapshot publisher as the native writer."""
    native_table = _native_table(table)
    if batch or overwrite_partition is not None:
        builder = native_table.new_batch_write_builder().with_commit_user(commit_user)
        if overwrite_partition is not None:
            builder = builder.with_overwrite(overwrite_partition)
        return builder.new_commit()
    return native_table.new_stream_write_builder().with_commit_user(commit_user).new_commit()


def to_native_commit_messages(table, messages, *, conflict_check=False):
    from pypaimon_rust import TableType
    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import staged_files
        return staged_files(messages)
    from pypaimon_rust.datafusion import CommitMessage as NativeCommitMessage

    def convert(message):
        if isinstance(message, _PreparedMessage) and message._table_location is not None:
            if message._table is not table:
                message._validate_target(table)
            if message._native is not None:
                return message._native
        baseline = conflict_baseline(message) if conflict_check else message.check_from_snapshot
        validate_file_store_messages(table, [message])
        # A mutable field escaped. Use the current Python metadata without
        # rebuilding a whole Java message just to parse it again in Rust.
        return NativeCommitMessage._from_file_rows(
            partition_row(message, table.partition_keys_fields), message.bucket,
            tuple([_file_row(file) for file in files] for files in (
                message.new_files, message.deleted_files, message.changelog_files)),
            tuple([_index_row(entry.index_file) for entry in entries] for entries in (
                message.index_adds, message.index_deletes)),
            total_buckets=message.total_buckets, check_from_snapshot=baseline)

    return [convert(message) for message in messages]


class _PreparedMessage(CommitMessage):
    """Reuse the SDK message across inspection, transport and commit."""

    # dataclasses.replace reconstructs a message from its public fields.
    # Keep CommitMessage.__init__ for that path.
    _native = None
    _table = None
    _table_location = None

    @classmethod
    def from_native(cls, table, message):
        prepared = cls.__new__(cls)
        prepared._partition_fields = table.partition_keys_fields
        prepared._key_fields = table.trimmed_primary_keys_fields
        prepared._table = table
        prepared._table_location = table.location()
        prepared._native = message
        return prepared

    def _serialize(self, partition_fields):
        if self._native is not None and self._partition_fields == partition_fields:
            return self._native.serialize()
        return super()._serialize(partition_fields)

    def _validate_target(self, table):
        # Different tables can share a data directory. Conversely, dynamic
        # partition options can change the bucket path under the same root.
        if resolve_path(self._table_location, ".") != resolve_path(table.location(), "."):
            raise ValueError("Commit message belongs to a different table")
        target = canonical_data_file_path(table, self.partition, self.bucket, "")
        if self._path("").rstrip("/") != target.rstrip("/"):
            raise ValueError("Commit message was prepared for a different bucket path")

    def _materialize(self):
        if self._native is None:
            return
        from pypaimon.execution.native.file_metadata import data_file, index_file
        from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
        from pypaimon.table.row.generic_row import GenericRow

        message = self._native
        partition, bucket = self.partition, message.bucket()
        data = message.new_files_increment()
        compact = message.compact_increment()

        def files(values):
            return [data_file(file, self._key_fields) for file in values]

        def indexes(kind, values):
            return [IndexManifestEntry(kind, GenericRow(list(partition), self._partition_fields),
                                       bucket, index_file(file)) for file in values]

        new_files = files(data.new_files())
        changelog_files = files(data.changelog_files())
        for file in new_files + changelog_files:
            if not file.external_path:
                file.file_path = self._path(file.file_name)
        converted = CommitMessage(
            partition=partition, bucket=bucket, total_buckets=message.total_buckets(),
            check_from_snapshot=message.check_from_snapshot(), new_files=new_files,
            deleted_files=files(data.deleted_files()), changelog_files=changelog_files,
            index_adds=indexes(0, data.new_index_files()), index_deletes=indexes(1, data.deleted_index_files()),
            compact_before=files(compact.compact_before()), compact_after=files(compact.compact_after()),
            compact_changelog_files=files(compact.changelog_files()),
            compact_index_adds=indexes(0, compact.new_index_files()),
            compact_index_deletes=indexes(1, compact.deleted_index_files()))
        # Once mutable metadata escapes, the Python fields are authoritative.
        # The native fast path only exposes immutable scalars and written_files().
        vars(self).update(vars(converted))
        self._native = None

    def _path(self, name):
        if self._table is None:
            return self._bucket_path + "/" + name
        return canonical_data_file_path(self._table, self.partition, self.bucket, name)

    def __getattribute__(self, name):
        if name in CommitMessage.__dataclass_fields__ and self._native is not None:
            if name in ('bucket', 'total_buckets', 'check_from_snapshot'):
                return getattr(self._native, name)()
            if name == 'partition':
                from pypaimon.table.row.generic_row import GenericRowDeserializer
                row = GenericRowDeserializer.from_bytes(self._native.partition(), self._partition_fields)
                return tuple(row.values)
            self._materialize()
        return super().__getattribute__(name)

    def __setattr__(self, name, value):
        if name in CommitMessage.__dataclass_fields__:
            self._materialize()
        super().__setattr__(name, value)

    def __getstate__(self):
        if self._native is None:
            state = {name: getattr(self, name) for name in CommitMessage.__dataclass_fields__}
            if self._table_location is not None:
                state.update(_table_location=self._table_location, _bucket_path=self._path("").rstrip("/"))
            return state
        # Transport only the Java v14 body and the layout needed for field access.
        # Neither the catalog nor its credentials belong in a commit message.
        return dict(_native=self._native.serialize(), _table=None, _table_location=self._table_location,
                    _partition_fields=self._partition_fields, _key_fields=self._key_fields,
                    _bucket_path=self._path("").rstrip("/"))

    def __setstate__(self, state):
        if "_native" in state:
            from pypaimon_rust import CommitMessage as NativeCommitMessage
            state["_native"] = NativeCommitMessage.deserialize(state["_native"])
        vars(self).update(state)

    @staticmethod
    def _non_empty_mask(messages):
        # Edited messages and custom hooks must observe their current Python fields.
        native = []
        for message in messages:
            if type(message) is not _PreparedMessage or message._native is None or 'is_empty' in vars(message):
                return None
            native.append(message._native)
        from pypaimon_rust.datafusion import CommitMessage as NativeCommitMessage
        return NativeCommitMessage._non_empty_mask(native)

    def is_empty(self):
        if self._native is None:
            return super().is_empty()
        return self._native.is_empty()

    def _added_index_count(self):
        if self._native is None:
            return super()._added_index_count()
        return len(self._native.new_files_increment().new_index_files())

    def _deleted_index_count(self):
        if self._native is None:
            return super()._deleted_index_count()
        return len(self._native.new_files_increment().deleted_index_files())

    def written_files(self):
        if self._native is None:
            return super().written_files()
        from pypaimon.table.sink import WrittenFile
        files = self._native.new_files_increment().new_files()
        return [WrittenFile(f.file_name, f.row_count, f.file_size) for f in files]


def from_native_commit_messages(table, messages):
    from pypaimon_rust import TableType
    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import format_messages
        return format_messages(messages)
    return [_PreparedMessage.from_native(table, message) for message in messages]


def native_commit_error(error):
    """Keep retry classification structured; never infer it from error text."""
    try:
        import pypaimon_rust
    except ImportError:
        return error
    from pypaimon.write.row_id_conflict import RowIdExistenceConflict

    if not isinstance(error, pypaimon_rust.RowIdExistenceConflict):
        return error
    return RowIdExistenceConflict._from_fields(
        file_name=error.file_name, first_row_id=error.first_row_id,
        row_count=error.row_count, bucket=error.bucket,
        current_first_row_id=error.current_first_row_id,
        current_row_count=error.current_row_count)


def prepare_native_row_id_conflict_check(table, messages):
    """Prepare a check without creating Python publication or conflict state."""
    from pypaimon.execution.native.write.commit import NativeTableCommit

    converted = to_native_commit_messages(table, messages, conflict_check=True)
    native = create_native_commit(table, 'row-id-conflict-check', batch=True)
    return NativeTableCommit(native, is_batch=True), converted


class _NativeCommitContext(CommitCallbackContext):
    """All listeners share the same lazily converted notification."""

    def __init__(self, table, context):
        self._table = table
        self._context = context
        self.identifier = context.identifier

    @property
    def snapshot_id(self):
        return self._context.snapshot_id

    @cached_property
    def snapshot(self):
        from pypaimon.snapshot.snapshot import Snapshot
        return JSON.from_json(self._context._snapshot_json(), Snapshot)

    @cached_property
    def commit_entries(self):
        from pypaimon.execution.native.read.file_scan import manifest_entries
        return manifest_entries(self._table, self._context.commit_entries)


def native_commit_callback(table, callbacks):
    def notify(native_context):
        context = _NativeCommitContext(table, native_context)
        for callback in callbacks:
            callback.call(context)

    return notify
