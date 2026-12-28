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

from dataclasses import asdict

from pypaimon.common.json_util import JSON
from pypaimon.common.native_support import unsupported_native
from pypaimon.execution.native.table import _catalog_metastore
from pypaimon.utils.file_store_path_factory import canonical_data_file_path
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.commit_message_serializer import serialize_commit_message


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
    native_table = create_native_write_table(table)
    if batch or overwrite_partition is not None:
        builder = native_table.new_batch_write_builder().with_commit_user(commit_user)
        if overwrite_partition is not None:
            builder = builder.with_overwrite(overwrite_partition)
        return builder.new_commit()
    return native_table.new_stream_write_builder().with_commit_user(commit_user).new_commit()


def _rest_catalog_supported(table):
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.execution.native.catalog.rust_catalog import native_file_io_supported
    from pypaimon.table.table_factory import is_rust_table

    environment = table.catalog_environment
    loader = getattr(environment, 'catalog_loader', None)
    context = loader.context() if _catalog_metastore(loader) == 'rest' else None
    return (is_rust_table(table)
            and type(environment) is CatalogEnvironment
            and native_file_io_supported(table.file_io, rest=True)
            and environment.supports_version_management
            and _rest_source_uuid(table) is not None
            and context is not None
            and context.options is not None)


def _rest_source_uuid(table):
    """Identity of the catalog table used to reconstruct a copied FUSE view."""
    if table.catalog_environment.uuid is not None:
        return table.catalog_environment.uuid
    from pypaimon.execution.native.table import _validate_native_fuse_binding
    try:
        original = _validate_native_fuse_binding(table)
        if table._native is None or original != table._file_io_identifier or original == table.identifier:
            return None
        return table._native.uuid()
    except (ValueError, RuntimeError):
        return None


def _native_rest_table(table):
    from pypaimon.execution.native.table import _native_table

    # RESTSnapshotCommit publishes with the captured UUID. Opening the table
    # again here would bind a different schema, FileIO and authorization session.
    native = _native_table(table, for_write=True)
    if (native.location() != table.table_path or native.uuid() != _rest_source_uuid(table)
            or native.branch() != table.current_branch()):
        unsupported_native("the current REST table identity")
    return native


def create_native_write_table(table):
    """Preserve the resolved schema and the catalog's publication route."""
    from pypaimon.execution.native.table import _native_table
    from pypaimon_rust import TableType

    environment = table.catalog_environment
    if (environment.catalog_loader and environment.supports_version_management
            and table.table_type in (TableType.TABLE, TableType.MATERIALIZED_TABLE)):
        if not _rest_catalog_supported(table):
            unsupported_native("this REST catalog or FileIO")
        return _native_rest_table(table)
    return _native_table(table, for_write=True)


def to_native_commit_messages(table, messages):
    from pypaimon_rust import TableType
    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import staged_files
        return staged_files(messages)
    from pypaimon_rust.datafusion import CommitMessage as NativeCommitMessage

    def convert(message):
        if isinstance(message, _PreparedMessage) and message._unchanged():
            # Java v14 does not carry the source table of a worker message.
            if message._table is None:
                target = canonical_data_file_path(table, message.partition, message.bucket, "")
                if target.rstrip("/") != message._bucket_path:
                    raise ValueError("Commit message belongs to a different table")
            return message._native
        validate_file_store_messages(table, [message])
        payload = serialize_commit_message(message, table.partition_keys_fields)
        return NativeCommitMessage.deserialize(payload, version=14)

    return [convert(message) for message in messages]


def _message_fields(message):
    from pypaimon.table.row.binary_row import BinaryRow

    # BinaryRow has identity equality. Its serialized bytes carry the stats.
    def fields(items):
        return {name: value.data if isinstance(value, BinaryRow) else value for name, value in items}

    return asdict(message, dict_factory=fields)


class _PreparedMessage(CommitMessage):
    """Reuse the SDK message across inspection, transport and commit."""

    # dataclasses.replace reconstructs a message from its public fields.
    # Keep CommitMessage.__init__ for that path.
    _native = None
    _original = None

    @classmethod
    def from_native(cls, table, message):
        prepared = cls.__new__(cls)
        prepared._partition_fields = table.partition_keys_fields
        prepared._key_fields = table.trimmed_primary_keys_fields
        prepared._table = table
        prepared._native = message
        return prepared

    def _unchanged(self):
        return self._native is not None and (self._original is None or _message_fields(self) == self._original)

    def _materialize(self):
        if self._native is None or self._original is not None:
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
        # File and index metadata can be edited in place. Capture their fields
        # only when a caller asks to see the mutable Python representation.
        self._original = _message_fields(converted)
        vars(self).update(vars(converted))

    def _path(self, name):
        if self._table is None:
            return self._bucket_path + "/" + name
        return canonical_data_file_path(self._table, self.partition, self.bucket, name)

    def __getattribute__(self, name):
        if name in CommitMessage.__dataclass_fields__ and self._native is not None and self._original is None:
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
        if not self._unchanged():
            return {name: getattr(self, name) for name in CommitMessage.__dataclass_fields__}
        # Transport only the Java v14 body and the layout needed for field access.
        # Neither the catalog nor its credentials belong in a commit message.
        return dict(_native=self._native.serialize(), _table=None,
                    _partition_fields=self._partition_fields, _key_fields=self._key_fields,
                    _bucket_path=self._path("").rstrip("/"))

    def __setstate__(self, state):
        if "_native" in state:
            from pypaimon_rust import CommitMessage as NativeCommitMessage
            state["_native"] = NativeCommitMessage.deserialize(state["_native"])
        vars(self).update(state)

    def is_empty(self):
        if self._native is None or self._original is not None:
            return super().is_empty()
        return self._native.is_empty()

    def written_files(self):
        if self._native is None or self._original is not None:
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

    native = create_native_commit(table, 'row-id-conflict-check', batch=True)
    try:
        converted = to_native_commit_messages(table, messages)
    except BaseException:
        try:
            native.close()
        except BaseException:
            pass
        raise
    return NativeTableCommit(native, is_batch=True), converted


def native_commit_callback(table, callbacks):
    """Translate the native notification into the existing Python context."""
    from pypaimon.execution.native.read.file_scan import manifest_entry
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.write.commit_callback import CommitCallbackContext

    def notify(native_context):
        entries = [manifest_entry(table, entry) for entry in native_context.commit_entries]
        context = CommitCallbackContext(
            JSON.from_json(native_context._snapshot_json(), Snapshot), entries, native_context.identifier)
        for callback in callbacks:
            callback.call(context)

    return notify
