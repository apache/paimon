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

"""Native row-ID updates for data-evolution tables."""

import json

import pyarrow as pa

from pypaimon.execution.native.read.builder import _with_snapshot
from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import AtomicType, RowType, is_blob_file_field
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.native.table import _native_table
from pypaimon.write.table_update_by_row_id import TableUpdateByRowId
from pypaimon.execution.common.row_input import normalize_row_ids, row_to_named_values, row_update_values


def _new_update(table, commit_user, columns=None, *, stream=False, plan=None, owner=None):
    """Derive each operation from the original SDK builder, or restore it after transport."""
    from pypaimon.execution.native.write.builder import _WriteContext
    native = _native_table(table)
    context = getattr(owner, '_write_context', None)
    if (context is None or context.native is not native or context.user != commit_user
            or context.stream != stream):
        context = _WriteContext(native, stream, commit_user)
    update = context.builder.new_update(update_cols=columns)
    if plan is None:
        return _with_snapshot(table, update)
    from pypaimon_rust import Plan, RowIdPlan
    if not isinstance(plan, (Plan, RowIdPlan)):
        raise ValueError('Row-ID plan and table must use the same execution backend')
    update.with_plan(plan)
    return update


def create_native_update(table, commit_user, columns, *, owner=None, commit_identifier=None):
    """Use the public core updater for direct and grouped row-ID updates."""
    stream = commit_identifier is not None
    writer = _new_update(table, commit_user, columns, stream=stream, owner=owner)
    return NativeTableUpdate(table, writer, commit_identifier)


def create_native_update_by_row_id(table, commit_user, commit_identifier, plan=None, *, stream=None, owner=None):
    """Create a core updater sharing one snapshot across incremental calls."""
    if stream is None:
        stream = commit_identifier != BATCH_COMMIT_IDENTIFIER
    update = _new_update(table, commit_user, stream=stream, plan=plan, owner=owner)
    writer = update.new_update_by_row_id(commit_identifier) if stream else update.new_update_by_row_id()
    return NativeTableUpdateByRowId(table, commit_user, commit_identifier, writer)


def _simple_projection(table, names):
    if not isinstance(names, (list, tuple)) or not all(isinstance(name, str) for name in names):
        return False
    if len(set(names)) != len(names):
        return False
    return all(name in ('_ROW_ID', '_SEQUENCE_NUMBER') or
               (name in table.field_dict and isinstance(table.field_dict[name].type, AtomicType))
               for name in names)


def create_native_shard_updator(table, commit_user, projection, columns, shard, shard_count,
                                stream=False, plan=None, owner=None):
    """Core owns whole-file sharding, the captured reader and positional updates."""
    update = _new_update(table, commit_user, columns, stream=stream, plan=plan, owner=owner)
    names = table.field_names if projection is None else projection
    if _simple_projection(table, names):
        writer = update.new_shard_updator(shard, shard_count, projection=names)
        return NativeShardTableUpdator(None, writer)

    read_builder = table.new_read_builder()
    if projection is not None:
        read_builder.with_projection(projection)
    read = read_builder.new_read()
    read_type = runtime_read_type(RowType(True, read_builder.read_type()))
    writer = update.new_shard_updator(
        shard, shard_count, read_type=json.dumps(read_type.to_dict()))
    return NativeShardTableUpdator(read, writer)


class NativeShardTableUpdator:
    """Transport Arrow batches and commit messages for a core shard updater."""

    def __init__(self, read, writer):
        self._writer = writer
        self._read = read

    def arrow_reader(self):
        reader = self._writer.arrow_reader()
        if self._read is not None:
            from pypaimon.execution.native.read.table_read import project_reader
            reader = project_reader(reader, self._read)
        return pa.RecordBatchReader.from_stream(reader)

    def update_by_arrow_batch(self, data):
        self._writer.update_by_arrow_batch(data)

    def prepare_commit(self):
        return self._writer.prepare_commit()

    def close(self):
        self._writer.close()


def upsert_by_key(table, commit_user, data, keys, columns, *, owner=None, stream=False):
    """The SDK validates keys before inspecting an iterator or invoking the row adapter."""
    from pypaimon.table.row.internal_row import InternalRow

    writer = _new_update(table, commit_user, columns, owner=owner, stream=stream)
    if isinstance(data, (pa.Table, pa.RecordBatch)):
        return writer.upsert_by_key(data, keys)
    if isinstance(data, InternalRow):
        data = (data,)
    fields = [f for f in table.fields if is_blob_file_field(f) and f.name not in keys]
    if not fields:
        if isinstance(data, dict):
            return writer.upsert_by_key(data, keys)
        return writer.upsert_by_key(data, keys, row_adapter=lambda row: row_to_named_values(row, table.fields))

    from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
    blobs = NativeBlobRows(table.file_io)
    encode = blobs.row_encoder(table, fields)

    def adapt(row):
        return encode(row.copy() if isinstance(row, dict) else row_to_named_values(row, table.fields))

    writer.with_blob_uri_reader_factory(blobs)
    try:
        return writer.upsert_by_key(data, keys, row_adapter=adapt)
    finally:
        writer.with_blob_uri_reader_factory(None)
        blobs.clear()


def create_native_predicate_update(table, commit_user, predicate, *, commit_identifier=None, owner=None):
    from pypaimon.execution.native.read.builder import _predicate_to_native
    native_predicate = None if predicate is None else _predicate_to_native(predicate)
    writer = _new_update(table, commit_user, stream=commit_identifier is not None, owner=owner)
    return NativePredicateTableUpdate(writer, native_predicate, commit_identifier)


def create_native_delete(table, commit_user, plan=None, *, commit_identifier=None, owner=None):
    writer = _new_update(table, commit_user, plan=plan, stream=commit_identifier is not None, owner=owner)
    return NativeTableUpdate(table, writer, commit_identifier)


def create_native_row_id_delete(table, plan=None):
    """Adapt the direct deletion API to the existing core table updater."""
    return create_native_delete(table, table.new_batch_write_builder().commit_user, plan)


class NativeTableUpdate:
    """Forward row-ID operations to the Rust writer."""

    def __init__(self, table, writer, commit_identifier=None):
        self.table = table
        self.writer = writer
        self.commit_identifier = commit_identifier

    def update_by_arrow_with_row_id(self, data: pa.Table):
        if self.commit_identifier is None:
            return self.writer.update_by_arrow_with_row_id(data)
        return self.writer.update_by_arrow_with_row_id(data, self.commit_identifier)

    def update_by_arrow_batches_with_row_id(self, tables):
        return self.writer.update_by_arrow_batches_with_row_id(tables)

    def delete(self, row_ids):
        return self.delete_by_row_id(row_ids)

    def delete_by_row_id(self, row_ids):
        # Keep Python sequence coercion. Rust validates and casts Arrow chunks.
        if not isinstance(row_ids, (pa.Array, pa.ChunkedArray)):
            row_ids = normalize_row_ids(row_ids)
        if self.commit_identifier is None:
            return self.writer.delete_by_row_id(row_ids)
        return self.writer.delete_by_row_id(row_ids, self.commit_identifier)


class NativeTableUpdateByRowId(TableUpdateByRowId):
    """Adapt Python row inputs around the core incremental Arrow updater."""

    def __init__(self, table, commit_user, commit_identifier, writer):
        self.table = table
        self.commit_user = commit_user
        self.commit_identifier = commit_identifier
        self.writer = writer

    @property
    def commit_messages(self):
        return self.writer.commit_messages

    def update_columns(self, data, column_names):
        return self.writer.update_columns(data, column_names)

    def update_rows_columns(self, rows, row_ids_by_row, column_names):
        values = row_update_values(self.table, rows, row_ids_by_row, column_names)
        fields = [field for field in self.table.fields
                  if field.name in column_names and is_blob_file_field(field)]
        if not fields:
            messages = self.writer.update_rows_columns(values, row_ids_by_row, column_names)
        else:
            from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
            blobs = NativeBlobRows(self.table.file_io)
            encode = blobs.row_encoder(self.table, fields)
            for row, ids in zip(values, row_ids_by_row):
                if ids:
                    encode(row)
            self.writer.with_blob_uri_reader_factory(blobs)
            try:
                messages = self.writer.update_rows_columns(values, row_ids_by_row, column_names)
            finally:
                self.writer.with_blob_uri_reader_factory(None)
        return messages


class NativePredicateTableUpdate:
    """Convert predicate update inputs for the core updater."""

    def __init__(self, writer, predicate, commit_identifier=None):
        self.writer = writer
        self.predicate = predicate
        self.identifiers = () if commit_identifier is None else (commit_identifier,)

    def update(self, assignments, read_columns):
        return self.writer.update_by_predicate(
            self.predicate, dict(assignments), *self.identifiers, read_columns=list(read_columns or ()))

    def delete(self):
        return self.writer.delete_by_predicate(self.predicate, *self.identifiers)
