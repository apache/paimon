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
from pypaimon.execution.native.write.native_commit import from_native_commit_messages
from pypaimon.write.table_update_by_row_id import TableUpdateByRowId
from pypaimon.execution.common.row_input import normalize_row_ids, row_to_named_values, row_update_values, upsert_input


def _new_update(table, commit_user, columns=None, *, stream=False, plan=None):
    """Bind one Rust updater to the selected snapshot or captured file groups."""
    native_table = _native_table(table)
    builder = native_table.new_stream_write_builder() if stream else native_table.new_batch_write_builder()
    update = builder.with_commit_user(commit_user).new_update()
    if columns is not None:
        update.with_update_type(columns)
    if plan is None:
        return _with_snapshot(table, update)
    from pypaimon.execution.native.write.row_id_plan import mutation_plan
    update.with_plan(mutation_plan(table, plan))
    return update


def create_native_update(table, commit_user, columns):
    """Use the public core updater for direct and grouped row-ID updates."""
    return NativeBatchTableUpdate(table, _new_update(table, commit_user, columns))


def create_native_update_by_row_id(table, commit_user, commit_identifier, plan=None):
    """Create a core updater sharing one snapshot across incremental calls."""
    stream = commit_identifier != BATCH_COMMIT_IDENTIFIER
    update = _new_update(table, commit_user, stream=stream, plan=plan)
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
                                stream=False, plan=None):
    """Core owns whole-file sharding, the captured reader and positional updates."""
    update = _new_update(table, commit_user, columns, stream=stream, plan=plan)
    names = table.field_names if projection is None else projection
    if _simple_projection(table, names):
        writer = update.new_shard_updator(shard, shard_count, projection=names)
        return NativeShardTableUpdator(table, None, writer)

    read_builder = table.new_read_builder()
    if projection is not None:
        read_builder.with_projection(projection)
    read = read_builder.new_read()
    read_type = runtime_read_type(RowType(True, read_builder.read_type()))
    writer = update.new_shard_updator(
        shard, shard_count, read_type=json.dumps(read_type.to_dict()))
    return NativeShardTableUpdator(table, read, writer)


class NativeShardTableUpdator:
    """Transport Arrow batches and commit messages for a core shard updater."""

    def __init__(self, table, read, writer):
        self._table = table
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
        return from_native_commit_messages(self._table, self._writer.prepare_commit())

    def close(self):
        self._writer.close()


def create_native_upsert(table, commit_user, data, keys, columns):
    first, data = upsert_input(data, columns)
    return NativeTableUpsert(table, _new_update(table, commit_user, columns), keys, data, first)


def create_native_predicate_update(table, commit_user, predicate):
    from pypaimon.execution.native.read.builder import _predicate_to_native
    native_predicate = None if predicate is None else _predicate_to_native(predicate)
    return NativePredicateTableUpdate(table, _new_update(table, commit_user), native_predicate)


def create_native_delete(table, commit_user, plan=None):
    """Select Rust's deletion-vector writer for supported batch deletes."""
    return NativeBatchTableUpdate(table, _new_update(table, commit_user, plan=plan))


def create_native_row_id_delete(table, plan=None):
    """Adapt the direct deletion API to the existing core table updater."""
    return create_native_delete(table, table.new_batch_write_builder().commit_user, plan)


class NativeBatchTableUpdate:
    """Wrap public core operations and decode their commit messages."""

    def __init__(self, table, writer):
        self.table = table
        self.writer = writer

    def update_by_arrow_with_row_id(self, data: pa.Table):
        messages = self.writer.update_by_arrow_with_row_id(data)
        return from_native_commit_messages(self.table, messages)

    def update_by_arrow_batches_with_row_id(self, tables):
        messages = self.writer.update_by_arrow_batches_with_row_id(tables)
        return from_native_commit_messages(self.table, messages)

    def delete(self, row_ids):
        return self.delete_by_row_id(row_ids)

    def delete_by_row_id(self, row_ids):
        # Keep Python sequence coercion. Rust validates and casts Arrow chunks.
        if not isinstance(row_ids, (pa.Array, pa.ChunkedArray)):
            row_ids = normalize_row_ids(row_ids)
        messages = self.writer.delete_by_row_id(row_ids)
        return from_native_commit_messages(self.table, messages)


class NativeTableUpdateByRowId(TableUpdateByRowId):
    """Adapt Python row inputs around the core incremental Arrow updater."""

    def __init__(self, table, commit_user, commit_identifier, writer):
        self.table = table
        self.commit_user = commit_user
        self.commit_identifier = commit_identifier
        self.writer = writer

    @property
    def commit_messages(self):
        return from_native_commit_messages(self.table, self.writer.commit_messages)

    def update_columns(self, data, column_names):
        messages = self.writer.update_columns(data, column_names)
        return from_native_commit_messages(self.table, messages)

    def update_rows_columns(self, rows, row_ids_by_row, column_names):
        values = row_update_values(self.table, rows, row_ids_by_row, column_names)
        fields = [field for field in self.table.fields
                  if field.name in column_names and is_blob_file_field(field)]
        if not fields:
            messages = self.writer.update_rows_columns(values, row_ids_by_row, column_names)
        else:
            from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
            blobs = NativeBlobRows()
            encode = blobs.row_encoder(self.table, fields)
            for row, ids in zip(values, row_ids_by_row):
                if ids:
                    encode(row)
            self.writer.with_blob_uri_reader_factory(blobs)
            try:
                messages = self.writer.update_rows_columns(values, row_ids_by_row, column_names)
            finally:
                self.writer.with_blob_uri_reader_factory(None)
        return from_native_commit_messages(self.table, messages)


class NativeTableUpsert:
    """Submit Arrow tables or row-shape batches to the core Rust upsert writer."""

    def __init__(self, table, writer, keys, data, first):
        self.first = first
        self.table = table
        self.writer = writer
        self.keys = keys
        self.data = data

    def upsert(self):
        from pypaimon.execution.native.write.builder import prepare_native
        from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
        data = self.data
        blobs = None
        if not isinstance(self.first, (pa.Table, pa.RecordBatch)):
            fields = [f for f in self.table.fields if is_blob_file_field(f) and f.name not in self.keys]
            if not isinstance(self.first, dict):
                data = (row_to_named_values(row, self.table.fields) for row in data)
            elif fields:
                data = (row.copy() for row in data)
            if fields:
                blobs = NativeBlobRows()
                data = map(blobs.row_encoder(self.table, fields), data)
                self.writer.with_blob_uri_reader_factory(blobs)
        try:
            messages = prepare_native(self.writer.upsert_by_key, data, self.keys)
        finally:
            if blobs:
                blobs.clear()
        return from_native_commit_messages(self.table, messages)


class NativePredicateTableUpdate:
    """Convert operation inputs and commit messages around the core updater."""

    def __init__(self, table, writer, predicate):
        self.table = table
        self.writer = writer
        self.predicate = predicate

    def update(self, assignments, read_columns):
        return from_native_commit_messages(
            self.table,
            self.writer.update_by_predicate(
                self.predicate, dict(assignments), list(read_columns or ())))

    def delete(self):
        return from_native_commit_messages(
            self.table, self.writer.delete_by_predicate(self.predicate))
