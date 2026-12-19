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

import json
from urllib.parse import quote

import pyarrow as pa

from pypaimon.catalog.native_catalog import native_filesystem_path
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.where_parser import _cast_literal
from pypaimon.execution.native.read.builder import _configure_native_read_builder
from pypaimon.execution.native.table import _native_table
from pypaimon.read.plan import Plan
from pypaimon.read.read_builder import _normalize_scalar_literals
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage
from pypaimon.table.format.format_data_split import FormatDataSplit


def _public_path(path):
    # Rust returns storage paths. Python LocalFileIO decodes file: URIs once,
    # so an escaped slash in a partition directory must remain a literal %2F.
    return quote(path, safe=':/') if path.startswith('file:') else path


def _filter(table, predicate):
    # The SQL parser keeps timestamps as strings. Preserve their declared
    # precision when passing them to Rust along with Arrow scalar literals.
    predicate = _normalize_scalar_literals(predicate)
    if predicate is None or not predicate.literals:
        return predicate
    if predicate.method in ('and', 'or'):
        return predicate.new_literals([_filter(table, child) for child in predicate.literals])
    if predicate.field in table.field_names and any(isinstance(v, str) for v in predicate.literals):
        field = table.fields[table.field_names.index(predicate.field)]
        if getattr(field.type, 'type', '').startswith('TIMESTAMP'):
            target = _arrow_schema(table).field(field.name).type
            return predicate.new_literals([pa.scalar(v).cast(target) if isinstance(v, str) else v
                                           for v in predicate.literals])
    return predicate


def plan(scan):
    table = _native_table(scan.table)
    predicate = scan.predicate
    if scan.partition_filter:
        if not set(scan.partition_filter).issubset(scan.table.partition_keys):
            return Plan(_splits=[])
        pb = PredicateBuilder(scan.table.fields)
        predicates = []
        for key, value in scan.partition_filter.items():
            field = scan.table.fields[scan.table.field_names.index(key)]
            literal = _cast_literal(str(value), field.type.type) if value is not None else None
            predicates.append(pb.is_null(key) if literal is None else pb.equal(key, literal))
        predicate = pb.and_predicates(predicates)
    builder = _configure_native_read_builder(
        table.new_read_builder(), _filter(scan.table, predicate), None, None)
    splits = []
    for split in builder.new_scan().plan().splits():
        # FormatTableScan plans exactly one file per split.
        file, = split.files()
        splits.append(FormatDataSplit(_public_path(file.path), file.file_size, split.partition() or None, split))
    return Plan(_splits=splits)


def _batches(reader, splits):
    if not splits or reader.limit == 0:
        return
    table = _native_table(reader.table)
    builder = _configure_native_read_builder(
        table.new_read_builder(), _filter(reader.table, reader.predicate), reader.limit, reader.projection or None)
    try:
        native_splits = [
            s._native_split if s._native_split is not None else table._format_split_for_file(
                native_filesystem_path(str(s.file_path)), s.file_size,
                {key: None if value is None else str(value) for key, value in (s.partition or {}).items()},
            )
            for s in splits
        ]
        stream = builder.new_read().read_arrow(native_splits, ordered=True)
        try:
            yield from stream
        finally:
            stream.close()
    except (ValueError, OSError, RuntimeError) as exc:
        raise RuntimeError(f"Failed to read {splits[0].file_path}: {exc}") from exc


def to_arrow(reader, splits):
    batches = list(_batches(reader, splits))
    if batches:
        return pa.Table.from_batches(batches)
    schema = _arrow_schema(reader.table)
    if reader.projection:
        schema = pa.schema([schema.field(name) for name in reader.projection])
    return pa.Table.from_batches([], schema=schema)


def to_iterator(reader, splits):
    for batch in _batches(reader, splits):
        for i in range(batch.num_rows):
            yield batch.slice(i, 1)


def _arrow_schema(table):
    from pypaimon_rust.data import read_arrow_schema
    return read_arrow_schema(json.dumps([f.to_dict() for f in table.fields]))


def _write_builder(table, overwrite, static_partitions):
    # The writer and committer can be constructed on different workers.
    builder = _native_table(table, for_write=True).new_batch_write_builder().with_commit_user('pypaimon-format')
    return builder.with_overwrite(static_partitions or {}) if overwrite else builder


class NativeFormatTableWrite:
    def __init__(self, table, overwrite, static_partitions):
        self.table = table
        self._schema = _arrow_schema(table)
        self._writer = _write_builder(table, overwrite, static_partitions).new_write()
        self._messages = None

    def write_arrow_batch(self, data):
        # Use the declared Arrow types even when PyArrow inferred a wider
        # integer or a different list element name from Python values.
        if data.schema.equals(self._schema, check_metadata=True):
            self._writer.write_arrow(data)
        else:
            for batch in pa.Table.from_batches([data]).cast(self._schema).to_batches():
                self._writer.write_arrow(batch)

    def prepare_commit(self):
        if self._messages is None:
            messages = self._writer.prepare_commit()
            paths = [_public_path(m.target_path()) for m in messages]
            self._messages = [FormatTableCommitMessage(paths, messages)] if messages else []
        return self._messages

    def close(self):
        self._writer.close()


def _staged_files(messages):
    if any(message._native_messages is None for message in messages):
        raise ValueError("Native format commit requires staged files")
    return [file for message in messages for file in message._native_messages]


class NativeFormatTableCommit:
    def __init__(self, table, overwrite, static_partitions):
        self.table = table
        self._commit = _write_builder(table, overwrite, static_partitions).new_commit()
        self._committed = False

    def commit(self, messages):
        if self._committed:
            raise RuntimeError("FormatTableCommit supports only one commit.")
        files = _staged_files(messages)
        self._committed = True
        self._commit.commit(files)

    def abort(self, messages):
        self._commit.abort(_staged_files(messages))

    def close(self):
        self._commit.close()
