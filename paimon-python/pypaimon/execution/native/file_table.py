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

"""Plan and read catalog-backed Format and Object tables through Rust."""

import json
from copy import copy
from urllib.parse import quote

import pyarrow as pa

from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.where_parser import _cast_literal
from pypaimon.execution.native.read.builder import _configure_native_read_builder
from pypaimon.execution.native.table import _native_table
from pypaimon.read.plan import Plan
from pypaimon.read.read_builder import _normalize_filter
from pypaimon.table.format.format_data_split import FormatDataSplit
from pypaimon.table.format.format_read_builder import FormatReadBuilder
from pypaimon.table.object.object_read_builder import ObjectReadBuilder
from pypaimon.table.object.object_split import ObjectSplit
from pypaimon.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA
from pypaimon.table.source import TableRead, TableScan


def public_path(path):
    # LocalFileIO decodes a file URI once. Keep partition escapes such as %2F literal.
    return quote(path, safe=':/') if path.startswith('file:') else path


class _FileReadBuilder:
    def with_filter(self, predicate):
        self._predicate = _normalize_filter(predicate, self.table.fields)
        return self

    def new_scan(self):
        return _FileScan(copy(self))

    def new_read(self):
        return self._project_reader(_FileRead(copy(self)))

    def _filter(self):
        return self._predicate

    def _builder(self):
        self.table._validate_read_options()
        return _configure_native_read_builder(
            _native_table(self.table).new_read_builder(), self._filter(), self._limit, self._projection or None)


class RustObjectReadBuilder(_FileReadBuilder, ObjectReadBuilder):
    def arrow_schema(self):
        if self._projection:
            return pa.schema([OBJECT_TABLE_ARROW_SCHEMA.field(name) for name in self._projection])
        return OBJECT_TABLE_ARROW_SCHEMA

    def _split(self, split):
        return ObjectSplit(self.table.file_io, self.table.location(), split)


def _arrow_schema(fields):
    from pypaimon_rust.data import read_arrow_schema
    return read_arrow_schema(json.dumps([f.to_dict() for f in fields]))


def _timestamp_literals(predicate, fields):
    # SQL keeps timestamp literals as strings. Passing Arrow scalars to Rust
    # preserves the declared precision even for nanoseconds and projected-out fields.
    if not predicate or not predicate.literals:
        return predicate
    if predicate.method in ('and', 'or'):
        return predicate.new_literals([_timestamp_literals(child, fields) for child in predicate.literals])
    field = fields.get(predicate.field)
    if (field and getattr(field.type, 'type', '').startswith('TIMESTAMP')
            and any(isinstance(v, str) for v in predicate.literals)):
        target = _arrow_schema([field]).field(0).type
        return predicate.new_literals([pa.scalar(v).cast(target) if isinstance(v, str) else v
                                       for v in predicate.literals])
    return predicate


class RustFormatReadBuilder(_FileReadBuilder, FormatReadBuilder):
    def arrow_schema(self):
        return _arrow_schema(self.read_type())

    def _filter(self):
        if not self._partition_filter and self._predicate is None:
            return None
        fields = {f.name: f for f in self.table.fields}
        if not self._partition_filter:
            return _timestamp_literals(self._predicate, fields)
        pb = PredicateBuilder(self.table.fields)
        predicates = []
        for key, value in self._partition_filter.items():
            if key not in self.table.partition_keys:
                raise ValueError(f"Unknown partition column: {key}")
            literal = _cast_literal(value, fields[key].type.type) if isinstance(value, str) else value
            predicates.append(pb.is_null(key) if literal is None else pb.equal(key, literal))
        if self._predicate is not None:
            predicates.append(self._predicate)
        return _timestamp_literals(pb.and_predicates(predicates), fields)

    def _split(self, split):
        file, = split.files()
        default = self.table.partition_default_name()
        partition = {key: None if value == default else value for key, value in split.partition().items()}
        return FormatDataSplit(public_path(file.path), file.file_size, partition or None, split)


class _FileScan(TableScan):
    def __init__(self, builder):
        self.builder = builder

    def plan(self):
        splits = self.builder._builder().new_scan().plan().splits()
        return Plan(_splits=[self.builder._split(split) for split in splits])


class _FileRead(TableRead):
    def __init__(self, builder):
        self.builder = builder

    def _batches(self, splits):
        native = [split._native_split for split in splits]
        if not native or self.builder._limit == 0:
            return
        if any(split is None for split in native):
            raise ValueError("Native reads require splits planned by the native table")
        stream = self.builder._builder().new_read().read_arrow(native, ordered=True)
        try:
            yield from stream
        finally:
            stream.close()

    def to_arrow_batch_reader(self, splits):
        return pa.RecordBatchReader.from_batches(self.builder.arrow_schema(), self._batches(splits))

    def to_arrow(self, splits):
        return self.to_arrow_batch_reader(splits).read_all()

    def to_iterator(self, splits):
        for batch in self._batches(splits):
            for i in range(batch.num_rows):
                yield batch.slice(i, 1)
