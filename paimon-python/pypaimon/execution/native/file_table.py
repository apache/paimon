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

"""Adapt public Format Table metadata to and from Rust."""

import json
from urllib.parse import quote

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.where_parser import _cast_literal
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage
from pypaimon.table.format.format_data_split import FormatDataSplit
from pypaimon.table.sink import WrittenFile


def public_path(path):
    # LocalFileIO decodes a file URI once. Keep partition escapes such as %2F literal.
    return quote(path, safe=':/') if path.startswith('file:') else path


def format_arrow_schema(fields):
    from pypaimon_rust.data import read_arrow_schema
    return read_arrow_schema(json.dumps([f.to_dict() for f in fields]))


def timestamp_literals(predicate, fields):
    # SQL keeps timestamp literals as strings. Passing Arrow scalars to Rust
    # preserves the declared precision even for nanoseconds and projected-out fields.
    if not predicate or not predicate.literals:
        return predicate
    if predicate.method in ('and', 'or'):
        return predicate.new_literals([timestamp_literals(child, fields) for child in predicate.literals])
    field = fields.get(predicate.field)
    if (field and getattr(field.type, 'type', '').startswith('TIMESTAMP')
            and any(isinstance(v, str) for v in predicate.literals)):
        target = format_arrow_schema([field]).field(0).type
        return predicate.new_literals([pa.scalar(v).cast(target) if isinstance(v, str) else v
                                       for v in predicate.literals])
    return predicate


def partition_predicate(table, partition):
    if not partition:
        return None
    pb = PredicateBuilder(table.fields)
    predicates = []
    for key, value in partition.items():
        if key not in table.partition_keys:
            raise ValueError(f"Unknown partition column: {key}")
        literal = _cast_literal(value, table.field_dict[key].type.type) if isinstance(value, str) else value
        predicates.append(pb.is_null(key) if literal is None else pb.equal(key, literal))
    return timestamp_literals(pb.and_predicates(predicates), table.field_dict)


def format_split(table, split):
    file, = split.files()
    default = table.options.options.get(CoreOptions.PARTITION_DEFAULT_NAME)
    partition = {key: None if value == default else value for key, value in split.partition().items()}
    return FormatDataSplit(public_path(file.path), file.file_size, partition or None, split)


def format_messages(files):
    paths = [public_path(f.target_path()) for f in files]
    stats = [WrittenFile(f.target_path().rsplit('/', 1)[-1], *f.file_stats()) for f in files]
    return [FormatTableCommitMessage(paths, stats, staged=True, _native_messages=files)]


def staged_files(messages):
    files = []
    for msg in messages:
        if not isinstance(msg, FormatTableCommitMessage) or msg._native_messages is None:
            raise ValueError("Native format commit requires native messages")
        files.extend(msg._native_messages)
    return files
