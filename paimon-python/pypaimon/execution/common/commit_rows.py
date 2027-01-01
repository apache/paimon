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

"""Encode Java v14 commit messages and their binary metadata rows for both backends."""

import struct
from typing import TYPE_CHECKING, List

from pypaimon.execution.common.commit import conflict_baseline
from pypaimon.common.binary_io import BinaryWriter, binary_array_header, round_to_word
from pypaimon.common.data_file_meta_serializer import serialize_data_file_meta
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.common.generic_row_codec import GenericRowSerializer
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.execution.common.commit_message import CommitMessage

if TYPE_CHECKING:
    from pypaimon.manifest.schema.index_file_meta import IndexFileMeta


def _fields(types):
    return [DataField(i, str(i), AtomicType(t)) for i, t in enumerate(types)]


_INDEX_FIELDS = _fields(['STRING', 'STRING', 'BIGINT', 'BIGINT', 'BYTES',
                         'STRING', 'BYTES'])
_DV_FIELDS = _fields(['STRING', 'INT', 'INT', 'BIGINT'])
_GLOBAL_FIELDS = _fields(['BIGINT', 'BIGINT', 'INT', 'BYTES', 'BYTES', 'BYTES'])


def _row(values, fields):
    return GenericRowSerializer.to_bytes(GenericRow(values, fields))[4:]


def _array_rows(rows: List[bytes]) -> bytes:
    count = len(rows)
    header = binary_array_header(count)
    data = bytearray(round_to_word(header + count * 8))
    struct.pack_into('<i', data, 0, count)
    for i, row in enumerate(rows):
        offset = len(data)
        data.extend(row)
        data.extend(b'\x00' * (round_to_word(len(row)) - len(row)))
        struct.pack_into('<Q', data, header + i * 8,
                         (offset << 32) | len(row))
    return bytes(data)


def _int_array(values: List[int]) -> bytes:
    header = binary_array_header(len(values))
    data = bytearray(round_to_word(header + len(values) * 4))
    struct.pack_into('<i', data, 0, len(values))
    for i, value in enumerate(values):
        struct.pack_into('<i', data, header + i * 4, value)
    return bytes(data)


def _index_row(meta: 'IndexFileMeta') -> bytes:
    dv = None
    if meta.dv_ranges is not None:
        dv = _array_rows([
            _row([value.data_file_name, value.offset, value.length,
                  value.cardinality], _DV_FIELDS)
            for value in meta.dv_ranges.values()
        ])
    global_meta = None
    if meta.global_index_meta is not None:
        value = meta.global_index_meta
        global_meta = _row([
            value.row_range_start, value.row_range_end, value.index_field_id,
            _int_array(value.extra_field_ids)
            if value.extra_field_ids is not None else None,
            value.index_meta, value.source_meta,
        ], _GLOBAL_FIELDS)
    return _row([meta.index_type, meta.file_name, meta.file_size,
                 meta.row_count, dv, meta.external_path, global_meta],
                _INDEX_FIELDS)


def _write_list(writer: BinaryWriter, values, encode):
    writer.i32(len(values))
    for value in values:
        row = encode(value)
        writer.i32(len(row))
        writer.take(row)


def serialize_commit_message(message: CommitMessage,
                             partition_fields: List[DataField]) -> bytes:
    """Return the unframed Java v14 ``CommitMessageSerializer.serialize`` bytes."""
    writer = BinaryWriter()
    check = conflict_baseline(message)
    if len(message.partition) != len(partition_fields):
        raise ValueError('partition arity does not match partition fields')
    partition = GenericRowSerializer.to_bytes(GenericRow(list(message.partition), partition_fields))
    writer.i32(len(partition))
    writer.take(partition)
    writer.i32(message.bucket)
    writer.u8(1 if message.total_buckets is not None else 0)
    if message.total_buckets is not None:
        writer.i32(message.total_buckets)
    for values in (message.new_files, message.deleted_files,
                   message.changelog_files):
        _write_list(writer, values, serialize_data_file_meta)
    for values in (message.index_adds, message.index_deletes):
        _write_list(writer, values, lambda entry: _index_row(entry.index_file))
    for values in (message.compact_before, message.compact_after,
                   message.compact_changelog_files):
        _write_list(writer, values, serialize_data_file_meta)
    for values in (message.compact_index_adds, message.compact_index_deletes):
        _write_list(writer, values, lambda entry: _index_row(entry.index_file))
    writer.u8(0 if check is None else 1)
    if check is not None:
        writer.i64(check)
    return writer.finish()
