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

"""Binary file rows shared by the Java v14 codec and native metadata imports."""

from dataclasses import replace
from itertools import compress
import struct
from typing import List

from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.read.split_serializer import _binary_array_header, _round_to_word, _serialize_data_file_meta
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.row.generic_row import GenericRow, GenericRowSerializer


class _NonEmptyIncrements(list):
    """File-store increments already filtered by a coordinator such as Ray."""


def messages_for_commit(table, messages):
    # Format committers validate every message before an overwrite can clear a partition.
    from pypaimon.table.table import Table
    if table._table_type_name == Table.FORMAT_TABLE:
        return list(messages)
    if isinstance(messages, _NonEmptyIncrements):
        return messages
    if not isinstance(messages, (list, tuple)):
        messages = list(messages)
    if len(messages) > 1:
        bulk = getattr(type(messages[0]), '_non_empty_mask', None)
        if bulk is not None:
            mask = bulk(messages)
            if mask is not None:
                return _NonEmptyIncrements(compress(messages, mask))
    return _NonEmptyIncrements(message for message in messages if not message.is_empty())


def partition_row(message, fields):
    if len(message.partition) != len(fields):
        raise ValueError('partition arity does not match partition fields')
    return GenericRowSerializer.to_bytes(GenericRow(list(message.partition), fields))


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
    header = _binary_array_header(count)
    data = bytearray(_round_to_word(header + count * 8))
    struct.pack_into('<i', data, 0, count)
    for i, row in enumerate(rows):
        offset = len(data)
        data.extend(row)
        data.extend(b'\x00' * (_round_to_word(len(row)) - len(row)))
        struct.pack_into('<Q', data, header + i * 8,
                         (offset << 32) | len(row))
    return bytes(data)


def _int_array(values: List[int]) -> bytes:
    header = _binary_array_header(len(values))
    data = bytearray(_round_to_word(header + len(values) * 4))
    struct.pack_into('<i', data, 0, len(values))
    for i, value in enumerate(values):
        struct.pack_into('<i', data, header + i * 4, value)
    return bytes(data)


def _index_row(meta: IndexFileMeta) -> bytes:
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


def _file_row(meta):
    # A local file_path is not Java's externalPath field.
    return _serialize_data_file_meta(replace(meta, file_path=None), '')
