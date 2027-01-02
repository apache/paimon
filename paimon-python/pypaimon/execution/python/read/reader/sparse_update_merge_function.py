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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from struct import Struct

from pypaimon.execution.python.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind


_UNKNOWN_SEQUENCE = -1
_DRAFT_RAW_WITH_WRITER = -2
_DRAFT_MERGED_WITH_WRITER = -3
_SEQUENCE = Struct('>q')
_FIELD_VERSION = Struct('>iq')
_DRAFT_FIELD_VERSION = Struct('>iq16x')


def sparse_update_metadata(field_ids):
    """The Java raw-row header followed by a little-endian BitSet of field IDs."""
    bitmap = 0
    for field_id in field_ids:
        bitmap |= 1 << field_id
    return _SEQUENCE.pack(_UNKNOWN_SEQUENCE) + bitmap.to_bytes((bitmap.bit_length() + 7) // 8, 'little')


class SparseUpdateMergeFunction:
    """Keep the latest supplied value per field and the earliest row's defaults."""

    def __init__(self, key_arity, field_ids, *, keep_metadata=True):
        self._key_arity = key_arity
        self._field_ids = tuple(field_ids)
        self._positions = {field_id: i for i, field_id in enumerate(self._field_ids)}
        self._keep_metadata = keep_metadata
        self.reset()

    def reset(self):
        self._key = None
        self._values = [None] * len(self._field_ids)
        self._field_sequences = [_UNKNOWN_SEQUENCE] * len(self._field_ids)
        self._creation_sequence = (1 << 63) - 1
        self._latest_sequence = _UNKNOWN_SEQUENCE

    def add(self, kv):
        self._key = tuple(kv.key.get_field(i) for i in range(self._key_arity))
        self._latest_sequence = max(self._latest_sequence, kv.sequence_number)
        value = kv.value
        metadata = value.get_field(len(self._field_ids))
        if metadata is None:
            raise ValueError('Missing _SPARSE_UPDATE metadata in a sparse-update data file')
        header, = _SEQUENCE.unpack_from(metadata)
        offset = _SEQUENCE.size
        original = header in (_UNKNOWN_SEQUENCE, _DRAFT_RAW_WITH_WRITER)
        if original:
            creation_sequence = kv.sequence_number
            if header == _DRAFT_RAW_WITH_WRITER:
                offset += 16  # The draft stored a 128-bit writer ID.
        elif header == _DRAFT_MERGED_WITH_WRITER:
            creation_sequence, = _SEQUENCE.unpack_from(metadata, offset)
            offset += _SEQUENCE.size + 16
        else:
            creation_sequence = header
        if len(metadata) < offset:
            raise ValueError('Truncated _SPARSE_UPDATE metadata')

        if creation_sequence < self._creation_sequence:
            self._creation_sequence = creation_sequence
            for i, sequence in enumerate(self._field_sequences):
                if sequence == _UNKNOWN_SEQUENCE:
                    self._values[i] = value.get_field(i)

        versions = memoryview(metadata)[offset:]
        if original:
            supplied = int.from_bytes(versions, 'little')
            for i, field_id in enumerate(self._field_ids):
                if supplied & (1 << field_id):
                    self._update_field(value, i, kv.sequence_number)
        else:
            version = _DRAFT_FIELD_VERSION if header == _DRAFT_MERGED_WITH_WRITER else _FIELD_VERSION
            for field_id, sequence in version.iter_unpack(versions):
                position = self._positions.get(field_id)
                if position is not None:
                    self._update_field(value, position, sequence)

    def _update_field(self, row, position, sequence):
        if sequence >= self._field_sequences[position]:
            self._field_sequences[position] = sequence
            self._values[position] = row.get_field(position)

    def get_result(self):
        if self._key is None:
            return None
        values = tuple(self._values)
        if self._keep_metadata:
            metadata = bytearray(_SEQUENCE.pack(self._creation_sequence))
            for field_id, sequence in zip(self._field_ids, self._field_sequences):
                if sequence != _UNKNOWN_SEQUENCE:
                    metadata.extend(_FIELD_VERSION.pack(field_id, sequence))
            values += (bytes(metadata),)
        return KeyValue(self._key_arity, len(values)).replace(
            self._key + (self._latest_sequence, RowKind.INSERT.value) + values)
