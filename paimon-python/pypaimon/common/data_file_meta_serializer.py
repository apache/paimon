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

"""DataFileMeta and SimpleStats rows shared by split and commit serialization."""

import struct
from typing import List, Optional

from pypaimon.common.binary_io import decode_long_array, decode_str_array, encode_long_array, encode_str_array
from pypaimon.data.timestamp import Timestamp
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.row.binary_row import BinaryRow
from pypaimon.execution.common.generic_row_codec import GenericRowDeserializer, GenericRowSerializer
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.utils.path import to_file_io_path


# DataFileMeta layout (order/types mirror DataFileMetaSerializer#toRow).
_DATA_FILE_FIELDS: List[DataField] = [
    DataField(0, '_FILE_NAME', AtomicType('STRING')),
    DataField(1, '_FILE_SIZE', AtomicType('BIGINT')),
    DataField(2, '_ROW_COUNT', AtomicType('BIGINT')),
    DataField(3, '_MIN_KEY', AtomicType('BYTES')),
    DataField(4, '_MAX_KEY', AtomicType('BYTES')),
    DataField(5, '_KEY_STATS', AtomicType('BYTES')),
    DataField(6, '_VALUE_STATS', AtomicType('BYTES')),
    DataField(7, '_MIN_SEQUENCE_NUMBER', AtomicType('BIGINT')),
    DataField(8, '_MAX_SEQUENCE_NUMBER', AtomicType('BIGINT')),
    DataField(9, '_SCHEMA_ID', AtomicType('BIGINT')),
    DataField(10, '_LEVEL', AtomicType('INT')),
    DataField(11, '_EXTRA_FILES', AtomicType('BYTES')),      # BinaryArray<string>, decoded below
    DataField(12, '_CREATION_TIME', AtomicType('BIGINT')),   # compact millis; read raw, wrap Timestamp
    DataField(13, '_DELETE_ROW_COUNT', AtomicType('BIGINT')),
    DataField(14, '_EMBEDDED_FILE_INDEX', AtomicType('BYTES')),
    DataField(15, '_FILE_SOURCE', AtomicType('TINYINT')),
    DataField(16, '_VALUE_STATS_COLS', AtomicType('BYTES')),
    DataField(17, '_EXTERNAL_PATH', AtomicType('STRING')),
    DataField(18, '_FIRST_ROW_ID', AtomicType('BIGINT')),
    DataField(19, '_WRITE_COLS', AtomicType('BYTES')),
    # Added in v9 for compaction/index refresh; unused by the Python reader.
    DataField(20, '_WRITE_COLS_SEQUENCES', AtomicType('BYTES')),
]

DATA_FILE_ARITY = len(_DATA_FILE_FIELDS)

_SIMPLE_STATS_FIELDS: List[DataField] = [
    DataField(0, '_MIN_VALUES', AtomicType('BYTES')),
    DataField(1, '_MAX_VALUES', AtomicType('BYTES')),
    DataField(2, '_NULL_COUNTS', AtomicType('BYTES')),
]


def serialize_row(row) -> bytes:
    if row is None:
        row = GenericRow([], [])
    return GenericRowSerializer.to_bytes(row)


def _effective_external_path(data_file: DataFileMeta, bucket_path: Optional[str]):
    # Only splits carry a bucket path. Commit messages must never promote a
    # local file_path to an external path.
    if bucket_path is None or data_file.external_path is not None:
        return data_file.external_path
    file_path = data_file.file_path
    if file_path is None:
        return None
    expected = '%s/%s' % (bucket_path.rstrip('/'), data_file.file_name)
    if bucket_path and file_path == expected:
        return None
    return file_path


def serialize_data_file_meta(data_file: DataFileMeta, bucket_path: Optional[str] = None) -> bytes:
    values = [
        data_file.file_name,
        data_file.file_size,
        data_file.row_count,
        serialize_row(data_file.min_key),
        serialize_row(data_file.max_key),
        _serialize_simple_stats(data_file.key_stats),
        _serialize_simple_stats(data_file.value_stats),
        data_file.min_sequence_number,
        data_file.max_sequence_number,
        data_file.schema_id,
        data_file.level,
        encode_str_array(data_file.extra_files),
        (data_file.creation_time.get_millisecond()
         if data_file.creation_time is not None else None),
        data_file.delete_row_count,
        data_file.embedded_index,
        data_file.file_source,
        (encode_str_array(data_file.value_stats_cols)
         if data_file.value_stats_cols is not None else None),
        _effective_external_path(data_file, bucket_path),
        data_file.first_row_id,
        (encode_str_array(data_file.write_cols)
         if data_file.write_cols is not None else None),
        (encode_long_array(data_file.write_cols_sequences)
         if data_file.write_cols_sequences is not None else None),
    ]
    serialized = GenericRowSerializer.to_bytes(GenericRow(values, _DATA_FILE_FIELDS))
    return serialized[4:]  # Both formats store a raw BinaryRow without arity.


def _serialize_simple_stats(stats: Optional[SimpleStats]) -> bytes:
    if stats is None:
        stats = SimpleStats.empty_stats()
    values = [
        serialize_row(stats.min_values),
        serialize_row(stats.max_values),
        encode_long_array(stats.null_counts or []),
    ]
    return GenericRowSerializer.to_bytes(
        GenericRow(values, _SIMPLE_STATS_FIELDS))[4:]


def decode_key(b: Optional[bytes], key_fields: Optional[List[DataField]]) -> GenericRow:
    """Decode a min/max key (serialized BinaryRow); empty for append tables."""
    if not key_fields or not b:
        return GenericRow([], [])
    return GenericRowDeserializer.from_bytes(b, key_fields)


def deserialize_data_file_meta(
        row_bytes: bytes, key_fields: Optional[List[DataField]], *,
        bucket_path: Optional[str] = None, arity: int = DATA_FILE_ARITY,
        require_key_fields: bool = False) -> DataFileMeta:
    row = BinaryRow(struct.pack('>i', arity) + row_bytes, _DATA_FILE_FIELDS[:arity])
    g = row.get_field
    min_key, max_key = g(3), g(4)
    if require_key_fields and not key_fields:
        for key in (min_key, max_key):
            if key is not None and (len(key) < 4 or struct.unpack_from('>i', key)[0] != 0):
                raise ValueError('key_fields are required to decode primary-key files')
    file_name = g(0)
    external_path = g(17)
    ct = g(12)
    ct = Timestamp(int(ct)) if ct is not None else None
    key_stats = _decode_simple_stats(g(5))
    value_stats = _decode_simple_stats(g(6))
    meta = DataFileMeta(
        file_name=file_name,
        file_size=g(1),
        row_count=g(2),
        min_key=decode_key(min_key, key_fields),
        max_key=decode_key(max_key, key_fields),
        key_stats=key_stats,
        value_stats=value_stats,
        min_sequence_number=g(7),
        max_sequence_number=g(8),
        schema_id=g(9),
        level=g(10),
        extra_files=decode_str_array(g(11)) or [],
        creation_time=ct,
        delete_row_count=g(13),
        embedded_index=g(14),
        file_source=g(15),
        value_stats_cols=decode_str_array(g(16)),
        external_path=external_path,
        first_row_id=g(18),
        write_cols=decode_str_array(g(19)),
        write_cols_sequences=(
            _decode_non_null_long_array(g(20)) if arity >= 21 else None),
    )
    if bucket_path is not None:
        meta.file_path = meta.physical_path() if external_path else to_file_io_path(
            "%s/%s" % (bucket_path.rstrip('/'), file_name))
    return meta


def _decode_simple_stats(data: bytes) -> SimpleStats:
    row = BinaryRow(struct.pack('>i', 3) + data, _SIMPLE_STATS_FIELDS)
    null_counts = decode_long_array(row.get_field(2))
    return SimpleStats(
        BinaryRow(row.get_field(0), []),
        BinaryRow(row.get_field(1), []),
        null_counts,
    )


def _decode_non_null_long_array(data: Optional[bytes]) -> Optional[List[int]]:
    values = decode_long_array(data)
    if values is None:
        return None
    if any(value is None for value in values):
        raise ValueError("array<bigint not null> contains a null element")
    return values
