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

import calendar
import decimal
import struct
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, List, Tuple, Union

from pypaimon.common.time_utils import submicrosecond_nanos
from pypaimon.data.decimal import Decimal as PaimonDecimal
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.schema.data_types import MAX_DECIMAL128_PRECISION, AtomicType, DataField, DataType
from pypaimon.table.row.binary_row import BinaryRow
from pypaimon.table.row.blob import BlobData
from pypaimon.table.row.internal_row import InternalRow, RowKind

_DECIMAL_CTX = decimal.Context(prec=100, rounding=decimal.ROUND_HALF_UP)


def _non_compact_decimal_size(precision: int) -> int:
    # Match the space reserved for in-place updates in Java binary rows.
    return 16 if precision <= MAX_DECIMAL128_PRECISION else 32


def _decimal_to_unscaled_with_check(d: Decimal, precision: int, scale: int):
    """Round decimal with HALF_UP, check precision overflow, and return unscaled value.
    Returns (unscaled_int, True) on overflow, (unscaled_int, False) on success."""
    rounded = d.quantize(Decimal(10) ** -scale, context=_DECIMAL_CTX)
    _, digits, _ = rounded.as_tuple()
    if rounded != 0 and len(digits) > precision:
        return 0, True
    return int(rounded.scaleb(scale, context=_DECIMAL_CTX)), False


def _parse_type_precision_scale(data_type):
    """Parse precision and scale from type string like DECIMAL(38, 10).

    Falls back to Java-side defaults for parameter-less types:
      - DECIMAL / NUMERIC -> (10, 0)  (DecimalType.DEFAULT_PRECISION / DEFAULT_SCALE)
      - TIMESTAMP / TIMESTAMP_LTZ / TIMESTAMP WITH LOCAL TIME ZONE -> (6, 0)
        (TimestampType.DEFAULT_PRECISION)
    """
    type_str = str(data_type).upper().strip()
    if '(' in type_str and ')' in type_str:
        try:
            params_str = type_str.split('(', 1)[1].split(')', 1)[0]
            parts = [p.strip() for p in params_str.split(',')]
            precision = int(parts[0])
            scale = int(parts[1]) if len(parts) > 1 else 0
            return precision, scale
        except (ValueError, IndexError):
            pass
    # Strip trailing NOT NULL / nullability suffixes and any parenthesised
    # params — handles "DECIMAL NOT NULL" and malformed "DECIMAL()" alike.
    head = type_str.split('(', 1)[0].split()[0] if type_str.strip() else ''
    if head in ('DECIMAL', 'NUMERIC'):
        return 10, 0
    if head in ('TIMESTAMP', 'TIMESTAMP_LTZ'):
        return 6, 0
    return 0, 0


_EPOCH = datetime(1970, 1, 1)


def _normalize_timestamp(value: datetime) -> Tuple[datetime, int]:
    # astimezone() can construct a new datetime without the original sub-microsecond digits.
    tail = submicrosecond_nanos(value)
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value, tail


def _datetime_to_millis_and_nanos(value: datetime):
    """Convert datetime to (epoch_millis, nano_of_millisecond) without float arithmetic.

    Plain datetime values have microsecond resolution. Arrow returns pandas
    Timestamp values for nanosecond arrays, carrying the remaining three
    digits separately in nanosecond.
    """
    value, tail = _normalize_timestamp(value)
    epoch_seconds = calendar.timegm(value.timetuple())
    millis = epoch_seconds * 1000 + value.microsecond // 1000
    nano_of_millisecond = (value.microsecond % 1000) * 1000 + tail
    return millis, nano_of_millisecond


def _is_ltz_type(type_name: str) -> bool:
    return (type_name.startswith('TIMESTAMP_LTZ') or
            'WITH LOCAL TIME ZONE' in type_name)


def _millis_nanos_to_datetime(millis: int, nano_of_millisecond: int = 0) -> datetime:
    """Retain nanosecond tails while preserving ordinary datetime results."""
    total_micros = millis * 1000 + nano_of_millisecond // 1000
    seconds = total_micros // 1_000_000
    micros = total_micros % 1_000_000
    if micros < 0:
        seconds -= 1
        micros += 1_000_000
    result = _EPOCH + timedelta(seconds=seconds, microseconds=micros)
    tail = nano_of_millisecond % 1000
    if tail:
        import pandas as pd
        # Construct the final instant directly: the floored microsecond before
        # Timestamp.min can be out of range even when these nanoseconds fit.
        return pd.Timestamp(millis * 1000000 + nano_of_millisecond, unit='ns')
    return result


@dataclass
class GenericRow(InternalRow):

    def __init__(self, values: List[Any], fields: List[DataField], row_kind: RowKind = RowKind.INSERT):
        self.values = values
        self.fields = fields
        self.row_kind = row_kind

    def to_dict(self):
        return {self.fields[i].name: self.values[i] for i in range(len(self.fields))}

    def get_field(self, pos: int) -> Any:
        if pos >= len(self.values):
            raise IndexError(f"Position {pos} is out of bounds for row arity {len(self.values)}")
        return self.values[pos]

    def get_blob(self, pos: int):
        from pypaimon.table.row.blob import Blob
        value = self.get_field(pos)
        if value is None:
            return None
        if isinstance(value, Blob):
            return value
        raise TypeError(f"Cannot get Blob from {type(value)} at position {pos}")

    def get_vector(self, pos: int):
        from pypaimon.table.row.vector import Vector
        value = self.get_field(pos)
        if value is None:
            return None
        if isinstance(value, Vector):
            return value
        raise TypeError(f"Cannot get Vector from {type(value)} at position {pos}")

    def get_row_kind(self) -> RowKind:
        return self.row_kind

    def __len__(self) -> int:
        return len(self.values)

    def __eq__(self, other):
        if self is other:
            return True
        if not isinstance(other, GenericRow):
            return False
        return self.values == other.values and self.row_kind == other.row_kind

    def __hash__(self):
        return hash((tuple(self.values), tuple(self.fields), self.row_kind))

    def __str__(self):
        field_strs = [f"{field.name}={repr(value)}" for field, value in zip(self.fields, self.values)]
        return f"GenericRow(row_kind={self.row_kind.name}, {', '.join(field_strs)})"


class GenericRowDeserializer:
    HEADER_SIZE_IN_BITS = 8
    MAX_FIX_PART_DATA_SIZE = 7
    HIGHEST_FIRST_BIT = 0x80 << 56
    HIGHEST_SECOND_TO_EIGHTH_BIT = 0x7F << 56

    @classmethod
    def from_bytes(
            cls,
            bytes_data: bytes,
            data_fields: List[DataField]
    ) -> GenericRow:
        if not bytes_data:
            return GenericRow([], data_fields)

        arity = len(data_fields)
        actual_data = bytes_data
        if len(bytes_data) >= 4:
            actual_data = bytes_data[4:]

        fields = []
        null_bits_size_in_bytes = cls.calculate_bit_set_width_in_bytes(arity)
        for i, data_field in enumerate(data_fields):
            value = None
            if not cls.is_null_at(actual_data, 0, i):
                value = cls.parse_field_value(actual_data, 0, null_bits_size_in_bytes, i, data_field.type)
            fields.append(value)

        return GenericRow(fields, data_fields, RowKind(actual_data[0]))

    @classmethod
    def calculate_bit_set_width_in_bytes(cls, arity: int) -> int:
        return ((arity + 63 + cls.HEADER_SIZE_IN_BITS) // 64) * 8

    @classmethod
    def is_null_at(cls, bytes_data: bytes, offset: int, pos: int) -> bool:
        index = pos + cls.HEADER_SIZE_IN_BITS
        byte_index = offset + (index // 8)
        bit_index = index % 8
        return (bytes_data[byte_index] & (1 << bit_index)) != 0

    @classmethod
    def parse_field_value(
            cls,
            bytes_data: bytes,
            base_offset: int,
            null_bits_size_in_bytes: int,
            pos: int,
            data_type: DataType
    ) -> Any:
        if not isinstance(data_type, AtomicType):
            raise ValueError(f"BinaryRow only support AtomicType yet, meet {data_type.__class__}")
        field_offset = base_offset + null_bits_size_in_bytes + pos * 8
        if field_offset >= len(bytes_data):
            raise ValueError(f"Field offset {field_offset} exceeds data length {len(bytes_data)}")
        type_name = data_type.type.upper()

        if type_name in ['BOOLEAN', 'BOOL']:
            return cls._parse_boolean(bytes_data, field_offset)
        elif type_name in ['TINYINT', 'BYTE']:
            return cls._parse_byte(bytes_data, field_offset)
        elif type_name in ['SMALLINT', 'SHORT']:
            return cls._parse_short(bytes_data, field_offset)
        elif type_name in ['INT', 'INTEGER']:
            return cls._parse_int(bytes_data, field_offset)
        elif type_name in ['BIGINT', 'LONG']:
            return cls._parse_long(bytes_data, field_offset)
        elif type_name in ['FLOAT', 'REAL']:
            return cls._parse_float(bytes_data, field_offset)
        elif type_name in ['DOUBLE']:
            return cls._parse_double(bytes_data, field_offset)
        elif type_name.startswith('CHAR') or type_name.startswith('VARCHAR') or type_name == 'STRING':
            return cls._parse_string(bytes_data, base_offset, field_offset)
        elif type_name.startswith('BINARY') or type_name.startswith('VARBINARY') or type_name == 'BYTES':
            return cls._parse_binary(bytes_data, base_offset, field_offset)
        elif type_name == 'BLOB':
            return cls._parse_blob(bytes_data, base_offset, field_offset)
        elif type_name.startswith('DECIMAL') or type_name.startswith('NUMERIC'):
            return cls._parse_decimal(bytes_data, base_offset, field_offset, data_type)
        elif type_name.startswith('TIMESTAMP'):
            return cls._parse_timestamp(bytes_data, base_offset, field_offset, data_type)
        elif type_name == 'VARIANT':
            return cls._parse_variant(bytes_data, base_offset, field_offset)
        elif type_name in ['DATE']:
            return cls._parse_date(bytes_data, field_offset)
        elif type_name.startswith('TIME'):
            return cls._parse_time(bytes_data, field_offset)
        else:
            raise TypeError(f"Unsupported type for deserialization: {type_name}")

    @classmethod
    def _parse_boolean(cls, bytes_data: bytes, field_offset: int) -> bool:
        return bytes_data[field_offset] != 0

    @classmethod
    def _parse_byte(cls, bytes_data: bytes, field_offset: int) -> int:
        return struct.unpack('<b', bytes_data[field_offset:field_offset + 1])[0]

    @classmethod
    def _parse_short(cls, bytes_data: bytes, field_offset: int) -> int:
        return struct.unpack('<h', bytes_data[field_offset:field_offset + 2])[0]

    @classmethod
    def _parse_int(cls, bytes_data: bytes, field_offset: int) -> int:
        if field_offset + 4 > len(bytes_data):
            raise ValueError(f"Not enough bytes for INT: need 4, have {len(bytes_data) - field_offset}")
        return struct.unpack('<i', bytes_data[field_offset:field_offset + 4])[0]

    @classmethod
    def _parse_long(cls, bytes_data: bytes, field_offset: int) -> int:
        if field_offset + 8 > len(bytes_data):
            raise ValueError(f"Not enough bytes for LONG: need 8, have {len(bytes_data) - field_offset}")
        return struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]

    @classmethod
    def _parse_float(cls, bytes_data: bytes, field_offset: int) -> float:
        return struct.unpack('<f', bytes_data[field_offset:field_offset + 4])[0]

    @classmethod
    def _parse_double(cls, bytes_data: bytes, field_offset: int) -> float:
        if field_offset + 8 > len(bytes_data):
            raise ValueError(f"Not enough bytes for DOUBLE: need 8, have {len(bytes_data) - field_offset}")
        return struct.unpack('<d', bytes_data[field_offset:field_offset + 8])[0]

    @classmethod
    def _parse_string(cls, bytes_data: bytes, base_offset: int, field_offset: int) -> str:
        if field_offset + 8 > len(bytes_data):
            raise ValueError(f"Not enough bytes for STRING offset: need 8, have {len(bytes_data) - field_offset}")

        offset_and_len = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
        mark = offset_and_len & cls.HIGHEST_FIRST_BIT
        if mark == 0:
            sub_offset = (offset_and_len >> 32) & 0xFFFFFFFF
            length = offset_and_len & 0xFFFFFFFF
            actual_string_offset = base_offset + sub_offset
            if actual_string_offset + length > len(bytes_data):
                raise ValueError(
                    f"String data out of bounds: actual_offset={actual_string_offset}, length={length}, "
                    f"total_length={len(bytes_data)}")
            string_data = bytes_data[actual_string_offset:actual_string_offset + length]
            return string_data.decode('utf-8')
        else:
            length = (offset_and_len & cls.HIGHEST_SECOND_TO_EIGHTH_BIT) >> 56
            start_offset = field_offset
            if start_offset + length > len(bytes_data):
                raise ValueError(f"Compact string data out of bounds: length={length}")
            string_data = bytes_data[start_offset:start_offset + length]
            return string_data.decode('utf-8')

    @classmethod
    def _parse_binary(cls, bytes_data: bytes, base_offset: int, field_offset: int) -> bytes:
        offset_and_len = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
        mark = offset_and_len & cls.HIGHEST_FIRST_BIT
        if mark == 0:
            sub_offset = (offset_and_len >> 32) & 0xFFFFFFFF
            length = offset_and_len & 0xFFFFFFFF
            return bytes_data[base_offset + sub_offset:base_offset + sub_offset + length]
        else:
            length = (offset_and_len & cls.HIGHEST_SECOND_TO_EIGHTH_BIT) >> 56
            return bytes_data[field_offset:field_offset + length]

    @classmethod
    def _parse_blob(cls, bytes_data: bytes, base_offset: int, field_offset: int) -> BlobData:
        """Parse BLOB data from binary format and return a BlobData instance."""
        # BLOB uses the same binary format as regular binary data
        binary_data = cls._parse_binary(bytes_data, base_offset, field_offset)
        return BlobData.from_bytes(binary_data)

    @classmethod
    def _parse_variant(cls, bytes_data: bytes, base_offset: int,
                       field_offset: int) -> GenericVariant:
        if field_offset + 8 > len(bytes_data):
            raise ValueError("Not enough bytes for VARIANT offset and size")
        offset_and_len = struct.unpack(
            '<q', bytes_data[field_offset:field_offset + 8])[0]
        sub_offset = (offset_and_len >> 32) & 0xFFFFFFFF
        total_size = offset_and_len & 0xFFFFFFFF
        data_offset = base_offset + sub_offset
        data_end = data_offset + total_size
        if total_size < 4 or data_end > len(bytes_data):
            raise ValueError("Invalid VARIANT offset or size")

        value_size = struct.unpack(
            '<i', bytes_data[data_offset:data_offset + 4])[0]
        if value_size < 0 or value_size > total_size - 4:
            raise ValueError("Invalid VARIANT value size")
        value_offset = data_offset + 4
        metadata_offset = value_offset + value_size
        return GenericVariant(
            bytes_data[value_offset:metadata_offset],
            bytes_data[metadata_offset:data_end],
        )

    @classmethod
    def _unscaled_to_decimal(cls, unscaled_value: int, scale: int) -> Decimal:
        sign = 0 if unscaled_value >= 0 else 1
        digits = tuple(int(d) for d in str(abs(unscaled_value))) if unscaled_value != 0 else (0,)
        return Decimal((sign, digits, -scale))

    @classmethod
    def _parse_decimal(cls, bytes_data: bytes, base_offset: int, field_offset: int, data_type: DataType):
        """Parse a decimal field, returning None when the on-disk value exceeds
        the declared precision. Mirrors Java's `BinaryRow.getDecimal()`, which
        returns null on overflow; callers must treat the field as a regular
        nullable cell (the surrounding GenericRow API already does this — None
        flows out as a null column value, no further handling required).
        """
        precision, scale = _parse_type_precision_scale(data_type)
        if precision <= 0:
            raise ValueError(f"Decimal requires precision > 0, got {precision}")
        if precision <= 18:
            # Compact: unscaled long in fixed part
            unscaled_long = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
            return cls._unscaled_to_decimal(unscaled_long, scale)
        else:
            # Non-compact: (cursor << 32 | byte_length) in fixed part, bytes in var area
            offset_and_len = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
            cursor = (offset_and_len >> 32) & 0xFFFFFFFF
            byte_length = offset_and_len & 0xFFFFFFFF
            var_offset = base_offset + cursor
            unscaled_bytes = bytes_data[var_offset:var_offset + byte_length]
            unscaled_value = int.from_bytes(unscaled_bytes, byteorder='big', signed=True)
            result = cls._unscaled_to_decimal(unscaled_value, scale)
            _, digits, _ = result.as_tuple()
            if result != 0 and len(digits) > precision:
                return None
            return result

    @classmethod
    def _parse_timestamp(cls, bytes_data: bytes, base_offset: int, field_offset: int, data_type: DataType) -> datetime:
        precision, _ = _parse_type_precision_scale(data_type)
        if precision <= 3:
            # Compact: epoch millis in fixed part
            millis = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
            result = _millis_nanos_to_datetime(millis)
        else:
            # Non-compact: (cursor << 32 | nanoOfMillisecond) in fixed part, millis in var area
            offset_and_nanos = struct.unpack('<q', bytes_data[field_offset:field_offset + 8])[0]
            nano_of_millisecond = offset_and_nanos & 0xFFFFFFFF
            sub_offset = (offset_and_nanos >> 32) & 0xFFFFFFFF
            millis = struct.unpack('<q', bytes_data[base_offset + sub_offset:base_offset + sub_offset + 8])[0]
            result = _millis_nanos_to_datetime(millis, nano_of_millisecond)
        if _is_ltz_type(data_type.type.upper()):
            return result.replace(tzinfo=timezone.utc)
        return result

    @classmethod
    def _parse_date(cls, bytes_data: bytes, field_offset: int) -> date:
        days = struct.unpack('<i', bytes_data[field_offset:field_offset + 4])[0]
        return date(1970, 1, 1) + timedelta(days=days)

    @classmethod
    def _parse_time(cls, bytes_data: bytes, field_offset: int) -> time:
        millis = struct.unpack('<i', bytes_data[field_offset:field_offset + 4])[0]
        seconds = millis // 1000
        microseconds = (millis % 1000) * 1000
        return time(
            hour=seconds // 3600,
            minute=(seconds % 3600) // 60,
            second=seconds % 60,
            microsecond=microseconds
        )


class GenericRowSerializer:
    HEADER_SIZE_IN_BITS = 8
    MAX_FIX_PART_DATA_SIZE = 7

    @classmethod
    def to_bytes(cls, row: Union[GenericRow, BinaryRow]) -> bytes:
        if isinstance(row, BinaryRow):
            return row.data
        arity = len(row.fields)
        null_bits_size_in_bytes = cls._calculate_bit_set_width_in_bytes(arity)
        fixed_part_size = null_bits_size_in_bytes + arity * 8
        fixed_part = bytearray(fixed_part_size)
        fixed_part[0] = row.row_kind.value

        variable_part_data = []
        current_variable_offset = 0

        for i, (value, field) in enumerate(zip(row.values, row.fields)):
            field_fixed_offset = null_bits_size_in_bytes + i * 8

            if value is None:
                null_data = cls._serialize_null_field(
                    fixed_part, field_fixed_offset, i, field.type,
                    fixed_part_size + current_variable_offset)
                variable_part_data.append(null_data)
                current_variable_offset += len(null_data)
                continue

            if not isinstance(field.type, AtomicType):
                raise ValueError(f"BinaryRow only support AtomicType yet, meet {field.type.__class__}")

            type_name = field.type.type.upper()
            is_var_len_type = any(type_name.startswith(p) for p in [
                'CHAR', 'VARCHAR', 'STRING', 'BINARY', 'VARBINARY', 'BYTES', 'BLOB'])
            is_decimal_type = type_name.startswith('DECIMAL') or type_name.startswith('NUMERIC')
            is_timestamp_type = type_name.startswith('TIMESTAMP')
            is_ltz_type = _is_ltz_type(type_name)
            is_variant_type = type_name == 'VARIANT'
            if is_decimal_type or is_timestamp_type:
                precision, scale = _parse_type_precision_scale(field.type)
            else:
                precision, scale = 0, 0
            is_high_precision_decimal = is_decimal_type and precision > 18
            is_non_compact_timestamp = is_timestamp_type and precision > 3

            if is_timestamp_type and not is_ltz_type and value.tzinfo is not None:
                raise RuntimeError("datetime tzinfo not supported yet")

            if is_decimal_type and value is not None:
                d = value if isinstance(value, Decimal) else Decimal(str(value))
                unscaled_value, overflow = _decimal_to_unscaled_with_check(d, precision, scale)
                if overflow:
                    null_data = cls._serialize_null_field(
                        fixed_part, field_fixed_offset, i, field.type,
                        fixed_part_size + current_variable_offset)
                    variable_part_data.append(null_data)
                    current_variable_offset += len(null_data)
                    continue

            if is_non_compact_timestamp:
                # Non-compact: millis in var area, (offset << 32 | nanoOfMilli) in fixed part
                ts_millis, nano_of_millisecond = _datetime_to_millis_and_nanos(value)
                var_value_bytes = struct.pack('<q', ts_millis)
                offset_in_variable_part = current_variable_offset
                variable_part_data.append(var_value_bytes)
                current_variable_offset += 8
                absolute_offset = fixed_part_size + offset_in_variable_part
                offset_and_nano = (absolute_offset << 32) | nano_of_millisecond
                struct.pack_into('<q', fixed_part, field_fixed_offset, offset_and_nano)
            elif is_variant_type:
                if isinstance(value, dict):
                    variant_value = bytes(value['value'])
                    variant_metadata = bytes(value['metadata'])
                else:
                    variant_value = bytes(value.value())
                    variant_metadata = bytes(value.metadata())
                value_bytes = (
                    struct.pack('<i', len(variant_value))
                    + variant_value
                    + variant_metadata
                )
                length = len(value_bytes)
                var_length = cls._round_number_of_bytes_to_nearest_word(length)
                variable_part_data.append(value_bytes + b'\x00' * (var_length - length))
                absolute_offset = fixed_part_size + current_variable_offset
                current_variable_offset += var_length
                struct.pack_into(
                    '<q', fixed_part, field_fixed_offset,
                    (absolute_offset << 32) | length)
            elif is_var_len_type or is_high_precision_decimal:
                if is_high_precision_decimal:
                    # Preserve the legacy 16-byte layout. Decimal256 uses Java's signed length.
                    byte_length = (
                        unscaled_value.bit_length() // 8 + 1 if precision <= MAX_DECIMAL128_PRECISION
                        else PaimonDecimal._get_compact_byte_length(unscaled_value)
                    )
                    value_bytes = unscaled_value.to_bytes(byte_length, byteorder='big', signed=True)
                elif any(type_name.startswith(p) for p in ['CHAR', 'VARCHAR', 'STRING']):
                    value_bytes = str(value).encode('utf-8')
                elif type_name == 'BLOB':
                    value_bytes = (
                        value.to_data() if hasattr(value, 'to_data') else bytes(value)
                    )
                else:
                    value_bytes = bytes(value)

                length = len(value_bytes)
                if length <= cls.MAX_FIX_PART_DATA_SIZE and not is_high_precision_decimal:
                    fixed_part[field_fixed_offset: field_fixed_offset + length] = value_bytes
                    for j in range(length, 7):
                        fixed_part[field_fixed_offset + j] = 0
                    header_byte = 0x80 | length
                    fixed_part[field_fixed_offset + 7] = header_byte
                else:
                    if is_high_precision_decimal:
                        var_length = _non_compact_decimal_size(precision)
                    else:
                        var_length = cls._round_number_of_bytes_to_nearest_word(len(value_bytes))
                    var_value_bytes = value_bytes + b'\x00' * (var_length - length)
                    offset_in_variable_part = current_variable_offset
                    variable_part_data.append(var_value_bytes)
                    current_variable_offset += var_length

                    absolute_offset = fixed_part_size + offset_in_variable_part
                    offset_and_len = (absolute_offset << 32) | length
                    struct.pack_into('<q', fixed_part, field_fixed_offset, offset_and_len)
            else:
                field_bytes = cls._serialize_field_value(value, field.type)
                fixed_part[field_fixed_offset: field_fixed_offset + len(field_bytes)] = field_bytes

        row_data = bytes(fixed_part) + b''.join(variable_part_data)
        arity_prefix = struct.pack('>i', arity)
        return arity_prefix + row_data

    @classmethod
    def _serialize_null_field(cls, fixed_part, field_offset, index, data_type, variable_offset):
        cls._set_null_bit(fixed_part, 0, index)
        reserved_size = 0
        if isinstance(data_type, AtomicType):
            type_name = data_type.type.upper()
            if type_name.startswith(('DECIMAL', 'NUMERIC')):
                precision, _ = _parse_type_precision_scale(data_type)
                if precision > 18:
                    reserved_size = _non_compact_decimal_size(precision)
            elif type_name.startswith('TIMESTAMP'):
                if _parse_type_precision_scale(data_type)[0] > 3:
                    reserved_size = 8
        # Java reserves updateable space even for NULL noncompact values and
        # keeps its cursor in the fixed slot, with a zero length or nanos word.
        struct.pack_into('<q', fixed_part, field_offset, variable_offset << 32 if reserved_size else 0)
        return b'\x00' * reserved_size

    @classmethod
    def _calculate_bit_set_width_in_bytes(cls, arity: int) -> int:
        return ((arity + 63 + cls.HEADER_SIZE_IN_BITS) // 64) * 8

    @classmethod
    def _set_null_bit(cls, bytes_data: bytearray, offset: int, pos: int) -> None:
        index = pos + cls.HEADER_SIZE_IN_BITS
        byte_index = offset + (index // 8)
        bit_index = index % 8
        bytes_data[byte_index] |= (1 << bit_index)

    @classmethod
    def _serialize_field_value(cls, value: Any, data_type: AtomicType) -> bytes:
        type_name = data_type.type.upper()

        if type_name in ['BOOLEAN', 'BOOL']:
            return cls._serialize_boolean(value) + b'\x00' * 7
        elif type_name in ['TINYINT', 'BYTE']:
            return cls._serialize_byte(value) + b'\x00' * 7
        elif type_name in ['SMALLINT', 'SHORT']:
            return cls._serialize_short(value) + b'\x00' * 6
        elif type_name in ['INT', 'INTEGER']:
            return cls._serialize_int(value) + b'\x00' * 4
        elif type_name in ['BIGINT', 'LONG']:
            return cls._serialize_long(value)
        elif type_name in ['FLOAT', 'REAL']:
            return cls._serialize_float(value) + b'\x00' * 4
        elif type_name in ['DOUBLE']:
            return cls._serialize_double(value)
        elif type_name.startswith('DECIMAL') or type_name.startswith('NUMERIC'):
            precision, _ = _parse_type_precision_scale(data_type)
            if precision > 18:
                raise ValueError(
                    f"Non-compact decimal (precision={precision}) must be serialized "
                    f"via the variable-length path in to_bytes(), not _serialize_field_value()")
            return cls._serialize_decimal(value, data_type)
        elif type_name.startswith('TIMESTAMP'):
            precision = _parse_type_precision_scale(data_type)[0]
            if precision > 3:
                raise ValueError(
                    f"Non-compact timestamp (precision={precision}) must be serialized "
                    f"via the variable-length path in to_bytes(), not _serialize_field_value()")
            return cls._serialize_timestamp(value)
        elif type_name in ['DATE']:
            return cls._serialize_date(value) + b'\x00' * 4
        elif type_name.startswith('TIME'):
            return cls._serialize_time(value) + b'\x00' * 4
        else:
            raise TypeError(f"Unsupported type for serialization: {type_name}")

    @classmethod
    def _serialize_boolean(cls, value: bool) -> bytes:
        return struct.pack('<b', 1 if value else 0)

    @classmethod
    def _serialize_byte(cls, value: int) -> bytes:
        return struct.pack('<b', value)

    @classmethod
    def _serialize_short(cls, value: int) -> bytes:
        return struct.pack('<h', value)

    @classmethod
    def _serialize_int(cls, value: int) -> bytes:
        return struct.pack('<i', value)

    @classmethod
    def _serialize_long(cls, value: int) -> bytes:
        return struct.pack('<q', value)

    @classmethod
    def _serialize_float(cls, value: float) -> bytes:
        return struct.pack('<f', value)

    @classmethod
    def _serialize_double(cls, value: float) -> bytes:
        return struct.pack('<d', value)

    @classmethod
    def _serialize_decimal(cls, value: Decimal, data_type: DataType) -> bytes:
        """Compact decimal: unscaled long in fixed part."""
        precision, scale = _parse_type_precision_scale(data_type)
        d = value if isinstance(value, Decimal) else Decimal(str(value))
        unscaled_value, _ = _decimal_to_unscaled_with_check(d, precision, scale)
        return struct.pack('<q', unscaled_value)

    @classmethod
    def _serialize_timestamp(cls, value: datetime) -> bytes:
        millis, _ = _datetime_to_millis_and_nanos(value)
        return struct.pack('<q', millis)

    @classmethod
    def _serialize_date(cls, value: date) -> bytes:
        if isinstance(value, date):
            epoch = datetime(1970, 1, 1).date()
            days = (value - epoch).days
        else:
            raise RuntimeError("value should be datatime.date")
        return struct.pack('<i', days)

    @classmethod
    def _serialize_time(cls, value: time) -> bytes:
        if isinstance(value, time):
            millis = value.hour * 3600000 + value.minute * 60000 + value.second * 1000 + value.microsecond // 1000
        else:
            raise RuntimeError("value should be datatime.time")
        return struct.pack('<i', millis)

    @classmethod
    def _round_number_of_bytes_to_nearest_word(cls, num_bytes: int) -> int:
        remainder = num_bytes & 0x07
        if remainder == 0:
            return num_bytes
        else:
            return num_bytes + (8 - remainder)
