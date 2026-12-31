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

"""Binary value construction shared by VARIANT path and schema operations."""

import datetime
import decimal as _decimal
from typing import Dict, List, Optional, Tuple

import pyarrow as pa

from pypaimon.data._variant_binary import (
    _U8_MAX, _U32_SIZE, _array_header, _get_int_size, _object_header,
)


def _append_le(buf: bytearray, value: int, n: int) -> None:
    buf.extend(value.to_bytes(n, 'little'))


def _encode_scalar_to_value_bytes(typed_value, arrow_type: pa.DataType) -> bytes:
    """Encode a typed Python scalar (from PyArrow .as_py()) to variant value bytes."""
    from pypaimon.data.generic_variant import _GenericVariantBuilder  # local import avoids circular
    builder = _GenericVariantBuilder()
    _append_scalar(builder, typed_value, arrow_type)
    gv = builder.result()
    # _pos == 0 so value() returns all bytes
    return gv.value()


def _append_scalar(builder, value, arrow_type: pa.DataType) -> None:
    """Dispatch a typed Python scalar into the appropriate builder method."""
    if pa.types.is_decimal(arrow_type) and arrow_type.scale < 0:
        raise ValueError('VARIANT decimal scale must be non-negative')
    if value is None:
        builder.append_null()
        return

    if pa.types.is_boolean(arrow_type):
        builder.append_boolean(bool(value))
    elif pa.types.is_integer(arrow_type):
        builder.append_long(int(value))
    elif pa.types.is_float64(arrow_type):
        builder.append_double(float(value))
    elif pa.types.is_float32(arrow_type):
        builder.append_float(float(value))
    elif pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        builder.append_string(str(value))
    elif pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        builder.append_binary(bytes(value))
    elif pa.types.is_date32(arrow_type):
        # PyArrow converts date32 to datetime.date
        if isinstance(value, datetime.date):
            days = (value - datetime.date(1970, 1, 1)).days
        else:
            days = int(value)
        builder.append_date(days)
    elif pa.types.is_timestamp(arrow_type):
        # PyArrow converts timestamp to datetime.datetime
        if isinstance(value, datetime.datetime):
            if (arrow_type.unit == 'ns'
                    and getattr(value, 'nanosecond', 0) != 0):
                raise ValueError(
                    "VARIANT timestamps require microsecond-aligned values")
            if value.tzinfo is not None:
                epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
                delta = value - epoch
                micros = (
                    (delta.days * 86400 + delta.seconds) * 1_000_000
                    + delta.microseconds
                )
                builder.append_timestamp(micros)
            else:
                epoch = datetime.datetime(1970, 1, 1)
                delta = value - epoch
                micros = (
                    (delta.days * 86400 + delta.seconds) * 1_000_000
                    + delta.microseconds
                )
                builder.append_timestamp_ntz(micros)
        else:
            raw_value = int(value)
            if arrow_type.unit == 'ns':
                if raw_value % 1000:
                    raise ValueError(
                        "VARIANT timestamps require microsecond-aligned values")
                micros = raw_value // 1000
            else:
                micros = raw_value * {'s': 1_000_000, 'ms': 1000, 'us': 1}[
                    arrow_type.unit]
            builder.append_timestamp_ntz(micros)
    elif pa.types.is_decimal(arrow_type):
        decimal = (
            value if isinstance(value, _decimal.Decimal)
            else _decimal.Decimal(str(value))
        )
        sign, digits, exponent = decimal.as_tuple()
        unscaled = int(''.join(str(digit) for digit in digits))
        if sign:
            unscaled = -unscaled
        shift = exponent + arrow_type.scale
        if shift < 0 and unscaled % (10 ** -shift):
            raise ValueError(
                f'{decimal} does not have Arrow scale {arrow_type.scale}')
        unscaled = (
            unscaled * (10 ** shift) if shift >= 0
            else unscaled // (10 ** -shift)
        )
        scale = arrow_type.scale
        precision = max(1, len(str(abs(unscaled))))
        if precision > arrow_type.precision:
            raise ValueError(
                f'{decimal} exceeds Arrow precision {arrow_type.precision}')
        builder.append_decimal_unscaled(unscaled, precision, scale)
    else:
        # Fallback: encode as string
        builder.append_string(str(value))


def _build_object_value(
    fields: List[Tuple[int, bytes]],
    key_dict: Optional[Dict[str, int]] = None,
    already_sorted: bool = False,
) -> bytes:
    """Build object variant value bytes from ``(key_id, value_bytes)`` pairs.

    Variant object fields are ordered by key name, not metadata key ID. The
    metadata dictionary may assign IDs in a different order.
    Set ``already_sorted`` only for fields retained from a sorted object table.
    """
    if not fields:
        # Empty object: header + size=0 + one zero-offset sentinel
        buf = bytearray()
        buf.append(_object_header(False, 1, 1))
        buf.append(0)       # size = 0
        buf.append(0)       # offset[0] = 0 (sentinel)
        return bytes(buf)

    if not already_sorted:
        if key_dict is None:
            fields = sorted(fields, key=lambda f: f[0])
        else:
            id_to_name = {key_id: name for name, key_id in key_dict.items()}
            fields = sorted(
                fields,
                key=lambda f: id_to_name[f[0]].encode('utf-8'),
            )
    size = len(fields)
    data = b''.join(vb for _, vb in fields)
    data_size = len(data)

    large_size = size > _U8_MAX
    size_bytes = _U32_SIZE if large_size else 1
    max_id = max(kid for kid, _ in fields)
    id_size = _get_int_size(max_id)
    offset_size = _get_int_size(data_size) if data_size > 0 else 1

    buf = bytearray()
    buf.append(_object_header(large_size, id_size, offset_size))
    _append_le(buf, size, size_bytes)

    for kid, _ in fields:
        _append_le(buf, kid, id_size)

    offset = 0
    for _, vb in fields:
        _append_le(buf, offset, offset_size)
        offset += len(vb)
    _append_le(buf, offset, offset_size)   # sentinel = total data size

    buf.extend(data)
    return bytes(buf)


def _build_array_value(element_bytes_list: List[bytes]) -> bytes:
    """Build array variant value bytes from per-element value bytes."""
    size = len(element_bytes_list)
    data = b''.join(element_bytes_list)
    data_size = len(data)

    large_size = size > _U8_MAX
    size_bytes = _U32_SIZE if large_size else 1
    offset_size = _get_int_size(data_size) if data_size > 0 else 1

    buf = bytearray()
    buf.append(_array_header(large_size, offset_size))
    _append_le(buf, size, size_bytes)

    offset = 0
    for eb in element_bytes_list:
        _append_le(buf, offset, offset_size)
        offset += len(eb)
    _append_le(buf, offset, offset_size)   # sentinel

    buf.extend(data)
    return bytes(buf)
