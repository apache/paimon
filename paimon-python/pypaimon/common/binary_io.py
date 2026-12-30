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

"""Java data streams and Paimon BinaryArray encodings."""

import struct
from typing import List, Optional


def round_to_word(size: int) -> int:
    return (size + 7) & ~7


def binary_array_header(size: int) -> int:
    return 4 + ((size + 31) // 32) * 4


def encode_str_array(values: List[str]) -> bytes:
    """Encode non-null strings using Paimon's BinaryArray layout."""
    header = binary_array_header(len(values))
    fixed_size = round_to_word(header + len(values) * 8)
    data = bytearray(fixed_size)
    struct.pack_into('<i', data, 0, len(values))
    for index, value in enumerate(values):
        if not isinstance(value, str):
            raise TypeError("BinaryArray string values must be strings")
        encoded = value.encode('utf-8')
        element_offset = header + index * 8
        if len(encoded) <= 7:
            data[element_offset:element_offset + len(encoded)] = encoded
            data[element_offset + 7] = 0x80 | len(encoded)
        else:
            variable_offset = len(data)
            data.extend(encoded)
            data.extend(b'\x00' * (round_to_word(len(encoded)) - len(encoded)))
            struct.pack_into(
                '<Q', data, element_offset,
                (variable_offset << 32) | len(encoded))
    return bytes(data)


def encode_long_array(values: List[Optional[int]]) -> bytes:
    """Encode nullable BIGINTs using Paimon's BinaryArray layout."""
    header = binary_array_header(len(values))
    data = bytearray(round_to_word(header + len(values) * 8))
    struct.pack_into('<i', data, 0, len(values))
    for index, value in enumerate(values):
        if value is None:
            data[4 + index // 8] |= 1 << (index % 8)
        else:
            struct.pack_into('<q', data, header + index * 8, value)
    return bytes(data)


def decode_long_array(data: Optional[bytes]) -> Optional[List[Optional[int]]]:
    if data is None:
        return None
    if len(data) < 4:
        raise ValueError("BinaryArray<long> is shorter than its header")
    size = struct.unpack_from('<i', data, 0)[0]
    if size < 0:
        raise ValueError("negative BinaryArray<long> size")
    header = binary_array_header(size)
    if header + size * 8 > len(data):
        raise ValueError("BinaryArray<long> elements exceed its buffer")
    result = []
    for index in range(size):
        is_null = data[4 + index // 8] & (1 << (index % 8))
        result.append(
            None if is_null else struct.unpack_from(
                '<q', data, header + index * 8)[0])
    return result


def decode_str_array(b: Optional[bytes]) -> Optional[List[str]]:
    """Decode a Paimon ``BinaryArray<string>`` (non-null elements)."""
    if b is None:
        return None
    if len(b) < 4:
        raise ValueError("BinaryArray<string> is shorter than its header")
    n = struct.unpack_from('<i', b, 0)[0]
    if n < 0:
        raise ValueError("negative BinaryArray<string> size")
    if n == 0:
        return []
    header = binary_array_header(n)
    fixed_size = round_to_word(header + n * 8)
    if fixed_size > len(b):
        raise ValueError("BinaryArray<string> elements exceed its buffer")
    out = []
    for k in range(n):
        if b[4 + k // 8] & (1 << (k % 8)):
            raise ValueError("array<string not null> contains a null element")
        eo = header + k * 8
        if b[eo + 7] & 0x80:  # inline: value in first 7 bytes, len in low 7 bits of byte 7
            length = b[eo + 7] & 0x7F
            if length > 7:
                raise ValueError("invalid inline BinaryArray<string> length")
            out.append(b[eo:eo + length].decode('utf-8'))
        else:  # pointer: (var_off << 32) | len
            slot = struct.unpack_from('<Q', b, eo)[0]
            var_off = (slot >> 32) & 0xFFFFFFFF
            length = slot & 0xFFFFFFFF
            if var_off < fixed_size or var_off + length > len(b):
                raise ValueError("BinaryArray<string> value exceeds its buffer")
            out.append(b[var_off:var_off + length].decode('utf-8'))
    return out


def decode_modified_utf8(raw: bytes) -> str:
    """Decode Java writeUTF modified UTF-8 (NUL as C0 80, 3-byte for >= U+0800;
    supplementary chars as a UTF-16 surrogate pair, recombined below)."""
    units = []
    i, n = 0, len(raw)
    while i < n:
        b = raw[i]
        if b < 0x80:
            units.append(b)
            i += 1
        elif b & 0xE0 == 0xC0:
            if i + 1 >= n or raw[i + 1] & 0xC0 != 0x80:
                raise ValueError("invalid modified UTF-8 two-byte sequence")
            units.append(((b & 0x1F) << 6) | (raw[i + 1] & 0x3F))
            i += 2
        elif b & 0xF0 == 0xE0:
            if (i + 2 >= n or raw[i + 1] & 0xC0 != 0x80
                    or raw[i + 2] & 0xC0 != 0x80):
                raise ValueError("invalid modified UTF-8 three-byte sequence")
            units.append(((b & 0x0F) << 12) | ((raw[i + 1] & 0x3F) << 6) | (raw[i + 2] & 0x3F))
            i += 3
        else:
            raise ValueError("invalid modified UTF-8 leading byte")
    out = []
    j, m = 0, len(units)
    while j < m:
        c = units[j]
        if 0xD800 <= c <= 0xDBFF and j + 1 < m and 0xDC00 <= units[j + 1] <= 0xDFFF:
            out.append(0x10000 + ((c - 0xD800) << 10) + (units[j + 1] - 0xDC00))
            j += 2
        else:
            out.append(c)
            j += 1
    return ''.join(chr(c) for c in out)


def encode_modified_utf8(value: str) -> bytes:
    """Encode Java DataOutput.writeUTF's modified UTF-8 payload."""
    utf16 = value.encode('utf-16-be', errors='surrogatepass')
    result = bytearray()
    for offset in range(0, len(utf16), 2):
        unit = struct.unpack_from('>H', utf16, offset)[0]
        if 0x0001 <= unit <= 0x007F:
            result.append(unit)
        elif unit > 0x07FF:
            result.extend((
                0xE0 | (unit >> 12),
                0x80 | ((unit >> 6) & 0x3F),
                0x80 | (unit & 0x3F),
            ))
        else:
            result.extend((
                0xC0 | (unit >> 6),
                0x80 | (unit & 0x3F),
            ))
    if len(result) > 0xFFFF:
        raise ValueError(
            "string too long for Java writeUTF: %d bytes (max 65535)"
            % len(result))
    return bytes(result)


class BinaryWriter:
    def __init__(self):
        self.parts = []

    def i32(self, value: int):
        self.parts.append(struct.pack('>i', value))

    def i64(self, value: int):
        self.parts.append(struct.pack('>q', value))

    def f32(self, value: float):
        self.parts.append(struct.pack('>f', value))

    def u8(self, value: int):
        self.parts.append(struct.pack('B', value))

    def take(self, value: bytes):
        self.parts.append(value)

    def java_utf(self, value: str):
        encoded = encode_modified_utf8(value)
        self.parts.append(struct.pack('>H', len(encoded)))
        self.parts.append(encoded)

    def finish(self) -> bytes:
        return b''.join(self.parts)


class BinaryReader:
    def __init__(self, data: bytes):
        self._data = data
        self._position = 0

    @property
    def remaining(self) -> int:
        return len(self._data) - self._position

    def i32(self) -> int:
        self._require(4)
        v = struct.unpack_from('>i', self._data, self._position)[0]
        self._position += 4
        return v

    def i64(self) -> int:
        self._require(8)
        v = struct.unpack_from('>q', self._data, self._position)[0]
        self._position += 8
        return v

    def f32(self) -> float:
        self._require(4)
        v = struct.unpack_from('>f', self._data, self._position)[0]
        self._position += 4
        return v

    def u8(self) -> int:
        self._require(1)
        v = self._data[self._position]
        self._position += 1
        return v

    def take(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("negative byte length %d" % n)
        self._require(n)
        v = self._data[self._position:self._position + n]
        self._position += n
        return v

    def java_utf(self) -> str:
        self._require(2)
        n = struct.unpack_from('>H', self._data, self._position)[0]
        self._position += 2
        return decode_modified_utf8(self.take(n))

    def _require(self, size: int):
        available = self.remaining
        if available < size:
            raise ValueError(
                "buffer underrun: need %d bytes, have %d"
                % (size, available))

    def finish(self):
        if self.remaining:
            raise ValueError("%d trailing bytes" % self.remaining)
