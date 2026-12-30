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

from functools import total_ordering


# The second alias is the spelling used in serialized options.
_UNITS = (
    (1, ('b', 'bytes')),
    (1 << 10, ('k', 'kb', 'kibibytes')),
    (1 << 20, ('m', 'mb', 'mebibytes')),
    (1 << 30, ('g', 'gb', 'gibibytes')),
    (1 << 40, ('t', 'tb', 'tebibytes')),
)
_MULTIPLIERS = {name: scale for scale, names in _UNITS for name in names}


@total_ordering
class MemorySize:
    """A non-negative size in bytes."""

    def __init__(self, bytes: int):
        if bytes < 0:
            raise ValueError("bytes must be >= 0")
        self.bytes = bytes

    def __eq__(self, other) -> bool:
        return isinstance(other, MemorySize) and self.bytes == other.bytes

    def __lt__(self, other: 'MemorySize') -> bool:
        return self.bytes < other.bytes

    def __hash__(self) -> int:
        return hash(self.bytes)

    @staticmethod
    def of_mebi_bytes(mebi_bytes: int) -> 'MemorySize':
        return MemorySize(mebi_bytes << 20)

    @staticmethod
    def of_kibi_bytes(kibi_bytes: int) -> 'MemorySize':
        return MemorySize(kibi_bytes << 10)

    @staticmethod
    def of_bytes(bytes: int) -> 'MemorySize':
        return MemorySize(bytes)

    def get_bytes(self) -> int:
        return self.bytes

    def get_kibi_bytes(self) -> int:
        return self.bytes >> 10

    def get_mebi_bytes(self) -> int:
        return self.bytes >> 20

    def get_gibi_bytes(self) -> int:
        return self.bytes >> 30

    def get_tebi_bytes(self) -> int:
        return self.bytes >> 40

    def __repr__(self) -> str:
        return f"MemorySize({self.bytes})"

    def format_to_string(self) -> str:
        # Preserve the existing byte spelling for zero and whole TiB multiples.
        for index, (scale, _) in enumerate(_UNITS):
            if self.bytes % scale:
                size, names = _UNITS[index - 1]
                return f"{self.bytes // size} {names[1]}"
        return f"{self.bytes} bytes"

    __str__ = format_to_string

    @staticmethod
    def parse(text: str) -> 'MemorySize':
        return MemorySize(MemorySize.parse_bytes(text))

    @staticmethod
    def parse_bytes(text: str) -> int:
        if text is None:
            raise ValueError("text cannot be None")
        trimmed = text.strip()
        if not trimmed:
            raise ValueError("argument is an empty- or whitespace-only string")
        pos = 0
        while pos < len(trimmed) and trimmed[pos].isdigit():
            pos += 1
        if not pos:
            raise ValueError("text does not start with a number")
        unit = trimmed[pos:].strip().lower() or 'b'
        if unit not in _MULTIPLIERS:
            supported = " / ".join("(" + " | ".join(names) + ")" for _, names in _UNITS)
            raise ValueError(f"Memory size unit '{unit}' does not match any of the recognized units: {supported}")
        return int(trimmed[:pos]) * _MULTIPLIERS[unit]


MemorySize.ZERO = MemorySize(0)
MemorySize.MAX_VALUE = MemorySize(2**63 - 1)
