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

"""Inclusive row ID sets for index results."""

from typing import Iterator


class _RoaringBitmap:
    @classmethod
    def _wrap(cls, bitmap):
        result = cls.__new__(cls)
        result._data = bitmap
        return result

    def add(self, value: int) -> None:
        """Add a single value to the bitmap."""
        self._data.add(value)

    def add_range(self, from_: int, to: int) -> None:
        """Add a range of values [from_, to] to the bitmap."""
        self._data.add_range(from_, to + 1)

    def contains(self, value: int) -> bool:
        """Check if the bitmap contains the given value."""
        return value in self._data

    def is_empty(self) -> bool:
        """Check if the bitmap is empty."""
        return len(self._data) == 0

    def cardinality(self) -> int:
        """Return the number of elements in the bitmap."""
        return len(self._data)

    def max(self) -> int:
        """Return the largest value in a non-empty bitmap."""
        return self._data.max()

    def range_cardinality(self, from_: int, to: int) -> int:
        """Return the number of elements in the inclusive range."""
        before = self._data.rank(from_ - 1) if from_ > 0 else 0
        return self._data.rank(to) - before

    def __iter__(self) -> Iterator[int]:
        """Iterate over all values in the bitmap in sorted order."""
        return iter(self._data)

    __len__ = cardinality
    __contains__ = contains

    def clear(self) -> None:
        """Clear all values from the bitmap."""
        self._data.clear()

    def to_list(self) -> list:
        """Return a sorted list of all values in the bitmap."""
        return list(self._data)

    def to_range_list(self) -> list:
        from pypaimon.utils.range import Range
        return Range._from_sorted(self)

    def _operand(self, other):
        # Native search results and caller-created bitmaps can be combined.
        data = getattr(other, "_data", other)
        return data if type(self._data) is type(data) else type(self._data)(data)

    def intersection_cardinality(self, other: '_RoaringBitmap') -> int:
        """Count common rows without materializing a new bitmap."""
        return self._data.intersection_cardinality(self._operand(other))

    @classmethod
    def _operands(cls, a, b):
        left = a if isinstance(a, cls) else cls._wrap(a)
        return left._data, left._operand(b)

    @classmethod
    def and_(cls, a: '_RoaringBitmap', b: '_RoaringBitmap') -> '_RoaringBitmap':
        """Return the intersection of two bitmaps."""
        left, right = cls._operands(a, b)
        return cls._wrap(left & right)

    @classmethod
    def or_(cls, a: '_RoaringBitmap', b: '_RoaringBitmap') -> '_RoaringBitmap':
        """Return the union of two bitmaps."""
        left, right = cls._operands(a, b)
        return cls._wrap(left | right)

    @classmethod
    def remove_all(cls, a: '_RoaringBitmap', b: '_RoaringBitmap') -> '_RoaringBitmap':
        left, right = cls._operands(a, b)
        return cls._wrap(left - right)

    def remove_all_inplace(self, other: '_RoaringBitmap') -> None:
        """Remove all values contained in ``other`` from this bitmap, in place."""
        self._data -= self._operand(other)

    def or_inplace(self, other: '_RoaringBitmap') -> None:
        """Add all values from another bitmap in place."""
        self._data |= self._operand(other)

    def serialize(self) -> bytes:
        """Serialize the bitmap to bytes."""
        return self._data.serialize()

    @classmethod
    def deserialize(cls, data: bytes) -> '_RoaringBitmap':
        """Deserialize a bitmap from bytes."""
        result = cls()
        result._data = result._data.deserialize(data)
        return result

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, type(self)):
            return False
        return self._data == self._operand(other)

    def __hash__(self) -> int:
        return hash(tuple(self._data))

    def __repr__(self) -> str:
        values = list(self) if len(self) <= 10 else f"{len(self)} elements"
        return f"{type(self).__name__}({values})"


class RoaringBitmap64(_RoaringBitmap):
    def __init__(self):
        from pyroaring import BitMap64
        self._data = BitMap64()
