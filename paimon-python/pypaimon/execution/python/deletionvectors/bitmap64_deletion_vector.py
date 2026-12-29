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

from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.utils.roaring_bitmap import RoaringBitmap64


class Bitmap64DeletionVector(DeletionVector):
    """
    A DeletionVector based on RoaringBitmap64, written by Java when
    'deletion-vectors.bitmap64' is enabled.
    """

    # Java writes this magic number in little-endian byte order.
    MAGIC_NUMBER = 1681511377
    # Java OptimizedRoaringBitmap64 only accepts high 32 bits up to Integer.MAX_VALUE - 1.
    MAX_KEY = 2147483646
    MAX_VALUE = (MAX_KEY << 32) | 0x80000000

    def __init__(self, bitmap: RoaringBitmap64 = None):
        self._bitmap = bitmap if bitmap is not None else RoaringBitmap64()

    def delete(self, position: int) -> None:
        if position < 0 or position > self.MAX_VALUE:
            raise ValueError(
                f"Position {position} is out of range [0, {self.MAX_VALUE}].")
        self._bitmap.add(position)

    def is_deleted(self, position: int) -> bool:
        return position in self._bitmap

    def is_empty(self) -> bool:
        return self._bitmap.is_empty()

    def get_cardinality(self) -> int:
        return self._bitmap.cardinality()

    def merge(self, deletion_vector: DeletionVector) -> None:
        if isinstance(deletion_vector, Bitmap64DeletionVector):
            self._bitmap.or_inplace(deletion_vector._bitmap)
        elif isinstance(deletion_vector, BitmapDeletionVector):
            for position in deletion_vector.bit_map():
                self._bitmap.add(position)
        else:
            raise RuntimeError(
                f"Cannot merge {type(deletion_vector).__name__} into Bitmap64DeletionVector.")

    def bit_map(self) -> RoaringBitmap64:
        return self._bitmap

    @staticmethod
    def deserialize_from_bitmap_data(data: bytes) -> 'Bitmap64DeletionVector':
        """
        Deserializes the portable RoaringBitmap64 that follows the magic number.
        """
        try:
            bitmap = RoaringBitmap64.deserialize(data)
        except ImportError as e:
            raise RuntimeError(
                "Reading 64-bit deletion vectors requires pyroaring>=1.0.0.") from e
        if not bitmap.is_empty() and bitmap.max() >> 32 > Bitmap64DeletionVector.MAX_KEY:
            raise RuntimeError(
                f"Invalid 64-bit deletion vector, key is too large: {bitmap.max() >> 32}")
        return Bitmap64DeletionVector(bitmap)

    def __eq__(self, other):
        if not isinstance(other, Bitmap64DeletionVector):
            return False
        return self._bitmap == other._bitmap

    def __hash__(self):
        return hash(self._bitmap)
