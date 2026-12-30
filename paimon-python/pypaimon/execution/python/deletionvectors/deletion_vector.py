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

import struct
import zlib
from abc import ABC, abstractmethod

from pypaimon.common.file_io import FileIO
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.execution.python.utils.roaring_bitmap import RoaringBitmap


class DeletionVector(ABC):
    """
    The DeletionVector can efficiently record the positions of rows that are deleted in a file,
    which can then be used to filter out deleted rows when processing the file.
    """

    @abstractmethod
    def bit_map(self) -> RoaringBitmap:
        """
        Returns the bitmap of the DeletionVector.
        """
        pass

    @abstractmethod
    def delete(self, position: int) -> None:
        """
        Marks the row at the specified position as deleted.

        Args:
            position: The position of the row to be marked as deleted.
        """
        pass

    @abstractmethod
    def is_deleted(self, position: int) -> bool:
        """
        Checks if the row at the specified position is deleted.

        Args:
            position: The position of the row to check.

        Returns:
            True if the row is deleted, False otherwise.
        """
        pass

    @abstractmethod
    def is_empty(self) -> bool:
        """
        Determines if the deletion vector is empty, indicating no deletions.

        Returns:
            True if the deletion vector is empty, False if it contains deletions.
        """
        pass

    @abstractmethod
    def get_cardinality(self) -> int:
        """
        Returns the number of distinct integers added to the DeletionVector.

        Returns:
            The number of deleted positions.
        """
        pass

    @abstractmethod
    def merge(self, deletion_vector: 'DeletionVector') -> None:
        """
        Merge another DeletionVector to this current one.

        Args:
            deletion_vector: The other DeletionVector to merge.
        """
        pass

    def checked_delete(self, position: int) -> bool:
        """
        Marks the row at the specified position as deleted.

        Args:
            position: The position of the row to be marked as deleted.

        Returns:
            True if the added position wasn't already deleted. False otherwise.
        """
        if self.is_deleted(position):
            return False
        else:
            self.delete(position)
            return True

    @staticmethod
    def read(file_io: FileIO, deletion_file: DeletionFile) -> 'DeletionVector':
        """
        Read a DeletionVector from a file.
        """
        from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
        from pypaimon.execution.python.deletionvectors.bitmap64_deletion_vector import Bitmap64DeletionVector

        with file_io.new_input_stream(deletion_file.dv_index_path) as f:
            f.seek(deletion_file.offset)

            bitmap_length = struct.unpack('>i', _read_fully(f, 4))[0]
            if bitmap_length < BitmapDeletionVector.MAGIC_NUMBER_SIZE_BYTES:
                raise RuntimeError(
                    f"Invalid deletion vector bitmap length: {bitmap_length}, "
                    f"expected at least {BitmapDeletionVector.MAGIC_NUMBER_SIZE_BYTES}"
                )

            magic_bytes = _read_fully(f, 4)
            magic_number = int.from_bytes(magic_bytes, byteorder='big')
            if magic_number == BitmapDeletionVector.MAGIC_NUMBER:
                bitmap64 = False
                expected_length = deletion_file.length
            elif int.from_bytes(magic_bytes, byteorder='little') == Bitmap64DeletionVector.MAGIC_NUMBER:
                # The length of a 64-bit deletion vector also covers the size and the checksum.
                bitmap64 = True
                expected_length = None if deletion_file.length is None else deletion_file.length - 8
            else:
                raise RuntimeError(
                    f"Invalid magic number: {magic_number}, "
                    f"v1 dv magic number: {BitmapDeletionVector.MAGIC_NUMBER}, "
                    f"v2 magic number: {Bitmap64DeletionVector.MAGIC_NUMBER}"
                )

            if expected_length is not None and bitmap_length != expected_length:
                raise RuntimeError(
                    f"Size not match, actual size: {bitmap_length}, expected size: {expected_length}"
                )

            data = _read_fully(f, bitmap_length - BitmapDeletionVector.MAGIC_NUMBER_SIZE_BYTES)
            expected_checksum = struct.unpack('>I', _read_fully(f, 4))[0]
            actual_checksum = zlib.crc32(data, zlib.crc32(magic_bytes)) & 0xffffffff
            if expected_checksum != actual_checksum:
                raise RuntimeError(
                    f"Invalid deletion vector checksum. Expected {expected_checksum} "
                    f"but computed {actual_checksum}."
                )

            if bitmap64:
                return Bitmap64DeletionVector.deserialize_from_bitmap_data(data)
            return BitmapDeletionVector.deserialize_from_bytes(data)


def _read_fully(f, size: int) -> bytes:
    data = f.read(size)
    if data is None or len(data) != size:
        raise RuntimeError(
            f"Unexpected end of deletion vector file, expected {size} bytes "
            f"but got {0 if data is None else len(data)}."
        )
    return data
