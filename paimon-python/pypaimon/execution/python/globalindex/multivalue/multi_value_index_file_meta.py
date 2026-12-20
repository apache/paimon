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

"""Per-file metadata codec for ARRAY<ROW> multivalue global indexes."""

import struct
from typing import Optional, Sequence, Tuple


class MultiValueIndexFileMeta:
    """Metadata header wrapping SortedIndexFileMeta bounds for ARRAY<ROW> multivalue files.

    Binary format (big-endian), matching Java's MultiValueIndexFileMeta:
      - int32 version (= 1)
      - int32 child_count (> 0)
      - child_count * int32 indexed_child_field_ids
      - remaining bytes: serialized SortedIndexFileMeta bounds
    """

    VERSION = 1

    def __init__(self, indexed_child_field_ids: Sequence[int], bounds: bytes):
        if not indexed_child_field_ids:
            raise ValueError("indexed_child_field_ids must not be empty")
        self.indexed_child_field_ids: Tuple[int, ...] = tuple(int(fid) for fid in indexed_child_field_ids)
        self.bounds: bytes = bytes(bounds)

    def serialize(self) -> bytes:
        header = struct.pack(
            '>ii' + ('i' * len(self.indexed_child_field_ids)),
            self.VERSION,
            len(self.indexed_child_field_ids),
            *self.indexed_child_field_ids
        )
        return header + self.bounds

    @classmethod
    def _parse_header(cls, data: Optional[bytes]) -> Tuple[int, int]:
        if data is None or len(data) < 8:
            raise ValueError("Truncated multivalue metadata")
        version, count = struct.unpack_from('>ii', data, 0)
        if version != cls.VERSION:
            raise ValueError("Unsupported multivalue metadata version: %s" % version)
        if count <= 0 or 8 + count * 4 >= len(data):
            raise ValueError("Invalid multivalue field count: %s" % count)
        return version, count

    @classmethod
    def contains_child(cls, data: Optional[bytes], field_id: int) -> bool:
        """Check whether serialized metadata includes ``field_id`` without copying bounds."""
        _, count = cls._parse_header(data)
        ids = struct.unpack_from('>' + ('i' * count), data, 8)
        return field_id in ids

    @classmethod
    def deserialize(cls, data: Optional[bytes]) -> 'MultiValueIndexFileMeta':
        _, count = cls._parse_header(data)
        ids = struct.unpack_from('>' + ('i' * count), data, 8)
        bounds_offset = 8 + count * 4
        return cls(ids, bytes(data[bounds_offset:]))
