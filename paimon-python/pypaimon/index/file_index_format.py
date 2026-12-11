# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Metadata directory of Java FileIndexFormat V1 and V2 containers."""

import struct
from typing import BinaryIO, List, Tuple

from pypaimon.read.split_serializer import _Reader


_MAGIC = 1493475289347502
_PREFIX = struct.Struct('>qi')
_V2_TRAILER = struct.Struct('>i8s')


def _read_exact(stream, size):
    chunks = []
    while size > 0:
        chunk = stream.read(size)
        if not chunk:
            raise ValueError("Truncated file index metadata")
        chunks.append(chunk)
        size -= len(chunk)
    return b''.join(chunks)


def _read_count(reader):
    count = reader.i32()
    if count < 0:
        raise ValueError("Negative file index entry count")
    return count


def read_file_index_metadata(stream: BinaryIO, container_size: int) -> List[Tuple[str, str, int, bool]]:
    """Return (column, index type, size in bytes, is empty) without reading payloads."""
    magic, version = _PREFIX.unpack(_read_exact(stream, _PREFIX.size))
    if magic != _MAGIC:
        raise ValueError("Invalid file index magic")

    if version == 1:
        # The V1 header length includes the prefix and the length field itself.
        header_size, = struct.unpack('>i', _read_exact(stream, 4))
        directory_size = header_size - _PREFIX.size - 4
        if directory_size < 8 or header_size > container_size:
            raise ValueError("Invalid file index header length {}".format(header_size))
        payload_start, payload_end = header_size, container_size
    elif version == 2:
        trailer_start = container_size - _V2_TRAILER.size
        if trailer_start < _PREFIX.size:
            raise ValueError("Truncated file index trailer")
        stream.seek(trailer_start)
        directory_size, tail_magic = _V2_TRAILER.unpack(_read_exact(stream, _V2_TRAILER.size))
        if tail_magic != b'PAFIDX02':
            raise ValueError("Invalid file index tail magic")
        payload_start, payload_end = _PREFIX.size, trailer_start - directory_size
        if directory_size < 4 or payload_end < payload_start:
            raise ValueError("Invalid file index footer length {}".format(directory_size))
        stream.seek(payload_end)
    else:
        raise ValueError("Unsupported file index version {}".format(version))

    reader = _Reader(_read_exact(stream, directory_size))
    read_position = reader.i32 if version == 1 else reader.i64
    entries = {}
    for _ in range(_read_count(reader)):
        column = reader.java_utf()
        for _ in range(_read_count(reader)):
            index_type = reader.java_utf()
            key = (column, index_type)
            if key in entries:
                raise ValueError("Duplicate index '{}' for column '{}'".format(index_type, column))
            start, size = read_position(), read_position()
            empty = start == -1
            if empty:
                if size != 0:
                    raise ValueError("Empty file index has a nonzero size")
            elif size < 0 or not payload_start <= start <= payload_end - size:
                raise ValueError("File index range exceeds its payload area")
            entries[key] = (column, index_type, size, empty)
    if version == 1:
        # The V1 header ends with a length-prefixed area reserved for extensions.
        reader.take(reader.i32())
    if reader.p != directory_size:
        raise ValueError("Unexpected trailing bytes in file index metadata")
    return list(entries.values())
