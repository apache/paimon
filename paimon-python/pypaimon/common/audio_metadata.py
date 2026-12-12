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

from pypaimon.common.delta_varint_compressor import DeltaVarintCompressor

FOOTER = struct.Struct('<IIIB')
MAGIC = 0x4F494455
VERSION = 1
MAX_METADATA_BYTES = 64 * 1024 * 1024
HAS_STRIDE = 1
HAS_STREAM_INDEX = 2


def write_metadata(stream, indexes):
    flags = 0
    arrays = indexes[:5]
    if indexes[5] != indexes[4]:
        flags |= HAS_STRIDE
        arrays.append(indexes[5])
    if any(indexes[6]):
        flags |= HAS_STREAM_INDEX
        arrays.append(indexes[6])
    metadata = bytearray(struct.pack('<I', flags))
    for array in arrays:
        encoded = DeltaVarintCompressor.compress(array)
        size = len(encoded)
        while size >= 128:
            metadata.append((size & 127) | 128)
            size >>= 7
        metadata.append(size)
        if len(encoded) > MAX_METADATA_BYTES - len(metadata):
            raise ValueError("Audio pack indexes exceed 64 MiB.")
        metadata.extend(encoded)
    stream.write(bytes(metadata))
    stream.write(FOOTER.pack(len(metadata), zlib.crc32(metadata), MAGIC, VERSION))


def read_metadata(stream, file_size):
    def read_exact(size):
        chunks = bytearray()
        while len(chunks) < size:
            part = stream.read(size - len(chunks))
            if not part:
                raise IOError("Corrupt audio file: truncated index.")
            chunks.extend(part)
        return bytes(chunks)

    if file_size < FOOTER.size:
        raise IOError("Corrupt audio file: missing footer.")
    tail_size = min(file_size, 8192)
    stream.seek(file_size - tail_size)
    tail = read_exact(tail_size)
    size, crc, magic, version = FOOTER.unpack_from(tail, -FOOTER.size)
    if magic != MAGIC or version != VERSION:
        raise IOError("Unsupported audio header or version.")
    if not 4 <= size <= min(file_size - FOOTER.size, MAX_METADATA_BYTES):
        raise IOError("Corrupt audio file: invalid index size.")
    start = file_size - FOOTER.size - size
    metadata = tail[-FOOTER.size - size:-FOOTER.size]
    if len(metadata) < size:
        stream.seek(start)
        metadata = read_exact(size - len(metadata)) + metadata
    if zlib.crc32(metadata) != crc:
        raise IOError("Corrupt audio file: index checksum mismatch.")
    flags, = struct.unpack_from('<I', metadata)
    if flags & ~(HAS_STRIDE | HAS_STREAM_INDEX):
        raise IOError("Corrupt audio file: unknown metadata flags.")
    pos = 4

    def read_index():
        nonlocal pos
        length = 0
        for shift in range(0, 28, 7):
            if pos >= size:
                raise IOError("Corrupt audio file: missing array length.")
            byte = metadata[pos]
            pos += 1
            length |= (byte & 127) << shift
            if byte < 128:
                if shift and byte == 0:
                    raise IOError("Corrupt audio file: noncanonical array length.")
                break
        else:
            raise IOError("Corrupt audio file: invalid array length.")
        pos += length
        if pos > size:
            raise IOError("Corrupt audio file: truncated array.")
        try:
            return DeltaVarintCompressor.decompress(metadata[pos - length:pos], strict=True)
        except RuntimeError as error:
            raise IOError("Corrupt audio file: invalid index encoding.") from error

    indexes = [read_index() for _ in range(5)]
    indexes.append(read_index() if flags & HAS_STRIDE else indexes[4])
    indexes.append(read_index() if flags & HAS_STREAM_INDEX else [0] * len(indexes[1]))
    if pos != size:
        raise IOError("Corrupt audio file: unexpected trailing metadata.")
    return start, indexes
