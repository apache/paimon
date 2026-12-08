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

import bisect
import struct
import zlib

from pypaimon.common.delta_varint_compressor import DeltaVarintCompressor
from pypaimon.common.uri_reader import UriReader
from pypaimon.table.row.blob import AudioFrameDescriptor, Blob
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.row_kind import RowKind


class AudioFileMeta:
    """Validated v1 audio index; sample rows remain compressed as runs."""

    def __init__(self, stream, file_size):
        def read_exact(size):
            chunks = bytearray()
            while len(chunks) < size:
                part = stream.read(size - len(chunks))
                if not part:
                    raise IOError("Corrupt audio file: truncated index.")
                chunks.extend(part)
            return bytes(chunks)

        if file_size < 33:
            raise IOError("Corrupt audio file: missing footer.")
        stream.seek(file_size - 33)
        footer = read_exact(33)
        sizes = struct.unpack('<6i', footer[:24])
        crc, magic, version = struct.unpack('<IIB', footer[24:])
        if magic != 0x4F494455 or version != 1:
            raise IOError("Unsupported audio header or version.")
        total = sum(sizes)
        if any(size < 0 for size in sizes) or total > min(file_size - 33, 64 * 1024 * 1024):
            raise IOError("Corrupt audio file: invalid index size.")
        end = file_size - 33 - total
        stream.seek(end)
        raw = [read_exact(size) for size in sizes]
        checksum = 0
        for index in raw:
            checksum = zlib.crc32(index, checksum)
        if zlib.crc32(footer[:24], checksum) != crc:
            raise IOError("Corrupt audio file: index checksum mismatch.")
        try:
            indexes = [DeltaVarintCompressor.decompress(index, strict=True) for index in raw]
        except RuntimeError as error:
            raise IOError("Corrupt audio file: invalid index encoding.") from error
        self.lengths, runs, self.references, self.streams, self.starts, self.counts = indexes
        self.offsets = []
        offset = 0
        for length in self.lengths:
            if length <= 0 or length > end - offset:
                raise IOError("Corrupt audio file: invalid payload length.")
            self.offsets.append(offset)
            offset += length
        if offset != end or any(len(index) != len(runs) for index in indexes[2:]):
            raise IOError("Corrupt audio file: inconsistent indexes.")
        self.ends = []
        self.row_count = 0
        for length, ref, stream_id, start, count in zip(runs, *indexes[2:]):
            if length <= 0 or self.row_count + length > 0x7fffffff:
                raise IOError("Corrupt audio file: invalid row count.")
            if ref not in (-1, -2) and not 0 <= ref < len(self.lengths):
                raise IOError("Corrupt audio file: invalid payload reference.")
            if ref >= 0 and (not 0 <= stream_id <= 0x7fffffff or start < 0 or count <= 0
                             or length > ((1 << 63) - 1 - start) // count):
                raise IOError("Corrupt audio file: invalid sample range.")
            self.row_count += length
            self.ends.append(self.row_count)
        self.selected_positions = None

    @property
    def record_count(self):
        return self.row_count if self.selected_positions is None else len(self.selected_positions)

    def select(self, positions):
        positions = tuple(int(position) for position in positions)
        if any(position < 0 or position >= self.row_count for position in positions):
            raise IndexError("Audio selection is outside the logical row range.")
        self.selected_positions = positions

    def frame(self, row, uri):
        if row < 0 or row >= self.record_count:
            raise IndexError("Audio row is outside the logical row range.")
        logical = row if self.selected_positions is None else self.selected_positions[row]
        run = bisect.bisect_left(self.ends, logical + 1)
        ref = self.references[run]
        if ref == -1:
            return None
        if ref == -2:
            return Blob.PLACE_HOLDER
        first_row = 0 if run == 0 else self.ends[run - 1]
        return AudioFrameDescriptor(uri, self.offsets[ref], self.lengths[ref],
                                    self.starts[run] + (logical - first_row) * self.counts[run],
                                    self.counts[run], self.streams[run])


class AudioFrameRecordIterator:
    def __init__(self, file_io, file_path, meta, field):
        self.file_path, self.meta, self.field = file_path, meta, field
        self.current_position = 0
        self.reader = UriReader.from_file(file_io)

    def __iter__(self):
        return self

    def __next__(self):
        if self.current_position >= self.meta.record_count:
            raise StopIteration
        value = self.meta.frame(self.current_position, self.file_path)
        if isinstance(value, AudioFrameDescriptor):
            value = Blob.from_descriptor(self.reader, value)
        self.current_position += 1
        return GenericRow([value], [self.field], RowKind.INSERT)
