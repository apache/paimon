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

from pypaimon.execution.python.common.delta_varint_compressor import DeltaVarintCompressor
from pypaimon.common.uri_reader import UriReader
from pypaimon.table.row.blob import Blob, VideoFrameDescriptor
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.row_kind import RowKind


class VideoFileMeta:
    """Validated embedded index of a ``.video`` file."""

    VERSION = 1
    MAGIC_NUMBER = 0x4F454449
    FOOTER_SIZE = 29
    NULL_REFERENCE = -1
    PLACE_HOLDER_REFERENCE = -2

    def __init__(self, stream, file_size: int):
        if file_size < self.FOOTER_SIZE:
            raise IOError(
                "Corrupt video file: file is smaller than its footer."
            )
        footer_start = file_size - self.FOOTER_SIZE
        stream.seek(footer_start)
        footer = stream.read(self.FOOTER_SIZE)
        if len(footer) != self.FOOTER_SIZE:
            raise IOError("Corrupt video file: cannot read footer.")
        lengths = struct.unpack('<IIIIIIIB', footer)
        index_lengths = lengths[:6]
        magic, version = lengths[6:]
        if magic != self.MAGIC_NUMBER:
            raise IOError(
                "Corrupt video file: invalid footer magic %s." % magic
            )
        if version != self.VERSION:
            raise IOError("Unsupported video format version: %s" % version)

        total_index_length = sum(index_lengths)
        if total_index_length > footer_start:
            raise IOError("Corrupt video file: indexes exceed the file size.")
        index_start = footer_start - total_index_length
        indexes = []
        offset = index_start
        for name, length in zip(
                ("physical video", "moov offset", "moov length",
                 "run length", "run reference", "first frame"),
                index_lengths):
            stream.seek(offset)
            raw = stream.read(length)
            if len(raw) != length:
                raise IOError(
                    "Corrupt video file: cannot read %s index." % name
                )
            indexes.append(DeltaVarintCompressor.decompress(raw))
            offset += length

        physical_lengths, moov_offsets, moov_lengths, run_lengths, references, first_frames = indexes
        if not (len(physical_lengths) == len(moov_offsets) == len(moov_lengths)):
            raise IOError("Corrupt video file: video indexes have different counts.")
        for length, offset, size in zip(physical_lengths, moov_offsets, moov_lengths):
            if (offset < 0 or size < 0 or offset > length or size > length - offset
                    or (size == 0 and offset != 0)):
                raise IOError("Corrupt video file: invalid moov range.")
        self.moov_offsets = moov_offsets
        self.moov_lengths = moov_lengths
        physical_offsets = []
        payload_offset = 0
        for ordinal, length in enumerate(physical_lengths):
            if length <= 0 or length > index_start - payload_offset:
                raise IOError(
                    "Corrupt video file: invalid physical video length %s "
                    "at ordinal %s." % (length, ordinal)
                )
            physical_offsets.append(payload_offset)
            payload_offset += length
        if payload_offset != index_start:
            raise IOError(
                "Corrupt video file: indexed videos use %s bytes, but payload "
                "region contains %s bytes." % (payload_offset, index_start)
            )

        if not (len(run_lengths) == len(references) == len(first_frames)):
            raise IOError(
                "Corrupt video file: run indexes have different counts."
            )
        run_ends = []
        row_count = 0
        for run, (length, reference, first_frame) in enumerate(zip(
                run_lengths, references, first_frames)):
            if length <= 0:
                raise IOError(
                    "Corrupt video file: invalid run length %s at run %s."
                    % (length, run)
                )
            if (
                reference not in (
                    self.NULL_REFERENCE, self.PLACE_HOLDER_REFERENCE
                )
                and (reference < 0 or reference >= len(physical_lengths))
            ):
                raise IOError(
                    "Corrupt video file: run %s references physical video %s, "
                    "but physical video count is %s."
                    % (run, reference, len(physical_lengths))
                )
            if reference >= 0 and first_frame < 0:
                raise IOError(
                    "Corrupt video file: run %s has negative first frame %s."
                    % (run, first_frame)
                )
            row_count += length
            run_ends.append(row_count)

        self.physical_lengths = physical_lengths
        self.physical_offsets = physical_offsets
        self.run_ends = run_ends
        self.references = references
        self.first_frames = first_frames
        self.row_count = row_count
        self.selected_positions = None

    @property
    def record_count(self) -> int:
        return (
            self.row_count
            if self.selected_positions is None
            else len(self.selected_positions)
        )

    def select(self, row_indices) -> None:
        selected = []
        for value in row_indices:
            position = int(value)
            if position < 0 or position >= self.row_count:
                raise IndexError(
                    "Video row index %s is out of range, record count: %s."
                    % (position, self.row_count)
                )
            selected.append(position)
        self.selected_positions = selected

    def logical_position(self, returned_row: int) -> int:
        if self.selected_positions is None:
            return returned_row
        return self.selected_positions[returned_row]

    def moov_range(self, returned_row):
        run = bisect.bisect_left(self.run_ends, self.logical_position(returned_row) + 1)
        reference = self.references[run]
        return self.moov_offsets[reference], self.moov_lengths[reference]

    def frame_ranges(self, file_path, start, stop):
        """Yield (first frame descriptor, count) per run in a file-local [start, stop)."""
        if self.selected_positions is not None:
            raise ValueError("Video run ranges require an unfiltered file index.")
        if not 0 <= start <= stop <= self.row_count:
            raise IndexError("Video range outside the file index.")
        while start < stop:
            run = bisect.bisect_right(self.run_ends, start)
            end = min(self.run_ends[run], stop)
            frame = self.frame(start)
            if not isinstance(frame, tuple):
                raise ValueError("Expected video frames throughout the selected range.")
            yield VideoFrameDescriptor(file_path, *frame, *self.moov_range(start)), end - start
            start = end

    def frame(self, returned_row: int):
        logical = self.logical_position(returned_row)
        run = bisect.bisect_left(self.run_ends, logical + 1)
        reference = self.references[run]
        if reference == self.NULL_REFERENCE:
            return None
        if reference == self.PLACE_HOLDER_REFERENCE:
            return Blob.PLACE_HOLDER
        run_start = 0 if run == 0 else self.run_ends[run - 1]
        return (
            self.physical_offsets[reference],
            self.physical_lengths[reference],
            self.first_frames[run] + logical - run_start,
        )


class VideoColumnIndex:
    """Map physical row IDs to runs. Open only the indexes touched by selected rows."""

    def __init__(self, file_io, files):
        self.file_io = file_io
        self.files = sorted(files, key=lambda f: f.first_row_id)
        self.starts = [f.first_row_id for f in self.files]
        self._current = None
        self._meta = None

    def frame_ranges(self, start, stop):
        """Yield descriptor/count pairs covering the physical row IDs in [start, stop)."""
        if stop < start:
            raise ValueError("Invalid video row range.")
        while start < stop:
            i = bisect.bisect_right(self.starts, start) - 1
            if i < 0 or start >= self.starts[i] + self.files[i].row_count:
                raise ValueError("Missing video rows in the requested range.")
            file = self.files[i]
            path = file.physical_path()
            if i != self._current:
                with self.file_io.new_input_stream(path) as stream:
                    meta = VideoFileMeta(stream, file.file_size)
                if meta.row_count != file.row_count:
                    raise ValueError("Video row count does not match the file index.")
                self._meta, self._current = meta, i
            end = min(stop, self.starts[i] + file.row_count)
            yield from self._meta.frame_ranges(path, start - self.starts[i], end - self.starts[i])
            start = end


class VideoFrameRecordIterator:

    def __init__(self, file_io, file_path, meta, field):
        self.file_io = file_io
        self.file_path = file_path
        self.meta = meta
        self.field = field
        self.current_position = 0
        self._uri_reader = UriReader.from_file(file_io)

    def __iter__(self):
        return self

    def __next__(self):
        if self.current_position >= self.meta.record_count:
            raise StopIteration
        value = self.meta.frame(self.current_position)
        if isinstance(value, tuple):
            offset, length, frame_index = value
            descriptor = VideoFrameDescriptor(
                self.file_path, offset, length, frame_index,
                *self.meta.moov_range(self.current_position)
            )
            value = Blob.from_descriptor(self._uri_reader, descriptor)
        self.current_position += 1
        return GenericRow([value], [self.field], RowKind.INSERT)
