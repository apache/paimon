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
from pypaimon.common.uri_reader import FileUriReader
from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter
from pypaimon.schema.data_types import is_blob_type
from pypaimon.table.row.blob import AudioFrameDescriptor, Blob, BlobRef


class AudioFormatWriter(BlobFormatWriter):
    """Pack complete encoded payloads and contiguous decoded-sample runs."""

    def __init__(self, output_stream, file_path=None, copy_buffer_size=BlobFormatWriter.BUFFER_SIZE):
        super().__init__(output_stream, file_path=file_path, copy_buffer_size=copy_buffer_size)
        self._indexes = [[] for _ in range(6)]
        self._payloads = {}
        self._sources = {}
        self._run = None
        self._rows = 0
        self._closed = False

    def add_element(self, row):
        if len(row.values) != 1 or not is_blob_type(row.fields[0].type):
            raise ValueError("AudioFormatWriter requires one scalar BLOB field.")
        if self._rows >= 0x7fffffff:
            raise ValueError("Audio pack has too many logical rows.")
        value = row.values[0]
        reference, stream, start, count = -1, 0, 0, 0
        if value is Blob.PLACE_HOLDER:
            reference = -2
        elif value is not None:
            if type(value) is not BlobRef or not isinstance(value.to_descriptor(), AudioFrameDescriptor):
                raise ValueError("Audio fields require an exact BlobRef with an AudioFrameDescriptor.")
            frame = value.to_descriptor()
            reader = value.uri_reader
            source = reader.file_io if type(reader) is FileUriReader else reader
            self._sources[id(source)] = source
            key = (id(source), frame.payload_descriptor)
            reference = self._payloads.get(key)
            if reference is None:
                before = self.position
                with value.new_input_stream() as payload:
                    for chunk in self._read_blob_chunks(payload):
                        self.output_stream.write(chunk)
                        self.position += len(chunk)
                length = self.position - before
                if length != frame.length:
                    raise IOError("Encoded audio payload was truncated.")
                reference = len(self._indexes[0])
                self._indexes[0].append(length)
                self._payloads[key] = reference
            stream, start, count = frame.stream_index, frame.start_sample, frame.sample_count
        self._rows += 1
        if (self._run is not None and self._run[1] == reference
                and (reference < 0 or (
                    self._run[2] == stream and self._run[4] == count
                    and start == self._run[3] + self._run[0] * count))):
            self._run[0] += 1
        else:
            self._flush_run()
            self._run = [1, reference, stream, start, count]

    def _flush_run(self):
        if self._run is not None:
            for index, value in zip(self._indexes[1:], self._run):
                index.append(value)
            self._run = None

    def close(self):
        if self._closed:
            return
        try:
            self._flush_run()
            indexes = [DeltaVarintCompressor.compress(index) for index in self._indexes]
            if sum(map(len, indexes)) > 64 * 1024 * 1024:
                raise ValueError("Audio pack indexes exceed 64 MiB.")
            lengths = struct.pack('<6i', *map(len, indexes))
            crc = 0
            for index in indexes:
                self.output_stream.write(index)
                crc = zlib.crc32(index, crc)
            self.output_stream.write(lengths)
            self.output_stream.write(struct.pack('<IIB', zlib.crc32(lengths, crc), 0x4F494455, 1))
        finally:
            self._closed = True
            self.output_stream.close()
