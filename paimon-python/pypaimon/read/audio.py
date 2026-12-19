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

from collections import defaultdict

from pypaimon.common.uri_reader import FileUriReader, UriReader
from pypaimon.table.row.blob import AudioFrameDescriptor, Blob, BlobRef


def decode_audio_frames(values, *, file_io=None):
    """Decode sample ranges to ``(float32[samples, channels], sample_rate)``.

    Accepts AudioFrameDescriptor bytes or BlobRefs. Adjacent/overlapping ranges
    share one decode but return independently owned waveforms; NULLs remain NULL.
    Install ``pypaimon[audio]`` for WAV/FLAC
    and other libsndfile formats. This adapter supports audio stream zero only.
    """
    import soundfile as sf

    groups = defaultdict(list)
    sources = {}
    result = []
    for value in values:
        index = len(result)
        result.append(None)
        if hasattr(value, 'as_py'):
            value = value.as_py()
        if value is None:
            continue
        if isinstance(value, (bytes, bytearray)):
            if file_io is None:
                raise ValueError("file_io is required for serialized audio descriptors.")
            value = Blob.from_descriptor(UriReader.from_file(file_io), AudioFrameDescriptor.deserialize(value))
        if type(value) is not BlobRef or not isinstance(value.to_descriptor(), AudioFrameDescriptor):
            raise ValueError("Expected an audio frame BlobRef or serialized descriptor.")
        frame = value.to_descriptor()
        if frame.stream_index != 0:
            raise NotImplementedError("The libsndfile adapter supports audio stream zero only.")
        reader = value.uri_reader
        source = reader.file_io if type(reader) is FileUriReader else reader
        sources[id(source)] = source
        groups[(id(source), frame.payload_descriptor)].append((frame.start_sample, frame.sample_count, index, value))

    for requests in groups.values():
        requests.sort(key=lambda request: request[0])
        with requests[0][3].new_input_stream() as payload, sf.SoundFile(payload) as decoder:
            cursor = 0
            while cursor < len(requests):
                start = requests[cursor][0]
                end = start + requests[cursor][1]
                stop = cursor + 1
                while stop < len(requests) and requests[stop][0] <= end:
                    end = max(end, requests[stop][0] + requests[stop][1])
                    stop += 1
                if end > len(decoder):
                    raise ValueError("Audio sample range exceeds the decoded payload.")
                decoder.seek(start)
                samples = decoder.read(end - start, dtype='float32', always_2d=True)
                if len(samples) != end - start:
                    raise IOError("Audio decoder returned an incomplete sample range.")
                for offset, count, index, _ in requests[cursor:stop]:
                    result[index] = (samples[offset - start:offset - start + count].copy(), decoder.samplerate)
                cursor = stop
    return result
