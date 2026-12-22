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

"""Sample windows from ordinary audio BLOBs."""

import io
import struct
from contextlib import contextmanager
from dataclasses import dataclass
from operator import index
from typing import Optional, Sequence, Union

import numpy as np
from cachetools import LRUCache

from pypaimon.common.file_io import pread, supports_pread
from pypaimon.table.row.blob import Blob, BlobDescriptor, BlobDescriptorSerde, BlobRef, OffsetInputStream


@dataclass(frozen=True)
class AudioInfo:
    """Decoded stream properties. One sample includes all channels."""

    format: str
    subtype: str
    sample_rate: int
    channels: int
    num_samples: int


@dataclass(frozen=True)
class AudioWindowRequest:
    """Select a window in samples or seconds. Omitted length reads to the end."""

    blob: Optional[Union[BlobDescriptor, BlobRef, bytes]]
    start_sample: Optional[int] = None
    sample_count: Optional[int] = None
    start_s: Optional[float] = None
    duration_s: Optional[float] = None
    pad_mode: str = "raise"

    def _bounds(self, info):
        if self.pad_mode not in ("raise", "truncate", "zero"):
            raise ValueError("pad_mode must be 'raise', 'truncate' or 'zero'.")
        if self.start_s is not None or self.duration_s is not None:
            if self.start_sample is not None or self.sample_count is not None:
                raise ValueError("Specify samples or seconds, not both.")
            start = int(round((self.start_s or 0) * info.sample_rate))
            if self.duration_s is not None and self.duration_s < 0:
                raise ValueError("Window length must be non-negative.")
            count = None if self.duration_s is None else int(round(self.duration_s * info.sample_rate))
        else:
            start = index(self.start_sample or 0)
            count = None if self.sample_count is None else index(self.sample_count)
        if count is not None and count < 0:
            raise ValueError("Window length must be non-negative.")
        end = info.num_samples if count is None else start + count
        if self.pad_mode == "raise" and (start < 0 or start > info.num_samples or end > info.num_samples):
            raise ValueError("Window exceeds audio bounds.")
        left = max(0, min(start, info.num_samples))
        right = max(left, min(end, info.num_samples))
        if self.pad_mode == "zero":
            return left, right, max(0, -start), max(0, end - start)
        return left, right, 0, right - left


_RIFF = struct.Struct("<4sI4s")
_CHUNK = struct.Struct("<4sI")
_FMT = struct.Struct("<HHIIHH")
_WAV_TYPES = {(1, 16): "PCM_16", (1, 24): "PCM_24", (1, 32): "PCM_32", (3, 32): "FLOAT"}
_DTYPES = {"PCM_16": "<i2", "PCM_32": "<i4", "FLOAT": "<f4"}


def _wav_header(stream, length):
    """Walk word-aligned RIFF chunks, skipping metadata without reading its contents."""
    header = stream.read(_RIFF.size)
    if len(header) < _RIFF.size:
        return None
    magic, size, kind = _RIFF.unpack(header)
    if magic != b"RIFF" or kind != b"WAVE":
        return None
    limit = _CHUNK.size + size
    fmt = data = None
    while stream.tell() + _CHUNK.size <= limit:
        chunk = stream.read(_CHUNK.size)
        if len(chunk) != _CHUNK.size:
            break
        name, size = _CHUNK.unpack(chunk)
        pos = stream.tell()
        if pos + size > limit or (length >= 0 and pos + size > length):
            raise ValueError("WAV chunk exceeds recording bounds.")
        if name == b"fmt ":
            raw = stream.read(min(size, _FMT.size))
            if len(raw) != _FMT.size:
                raise ValueError("Invalid WAV format chunk.")
            fmt = _FMT.unpack(raw)
        elif name == b"data":
            data = pos, size
        if fmt and data:
            code, channels, rate, _, width, bits = fmt
            subtype = _WAV_TYPES.get((code, bits))
            if not subtype:
                return None
            offset, size = data
            if not channels or not rate or width != channels * (bits // 8) or size % width:
                raise ValueError("Invalid WAV sample layout.")
            return AudioInfo("WAV", subtype, rate, channels, size // width), offset
        stream.seek(pos + size + (size & 1))
    raise ValueError("Missing WAV format or data chunk.")


def _read_pcm(stream, info, offset, start, count):
    dtype = _DTYPES.get(info.subtype)
    width = np.dtype(dtype).itemsize if dtype else 3
    stride = info.channels * width
    pos = offset + start * stride
    if supports_pread(stream):
        raw = pread(stream, count * stride, pos)
    else:
        stream.seek(pos)
        raw = stream.read(count * stride)
    if len(raw) != count * stride:
        raise ValueError("Incomplete WAV window.")
    if width == 3:
        # Sign-extend little-endian 24-bit samples via the high byte.
        lo, mid, hi = np.frombuffer(raw, dtype=np.uint8).reshape(-1, 3).astype(np.int32).T
        values = lo | (mid << 8) | ((hi << 24) >> 8)
    else:
        values = np.frombuffer(raw, dtype=dtype)
    samples = values.astype(np.float32, copy=False).reshape(-1, info.channels)
    if info.subtype != "FLOAT":
        samples /= 1 << (width * 8 - 1)
    return samples


def _decoder(stream):
    try:
        import soundfile
    except ImportError as exc:
        raise ImportError("Audio decoding requires soundfile. Run pip install pypaimon[audio].") from exc
    stream.seek(0)
    return soundfile.SoundFile(stream)


def _merged(windows):
    windows.sort()
    pos = 0
    while pos < len(windows):
        start, end = windows[pos][:2]
        stop = pos + 1
        while stop < len(windows) and windows[stop][0] <= end:
            end = max(end, windows[stop][1])
            stop += 1
        yield start, end, windows[pos:stop]
        pos = stop


class AudioBlobReader:
    """Read float32 [samples, channels] windows. Only immutable header metadata is cached."""

    def __init__(self, table_or_file_io, *, header_cache_size=1024, stream_buffer_bytes=16384):
        table = getattr(table_or_file_io, "raw_table", table_or_file_io)
        self._file_io = getattr(table, "file_io", table)
        if header_cache_size < 0 or stream_buffer_bytes <= 0:
            raise ValueError("Invalid audio cache or buffer size.")
        self._headers = LRUCache(header_cache_size)
        self._buffer_size = stream_buffer_bytes

    def __getstate__(self):
        return {**self.__dict__, "_headers": LRUCache(self._headers.maxsize)}

    def _ref(self, blob):
        if isinstance(blob, bytes):
            blob = BlobDescriptorSerde.parse_if_serialized(blob)
        desc = blob.to_descriptor() if isinstance(blob, BlobRef) else blob
        if type(desc) is not BlobDescriptor:
            raise TypeError("Expected an audio BLOB descriptor, serialized descriptor or BlobRef.")
        key = (desc.uri, desc.offset, desc.length)
        if not isinstance(blob, BlobRef):
            blob = Blob.from_file(self._file_io, *key)
        return key, blob

    @contextmanager
    def _open(self, key, ref):
        uri, offset, length = key
        header = self._headers.get(key)
        with ref.uri_reader.new_input_stream(uri) as source:
            view = OffsetInputStream(source, offset, length)
            if header is None:
                # Fetch the common RIFF/fmt/data headers together. Only the chunk
                # walk determines where samples start, including for extended WAVs.
                prefix = _RIFF.size + 2 * _CHUNK.size + _FMT.size
                probe = io.BufferedReader(view, prefix)
                header = _wav_header(probe, length)
                probe.detach()  # Keep the underlying stream open for window reads.
                if header and self._headers.maxsize:
                    self._headers[key] = header

            if header and header[1] is not None:
                yield header[0], source, offset + header[1]
                return

            with io.BufferedReader(view, self._buffer_size) as stream, _decoder(stream) as decoder:
                info = AudioInfo(decoder.format, decoder.subtype, decoder.samplerate,
                                 decoder.channels, len(decoder))
                if self._headers.maxsize:
                    self._headers[key] = info, None
                yield info, decoder, None

    def probe(self, blob) -> AudioInfo:
        """Inspect a recording without decoding its waveform."""
        key, ref = self._ref(blob)
        if key in self._headers:
            return self._headers[key][0]
        with self._open(key, ref) as (info, _, _):
            return info

    def read_window(self, blob, *, start_sample=None, sample_count=None, start_s=None,
                    duration_s=None, pad_mode="raise", return_valid_samples=False):
        """Return (waveform, sample_rate), optionally followed by the number of unpadded samples."""
        request = AudioWindowRequest(blob, start_sample, sample_count, start_s, duration_s, pad_mode)
        return self.read_windows([request], return_valid_samples=return_valid_samples)[0]

    def read_windows(self, requests: Sequence[AudioWindowRequest], *, return_valid_samples=False):
        """Merge adjacent and overlapping reads. Return independent arrays in request order."""
        groups = {}
        results = [None] * len(requests)
        for i, request in enumerate(requests):
            if request is None or request.blob is None:
                continue
            key, ref = self._ref(request.blob)
            _, group = groups.setdefault(key, (ref, []))
            group.append((i, request))

        for key, (ref, group) in groups.items():
            with self._open(key, ref) as (info, stream, offset):
                windows = []
                for i, request in group:
                    left, right, pad, length = request._bounds(info)
                    samples = np.zeros((length, info.channels), dtype=np.float32)
                    result = (samples, info.sample_rate)
                    results[i] = result + (right - left,) if return_valid_samples else result
                    if right > left:
                        windows.append((left, right, i, pad))
                for start, end, parts in _merged(windows):
                    if offset is None:
                        stream.seek(start)
                        block = stream.read(end - start, dtype="float32", always_2d=True)
                        if len(block) != end - start:
                            raise ValueError("Incomplete audio window.")
                    else:
                        block = _read_pcm(stream, info, offset, start, end - start)
                    for left, right, i, pad in parts:
                        results[i][0][pad:pad + right - left] = block[left - start:right - start]
        return results


def probe_audio(table_or_file_io, blob):
    return AudioBlobReader(table_or_file_io).probe(blob)


def read_audio_window(table_or_file_io, blob, **kwargs):
    return AudioBlobReader(table_or_file_io).read_window(blob, **kwargs)


def read_audio_windows(table_or_file_io, requests, *, return_valid_samples=False):
    return AudioBlobReader(table_or_file_io).read_windows(requests, return_valid_samples=return_valid_samples)
