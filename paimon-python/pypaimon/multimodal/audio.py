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
from typing import Optional, Sequence

import numpy as np
from cachetools import LRUCache

from pypaimon.common.file_io import pread, supports_pread
from pypaimon.common.uri_reader import FileUriReader, HttpUriReader
from pypaimon.multimodal.blob_store import _resolve_blob_ref
from pypaimon.table.row.blob import BlobDescriptor, BlobDescriptorSerde, BlobRef, OffsetInputStream


@dataclass(frozen=True)
class AudioInfo:
    """Recording metadata. Each frame contains one sample per channel."""

    sample_rate: int
    channels: int
    frame_count: Optional[int]

    @property
    def duration(self) -> Optional[float]:
        """Duration in seconds, or None if the frame count is unknown."""
        return None if self.frame_count is None else self.frame_count / self.sample_rate


@dataclass(frozen=True)
class _AudioHeader:
    """Decoded stream properties. One sample includes all channels."""

    sample_rate: int
    channels: int
    frame_count: int
    subtype: Optional[str] = None
    data_offset: Optional[int] = None

    def info(self):
        count = None if self.frame_count == _UNKNOWN_FRAMES else self.frame_count
        return AudioInfo(self.sample_rate, self.channels, count)

    @property
    def sample_width(self):
        return 3 if self.subtype == "PCM_24" else np.dtype(_DTYPES[self.subtype]).itemsize


def _broadcast(value, size, name):
    if isinstance(value, (Sequence, np.ndarray)) and not isinstance(value, str):
        if len(value) != size:
            raise ValueError(f"{name} must have one value per blob.")
        return value
    return [value] * size


class _Window:
    def __init__(self, offset, duration, start_frame, frame_count, pad_mode):
        if (offset is not None or duration is not None) and (start_frame is not None or frame_count is not None):
            raise ValueError("Specify frames or seconds, not both.")
        if pad_mode not in ("raise", "truncate", "zero"):
            raise ValueError("pad_mode must be 'raise', 'truncate' or 'zero'.")
        if start_frame is not None:
            start_frame = index(start_frame)
        if frame_count is not None:
            frame_count = index(frame_count)
        if (duration is not None and duration < 0) or (frame_count is not None and frame_count < 0):
            raise ValueError("Window length must be non-negative.")
        self.offset = offset
        self.duration = duration
        self.start_frame = start_frame
        self.frame_count = frame_count
        self.pad_mode = pad_mode

    def _bounds(self, info):
        if self.offset is not None or self.duration is not None:
            start = int(round((self.offset or 0) * info.sample_rate))
            count = None if self.duration is None else int(round(self.duration * info.sample_rate))
        else:
            start = self.start_frame or 0
            count = self.frame_count
        end = info.frame_count if count is None else start + count
        if self.pad_mode == "raise" and (start < 0 or start > info.frame_count or end > info.frame_count):
            raise ValueError("Window exceeds audio bounds.")
        left = max(0, min(start, info.frame_count))
        right = max(left, min(end, info.frame_count))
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
    # Streaming WAV writers leave the RIFF and data sizes unset.
    if size == 0xFFFFFFFF:
        if length < 0:
            length = stream.seek(0, io.SEEK_END)
            stream.seek(_RIFF.size)
        limit = length
    else:
        limit = _CHUNK.size + size
    subtype = data = None
    while stream.tell() + _CHUNK.size <= limit:
        chunk = stream.read(_CHUNK.size)
        if len(chunk) != _CHUNK.size:
            break
        name, size = _CHUNK.unpack(chunk)
        pos = stream.tell()
        unknown_size = name == b"data" and size == 0xFFFFFFFF
        if unknown_size:
            size = limit - pos
        if pos + size > limit or (length >= 0 and pos + size > length):
            raise ValueError("WAV chunk exceeds recording bounds.")
        if name == b"fmt ":
            raw = stream.read(min(size, _FMT.size))
            if len(raw) != _FMT.size:
                raise ValueError("Invalid WAV format chunk.")
            code, channels, rate, _, width, bits = _FMT.unpack(raw)
            subtype = _WAV_TYPES.get((code, bits))
            if subtype is None:
                return None
        elif name == b"data":
            data = pos, size, unknown_size
        if subtype and data:
            offset, size, unknown_size = data
            if not channels or not rate or width != channels * (bits // 8):
                raise ValueError("Invalid WAV sample layout.")
            # An odd-sized data chunk may end with a zero byte for RIFF word alignment.
            if unknown_size and size % 2 == 0 and size % width == 1:
                stream.seek(offset + size - 1)
                if stream.read(1) == b"\x00":
                    size -= 1
            if size % width:
                raise ValueError("Invalid WAV sample layout.")
            return _AudioHeader(rate, channels, size // width, subtype, offset)
        stream.seek(pos + size + (size & 1))
    raise ValueError("Missing WAV format or data chunk.")


def _pcm_range(info, offset, start, count):
    stride = info.channels * info.sample_width
    return offset + start * stride, count * stride


def _read_pcm(stream, pos, size):
    positional = supports_pread(stream)
    if not positional:
        stream.seek(pos)
    buf = bytearray()
    while size:
        chunk = pread(stream, size, pos) if positional else stream.read(size)
        if not chunk:
            raise ValueError("Incomplete WAV window.")
        if not buf and len(chunk) == size:
            return chunk
        buf.extend(chunk)
        pos += len(chunk)
        size -= len(chunk)
    return buf


def _decode_pcm(raw, info):
    width = info.sample_width
    if width == 3:
        # Sign-extend little-endian 24-bit samples via the high byte.
        lo, mid, hi = np.frombuffer(raw, dtype=np.uint8).reshape(-1, 3).astype(np.int32).T
        values = lo | (mid << 8) | ((hi << 24) >> 8)
    else:
        values = np.frombuffer(raw, dtype=_DTYPES[info.subtype])
    samples = values.astype(np.float32, copy=False).reshape(-1, info.channels)
    if info.subtype != "FLOAT":
        samples /= 1 << (width * 8 - 1)
    return samples


_UNKNOWN_FRAMES = (1 << 63) - 1


def _decoder(stream):
    try:
        import soundfile
    except ImportError as exc:
        raise ImportError("Audio decoding requires soundfile. Run pip install pypaimon[audio].") from exc

    class Decoder(soundfile.SoundFile):
        def seekable(self):
            # SoundFile otherwise seeks after every read, which fails at unknown EOF.
            return self.frames != _UNKNOWN_FRAMES and super().seekable()

    stream.seek(0)
    return Decoder(stream)


def _read_unknown_length(decoder, info, group, results):
    # Decode up to the last requested frame, keeping only blocks that overlap a window.
    windows = [request._bounds(info)[:2] for _, request in group]
    limit = max(right for _, right in windows)
    blocks = []
    pos = 0
    while pos < limit:
        block = decoder.read(min(65536, limit - pos), dtype="float32", always_2d=True)
        if not len(block):
            break
        end = pos + len(block)
        if any(left < end and right > pos for left, right in windows):
            blocks.append((pos, block))
        pos = end

    # Apply the usual bounds and padding rules once the available length is known.
    info = _AudioHeader(info.sample_rate, info.channels, pos)
    for left, right, i, pad in _allocate_windows(info, group, results):
        samples = results[i][0]
        for start, block in blocks:
            lo, hi = max(left, start), min(right, start + len(block))
            if lo < hi:
                samples[pad + lo - left:pad + hi - left] = block[lo - start:hi - start]


def _merged_windows(info, group, results):
    windows = sorted(_allocate_windows(info, group, results))
    pos = 0
    while pos < len(windows):
        start, end = windows[pos][:2]
        stop = pos + 1
        while stop < len(windows) and windows[stop][0] <= end:
            end = max(end, windows[stop][1])
            stop += 1
        yield start, end, windows[pos:stop]
        pos = stop


def _allocate_windows(info, group, results):
    for i, request in group:
        left, right, pad, length = request._bounds(info)
        results[i] = np.zeros((length, info.channels), dtype=np.float32), info.sample_rate
        if right > left:
            yield left, right, i, pad


def _scatter(block, start, parts, results):
    for left, right, i, pad in parts:
        results[i][0][pad:pad + right - left] = block[left - start:right - start]


class _StorageScope:
    """Keep the storage alive while its identity is used as a cache key."""

    def __init__(self, reader):
        self.storage = reader.file_io if type(reader) is FileUriReader else reader

    def __hash__(self):
        return id(self.storage)

    def __eq__(self, other):
        return isinstance(other, _StorageScope) and self.storage is other.storage


class AudioBlobReader:
    """Read float32 [samples, channels] windows. Use one reader per thread."""

    def __init__(self, table, *, header_cache_size=1024, stream_buffer_bytes=16384, range_parallelism=4):
        table = getattr(table, "raw_table", table)
        if not hasattr(table, "table_path") or not hasattr(table, "file_io"):
            raise TypeError("AudioBlobReader requires a table.")
        from pypaimon.table.table_factory import as_rust_table
        self._table = as_rust_table(table)
        self._file_io = table.file_io
        self._table_root = table.table_path
        if header_cache_size < 0 or stream_buffer_bytes <= 0:
            raise ValueError("Invalid audio cache or buffer size.")
        if range_parallelism <= 0:
            raise ValueError("range_parallelism must be positive.")
        self._range_parallelism = range_parallelism
        self._headers = LRUCache(header_cache_size)
        self._buffer_size = stream_buffer_bytes

    def __getstate__(self):
        return {**self.__dict__, "_headers": LRUCache(self._headers.maxsize)}

    def _ref(self, blob):
        if hasattr(blob, "as_py"):
            blob = blob.as_py()
        if blob is None:
            return None, None
        if isinstance(blob, (bytearray, memoryview)):
            blob = bytes(blob)
        if isinstance(blob, bytes):
            blob = BlobDescriptorSerde.parse_if_serialized(blob)
        desc = blob.to_descriptor() if isinstance(blob, BlobRef) else blob
        if type(desc) is not BlobDescriptor:
            raise TypeError("Expected an audio BLOB descriptor, serialized descriptor or BlobRef.")
        if self._table is not None:
            if isinstance(blob, BlobRef):
                from pypaimon.execution.native.read.row_iterator import NativeUriReader
                from pypaimon.filesystem.local_file_io import LocalFileIO
                reader = blob.uri_reader
                if not (type(reader) is HttpUriReader or
                        (type(reader) is NativeUriReader and reader.table.file_io is self._file_io) or
                        (type(reader) is FileUriReader and
                         (reader.file_io is self._file_io or type(reader.file_io) is LocalFileIO))):
                    raise NotImplementedError("Custom audio URI readers require native.enabled=false.")
            return (_StorageScope(self._file_io), desc.uri, desc.offset, desc.length), desc
        if not isinstance(blob, BlobRef):
            blob = _resolve_blob_ref(self._file_io, self._table_root, desc)
            desc = blob.to_descriptor()
        return (_StorageScope(blob.uri_reader), desc.uri, desc.offset, desc.length), blob

    @contextmanager
    def _open(self, key, ref):
        _, uri, offset, length = key
        header = self._headers.get(key)
        if self._table is not None:
            source = self._table._open_blob(ref)
            offset = 0  # Rust seeks relative to the descriptor.
        else:
            source = ref.uri_reader.new_input_stream(uri)
        with source:
            view = source if self._table is not None else OffsetInputStream(source, offset, length)
            if header is None:
                # Fetch the common RIFF/fmt/data headers together. Only the chunk
                # walk determines where samples start, including for extended WAVs.
                prefix = _RIFF.size + 2 * _CHUNK.size + _FMT.size
                probe = io.BufferedReader(view, prefix)
                header = _wav_header(probe, length)
                probe.detach()  # Keep the underlying stream open for window reads.
                if header and self._headers.maxsize:
                    self._headers[key] = header

            if header and header.data_offset is not None:
                yield header, source, offset + header.data_offset
                return

            with io.BufferedReader(view, self._buffer_size) as stream, _decoder(stream) as decoder:
                if header is None:
                    header = _AudioHeader(decoder.samplerate, decoder.channels, len(decoder))
                    if self._headers.maxsize:
                        self._headers[key] = header
                yield header, decoder, None

    def info(self, blob) -> AudioInfo:
        """Read the cached header without decoding the recording."""
        key, ref = self._ref(blob)
        if ref is None:
            raise TypeError("Expected a non-null audio BLOB.")
        header = self._headers.get(key)
        if header is not None:
            return header.info()
        with self._open(key, ref) as (header, _, _):
            return header.info()

    def read(self, blob, *, offset=None, duration=None, start_frame=None, frame_count=None, pad_mode="raise"):
        """Return (samples, sample_rate) for a window or the entire recording by default.

        Specify offset and duration in seconds or start_frame and frame_count in frames.
        Each frame includes all channels.
        """
        window = _Window(offset, duration, start_frame, frame_count, pad_mode)
        result = self._read_windows([blob], [window])[0]
        if result is None:
            raise TypeError("Expected a non-null audio BLOB.")
        return result

    def read_batch(self, blobs, *, offset=None, duration=None, start_frame=None, frame_count=None, pad_mode="raise"):
        """Read windows in input order. Each argument can be a scalar or one value per blob."""
        size = len(blobs)
        windows = [_Window(*args) for args in zip(
            _broadcast(offset, size, "offset"),
            _broadcast(duration, size, "duration"),
            _broadcast(start_frame, size, "start_frame"),
            _broadcast(frame_count, size, "frame_count"),
            _broadcast(pad_mode, size, "pad_mode"),
        )]
        return self._read_windows(blobs, windows)

    def _read_windows(self, blobs, windows):
        groups = {}
        results = [None] * len(blobs)
        for i, blob in enumerate(blobs):
            key, ref = self._ref(blob)
            if ref is None:
                continue
            _, group = groups.setdefault(key, (ref, []))
            group.append((i, windows[i]))

        read_ranges = (self._table._read_blob_ranges if self._table is not None
                       else getattr(self._file_io, "read_ranges_coalesced", None))
        if read_ranges and len(blobs) > 1:
            ranges, pending = [], []
            for key, (ref, group) in list(groups.items()):
                info = self._headers.get(key)
                if info is None or info.data_offset is None:
                    continue
                scope, uri, offset, _ = key
                if scope.storage is not self._file_io:
                    continue
                del groups[key]
                for start, end, parts in _merged_windows(info, group, results):
                    ranges.append((uri, *_pcm_range(info, offset + info.data_offset, start, end - start)))
                    pending.append((info, start, parts))
            if ranges:
                for raw, (info, start, parts) in zip(read_ranges(ranges, self._range_parallelism), pending):
                    _scatter(_decode_pcm(raw, info), start, parts, results)

        for key, (ref, group) in groups.items():
            with self._open(key, ref) as (info, stream, offset):
                if info.frame_count == _UNKNOWN_FRAMES:
                    _read_unknown_length(stream, info, group, results)
                    continue
                for start, end, parts in _merged_windows(info, group, results):
                    if offset is None:
                        stream.seek(start)
                        block = stream.read(end - start, dtype="float32", always_2d=True)
                        if len(block) != end - start:
                            raise ValueError("Incomplete audio window.")
                    else:
                        raw = _read_pcm(stream, *_pcm_range(info, offset, start, end - start))
                        block = _decode_pcm(raw, info)
                    _scatter(block, start, parts, results)
        return results
