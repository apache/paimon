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

"""Frame-addressed clips from table-owned MP4 payloads."""

import re
import weakref
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Iterable, Iterator, Optional
from urllib.parse import urlsplit

from pypaimon.common.file_io import FileIO, pread, supports_pread
from pypaimon.filesystem.caching_file_io import CachingInputStream
from pypaimon.filesystem.uri_utils import table_relative_path
from pypaimon.multimodal._video_clip_mp4 import VideoClipError, build_plan
from pypaimon.table.row.blob import BlobDescriptor, OffsetInputStream, VideoFrameDescriptor

if TYPE_CHECKING:
    import av


def _descriptor(value):
    if hasattr(value, "as_py"):
        value = value.as_py()
    if hasattr(value, "to_descriptor"):
        value = value.to_descriptor()
    if isinstance(value, (bytes, memoryview, bytearray)):
        value = VideoFrameDescriptor.deserialize(bytes(value))
    if not isinstance(value, VideoFrameDescriptor):
        raise TypeError("Expected a VideoFrameDescriptor or a serialized video frame.")
    return value


def _validate_extent(first):
    if first.offset < 0 or first.length <= 0:
        raise VideoClipError("invalid_extent")
    path = urlsplit(first.uri)
    if path.query or path.fragment or path.username or path.password:
        raise ValueError("Expected an unsigned table object URI.")


@dataclass(frozen=True)
class VideoClipDescriptor:
    """A portable interval in one encoded payload, without a FileIO or a signed URL."""

    first_frame: VideoFrameDescriptor
    frame_count: int

    def __post_init__(self):
        if not isinstance(self.first_frame, VideoFrameDescriptor):
            raise TypeError("Expected a VideoFrameDescriptor.")
        if type(self.frame_count) is not int or self.frame_count <= 0:
            raise ValueError("frame_count must be a positive integer.")
        _validate_extent(self.first_frame)

    @classmethod
    def from_frames(cls, frames):
        """Validate ordered frame descriptors and retain only the first one."""
        return cls._combine((_descriptor(value), 1) for value in frames)

    @classmethod
    def merge(cls, clips):
        """Join adjacent ranges, checking both the payload and the physical frame ordinal."""
        return cls._combine((clip.first_frame, clip.frame_count) for clip in clips)

    @classmethod
    def _combine(cls, ranges):
        it = iter(ranges)
        try:
            first, count = next(it)
        except StopIteration:
            raise VideoClipError("empty_frame_sequence") from None
        for item, length in it:
            if (item.uri != first.uri or item.offset != first.offset
                    or item.length != first.length
                    or item.frame_index != first.frame_index + count):
                raise VideoClipError("multiple_or_discontinuous_spans")
            count += length
        return cls(first, count)

    @classmethod
    def from_struct(cls, value):
        """Restore a clip from an Arrow struct or its Python representation."""
        if hasattr(value, "as_py"):
            value = value.as_py()
        if not isinstance(value, dict):
            raise TypeError("Expected a video clip struct.")
        return cls(_descriptor(value["first_frame"]), value["frame_count"])

    def to_struct(self):
        return {"first_frame": self.first_frame.serialize(), "frame_count": self.frame_count}

    def bind(self, table):
        """Bind to the owning table in the process that consumes the clip."""
        return VideoClip(table, self.first_frame, self.frame_count)


class VideoStore:
    """A frame-oriented reader for tables with one complete MP4 per key."""

    def __init__(self, table, *, column=None, key_column=None):
        self._table = table
        self._blobs = table.blobs(column=column, key_column=key_column)

    def get_object(self, key, *, range: Optional[str] = None) -> "VideoClip":
        """Select the whole video, frames=N-M (inclusive), or frames=N- through EOF."""
        start, count = 0, None
        if range is not None:
            match = re.fullmatch(r"frames=([0-9]+)-([0-9]*)", range)
            if not match:
                raise ValueError("Use a single frame range such as frames=0-119 or frames=120-.")
            start = int(match.group(1))
            if match.group(2):
                count = int(match.group(2)) - start + 1
                if count <= 0:
                    raise ValueError("Frame range end must be at least the start.")
        blob = self._blobs.get_object(key=key, columns=[])
        return VideoClip.from_blob(self._table, blob, start_frame=start, frame_count=count)


class VideoClip:
    """An exact presentation-frame interval in one encoded video.

    Construct from ordered frame descriptors or a table-owned BLOB. Frame
    ordinals are relative to the MP4 payload.
    Use as a context manager to close frame iterators and remove temporary objects.
    """

    def __init__(self, table, first_frame, frame_count):
        table = getattr(table, "raw_table", table)
        descriptor = _descriptor(first_frame)
        if frame_count is not None and (type(frame_count) is not int or frame_count <= 0):
            raise ValueError("frame_count must be a positive integer or None for the remaining frames.")
        _validate_extent(descriptor)
        from pypaimon.table.table_factory import as_rust_table
        self._table = as_rust_table(table)
        self.table_root = str(table.location())
        self.file_io = table.file_io
        table_relative_path(self.table_root, descriptor.uri)
        self.first_frame = descriptor
        self.frame_count = frame_count
        self._cleanup = ExitStack()
        self._closed = False
        self._readers = weakref.WeakSet()
        self.last_plan = None

    @classmethod
    def from_frames(cls, table, frames):
        """Validate and bind one contiguous, ordered sequence of video frames."""
        descriptor = VideoClipDescriptor.from_frames(frames)
        return cls(table, descriptor.first_frame, descriptor.frame_count)

    @classmethod
    def from_blob(cls, table, blob, *, start_frame=0, frame_count=None):
        """Select frames within a complete MP4 BLOB. Use from_frames for frame rows."""
        # A byte range can turn a frame descriptor into a plain BlobDescriptor.
        original = getattr(blob, "descriptor", blob)
        blob = blob.to_descriptor() if hasattr(blob, "to_descriptor") else original
        if isinstance(original, VideoFrameDescriptor) or isinstance(blob, VideoFrameDescriptor):
            raise VideoClipError("For frame rows use table.video_clip(ordered_frames).")
        if not isinstance(blob, BlobDescriptor):
            raise TypeError("Expected a descriptor-backed BLOB.")
        return cls(table, VideoFrameDescriptor(
            blob.uri, blob.offset, blob.length, start_frame,
            getattr(blob, "moov_offset", 0), getattr(blob, "moov_length", 0)), frame_count)

    def iter_frames(self, *, indices: Optional[Iterable[int]] = None) -> Iterator["av.VideoFrame"]:
        """Decode an MP4 clip in presentation order or select clip-relative frames.

        Indices start at zero, preserve request order and may repeat. Negative
        or out-of-range indices raise IndexError. Frames keep the source PTS
        and time base. Decoding may read dependencies outside the requested
        interval but never yields them. Requires pypaimon[video].

        Close the clip when stopping early to release the underlying stream.
        """
        if self._closed:
            raise ValueError("VideoClip is closed.")
        from pypaimon.multimodal._video_decoder import iter_clip_frames

        reader = iter_clip_frames(self.file_io, self.first_frame, self.frame_count, indices, self._table)
        self._readers.add(reader)
        return reader

    def plan(self, *, width=None, height=None):
        """Inspect the sample index without materializing a clip or decoding pixels.

        Optional width and height constrain the source dimensions. A server-side
        copy cannot resize a video or start at an arbitrary inter-coded frame.
        """
        if self._closed:
            raise ValueError("VideoClip is closed.")
        d = self.first_frame
        if self._table is not None:
            with self._table._open_blob(d) as view:
                view.video_moov_range = (d.moov_offset, d.moov_length)
                return build_plan(view, d, self.frame_count, width, height)
        with self.file_io.new_input_stream(d.uri) as source:
            view = OffsetInputStream(source, d.offset, d.length)
            view.video_moov_range = (d.moov_offset, d.moov_length)
            if isinstance(self.file_io, FileIO):
                view.video_coalesce_limits = self.file_io._resolve_coalesce_limits
            # Concurrent cache misses can each fetch the same full block.
            # Use the serial seek/read path for cached streams only.
            if d.uri.startswith("oss://") and not isinstance(source, CachingInputStream) and supports_pread(source):
                def read_at(pos, size):
                    if pos < 0 or size < 0 or pos + size > d.length:
                        raise VideoClipError("bad_byte_extent")
                    return pread(source, size, d.offset + pos)

                view.video_read_at = read_at
            return build_plan(view, d, self.frame_count, width, height)

    def to_presigned_url(self, validity=timedelta(minutes=15), *,
                         staging_prefix=None, endpoint=None, width=None, height=None):
        """Create a GET URL for this clip. An incompatible boundary raises VideoClipError.

        The temporary MP4 is private. By default it is placed beside the source
        object. Use a private same-region staging prefix to override the location.
        The URL uses the table's configured OSS endpoint unless overridden
        with a same-region hostname or HTTPS endpoint for the consumer.
        URL expiration does not delete the object. Call close() or use with.
        """
        if self._closed:
            raise ValueError("VideoClip is closed.")
        if not isinstance(validity, timedelta):
            raise TypeError("validity must be a timedelta.")
        if validity <= timedelta(0) or validity.microseconds:
            raise ValueError("validity must contain positive whole seconds.")
        plan = self.plan(width=width, height=height)
        source = self.first_frame
        if plan.offset < source.offset or plan.length <= 0 or plan.offset + plan.length > source.offset + source.length:
            raise ValueError("Copy plan is outside the video payload.")
        blob = self.file_io.create_temporary_presigned_blob(
            self.table_root, BlobDescriptor(source.uri, plan.offset, plan.length), validity,
            header=plan.header, content_type="video/mp4", staging_prefix=staging_prefix, endpoint=endpoint)
        self._cleanup.callback(blob.close)
        self.last_plan = plan
        return blob.url

    def __enter__(self):
        if self._closed:
            raise ValueError("VideoClip is closed.")
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        """Close active readers and remove only objects created by this clip."""
        self._closed = True
        for reader in list(self._readers):
            self._cleanup.callback(reader.close)
        self._readers.clear()
        self._cleanup.close()
