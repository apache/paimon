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

"""Frame-addressed temporary videos from table-owned MP4 payloads."""

import re
from contextlib import ExitStack
from datetime import timedelta
from typing import Optional
from urllib.parse import urlsplit

from pypaimon.common.file_io import FileIO, pread, supports_pread
from pypaimon.filesystem.caching_file_io import CachingInputStream
from pypaimon.filesystem.uri_utils import table_relative_path
from pypaimon.multimodal._video_clip_mp4 import VideoClipError, build_plan
from pypaimon.table.row.blob import BlobDescriptor, OffsetInputStream, VideoFrameDescriptor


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
    Use as a context manager to remove temporary objects on exit.
    """

    def __init__(self, table, first_frame, frame_count):
        table = getattr(table, "raw_table", table)
        descriptor = _descriptor(first_frame)
        if frame_count is not None and (type(frame_count) is not int or frame_count <= 0):
            raise ValueError("frame_count must be a positive integer or None for the remaining frames.")
        if descriptor.offset < 0 or descriptor.length <= 0:
            raise VideoClipError("invalid_extent")
        self.table_root = str(table.table_path)
        self.file_io = table.file_io
        path = urlsplit(descriptor.uri)
        if path.query or path.fragment or path.username or path.password:
            raise ValueError("Expected an unsigned table object URI.")
        table_relative_path(self.table_root, descriptor.uri)
        self.first_frame = descriptor
        self.frame_count = frame_count
        self._cleanup = ExitStack()
        self._closed = False
        self.last_plan = None

    @classmethod
    def from_frames(cls, table, frames):
        """Validate and bind one contiguous, ordered sequence of video frames."""
        it = iter(frames)
        try:
            first = _descriptor(next(it))
        except StopIteration:
            raise VideoClipError("empty_frame_sequence") from None
        count = 1
        for value in it:
            item = _descriptor(value)
            if (item.uri != first.uri or item.offset != first.offset
                    or item.length != first.length
                    or item.frame_index != first.frame_index + count):
                raise VideoClipError("multiple_or_discontinuous_spans")
            count += 1
        return cls(table, first, count)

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

    def plan(self, *, width=None, height=None):
        """Inspect the sample index without materializing a clip or decoding pixels.

        Optional width and height constrain the source dimensions. A server-side
        copy cannot resize a video or start at an arbitrary inter-coded frame.
        """
        if self._closed:
            raise ValueError("VideoClip is closed.")
        d = self.first_frame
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
                         staging_prefix=None, internal=False,
                         width=None, height=None):
        """Create a GET URL for this clip. An incompatible boundary raises VideoClipError.

        The temporary MP4 is private. By default it is placed beside the source
        object. Use a private same-region staging prefix to override the location.
        URL expiration does not delete the object. Call close() or use with.
        """
        if self._closed:
            raise ValueError("VideoClip is closed.")
        if not isinstance(validity, timedelta):
            raise TypeError("validity must be a timedelta.")
        if validity <= timedelta(0) or validity.microseconds:
            raise ValueError("validity must contain positive whole seconds.")
        if not isinstance(internal, bool):
            raise TypeError("internal must be boolean.")
        url, cleanup, plan = self.file_io._presign_video_clip(
            self, validity, staging_prefix=staging_prefix, internal=internal,
            width=width, height=height)
        self._cleanup.callback(cleanup)
        self.last_plan = plan
        return url

    def __enter__(self):
        if self._closed:
            raise ValueError("VideoClip is closed.")
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        """Remove only objects created by this clip. Safe to call repeatedly."""
        self._closed = True
        self._cleanup.close()
