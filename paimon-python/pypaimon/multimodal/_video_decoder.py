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

"""Indexed MP4 decoding shared by VideoClip and the LeRobot PyAV reader."""

import io
import operator
from contextlib import closing
from itertools import chain

from pypaimon.multimodal._video_clip_codecs import VideoClipError
from pypaimon.multimodal.mp4 import ContainerFrameIndex
from pypaimon.table.row.blob import Blob


def iter_indexed_frames(container, stream, index, anchor, last):
    """Seek to a sync sample and verify the presentation ordinal before yielding."""
    first, pts, _ = index.keyframes[anchor]
    timeline = isinstance(index, ContainerFrameIndex)
    if timeline and index.scale * stream.time_base != 1:
        raise ValueError("MP4 time base differs from the decoder.")
    container.seek(int(pts), backward=True, any_frame=False, stream=stream)
    ordinal = int(first)
    anchored = False
    for frame in container.decode(stream):
        if not anchored:
            if frame.pts != pts or not frame.key_frame:
                continue
            anchored = True
        if getattr(frame, "is_corrupt", False):
            raise OSError("Corrupt video frame at ordinal %d." % ordinal)
        if timeline and (ordinal >= len(index.pts) or frame.pts != index.pts[ordinal]):
            raise ValueError("Decoded PTS differs from the MP4 sample table.")
        yield ordinal, frame
        if ordinal == last:
            return
        ordinal += 1
    raise ValueError("Cannot decode indexed video frame %d from keyframe %d." % (ordinal, first))


def _ordinals(indices, first, count):
    for value in indices:
        if isinstance(value, bool):
            raise TypeError("Frame indices must be integers.")
        i = operator.index(value)
        if i < 0 or (count is not None and i >= count):
            raise IndexError("Frame index %d is outside the clip." % i)
        yield first + i


def iter_clip_frames(file_io, descriptor, count, indices):
    """Read a single bounded payload, independently of MP4 copy boundaries."""
    first = descriptor.frame_index
    if indices is not None:
        targets = _ordinals(indices, first, count)
        head = next(targets, None)
        if head is None:
            return
        targets = chain((head,), targets)

    try:
        import av
    except ImportError as error:
        raise ImportError("VideoClip.iter_frames requires pypaimon[video].") from error

    from pypaimon.common.file_io import FileIO
    stream = (file_io._open_video(descriptor) if isinstance(file_io, FileIO) else
              Blob.from_file(file_io, descriptor.uri, descriptor.offset, descriptor.length).new_input_stream())
    with stream as raw, io.BufferedReader(raw, buffer_size=256 * 1024) as source:
        source.video_moov_range = (descriptor.moov_offset, descriptor.moov_length)
        with closing(ContainerFrameIndex(source, descriptor.length)) as index:
            stop = len(index.pts) if count is None else first + count
            if not first < stop <= len(index.pts):
                raise VideoClipError("bad_frame_range")
            if indices is None:
                targets = range(first, stop)
            with av.open(source, format="mp4") as container:
                stream = container.streams.video[0]
                stream.thread_count = 1
                yield from _select_frames(container, stream, index, targets, stop)


def _select_frames(container, stream, index, targets, stop):
    # An uncoded MPEG-4 Part 2 VOP occupies a sample but emits no frame.
    # Never seek past an unchecked prefix for this codec. Let the same PTS
    # check handle B-frames and missing samples without opening a copy plan.
    mpeg4 = stream.codec_context.name == "mpeg4"
    verified = current = -1
    cursor = None
    for target in targets:
        if target >= stop:
            raise IndexError("Frame index is outside the clip.")
        if cursor is None or target < current or target > current + 1:
            anchor = index.preceding(min(target, verified + 1) if mpeg4 else target)
            if target < current or current < index.keyframes[anchor][0]:
                cursor = iter_indexed_frames(container, stream, index, anchor, stop - 1)
                current = -1
        while current != target:
            current, frame = next(cursor)
        verified = max(verified, current)
        yield frame
