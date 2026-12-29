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

"""Coalesce LeRobot rows into compact physical video ranges within a read split."""

from typing import List, NamedTuple

import pyarrow as pa

from pypaimon.multimodal.video_clip import VideoClipDescriptor, VideoClipError

_CONTROL = ["dataset_id", "episode_index", "frame_index"]
_CLIP = pa.struct([("first_frame", pa.binary()), ("frame_count", pa.int64())])


class _VideoSpan(NamedTuple):
    episode_index: int
    frame_index: int
    frame_count: int
    first_frames: List[bytes]


def _control_columns(table):
    available = {f.name for f in table.fields}
    return [key for key in _CONTROL if key in available]


def plan_episode_spans(table, predicate, names):
    builder = table.new_read_builder().with_filter(predicate).with_projection(_control_columns(table) + list(names))
    return builder.new_scan().plan().splits()


def append_video_columns(metadata, spans, names, columns):
    """Join compact spans to the matching metadata rows, preserving column order and types."""
    by_episode = {}
    for span in spans:
        by_episode.setdefault(span.episode_index, []).append(span)

    views = [[] for _ in names]
    for ep, length in zip(metadata["episode_index"].to_pylist(), metadata["length"].to_pylist()):
        parts = by_episode.pop(ep, [])
        parts.sort(key=lambda item: item.frame_index)
        expected = 0
        for part in parts:
            if part.frame_index != expected or part.frame_count <= 0 or len(part.first_frames) != len(names):
                raise VideoClipError("incomplete_frame_sequence")
            expected += part.frame_count
        if not expected or expected != length:
            raise VideoClipError("incomplete_frame_sequence")
        for i, view in enumerate(views):
            clip = VideoClipDescriptor.merge(
                VideoClipDescriptor.from_struct({"first_frame": part.first_frames[i], "frame_count": part.frame_count})
                for part in parts)
            view.append(clip.to_struct())
    if by_episode:
        raise VideoClipError("missing_or_duplicate_episode")

    output = metadata.select(columns)
    for name, view in zip(names, views):
        output = output.append_column(name, pa.array(view, type=_CLIP))
    return output
