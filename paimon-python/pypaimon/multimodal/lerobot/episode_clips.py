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

import numpy as np
import pyarrow as pa

from pypaimon.multimodal.video_clip import VideoClipDescriptor, VideoClipError
from pypaimon.table.special_fields import SpecialFields

_CONTROL = ["dataset_id", "episode_index", "frame_index"]
_ROW_ID = SpecialFields.ROW_ID.name
_CLIP = pa.struct([("first_frame", pa.binary()), ("frame_count", pa.int64())])


def _control_columns(table):
    available = {f.name for f in table.fields}
    return [key for key in _CONTROL if key in available]


def plan_episode_spans(table, predicate, names):
    builder = table.new_read_builder().with_filter(predicate).with_projection(_control_columns(table) + list(names))
    return builder.new_scan().plan().splits()


def append_video_columns(metadata, spans, names, columns):
    """Join compact spans to the matching metadata rows, preserving column order and types."""
    by_episode = {}
    for ep, start, count, heads in spans:
        by_episode.setdefault(ep, []).append((start, count, heads))

    views = [[] for _ in names]
    for ep, length in zip(metadata["episode_index"].to_pylist(), metadata["length"].to_pylist()):
        parts = by_episode.pop(ep, [])
        parts.sort(key=lambda item: item[0])
        expected = 0
        for start, count, heads in parts:
            if start != expected or count <= 0 or len(heads) != len(names):
                raise VideoClipError("incomplete_frame_sequence")
            expected += count
        if not expected or expected != length:
            raise VideoClipError("incomplete_frame_sequence")
        for i, view in enumerate(views):
            clip = VideoClipDescriptor.merge(
                VideoClipDescriptor.from_struct({"first_frame": heads[i], "frame_count": count})
                for _, count, heads in parts)
            view.append(clip.to_struct())
    if by_episode:
        raise VideoClipError("missing_or_duplicate_episode")

    output = metadata.select(columns)
    for name, view in zip(names, views):
        output = output.append_column(name, pa.array(view, type=_CLIP))
    return output


def _spans(batch, names, indexes):
    """Yield (episode, logical start, length, first descriptor per view) for a batch."""
    if not batch.num_rows:
        return
    cols = ["episode_index", "frame_index"] + ([_ROW_ID] if indexes else [])
    if any(batch.column(name).null_count for name in cols):
        raise VideoClipError("missing_frame_key")
    positions = [batch.column(name).to_numpy() for name in cols]
    episode, frame = positions[:2]
    order = np.lexsort((frame, episode))
    episode, frame = episode[order], frame[order]
    boundaries = (np.diff(episode) != 0) | (np.diff(frame) != 1)
    if indexes:
        row_ids = positions[2][order]
        boundaries |= np.diff(row_ids) != 1
    else:
        videos = [batch.column(name) for name in names]

    start = 0
    for end in np.append(np.flatnonzero(boundaries) + 1, len(order)):
        count = int(end) - start
        if indexes:
            first = int(row_ids[start])
            clips = [VideoClipDescriptor.merge(
                VideoClipDescriptor(head, size) for head, size in index.frame_ranges(first, first + count))
                for index in indexes]
        else:
            rows = order[start:end]
            clips = [VideoClipDescriptor.from_frames(column[int(i)] for i in rows) for column in videos]
        yield int(episode[start]), int(frame[start]), count, [clip.first_frame.serialize() for clip in clips]
        start = int(end)


def read_episode_spans(table, splits, predicate, names):
    """Read only control columns on indexed video splits, otherwise stream frame descriptors."""
    control = _control_columns(table)
    normal = table.new_read_builder().with_filter(predicate).with_projection(control + list(names)).new_read()
    indexed = None
    video_indexes = None
    if not table.options.native_read_enabled():
        from pypaimon.execution.python.read.split_read import DataEvolutionSplitRead
        video_indexes = DataEvolutionSplitRead.video_indexes
    for split in splits:
        indexes = video_indexes(table, split, names) if video_indexes else None
        if indexes and indexed is None:
            indexed = table.new_read_builder().with_filter(predicate).with_projection(control + [_ROW_ID]).new_read()
        reader = indexed if indexes else normal
        with reader._to_managed_arrow_batch_reader([split], parallelism=1) as batches:
            for batch in batches:
                yield from _spans(batch, names, indexes)
