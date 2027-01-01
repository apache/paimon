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

import logging
import struct

import numpy as np

from pypaimon.execution.python.read.episode_index import EpisodeVideoIndex
from pypaimon.execution.python.read.split_read import DataEvolutionSplitRead
from pypaimon.multimodal.lerobot.episode_clips import _VideoSpan, _control_columns
from pypaimon.multimodal.lerobot.episode_scan import EpisodeVideos
from pypaimon.multimodal.video_clip import VideoClipDescriptor, VideoClipError
from pypaimon.table.special_fields import SpecialFields

_LOG = logging.getLogger(__name__)
_INDEX_ERRORS = (OSError, ValueError, IndexError, struct.error)
_ROW_ID = SpecialFields.ROW_ID.name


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
        yield _VideoSpan(int(episode[start]), int(frame[start]), count,
                         [clip.first_frame.serialize() for clip in clips])
        start = int(end)


def read_episode_spans(table, splits, predicate, names):
    """Read only control columns on indexed video splits, otherwise stream frame descriptors."""
    control = _control_columns(table)
    normal = table.new_read_builder().with_filter(predicate).with_projection(control + list(names)).new_read()
    indexed = None
    from pypaimon.table.source.plan import resolve_read_input
    for split in resolve_read_input(splits):
        indexes = DataEvolutionSplitRead.video_indexes(table, split, names)
        if indexes and indexed is None:
            indexed = table.new_read_builder().with_filter(predicate).with_projection(control + [_ROW_ID]).new_read()
        reader = indexed if indexes else normal
        with reader._to_managed_arrow_batch_reader([split], parallelism=1) as batches:
            for batch in batches:
                yield from _spans(batch, names, indexes)


class EpisodeReader(EpisodeVideos):
    read_episode_spans = staticmethod(read_episode_spans)

    def __init__(self, frames, dataset_id, names, columns, schema):
        super().__init__(frames, dataset_id, names, columns, schema)
        self.index = None
        if {"dataset_from_index", "dataset_to_index"}.issubset(schema.names):
            try:
                self.index = EpisodeVideoIndex.create(frames, dataset_id, names)
            except _INDEX_ERRORS as error:
                _LOG.debug("Cannot open Episode indexes, using the regular reader: %s", error)

    def resolve(self, metadata, keys):
        if self.index is not None:
            try:
                result = self.index.lookup(metadata, self.columns)
                if result is not None:
                    return result
            except _INDEX_ERRORS as error:
                _LOG.debug("Cannot use Episode indexes, using the regular reader: %s", error)
        return super().resolve(metadata, keys)
