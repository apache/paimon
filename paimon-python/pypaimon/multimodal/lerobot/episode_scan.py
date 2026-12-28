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

"""Engine-independent LeRobot Episode planning and local Arrow execution."""

import json
import logging
import struct
from typing import TYPE_CHECKING

import pyarrow as pa

from pypaimon.common.options.core_options import GlobalIndexColumnUpdateAction, GlobalIndexSearchMode
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.multimodal.lerobot.dataset import (
    _read_arrow, _resolve_group_tables, _select_source, _selected_episodes,
)
from pypaimon.multimodal.lerobot.episode_clips import (
    _CLIP, append_video_columns, plan_episode_spans, read_episode_spans,
)
from pypaimon.multimodal.lerobot.episode_index import EpisodeVideoIndex
from pypaimon.multimodal.lerobot.metadata import _companion_identifier, _validate_tag_name
from pypaimon.read.read_support import _ClosableArrowBatchReader
from pypaimon.schema.arrow_schema import cast_arrow_read_table
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.utils.roaring_bitmap import RoaringBitmap64

if TYPE_CHECKING:
    import ray.data

_LOG = logging.getLogger(__name__)
_INDEX_ERRORS = (OSError, ValueError, IndexError, struct.error)


class LeRobotEpisodeScan:
    """Lazy query created by MultimodalConnection.scan_lerobot_episodes."""

    def __init__(self, catalog, group, *, dataset_id, dataset_name, dataset_index,
                 episodes, video_columns, tag_name, snapshot_ids):
        _validate_selection(dataset_index, dataset_id, dataset_name)
        _validate_snapshots(tag_name, snapshot_ids)
        if episodes is not None and not isinstance(episodes, (tuple, list)):
            raise ValueError("episodes must be a list of indices.")
        self._catalog = catalog
        self._group = group
        self._selector = dict(dataset_id=dataset_id, dataset_name=dataset_name, dataset_index=dataset_index)
        self._tag = tag_name
        self._snapshots = None if snapshot_ids is None else dict(snapshot_ids)
        self._episodes = _selected_episodes(episodes)
        self._videos = _names(video_columns, "video_columns")
        self._projection = None
        self._resolved = None

    def select(self, columns):
        """Project Episode columns in order. Use [] for just the requested videos."""
        if isinstance(columns, str):
            columns = [columns]
        names = _names(columns, "columns")
        if columns is None or (not names and not self._videos):
            raise ValueError("Select at least one Episode or video column.")
        if set(names).intersection(self._videos):
            raise ValueError("Episode and video column names overlap.")
        self._projection = names
        return self

    def _plan(self, *, distributed=False):
        if self._resolved is None:
            frame_name = _companion_identifier(self._group, "_frames")
            frames, episodes, datasets = _resolve_group_tables(
                self._catalog, self._catalog.get_table(frame_name), self._tag,
                snapshot_ids=self._snapshots, prefix=self._group)
            dataset_id = _select_dataset(frames, episodes, datasets, self._videos, **self._selector)
            self._resolved = frames, episodes, dataset_id
        return _EpisodePlan(*self._resolved, self._episodes, self._projection, self._videos, distributed=distributed)

    def to_arrow_batch_reader(self, *, batch_size=1024):
        """Stream at most batch_size Episodes per batch. Close the reader after use."""
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("batch_size must be positive.")
        plan = self._plan()
        batches = plan.batches(batch_size)
        reader = pa.RecordBatchReader.from_batches(plan.output_schema, batches)
        return _ClosableArrowBatchReader(reader, batches)

    def to_arrow(self) -> pa.Table:
        """Collect all selected Episodes as a single Arrow table."""
        with self.to_arrow_batch_reader() as reader:
            return reader.read_all()

    def to_ray(self, *, concurrency=None) -> "ray.data.Dataset":
        """Read Episode batches on Ray workers and resolve their video columns locally."""
        if concurrency is not None and (type(concurrency) is not int or concurrency < 1):
            raise ValueError("concurrency must be positive.")
        from pypaimon.ray.episodes import _to_ray
        return _to_ray(self._plan(distributed=True), concurrency)


class _EpisodePlan:
    """Share table snapshots, filters, column projections and Arrow types across engines."""

    def __init__(self, frames, table, dataset_id, episodes, projection, video_columns, *, distributed=False):
        self.dataset_id = dataset_id
        self.episodes = episodes
        self.video_columns = video_columns
        available = [field.name for field in table.fields]
        self.columns = available if projection is None else projection
        unknown = set(self.columns).difference(available)
        if unknown:
            raise ValueError(f"Unknown Episode columns: {sorted(unknown)}")
        if set(self.columns).intersection(video_columns):
            raise ValueError("Episode and video column names overlap. Use select() to exclude conflicting columns.")
        builder = table.new_read_builder()
        if projection is not None:
            controls = ["episode_index"] if not distributed or video_columns else []
            if video_columns:
                controls.append("length")
                if {"dataset_from_index", "dataset_to_index"}.issubset(available):
                    controls.extend(["dataset_from_index", "dataset_to_index"])
            builder.with_projection(projection + [key for key in controls if key not in projection])
        if episodes != []:
            predicate = _predicate(table, self.dataset_id, episodes)
            if predicate is not None:
                builder.with_filter(predicate)
        self.splits = [] if episodes == [] else builder.new_scan().plan().splits()
        if episodes and not self.splits:
            raise ValueError(f"Missing Episode indices: {episodes[:20]}")
        if distributed and episodes:
            # Different blocks cannot check for missing keys independently. Only fetch
            # the requested IDs on the driver, from the same pinned snapshot.
            actual = _read_arrow(table, ["episode_index"], predicate)["episode_index"].to_pylist()
            missing = set(episodes).difference(actual)
            if missing:
                raise ValueError(f"Missing Episode indices: {sorted(missing)[:20]}")
            if len(actual) != len(episodes):
                raise ValueError("Duplicate or unexpected Episode key.")
        self.read = builder.new_read()
        # Keep declared nullability except where query authorization can produce nulls.
        self.schema = self.read._output_arrow_schema(
            self.splits, schema=PyarrowFieldParser.from_paimon_schema(self.read.read_type))
        self.output_schema = pa.schema([self.schema.field(name) for name in self.columns] +
                                       [pa.field(name, _CLIP) for name in video_columns])
        if video_columns:
            options = {"blob-as-descriptor": "true"}
            if table.options.query_auth_enabled:
                # A derived Episode boundary is not a physical row locator.
                options["global-index.enabled"] = "false"
            self.frames = frames.copy_without_time_travel(options)

    def batches(self, batch_size):
        if not self.splits:
            return
        remaining = set(self.episodes) if self.episodes else None
        # Episode keys are source-local and usually dense. Retain only a compressed
        # bitmap between windows on full scans, never the rows or their descriptors.
        seen = RoaringBitmap64() if remaining is None else None
        if self.video_columns:
            videos = _EpisodeVideos(self.frames, self.dataset_id, self.video_columns, self.columns, self.schema)
        with self.read._to_managed_arrow_batch_reader(self.splits, parallelism=1) as reader:
            # Group small metadata batches only when looking up the corresponding frames.
            windows = (_metadata_windows(reader) if self.video_columns else
                       (pa.Table.from_batches([batch]) for batch in reader))
            for metadata in windows:
                metadata = cast_arrow_read_table(metadata, self.schema)
                keys = metadata["episode_index"].to_pylist()
                for key in keys:
                    if key is None or key < 0:
                        raise ValueError("Invalid Episode key.")
                    if remaining is not None:
                        if key not in remaining:
                            raise ValueError("Duplicate or unexpected Episode key.")
                        remaining.remove(key)
                    else:
                        if key in seen:
                            raise ValueError("Duplicate Episode key.")
                        seen.add(key)
                result = videos.resolve(metadata, keys) if self.video_columns else metadata.select(self.columns)
                yield from result.to_batches(max_chunksize=batch_size)
        if remaining:
            raise ValueError(f"Missing Episode indices: {sorted(remaining)[:20]}")


class _EpisodeVideos:
    """Resolve clips on the reader's node, reusing one index across metadata windows."""

    def __init__(self, frames, dataset_id, names, columns, schema):
        self.frames = frames
        self.dataset_id = dataset_id
        self.names = names
        self.columns = columns
        self.index = None
        if {"dataset_from_index", "dataset_to_index"}.issubset(schema.names):
            try:
                self.index = EpisodeVideoIndex.create(frames, dataset_id, names)
            except _INDEX_ERRORS as error:
                _LOG.debug("Cannot open Episode indexes, using the regular reader: %s", error)
        # A fallback must not reapply a stale or partially covered source index.
        if (frames.options.global_index_column_update_action() == GlobalIndexColumnUpdateAction.IGNORE
                or frames.options.scalar_scan_search_mode() == GlobalIndexSearchMode.FAST):
            self.frames = frames.copy_without_time_travel({"global-index.enabled": "false"})

    def resolve(self, metadata, keys):
        if self.index is not None:
            try:
                result = self.index.lookup(metadata, self.columns)
                if result is not None:
                    return result
            except _INDEX_ERRORS as error:
                _LOG.debug("Cannot use Episode indexes, using the regular reader: %s", error)
        predicate = _predicate(self.frames, self.dataset_id, keys)
        splits = plan_episode_spans(self.frames, predicate, self.names)
        spans = read_episode_spans(self.frames, splits, predicate, self.names)
        return append_video_columns(metadata, spans, self.names, self.columns)


def _metadata_windows(reader, max_episodes=1024):
    """Combine small input batches so a one-row output batch does not require one frame scan."""
    rows = 0
    batches = []
    for batch in reader:
        offset = 0
        while offset < len(batch):
            count = min(max_episodes - rows, len(batch) - offset)
            batches.append(batch.slice(offset, count))
            offset += count
            rows += count
            if rows == max_episodes:
                yield pa.Table.from_batches(batches)
                batches = []
                rows = 0
    if batches:
        yield pa.Table.from_batches(batches)


def _validate_snapshots(tag_name, snapshot_ids):
    if tag_name is not None:
        _validate_tag_name(tag_name)
        if snapshot_ids is not None:
            raise ValueError("Select tag_name or snapshot_ids, not both.")
    if snapshot_ids is not None and (not isinstance(snapshot_ids, dict)
                                     or set(snapshot_ids) != {"frames", "episodes", "datasets"}
                                     or any(type(v) is not int or v <= 0 for v in snapshot_ids.values())):
        raise ValueError("Provide a positive snapshot ID for frames, episodes and datasets.")


def _validate_selection(dataset_index, dataset_id, dataset_name):
    if sum(v is not None for v in (dataset_index, dataset_id, dataset_name)) > 1:
        raise ValueError("Select either dataset_id or dataset_index, or a unique dataset_name.")
    if dataset_index is not None and (type(dataset_index) is not int or dataset_index < 0):
        raise ValueError("dataset_index must be a non-negative integer.")
    for key, value in (("dataset_id", dataset_id), ("dataset_name", dataset_name)):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError(f"{key} must be a non-blank string.")


def _select_dataset(frames, episodes, datasets, video_columns, *, dataset_id, dataset_name, dataset_index):
    legacy = any("dataset_id" not in {f.name for f in t.fields} for t in (episodes, frames))
    if legacy or (dataset_id is None and dataset_name is None):
        # Resolve ordinals from IDs alone to avoid loading every source's feature schema.
        ids = _read_arrow(datasets, ["id"])
        if legacy and len(ids) != 1:
            raise ValueError("Reading multiple source datasets requires dataset_id on episodes and frames.")
        if dataset_id is None and dataset_name is None:
            dataset_id = _select_source(ids.sort_by("id").to_pylist(), dataset_index, None)["id"]

    key, value = ("id", dataset_id) if dataset_id is not None else ("name", dataset_name)
    predicate = datasets.new_read_builder().new_predicate_builder().equal(key, value)
    matches = _read_arrow(datasets, ["id", "info"] if video_columns else ["id"], predicate)
    if len(matches) != 1:
        raise ValueError(f"Expected one LeRobot source with dataset_{key}={value!r}, found {len(matches)}.")
    source = matches.to_pylist()[0]
    if not isinstance(source["id"], str) or not source["id"].strip():
        raise ValueError("LeRobot source is missing a dataset ID.")
    if not video_columns:
        return source["id"]
    features = json.loads(source["info"]).get("features", {})
    available = {field.name for field in frames.fields}
    for name in video_columns:
        if name not in available or features.get(name, {}).get("dtype") != "video":
            raise ValueError(f"Not a video field of the selected dataset: {name}")
    return source["id"]


def _names(values, label):
    if values is None:
        return []
    if (not isinstance(values, (tuple, list)) or not all(isinstance(v, str) and v.strip() for v in values)
            or len(set(values)) != len(values)):
        raise ValueError(f"{label} must contain distinct column names.")
    return list(values)


def _predicate(table, dataset_id, indices):
    builder = table.new_read_builder().new_predicate_builder()
    conditions = []
    if "dataset_id" in {field.name for field in table.fields}:
        conditions.append(builder.equal("dataset_id", dataset_id))
    if indices is not None:
        conditions.append(builder.is_in("episode_index", indices))
    return PredicateBuilder.and_predicates(conditions)
