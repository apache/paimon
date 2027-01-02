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

"""LeRobot 0.7 Dataset facades for Paimon readers; imported on demand."""

from bisect import bisect_right
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import MISSING, fields
from functools import partial
from itertools import accumulate
import copy
import json
import operator

import pyarrow as pa

from lerobot.configs import DEFAULT_DEPTH_UNIT, DEPTH_METER_UNIT, DEPTH_MILLIMETER_UNIT, is_depth_map
from lerobot.datasets.dataset_metadata import LeRobotDatasetMetadata
from lerobot.datasets.dataset_reader import BaseDatasetReader
from lerobot.datasets.lerobot_dataset import LeRobotDataset
from lerobot.datasets.multi_dataset import MultiLeRobotDataset
from lerobot.datasets.compute_stats import aggregate_stats
from lerobot.datasets.utils import DatasetInfo
from lerobot.datasets.video_utils import VideoFrame, image_depth_units
from lerobot.utils import constants

from pypaimon.multimodal.lerobot.dataset import (
    PaimonDatasetReader,
    PaimonLeRobotDataset as _SingleDataset,
    PaimonMultiLeRobotDataset as _MultiDataset,
    _PaimonLeRobotMetadata,
    _PaimonTableDatasetReader,
    _CONTROL_FEATURES,
    _EPISODE_CONTROL_COLUMNS,
    _TEMPORAL_READER,
    _collate_lerobot_batch,
    _load_source_group,
    _read_arrow,
    _target_schema,
)
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader


BaseDatasetReader.register(PaimonDatasetReader)


def _feature_contract(feature):
    return feature["dtype"], tuple(feature["shape"]), feature.get("names")


def _depth_definition(feature):
    info = feature.get("info")
    info = info if isinstance(info, dict) else {}
    return is_depth_map(dict(feature, info=info)), info.get("depth_unit")


def _validate_depth_definitions(sources, same_unit=True):
    definitions = {}
    for source in sources:
        for key, feature in json.loads(source["info"])["features"].items():
            depth, unit = _depth_definition(feature)
            previous_depth, previous_unit = definitions.setdefault(key, (depth, unit))
            if depth != previous_depth:
                raise ValueError("Feature %s mixes depth and non-depth data across Datasets. "
                                 "Read each source separately." % key)
            if depth and unit != previous_unit and (same_unit or unit is None or previous_unit is None):
                raise ValueError("Depth feature %s has different units across Datasets. "
                                 "Read each source separately." % key)


class _DatasetInfo(dict):
    """Keep source extensions while exposing the LeRobot attribute API."""

    def __getattr__(self, name):
        if name in self:
            return self[name]
        field = next((field for field in fields(DatasetInfo) if field.name == name), None)
        if field is not None and field.default_factory is not MISSING:
            self[name] = field.default_factory()
            return self[name]
        return getattr(DatasetInfo, name)

    def to_dict(self):
        result = copy.deepcopy(dict(self))
        for feature in result.get("features", {}).values():
            if isinstance(feature.get("shape"), tuple):
                feature["shape"] = list(feature["shape"])
        return result


class _DatasetMetadata(_PaimonLeRobotMetadata, LeRobotDatasetMetadata):
    def __init__(self, metadata, depth_output_unit):
        self.__dict__.update(metadata.__dict__)
        self.info = _DatasetInfo(metadata.info)
        self.root = None
        self._depth_output_unit = depth_output_unit
        self._depth_stats_pending = bool(self.depth_keys)
        unsupported = set(self.depth_keys).intersection(self.video_keys)
        if unsupported:
            raise ValueError("Depth video decoding is not supported: %s. Use depth images."
                             % ", ".join(sorted(unsupported)))
        _validate_depth_definitions(self.datasets or ())

    @property
    def depth_keys(self):
        return [key for key, feature in self.features.items() if _depth_definition(feature)[0]]

    @_PaimonLeRobotMetadata.stats.getter
    def stats(self):
        pending = self.__dict__.get("_depth_stats_pending", False)
        stats = _PaimonLeRobotMetadata.stats.fget(self)
        if pending and not self.__dict__.get("_depth_stats_scaling", False):
            self.__dict__["_depth_stats_pending"] = True
            self.__dict__["_depth_stats_scaling"] = True
            try:
                self.__dict__["stats"] = copy.deepcopy(stats)
                self.rescale_depth_stats(self._depth_output_unit)
            except BaseException:
                self.__dict__["stats"] = stats
                raise
            else:
                self.__dict__.pop("_depth_stats_pending", None)
            finally:
                self.__dict__.pop("_depth_stats_scaling", None)
        return self.__dict__["stats"]

    @stats.setter
    def stats(self, value):
        _PaimonLeRobotMetadata.stats.fset(self, value)
        self.__dict__.pop("_depth_stats_pending", None)


class _PaimonDatasetInit:
    """Bind an opened Paimon reader instead of loading file-based metadata."""

    def __init__(self, *args, depth_output_unit=DEFAULT_DEPTH_UNIT, **kwargs):
        if depth_output_unit not in (DEPTH_METER_UNIT, DEPTH_MILLIMETER_UNIT):
            raise ValueError("depth_output_unit must be 'm' or 'mm'.")
        external_reader = isinstance(args[0] if args else kwargs.get("table"), PaimonDatasetReader)
        self._paimon_init(*args, **kwargs)
        try:
            if isinstance(self.reader.meta, _DatasetMetadata):
                if self.reader.meta._depth_output_unit != depth_output_unit:
                    raise ValueError("Create a separate reader to change depth_output_unit.")
                self.meta = self.reader.meta
            else:
                self.meta = _DatasetMetadata(self.reader.meta, depth_output_unit)
            depth_units = image_depth_units(self.meta)
            # Newer LeRobot processors and policies expect pad.time.<feature>.
            padding_format = self._padding_key_format
            if hasattr(constants, "PAD_TIME"):
                padding_format = constants.PAD_TIME + ".%s"
            for key in getattr(self.reader, "delta_timestamps", None) or ():
                mask = padding_format % key
                if mask in self.reader.features:
                    raise ValueError("Temporal padding key conflicts with feature: %s" % mask)
        except BaseException:
            if not external_reader:
                self.reader.close()
            raise
        self.reader.meta = self.meta
        self._padding_key_format = padding_format
        self.reader._depth_keys = self.meta.depth_keys
        self.reader._image_depth_units = depth_units
        self.reader._depth_output_unit = depth_output_unit
        self.repo_id = self.reader.repo_id
        self.revision = self.meta.revision
        self.episodes = self.reader.episodes
        self.root = None
        self.writer = None
        self._is_finalized = False
        self._depth_output_unit = depth_output_unit

    @classmethod
    def create(cls, *args, **kwargs):
        raise NotImplementedError("Use PaimonLeRobotWriter to record a Paimon dataset.")

    @classmethod
    def resume(cls, *args, **kwargs):
        raise NotImplementedError("Use PaimonLeRobotWriter to record a Paimon dataset.")


class PaimonLeRobotDataset(_PaimonDatasetInit, LeRobotDataset, _SingleDataset):
    """LeRobot Dataset backed by one Paimon source."""

    _paimon_init = _SingleDataset.__init__

    def _ensure_reader(self):
        reader = super()._ensure_reader()
        if self._padding_key_format == reader._padding_key_format or not getattr(reader, "delta_timestamps", None):
            return reader
        return _TemporalReader(reader, self._padding_key_format)

    def get_raw_item(self, idx):
        """Read a raw frame, or a dictionary of columns for a slice or list.

        Indices refer to the selected episodes. Skip temporal windows, video
        decoding, image transforms and task label lookup.
        """
        return self.reader.get_raw_item(idx)

    def get_item(self, index):
        """Read one frame with the dataset's temporal padding keys."""
        return self._ensure_reader().get_item(index)

    def get_items(self, indices):
        """Read a batch with the dataset's temporal padding keys."""
        return self._ensure_reader().get_items(indices)


class _TemporalReader:
    """Apply adapter-specific mask names without mutating a shared reader."""

    def __init__(self, reader, padding_key_format):
        self._reader = reader
        self._padding_key_format = padding_key_format

    def __getattr__(self, name):
        return getattr(self._reader, name)

    def _read(self, method, arg):
        # Keep the public reader hooks and their signatures, even when a reader is shared.
        token = _TEMPORAL_READER.set((self._reader, self._padding_key_format))
        try:
            return method(arg)
        finally:
            _TEMPORAL_READER.reset(token)

    def get_item(self, index):
        return self._read(self._reader.get_item, index)

    def get_items(self, indices):
        return self._read(self._reader.get_items, indices)


class PaimonMultiLeRobotDataset(MultiLeRobotDataset, _MultiDataset):
    """LeRobot Multi Dataset with Paimon-backed children."""

    def __init__(
            self, table, *, tag_name=None, episodes=None, image_transforms=None,
            delta_timestamps=None, tolerance_s=1e-4, blob_parallelism=16,
            video_backend=None, video_metadata_cache=None, return_uint8=False,
            depth_output_unit=DEFAULT_DEPTH_UNIT):
        if depth_output_unit not in (DEPTH_METER_UNIT, DEPTH_MILLIMETER_UNIT):
            raise ValueError("depth_output_unit must be 'm' or 'mm'.")
        group = _load_source_group(table, tag_name)
        self.repo_ids = [source["id"] for source in group[2]]
        if episodes is not None and (
                not isinstance(episodes, Mapping) or set(episodes) != set(self.repo_ids)):
            raise ValueError("episodes must map every Dataset UUID to local Episode IDs.")
        _validate_depth_definitions(group[2], same_unit=False)
        self.root = None
        self.delta_timestamps = delta_timestamps
        self.tolerances_s = dict.fromkeys(self.repo_ids, tolerance_s)
        self._depth_output_unit = depth_output_unit
        self._datasets = []
        episodes_table = group[1]
        source_local = "dataset_id" in _target_schema(episodes_table).names
        projection = _EPISODE_CONTROL_COLUMNS + (["dataset_id"] if source_local else [])
        predicate = None
        if source_local:
            predicate = episodes_table.new_read_builder().new_predicate_builder().is_in("dataset_id", self.repo_ids)
        episode_data = _read_arrow(episodes_table, projection, predicate)
        ordering = [("dataset_id", "ascending")] if source_local else []
        episode_data = episode_data.sort_by(ordering + [("episode_index", "ascending")])
        if episode_data.num_rows != group[3][-1][2]:
            raise ValueError("LeRobot Episodes and Dataset metadata disagree.")
        self._shared_rows = None
        with ExitStack() as resources:
            if source_local:
                # One pinned snapshot and locator. Direct child reads can request any source feature.
                columns = sorted({key for info, *_ in group[3] for key in info["features"]})
                self._shared_rows = _PaimonTableFrameReader(group[0], columns=columns)
                resources.callback(self._shared_rows.close)
            for index, identifier in enumerate(self.repo_ids):
                _, begin, end, _, _ = group[3][index]
                source_episodes = episode_data
                if source_local:
                    source_episodes = episode_data.slice(begin, end - begin).take(pa.array(
                        range(end - begin), type=pa.int64()))
                reader = _PaimonTableDatasetReader(
                    table, tag_name=tag_name, dataset_index=index,
                    episodes=episodes[identifier] if episodes is not None else None,
                    image_transforms=image_transforms, delta_timestamps=delta_timestamps,
                    tolerance_s=tolerance_s, blob_parallelism=blob_parallelism,
                    video_backend=video_backend, video_metadata_cache=video_metadata_cache,
                    return_uint8=return_uint8, _source_group=group, _source_episodes=source_episodes,
                    _shared_rows=self._shared_rows)
                resources.callback(reader.close)
                child = PaimonLeRobotDataset(reader, depth_output_unit=depth_output_unit)
                self._datasets.append(child)
            common = set(self._datasets[0].features)
            for child in self._datasets:
                common.intersection_update(child.features)
            for name in tuple(common):
                definitions = [child.meta.features.get(name) for child in self._datasets]
                if all(definition is not None for definition in definitions):
                    contract = _feature_contract(definitions[0])
                    if any(_feature_contract(other) != contract for other in definitions[1:]):
                        common.remove(name)
            if any("dataset_index" in child.features for child in self._datasets):
                raise ValueError("dataset_index is reserved by MultiLeRobotDataset; read sources separately.")
            self.disabled_features = {name for child in self._datasets for name in child.features if name not in common}
            if "subtask" not in common and any(
                    child.meta.subtasks is None or "subtask_index" not in child.features
                    for child in self._datasets):
                self.disabled_features.add("subtask")
            invalid_windows = self.disabled_features.intersection(delta_timestamps or {})
            if invalid_windows:
                raise ValueError("delta_timestamps references incompatible Multi features: %s"
                                 % ", ".join(sorted(invalid_windows)))
            self._excluded = self.disabled_features - _CONTROL_FEATURES
            self._frame_ends = list(accumulate(len(child) for child in self._datasets))
            self.set_image_transforms(image_transforms)
            resources.pop_all()

    @property
    def features(self):
        # The LeRobot HF feature conversion omits videos.
        features = MultiLeRobotDataset.features.fget(self)
        for child in self._datasets:
            features.update({name: VideoFrame() for name in child.meta.video_keys
                             if name not in self.disabled_features})
        return features

    @property
    def stats(self):
        if "_stats" not in self.__dict__:
            summaries = [child.meta.stats for child in self._datasets]
            if all(summary is None for summary in summaries):
                self._stats = None
            elif any(summary is None for summary in summaries):
                raise ValueError("Some Datasets have no statistics; read sources separately.")
            else:
                self._stats = aggregate_stats([
                    {name: value for name, value in summary.items()
                     if name not in self.disabled_features} for summary in summaries])
        return self._stats

    @property
    def video(self):
        return bool(self.video_frame_keys)

    @property
    def depth_output_unit(self):
        return self._depth_output_unit

    @property
    def return_uint8(self):
        return self._datasets[0].return_uint8

    @return_uint8.setter
    def return_uint8(self, value):
        for child in self._datasets:
            child.return_uint8 = value

    def _normalize_index(self, index):
        index = operator.index(index)
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError("Index out of bounds.")
        return index

    def __getitem__(self, index):
        return self.get_items([index])[0]

    def get_items(self, indices):
        import torch

        indices = [self._normalize_index(index) for index in indices]
        groups = {}
        for position, index in enumerate(indices):
            child = bisect_right(self._frame_ends, index)
            start = self._frame_ends[child - 1] if child else 0
            groups.setdefault(child, []).append((position, index - start))
        result = [None] * len(indices)
        for child, positions in groups.items():
            dataset = self._datasets[child]
            local_indices = [index for _, index in positions]
            if self._excluded:
                items = dataset.reader._get_items(
                    local_indices, return_batch=False, share_memory=False, excluded=self._excluded,
                    padding_key_format=dataset._padding_key_format)
            else:
                items = dataset.__getitems__(local_indices)
            for (position, _), item in zip(positions, items):
                item = {key: value for key, value in item.items() if key not in self.disabled_features}
                item["dataset_index"] = torch.tensor(child)
                result[position] = item
        return result

    __getitems__ = get_items

    def to_dataloader(self, **kwargs):
        from torch.utils.data import DataLoader

        if kwargs.get("collate_fn") is None and kwargs.get("batch_size", 1) is not None:
            kwargs["collate_fn"] = partial(_collate_lerobot_batch, video_windows={})
        return DataLoader(self, **kwargs)

    def close(self):
        with ExitStack() as resources:
            if self._shared_rows is not None:
                resources.callback(self._shared_rows.close)
            for child in self._datasets:
                resources.callback(child.close)
