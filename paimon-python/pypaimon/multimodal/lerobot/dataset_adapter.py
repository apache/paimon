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

from dataclasses import MISSING, fields
import json

from lerobot.configs import DEFAULT_DEPTH_UNIT, DEPTH_METER_UNIT, DEPTH_MILLIMETER_UNIT, is_depth_map
from lerobot.datasets.dataset_metadata import LeRobotDatasetMetadata
from lerobot.datasets.dataset_reader import BaseDatasetReader
from lerobot.datasets.lerobot_dataset import LeRobotDataset
from lerobot.datasets.utils import DatasetInfo
from lerobot.datasets.video_utils import image_depth_units

from pypaimon.multimodal.lerobot.dataset import (
    PaimonDatasetReader,
    PaimonLeRobotDataset as _SingleDataset,
    PaimonMultiLeRobotDataset as _MultiDataset,
    _PaimonLeRobotMetadata,
)


BaseDatasetReader.register(PaimonDatasetReader)


class _DatasetInfo(dict):
    """Keep source extensions while exposing the official attribute API."""

    def __getattr__(self, name):
        if name in self:
            return self[name]
        field = next((field for field in fields(DatasetInfo) if field.name == name), None)
        if field is not None and field.default_factory is not MISSING:
            self[name] = field.default_factory()
            return self[name]
        return getattr(DatasetInfo, name)

    def to_dict(self):
        import copy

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
        definitions = {}
        for source in self.datasets or ():
            for key, feature in json.loads(source["info"])["features"].items():
                info = feature.get("info")
                info = info if isinstance(info, dict) else {}
                depth = is_depth_map(dict(feature, info=info))
                unit = info.get("depth_unit")
                previous_depth, previous_unit = definitions.setdefault(key, (depth, unit))
                if depth != previous_depth:
                    raise ValueError(
                        "Feature %s mixes depth and non-depth data across Datasets. "
                        "Read each source separately." % key)
                if depth and unit != previous_unit:
                    raise ValueError(
                        "Depth feature %s has different units across Datasets. "
                        "Read each source separately." % key)

    @_PaimonLeRobotMetadata.stats.getter
    def stats(self):
        stats = _PaimonLeRobotMetadata.stats.fget(self)
        if self.__dict__.pop("_depth_stats_pending", False):
            self.stats = None if stats is None else dict(stats)
            self.rescale_depth_stats(self._depth_output_unit)
        return self.__dict__["stats"]


class _PaimonDatasetInit:
    """Bind an opened Paimon reader instead of loading file-based metadata."""

    def __init__(self, *args, depth_output_unit=DEFAULT_DEPTH_UNIT, **kwargs):
        if depth_output_unit not in (DEPTH_METER_UNIT, DEPTH_MILLIMETER_UNIT):
            raise ValueError("depth_output_unit must be 'm' or 'mm'.")
        self._paimon_init(*args, **kwargs)
        if isinstance(self.reader.meta, _DatasetMetadata):
            if self.reader.meta._depth_output_unit != depth_output_unit:
                raise ValueError("Create a separate reader to change depth_output_unit.")
            self.meta = self.reader.meta
        else:
            try:
                self.meta = _DatasetMetadata(self.reader.meta, depth_output_unit)
            except BaseException:
                self.reader.close()
                raise
        self.reader.meta = self.meta
        self.reader._depth_keys = self.meta.depth_keys
        self.reader._image_depth_units = image_depth_units(self.meta)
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
    """Official Dataset API backed by one Paimon source."""

    _paimon_init = _SingleDataset.__init__


class PaimonMultiLeRobotDataset(_PaimonDatasetInit, LeRobotDataset, _MultiDataset):
    """Official Dataset API backed by the Paimon combined training view."""

    _paimon_init = _MultiDataset.__init__
