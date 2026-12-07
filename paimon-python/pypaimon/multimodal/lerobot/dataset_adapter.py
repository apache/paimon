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

from lerobot.configs import DEFAULT_DEPTH_UNIT
from lerobot.datasets.dataset_metadata import LeRobotDatasetMetadata
from lerobot.datasets.dataset_reader import BaseDatasetReader
from lerobot.datasets.lerobot_dataset import LeRobotDataset
from lerobot.datasets.utils import DatasetInfo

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
    def __init__(self, metadata):
        self.__dict__.update(metadata.__dict__)
        self.info = _DatasetInfo(metadata.info)
        self.root = None


class _PaimonDatasetInit:
    """Bind an opened Paimon reader instead of loading file-based metadata."""

    def __init__(self, *args, **kwargs):
        self._paimon_init(*args, **kwargs)
        self.meta = _DatasetMetadata(self.reader.meta)
        self.reader.meta = self.meta
        self.repo_id = self.reader.repo_id
        self.revision = self.meta.revision
        self.episodes = self.reader.episodes
        self.root = None
        self.writer = None
        self._is_finalized = False
        self._depth_output_unit = DEFAULT_DEPTH_UNIT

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
