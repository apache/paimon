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

import json
import pickle
import shutil
import sys
from contextlib import closing
from unittest.mock import patch

import pytest

if sys.version_info < (3, 12):
    pytest.skip("Official Dataset reader integration requires LeRobot 0.7.", allow_module_level=True)

pytest.importorskip("lerobot.datasets.dataset_reader")
from lerobot.datasets.dataset_reader import BaseDatasetReader
from lerobot.datasets.dataset_metadata import LeRobotDatasetMetadata
from lerobot.datasets.lerobot_dataset import LeRobotDataset
from torch.utils.data import DataLoader

import pypaimon.multimodal as pm
from pypaimon.tests.lerobot_aggregate_test import rows, source


@pytest.mark.parametrize("combined", [False, True])
@pytest.mark.parametrize("video", [False, True])
def test_official_dataset_reads_stored_sources(tmp_path, combined, video):
    inputs = [source(tmp_path / "a", video=video),
              source(tmp_path / "b", video=video, tasks=("place", "stack"))]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs, tag_name="train")
    shutil.rmtree(tmp_path / "a")
    shutil.rmtree(tmp_path / "b")
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    selection = {} if combined else {"dataset_index": 1}
    with closing(dataset_type(conn.get_table("robot_frames"), tag_name="train",
                              video_backend="pyav", **selection)) as dataset:
        assert isinstance(dataset, LeRobotDataset)
        assert isinstance(dataset.reader, BaseDatasetReader)
        assert isinstance(dataset.meta, LeRobotDatasetMetadata)
        assert dataset.reader.meta is dataset.meta
        assert dataset.meta.info.fps == dataset.meta.info["fps"]
        assert dataset.meta.depth_keys == []
        assert not dataset.meta.has_language_columns
        assert dataset.meta.tools
        assert dataset.__getitem__.__func__ is LeRobotDataset.__getitem__
        assert dataset.__getitems__.__func__ is LeRobotDataset.__getitems__
        assert type(dataset).features.fget is LeRobotDataset.features.fget
        assert len(dataset) == (10 if combined else 5)
        assert dataset[0]["task"] == ("pick" if combined else "place")
        assert [int(row["index"]) for row in dataset[1:3]] == [1, 2]
        assert [int(row["index"]) for row in dataset.__getitems__([2, 0, 2])] == [2, 0, 2]
        assert dataset.meta.stats["index"]["mean"].tolist() == ([4.5] if combined else [2.])
        if video:
            assert tuple(dataset[0]["camera"].shape) == (3, 16, 16)
        batch = next(iter(DataLoader(dataset, batch_size=2, num_workers=0)))
        assert batch["index"].tolist() == [0, 1]
        assert dataset.meta.storage_format == "paimon"
        with pytest.raises(AttributeError, match="hf_dataset"):
            _ = dataset.hf_dataset
        with patch("lerobot.datasets.lerobot_dataset.HfApi") as hub:
            with pytest.raises(NotImplementedError, match="paimon"):
                dataset.push_to_hub()
            hub.assert_not_called()
        with pytest.raises(RuntimeError, match="read-only"):
            dataset.add_frame({})
        for operation in (dataset.create, dataset.resume):
            with pytest.raises(NotImplementedError, match="PaimonLeRobotWriter"):
                operation()


@pytest.mark.parametrize("combined", [False, True])
def test_official_dataset_spawn_workers_and_pickle(tmp_path, combined):
    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    selection = {} if combined else {"dataset_index": 1}
    with closing(dataset_type(conn.get_table("robot_frames"), **selection)) as dataset:
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            assert isinstance(restored, LeRobotDataset)
            assert int(restored[0]["index"]) == 0
            batches = list(DataLoader(restored, batch_size=2, num_workers=2,
                                      multiprocessing_context="spawn"))
            assert sum(len(batch["index"]) for batch in batches) == len(dataset)


def test_official_multi_dataset_rejects_source_selector(tmp_path):
    with pytest.raises(TypeError, match="dataset_index"):
        pm.PaimonMultiLeRobotDataset(None, dataset_index=0)


def test_official_info_preserves_source_extensions_and_defaults(tmp_path):
    uri = source(tmp_path / "input")
    path = tmp_path / "input/meta/info.json"
    original = json.loads(path.read_text())
    original.pop("splits", None)
    original["vendor_extra"] = {"labels": ["keep"]}
    path.write_text(json.dumps(original))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        info = dataset.meta.info
        assert info.vendor_extra == original["vendor_extra"]
        assert info.splits == {}
        info.splits["train"] = "0:2"
        assert info.splits == {"train": "0:2"}
        exported = info.to_dict()
        assert exported["features"]["action"]["shape"] == [2]
        exported["vendor_extra"]["labels"].append("copy")
        assert info.vendor_extra == original["vendor_extra"]
    assert json.loads(rows(conn, "robot_datasets")["info"][0].as_py()) == original
