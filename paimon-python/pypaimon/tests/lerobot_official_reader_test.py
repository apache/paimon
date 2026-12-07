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

import io
import json
import pickle
import shutil
import sys
from contextlib import closing
from unittest.mock import patch

import pytest
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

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


def _depth_source(root, unit, depth=True):
    image = pytest.importorskip("PIL.Image")
    uri = source(root)
    scale = 1000 if unit == "mm" else 1
    payloads = []
    for value in range(1, 6):
        output = io.BytesIO()
        pixels = np.full((2, 3), value * scale if depth else 127,
                         dtype=np.uint16 if depth else np.uint8)
        image.fromarray(pixels).save(output, format="PNG")
        payloads.append({"bytes": output.getvalue(), "path": None})
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.append_column("depth", pa.array(payloads, type=pa.struct([
        ("bytes", pa.binary()), ("path", pa.string())])))
    pq.write_table(data, path)
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["depth"] = {
        "dtype": "image", "shape": [2, 3, 1], "names": ["height", "width", "channels"],
        "info": {"is_depth_map": True, "depth_unit": unit} if depth else {},
    }
    path.write_text(json.dumps(info))
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["depth"] = {name: [[[value * scale]]] for name, value in (
        ("min", 1), ("max", 5), ("mean", 3), ("std", np.sqrt(2)), ("q50", 3))}
    stats["depth"]["count"] = [5]
    if not depth:
        stats["depth"].update({name: [[[0.0 if name == "std" else 127 / 255]]]
                               for name in ("min", "max", "mean", "std", "q50")})
    path.write_text(json.dumps(stats))
    return uri


@pytest.mark.parametrize("combined", [False, True])
@pytest.mark.parametrize("stored_unit", ["m", "mm"])
@pytest.mark.parametrize("output_unit", [None, "m", "mm"])
def test_official_depth_units_match_pixels_and_statistics(tmp_path, combined, stored_unit, output_unit):
    import torch

    inputs = [_depth_source(tmp_path / name, stored_unit) for name in ("a", "b")]
    options = {} if output_unit is None else {"depth_output_unit": output_unit}
    reference = LeRobotDataset("depth", root=tmp_path / "a", video_backend="pyav", **options)
    expected = reference[0]["depth"]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    stored_stats = rows(conn, "robot_datasets")["stats"].to_pylist()
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    selection = {} if combined else {"dataset_index": 1}
    with closing(dataset_type(conn.get_table("robot_frames"), **selection, **options)) as dataset:
        assert dataset.depth_output_unit == reference.depth_output_unit
        torch.testing.assert_close(dataset[0]["depth"], expected)
        for item in dataset.__getitems__([0, 6 if combined else 1, 0]):
            torch.testing.assert_close(item["depth"], reference[int(item["frame_index"])]["depth"])
        for batch in (next(iter(DataLoader(dataset, batch_size=2))),
                      next(iter(dataset.to_dataloader(batch_size=2)))):
            torch.testing.assert_close(batch["depth"][0], expected)
        stats = dataset.meta.stats["depth"]
        assert dataset.meta.stats["depth"] is stats
        names = ("min", "max", "mean", "std", "count") if combined else reference.meta.stats["depth"]
        for name in names:
            value = reference.meta.stats["depth"][name]
            expected_stat = value * (2 if combined and name == "count" else 1)
            np.testing.assert_allclose(stats[name], expected_stat)
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            torch.testing.assert_close(restored[0]["depth"], expected)
            np.testing.assert_allclose(restored.meta.stats["depth"]["mean"], stats["mean"])
        wrapped = pm.PaimonLeRobotDataset(dataset.reader, **options)
        assert wrapped.meta is dataset.meta
        torch.testing.assert_close(wrapped[0]["depth"], expected)
        np.testing.assert_allclose(wrapped.meta.stats["depth"]["mean"], stats["mean"])
        other_unit = "m" if dataset.depth_output_unit == "mm" else "mm"
        with pytest.raises(ValueError, match="Create a separate reader"):
            pm.PaimonLeRobotDataset(dataset.reader, depth_output_unit=other_unit)
    assert rows(conn, "robot_datasets")["stats"].to_pylist() == stored_stats


def _reject_depth_rgb_transform(frame):
    raise AssertionError("RGB transform applied to depth")


@pytest.mark.parametrize("combined", [False, True])
def test_official_depth_windows_skip_rgb_transforms(tmp_path, combined):
    import torch

    uri = _depth_source(tmp_path / "input", "m")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    with closing(dataset_type(conn.get_table("robot_frames"), image_transforms=_reject_depth_rgb_transform,
                              delta_timestamps={"depth": [-0.1, 0.0, 0.1]})) as dataset:
        expected = torch.tensor([1000., 1000., 2000.]).view(3, 1, 1, 1).expand(3, 1, 2, 3)
        torch.testing.assert_close(dataset[0]["depth"], expected)
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            np.testing.assert_allclose(restored.meta.stats["depth"]["mean"], [[[3000.]]])
        batches = list(dataset.to_dataloader(
            batch_size=2, num_workers=2, multiprocessing_context="spawn"))
        torch.testing.assert_close(batches[0]["depth"][0], expected)
        assert sum(len(batch["depth"]) for batch in batches) == len(dataset)


@pytest.mark.parametrize("combined", [False, True])
def test_official_depth_without_dataset_statistics(tmp_path, combined):
    uri = _depth_source(tmp_path / "input", "m")
    (tmp_path / "input/meta/stats.json").unlink()
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    with closing(dataset_type(conn.get_table("robot_frames"))) as dataset:
        assert dataset.meta.stats is None
        assert dataset[0]["depth"].flatten().tolist() == [1000.] * 6


def test_official_combined_depth_rejects_mixed_source_units(tmp_path):
    inputs = [_depth_source(tmp_path / unit, unit) for unit in ("m", "mm")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with pytest.raises(ValueError, match="Depth feature depth has different units"):
        pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))
    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), dataset_index=1)) as dataset:
        assert dataset[0]["depth"].flatten().tolist() == [1000.] * 6


@pytest.mark.parametrize("depth_first", [False, True])
@pytest.mark.parametrize("marker", ["canonical", "legacy_info", "legacy_video_info"])
def test_official_combined_depth_rejects_grayscale_in_either_order(tmp_path, depth_first, marker):
    depth = _depth_source(tmp_path / "depth", "m")
    gray = _depth_source(tmp_path / "gray", "m", depth=False)
    path = tmp_path / "depth/meta/info.json"
    info = json.loads(path.read_text())
    feature = info["features"]["depth"]
    if marker != "canonical":
        feature["info"].pop("is_depth_map")
        target = feature["info"] if marker == "legacy_info" else feature.setdefault("video_info", {})
        target["video.is_depth_map"] = True
    path.write_text(json.dumps(info))
    inputs = [depth, gray] if depth_first else [gray, depth]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    table = conn.get_table("robot_frames")
    with pytest.raises(ValueError, match="depth.*non-depth"):
        pm.PaimonMultiLeRobotDataset(table)
    for index in range(2):
        is_depth = index == (0 if depth_first else 1)
        with closing(pm.PaimonLeRobotDataset(table, dataset_index=index)) as dataset:
            expected_pixel = 1000.0 if is_depth else 127 / 255
            expected_mean = 3000.0 if is_depth else 127 / 255
            np.testing.assert_allclose(dataset[0]["depth"], expected_pixel)
            np.testing.assert_allclose(dataset.meta.stats["depth"]["mean"], expected_mean)


def test_official_depth_rejects_invalid_output_unit():
    with pytest.raises(ValueError, match="depth_output_unit must be"):
        pm.PaimonLeRobotDataset(None, depth_output_unit="cm")
