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
import torch
from lerobot.datasets.dataset_reader import BaseDatasetReader
from lerobot.datasets.dataset_metadata import LeRobotDatasetMetadata
from lerobot.datasets.lerobot_dataset import LeRobotDataset
from lerobot.datasets.multi_dataset import MultiLeRobotDataset
from lerobot.datasets.compute_stats import aggregate_stats
from lerobot.utils import constants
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
        assert isinstance(dataset, MultiLeRobotDataset if combined else LeRobotDataset)
        children = dataset._datasets if combined else [dataset]
        for child in children:
            assert isinstance(child.reader, BaseDatasetReader)
            assert isinstance(child.meta, LeRobotDatasetMetadata)
            assert child.reader.meta is child.meta
            assert child.meta.info.fps == child.meta.info["fps"]
            assert child.meta.depth_keys == []
            assert not child.meta.has_language_columns
            assert child.meta.tools
        official = MultiLeRobotDataset if combined else LeRobotDataset
        if not combined:
            assert dataset.__getitem__.__func__ is official.__getitem__
        assert dataset.__len__.__func__ is official.__len__
        if combined:
            assert type(dataset).camera_keys.fget is MultiLeRobotDataset.camera_keys.fget
            assert type(dataset).video_frame_keys.fget is MultiLeRobotDataset.video_frame_keys.fget
            for key, feature in MultiLeRobotDataset.features.fget(dataset).items():
                assert dataset.features[key] == feature
            assert dataset.camera_keys == (["camera"] if video else [])
            assert dataset.video_frame_keys == (["camera"] if video else [])
        else:
            assert type(dataset).features.fget is LeRobotDataset.features.fget
        assert len(dataset) == (10 if combined else 5)
        assert dataset[0]["task"] == ("pick" if combined else "place")
        if combined:
            assert [int(dataset[i]["index"]) for i in range(10)] == list(range(5)) * 2
            assert [int(dataset[i]["dataset_index"]) for i in range(10)] == [0] * 5 + [1] * 5
            assert dataset[5]["task"] == "place"
            assert dataset[5]["task_index"].item() == 0
            assert set(dataset.repo_id_to_index) == set(rows(conn, "robot_datasets")["id"].to_pylist())
        else:
            assert dataset.__getitems__.__func__ is LeRobotDataset.__getitems__
            assert [int(row["index"]) for row in dataset[1:3]] == [1, 2]
        assert [int(row["index"]) for row in dataset.__getitems__([2, 0, 2])] == [2, 0, 2]
        stats = dataset.stats if combined else dataset.meta.stats
        assert stats["index"]["mean"].tolist() == [2.]
        if video:
            assert tuple(dataset[0]["camera"].shape) == (3, 16, 16)
        batch = next(iter(DataLoader(dataset, batch_size=2, num_workers=0)))
        assert batch["index"].tolist() == [0, 1]
        assert children[0].meta.storage_format == "paimon"
        single = children[0]
        with pytest.raises(AttributeError, match="hf_dataset"):
            _ = single.hf_dataset
        with patch("lerobot.datasets.lerobot_dataset.HfApi") as hub:
            with pytest.raises(NotImplementedError, match="paimon"):
                single.push_to_hub()
            hub.assert_not_called()
        with pytest.raises(RuntimeError, match="read-only"):
            single.add_frame({})
        for operation in (single.create, single.resume):
            with pytest.raises(NotImplementedError, match="PaimonLeRobotWriter"):
                operation()


@pytest.mark.parametrize("combined", [False, True])
@pytest.mark.parametrize("video", [False, True])
def test_official_dataset_spawn_workers_and_pickle(tmp_path, combined, video):
    inputs = [source(tmp_path / "a", video=video), source(tmp_path / "b", video=video)]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    selection = {} if combined else {"dataset_index": 1}
    with closing(dataset_type(conn.get_table("robot_frames"), **selection)) as dataset:
        _ = dataset[0]
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            assert isinstance(restored, MultiLeRobotDataset if combined else LeRobotDataset)
            assert int(restored[0]["index"]) == 0
            if combined:
                assert len({id(child.reader._frame_locator) for child in restored._datasets}) == 1
            batches = list(DataLoader(restored, batch_size=2, num_workers=2,
                                      multiprocessing_context="spawn"))
            assert sum(len(batch["index"]) for batch in batches) == len(dataset)


@pytest.mark.parametrize("version", ["0.7.0.dev0", "0.7.0rc1"])
def test_prerelease_uses_07_readers(version):
    from pypaimon.multimodal.lerobot.dataset import _official_dataset_type

    with patch("importlib.metadata.version", return_value=version):
        assert issubclass(_official_dataset_type("PaimonLeRobotDataset"), LeRobotDataset)
        assert issubclass(_official_dataset_type("PaimonMultiLeRobotDataset"), MultiLeRobotDataset)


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
        metadata_stats = dataset.stats if combined else dataset.meta.stats
        stats = metadata_stats["depth"]
        assert (dataset.stats if combined else dataset.meta.stats)["depth"] is stats
        names = reference.meta.stats["depth"]
        for name in names:
            value = reference.meta.stats["depth"][name]
            expected_stat = value * (2 if combined and name == "count" else 1)
            np.testing.assert_allclose(stats[name], expected_stat)
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            torch.testing.assert_close(restored[0]["depth"], expected)
            restored_stats = restored.stats if combined else restored.meta.stats
            np.testing.assert_allclose(restored_stats["depth"]["mean"], stats["mean"])
        child = dataset._datasets[0] if combined else dataset
        wrapped = pm.PaimonLeRobotDataset(child.reader, **options)
        assert wrapped.meta is child.meta
        torch.testing.assert_close(wrapped[0]["depth"], expected)
        np.testing.assert_allclose(wrapped.meta.stats["depth"]["mean"], stats["mean"])
        other_unit = "m" if dataset.depth_output_unit == "mm" else "mm"
        with pytest.raises(ValueError, match="Create a separate reader"):
            pm.PaimonLeRobotDataset(child.reader, depth_output_unit=other_unit)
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
            stats = restored.stats if combined else restored.meta.stats
            np.testing.assert_allclose(stats["depth"]["mean"], [[[3000.]]])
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
        assert (dataset.stats if combined else dataset.meta.stats) is None
        assert dataset[0]["depth"].flatten().tolist() == [1000.] * 6


def test_official_combined_depth_normalizes_each_source_unit(tmp_path):
    inputs = [_depth_source(tmp_path / unit, unit) for unit in ("m", "mm")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        assert dataset[0]["depth"].flatten().tolist() == [1000.] * 6
        assert dataset[5]["depth"].flatten().tolist() == [1000.] * 6
        np.testing.assert_allclose(dataset.stats["depth"]["mean"], [[[3000.]]])
        assert dataset.stats["depth"]["count"].tolist() == [10]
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


def test_official_multi_common_features_and_metadata_reads(tmp_path):
    from pypaimon.multimodal.lerobot import dataset as dataset_module
    from pypaimon.tests.lerobot_aggregate_test import add_frame_feature

    inputs = [source(tmp_path / "a"), source(tmp_path / "b", tasks=("place", "stack"))]
    add_frame_feature(inputs[1], "temperature", "float32", [20.] * 5)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with patch.object(dataset_module, "_read_arrow", wraps=dataset_module._read_arrow) as reads, \
            patch("pypaimon.multimodal.lerobot.dataset_adapter._read_arrow", reads):
        dataset = pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))
    try:
        for suffix in ("_datasets", "_episodes"):
            assert sum(call.args[0].identifier.get_object_name().endswith(suffix)
                       for call in reads.call_args_list) == 1
        assert "temperature" in dataset.disabled_features
        assert "temperature" not in dataset.features
        assert "temperature" not in dataset[5]
        assert "temperature" in dataset._datasets[1].features
        expected = aggregate_stats([
            {name: value for name, value in child.meta.stats.items()
             if name not in dataset.disabled_features} for child in dataset._datasets])
        for name, summary in expected.items():
            for metric, values in summary.items():
                np.testing.assert_allclose(dataset.stats[name][metric], values)
    finally:
        dataset.close()


@pytest.fixture(params=["{}_is_pad", "pad.time.{}"])
def padding_format(request, monkeypatch):
    if request.param == "pad.time.{}":
        monkeypatch.setattr(constants, "PAD_TIME", "pad.time", raising=False)
    else:
        monkeypatch.delattr(constants, "PAD_TIME", raising=False)
    return request.param


@pytest.mark.parametrize("combined", [False, True])
def test_temporal_padding_keys(tmp_path, combined, padding_format):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [source(tmp_path / "a", frames=8), source(tmp_path / "b", frames=8)])
    dataset_type = pm.PaimonMultiLeRobotDataset if combined else pm.PaimonLeRobotDataset
    selection = {} if combined else {"dataset_index": 0}
    windows = {"action": [0, .1, .2], "observation.state": [-.1, 0, .1]}
    with closing(dataset_type(conn.get_table("robot_frames"), delta_timestamps=windows, **selection)) as dataset:
        last, first = (7, 8) if combined else (3, 4)
        samples = dataset.__getitems__([last, first, last])
        action = padding_format.format("action")
        state = padding_format.format("observation.state")
        for sample in (dataset[last], samples[0], samples[2]):
            assert sample[action].dtype == sample[state].dtype == torch.bool
            assert sample[action].tolist() == [False, True, True]
            assert sample[state].tolist() == [False, False, True]
            assert {k for k in sample if k.endswith("_is_pad") or k.startswith("pad.time.")} == {action, state}
        assert samples[1][state].tolist() == [True, False, False]


def test_adapter_keeps_supplied_reader_padding_keys(tmp_path, padding_format):
    from pypaimon.multimodal.lerobot.dataset import _PaimonTableDatasetReader

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input", frames=8))
    reader = _PaimonTableDatasetReader(
        conn.get_table("robot_frames"), delta_timestamps={"action": [0, .1, .2]})
    legacy = "action_is_pad"
    key = padding_format.format("action")
    expected = [False, True, True]
    assert reader.get_item(3)[legacy].tolist() == expected
    with closing(pm.PaimonLeRobotDataset(reader)) as dataset:
        assert reader.get_item(3)[legacy].tolist() == expected
        for sample in (dataset[3], dataset[3:4][0], *dataset.__getitems__([3, 3]),
                       dataset.get_item(3), *dataset.get_items([3, 3])):
            assert sample[key].tolist() == expected
            assert {k for k in sample if k in {legacy, "pad.time.action"}} == {key}
        batch = next(iter(dataset.to_dataloader(batch_size=4, num_workers=0)))
        assert batch[key][3].tolist() == expected
        with pytest.raises(IndexError):
            dataset.get_item(len(dataset))
        for sample in reader.get_items([3, 3]):
            assert sample[legacy].tolist() == expected
            assert "pad.time.action" not in sample


def test_temporal_padding_preserves_custom_reader_methods(tmp_path, padding_format):
    from pypaimon.multimodal.lerobot.dataset import _PaimonTableDatasetReader

    class MeterReader(_PaimonTableDatasetReader):
        def get_item(self, index):
            sample = super().get_item(index)
            sample["single"] = True
            return sample

        def get_items(self, indices):
            samples = super().get_items(indices)
            for sample in samples:
                sample["action"] = sample["action"] / 1000
            return samples

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input", frames=8))
    reader = MeterReader(conn.get_table("robot_frames"), delta_timestamps={"action": [0, .1]})
    key = padding_format.format("action")
    expected = torch.tensor([.001, .002])
    with closing(pm.PaimonLeRobotDataset(reader)) as dataset:
        assert dataset.get_raw_item(1)["action"].tolist() == [1., -1.]
        for sample in (dataset[1], dataset.get_item(1), dataset[1:2][0]):
            assert sample["single"]
            torch.testing.assert_close(sample["action"][:, 0], expected)
            assert sample[key].tolist() == [False, False]
        for samples in (dataset.__getitems__([1, 3, 1]), dataset.get_items([1, 3, 1])):
            for sample in (samples[0], samples[2]):
                torch.testing.assert_close(sample["action"][:, 0], expected)
            assert samples[1][key].tolist() == [False, True]
        for loader in (DataLoader(dataset, batch_size=4), dataset.to_dataloader(batch_size=4)):
            batch = next(iter(loader))
            torch.testing.assert_close(batch["action"][1, :, 0], expected)
            assert batch[key][3].tolist() == [False, True]
        assert reader.get_item(3)["action_is_pad"].tolist() == [False, True]


def test_temporal_padding_key_conflict(tmp_path, padding_format):
    from pypaimon.tests.lerobot_aggregate_test import add_frame_feature

    mask = padding_format.format("action")
    uri = source(tmp_path / "input")
    add_frame_feature(uri, mask, "int64", [99] * 5)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    table = conn.get_table("robot_frames")
    with closing(pm.PaimonLeRobotDataset(table)) as dataset:
        assert dataset[0][mask].item() == 99
    with pytest.raises(ValueError, match=mask):
        pm.PaimonLeRobotDataset(table, delta_timestamps={"action": [0]})


@pytest.mark.parametrize("video", [False, True])
def test_official_raw_item_reads_selected_frames_without_windows(tmp_path, video):
    from lerobot.scripts.lerobot_train_tokenizer import process_episode

    uri = source(tmp_path / "input", frames=8, video=video)
    window = {"action": [0., .1]}
    reference = LeRobotDataset("local/input", root=tmp_path / "input", episodes=[1],
                               delta_timestamps=window, video_backend="pyav")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri, tag_name="s1")
    with closing(pm.PaimonLeRobotDataset(
            conn.get_table("robot_frames"), tag_name="s1", episodes=[1],
            delta_timestamps=window, video_backend="pyav")) as dataset:
        assert dataset[0]["action"].shape == (2, 2)
        frames = dataset.reader._frame_rows
        with patch.object(frames, "read_indices", wraps=frames.read_indices) as read:
            batch = dataset.get_raw_item([3, 0, 3])
            torch.testing.assert_close(batch, reference.get_raw_item([3, 0, 3]))
            batch["action"][0].zero_()
            assert batch["action"][2].tolist() == [7., -7.]
            read.assert_called_once()
            indices, columns = read.call_args.args
            assert indices == (4, 7)
            assert "camera" not in columns
        for index in (0, -1, slice(1, 3)):
            torch.testing.assert_close(dataset.get_raw_item(index), reference.get_raw_item(index))
        for index in (4, -5):
            with pytest.raises(IndexError):
                dataset.get_raw_item(index)

        def chunks(ds):
            return process_episode((ds, 1, 2, None, 1., "observation.state", False))

        result = chunks(dataset)
        assert result.shape == (3, 2, 2)
        np.testing.assert_array_equal(result, chunks(reference))

    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), episodes=[])) as empty:
        with pytest.raises(IndexError):
            empty.get_raw_item(0)


@pytest.mark.parametrize("depth", [False, True])
def test_official_raw_item_skips_transforms_and_depth_conversion(tmp_path, depth):
    uri = _depth_source(tmp_path / "input", "m", depth=depth)
    reference = LeRobotDataset("local/input", root=tmp_path / "input", video_backend="pyav")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"),
                                         image_transforms=torch.zeros_like)) as dataset:
        assert dataset[0]["depth"][0, 0, 0].item() == (1000. if depth else 0.)
        torch.testing.assert_close(dataset.get_raw_item(0), reference.get_raw_item(0))


def test_official_multi_selects_local_episodes_and_uses_source_fps(tmp_path):
    inputs = [source(tmp_path / "a", frames=8, fps=10), source(tmp_path / "b", frames=8, fps=20)]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs, tag_name="train")
    table = conn.get_table("robot_frames")
    ids = rows(conn, "robot_datasets").sort_by("id")["id"].to_pylist()
    with closing(pm.PaimonMultiLeRobotDataset(
            table, tag_name="train", delta_timestamps={"action": [0, .1]})) as dataset:
        assert dataset[0]["action"][:, 0].tolist() == [0, 1]
        assert dataset[8]["action"][:, 0].tolist() == [0, 2]
        assert [child.fps for child in dataset._datasets] == [10, 20]
    with closing(pm.PaimonMultiLeRobotDataset(
            table, episodes={ids[0]: [], ids[1]: [1]}, tag_name="train")) as dataset:
        assert len(dataset) == 4
        assert dataset[0]["dataset_index"].item() == 1
        assert dataset[0]["index"].item() == 4
        assert dataset[0]["episode_index"].item() == 1
    with pytest.raises(ValueError, match="map every Dataset UUID"):
        pm.PaimonMultiLeRobotDataset(table, episodes=[2])


@pytest.mark.parametrize("missing", ["one", "all"])
def test_official_multi_reads_without_statistics(tmp_path, missing):
    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    for name in (("a", "b") if missing == "all" else ("a",)):
        (tmp_path / name / "meta/stats.json").unlink()
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        assert len(dataset) == 10
        assert dataset[5]["index"].item() == 0
        if missing == "all":
            assert dataset.stats is None
        else:
            with pytest.raises(ValueError, match="no statistics"):
                _ = dataset.stats


def test_normalization_from_training_episodes(tmp_path):
    from pypaimon.data.generic_variant import GenericVariant

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    train_ids = [2, 0]
    keys = ("observation.state", "action")
    for group, offset in (("original", 0), ("shifted", 1000)):
        # Change only the held-out Episode. Unequal lengths make weighting by frame count observable.
        root = tmp_path / group
        features = {key: {"dtype": "float32", "shape": (2,), "names": ["x", "y"]} for key in keys}
        writer = LeRobotDataset.create("local/" + group, root=root, fps=10, features=features, use_videos=False)
        for start, length in [(0, 2), (10 + offset, 3), (20, 4)]:
            for x in range(start, start + length):
                state = torch.tensor([x, -x], dtype=torch.float32)
                writer.add_frame({"observation.state": state, "action": state * 2, "task": "pick"})
            writer.save_episode()
        writer.finalize()
        conn.load_from_lerobot(group, root.as_uri(), tag_name="s1")
        table = conn.get_table(group + "_frames")
        with closing(pm.PaimonLeRobotDataset(table, tag_name="s1", episodes=train_ids)) as train:
            assert train.episodes == train_ids
            # Like LeRobot's Parquet filter, the reader returns frames in storage order.
            batch = next(iter(DataLoader(train, batch_size=len(train))))
            assert batch["index"].tolist() == [0, 1, 5, 6, 7, 8]
            # Selecting Episodes still exposes the full source statistics.
            assert train.meta.stats["observation.state"]["mean"][0] == pytest.approx((120 + 3 * offset) / 9)

        scan = conn.scan_lerobot_episodes(group, tag_name="s1", episodes=train_ids)
        summaries = []
        for row in scan.select(["length", "stats"]).to_arrow().to_pylist():
            raw = GenericVariant.from_arrow_struct(row["stats"]).to_python()
            summary = {}
            for key in keys:
                summary[key] = {k: np.atleast_1d(raw[key][k]) for k in ("min", "max", "mean", "std", "count")}
                assert summary[key]["count"].item() == row["length"]
            summaries.append(summary)
        stats = aggregate_stats(summaries)

        for key in keys:
            frames = batch[key].numpy()
            np.testing.assert_array_equal(stats[key]["count"], [6])
            np.testing.assert_allclose(stats[key]["mean"], frames.mean(axis=0))
            np.testing.assert_allclose(stats[key]["std"], frames.std(axis=0), rtol=1e-6)


def test_merged_quantiles_for_act_training(tmp_path):
    from dataclasses import replace

    from lerobot.configs import NormalizationMode
    from lerobot.datasets.aggregate import aggregate_datasets
    from lerobot.policies.act import ACTConfig, ACTPolicy, make_act_pre_post_processors
    from lerobot.utils.feature_utils import dataset_to_policy_features
    from pypaimon.tests.lerobot_export_test import _export_to_disk

    # Two training episodes and one held-out episode with disjoint state ranges.
    roots = [tmp_path / name for name in ("a", "b", "c")]
    repo_ids = ["local/" + root.name for root in roots]
    keys = ("observation.state", "action")
    source_quantiles = []
    for i, root in enumerate(roots):
        features = {k: {"dtype": "float32", "shape": (2,), "names": ["x", "y"]}
                    for k in (*keys, "observation.environment_state")}
        writer = LeRobotDataset.create(repo_ids[i], root=root, fps=10, features=features, use_videos=False)
        for j in range(4):
            x = 10 * i + j
            state = torch.tensor([x, -x], dtype=torch.float32)
            writer.add_frame({"observation.state": state, "observation.environment_state": state.clone(),
                              "action": state / 10, "task": root.name})
        writer.save_episode()
        writer.finalize()
        source_quantiles.append([writer.meta.stats["observation.state"][q] for q in ("q01", "q99")])

    aggregate_datasets(repo_ids, "local/reference", roots=roots, aggr_root=tmp_path / "reference")
    window = {"action": [0., .1, .2]}
    reference = LeRobotDataset("local/reference", root=tmp_path / "reference", delta_timestamps=window)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("raw", [root.as_uri() for root in roots], tag_name="original")
    conn.merge_lerobot_datasets("merged", "raw", source_tag="original", tag_name="s1")
    output = _export_to_disk(conn, "merged", tmp_path / "export", tag_name="s1", version="v3.0")
    exported = LeRobotDataset("local/export", root=output, delta_timestamps=window)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("raw_frames"), tag_name="original")) as sources:
        source_stats = {key: sources.stats[key] for key in keys}

    features = dataset_to_policy_features(reference.meta.features)
    cfg = ACTConfig(
        input_features={k: v for k, v in features.items() if k.startswith("observation.")},
        output_features={"action": features["action"]}, chunk_size=3, n_action_steps=3,
        device="cpu", pretrained_backbone_weights=None, dim_model=32, n_heads=4,
        dim_feedforward=64, n_encoder_layers=1, n_decoder_layers=1, n_vae_encoder_layers=1, dropout=0.)

    quantiles = replace(cfg, normalization_mapping={
        "STATE": NormalizationMode.QUANTILES, "ACTION": NormalizationMode.QUANTILES})

    def train_step(config, stats, train, held_out, first_state=None):
        preprocess, _ = make_act_pre_post_processors(config, stats)
        batch = preprocess(train)
        if first_state is not None:
            assert batch["observation.state"][0, 0].item() == pytest.approx(first_state)
        with torch.random.fork_rng(devices=[]):
            torch.random.default_generator.manual_seed(42)
            model = ACTPolicy(config)
            optimizer = torch.optim.AdamW(model.parameters(), lr=1e-4)
            loss, _ = model(batch)
            loss.backward()
            optimizer.step()
            model.eval()
            with torch.no_grad():
                evaluation, _ = model(preprocess(held_out))
        return model.state_dict(), loss.detach(), evaluation

    def train_by_mode(dataset, replay_stats):
        train, held_out = DataLoader(dataset, batch_size=8)
        mask = "pad.time.action" if hasattr(constants, "PAD_TIME") else "action_is_pad"
        episode_mask = [[False] * 3, [False] * 3, [False, False, True], [False, True, True]]
        assert train[mask].tolist() == episode_mask * 2
        assert held_out[mask].tolist() == episode_mask
        assert train["index"].tolist() == list(range(8))
        assert held_out["index"].tolist() == [8, 9, 10, 11]

        # Count each training frame once, excluding future actions and padding.
        train_stats = {}
        for key in keys:
            frames = train[key][:, 0] if key == "action" else train[key]
            low, high = np.quantile(frames.numpy(), [.01, .99], axis=0).astype(np.float32)
            train_stats[key] = {"q01": low, "q99": high}
        # The first state coordinate runs from 0 to 3 and 10 to 13. Actions are one tenth of it.
        assert train_stats["action"]["q01"][0] == pytest.approx(.007)
        assert train_stats["action"]["q99"][0] == pytest.approx(1.293)
        return {
            "default": train_step(cfg, dataset.meta.stats, train, held_out),
            "replay": train_step(quantiles, replay_stats, train, held_out, -1.),
            "train_only": train_step(quantiles, train_stats, train, held_out, -1. - 2 * .07 / (12.93 - .07)),
        }

    expected = train_by_mode(reference, reference.meta.stats)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("merged_frames"), tag_name="s1",
                                         delta_timestamps=window)) as direct:
        for dataset in (direct, exported):
            # All sources have the same frame count, so their weights are equal.
            state_stats = dataset.meta.stats["observation.state"]
            np.testing.assert_allclose([state_stats["q01"], state_stats["q99"]], np.mean(source_quantiles, axis=0))
            torch.testing.assert_close(train_by_mode(dataset, source_stats), expected)


def test_official_multi_preserves_unresolved_subtasks_and_collates(tmp_path):
    from pypaimon.tests.lerobot_missing_subtasks_test import unresolved_source

    inputs = [source(tmp_path / "known"), unresolved_source(tmp_path / "unknown")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        assert dataset[5]["subtask_index"].item() == 17
        assert dataset[6]["subtask_index"] is None
        assert all("subtask" not in dataset[i] for i in range(10))
        batch = next(iter(dataset.to_dataloader(batch_size=10, collate_fn=None)))
        assert batch["subtask_index"].tolist() == [0, 1, 0, 1, 0, 17, -1, 42, 17, 42]
        assert batch["subtask_index_is_valid"].tolist() == [True] * 6 + [False] + [True] * 3
        assert dataset._datasets[0].meta.subtasks is not None
        assert dataset._datasets[1].meta.subtasks is None


@pytest.mark.parametrize("timestamp_dtype", ["float32", "float64"])
def test_official_multi_preserves_timestamp_dtype(tmp_path, timestamp_dtype):
    import torch

    inputs = [source(tmp_path / name, timestamp_dtype=timestamp_dtype) for name in ("a", "b")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        batch = next(iter(dataset.to_dataloader(batch_size=10)))
        assert batch["timestamp"].dtype == getattr(torch, timestamp_dtype)
        assert dataset[5]["timestamp"].dtype == getattr(torch, timestamp_dtype)


def test_official_multi_keeps_snapshots_after_append(tmp_path):
    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs[0], tag_name="before")
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as before:
        conn.append_to_lerobot("robot", inputs[1])
        assert len(before) == 5
        assert before[4]["index"].item() == 4
        with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as after:
            assert len(after) == 10
            assert after[5]["index"].item() == 0
        with closing(pm.PaimonMultiLeRobotDataset(
                conn.get_table("robot_frames"), tag_name="before")) as tagged:
            assert len(tagged) == 5
            assert tagged[4]["dataset_index"].item() == 0


@pytest.mark.parametrize("key", ["info", "video_info"])
def test_official_multi_tolerates_opaque_optional_video_metadata(tmp_path, key):
    inputs = [source(tmp_path / name, video=True) for name in ("a", "b")]
    path = tmp_path / "a/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["camera"][key] = "producer"
    path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(
            conn.get_table("robot_frames"), video_backend="pyav")) as dataset:
        assert tuple(dataset[0]["camera"].shape) == (3, 16, 16)
        assert tuple(dataset[5]["camera"].shape) == (3, 16, 16)
        assert "camera" in dataset.features


def test_official_multi_rejects_a_source_dataset_index_feature(tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import add_frame_feature

    uri = source(tmp_path / "input")
    add_frame_feature(uri, "dataset_index", "int64", [99] * 5)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    table = conn.get_table("robot_frames")
    with pytest.raises(ValueError, match="dataset_index is reserved"):
        pm.PaimonMultiLeRobotDataset(table)
    with closing(pm.PaimonLeRobotDataset(table)) as dataset:
        assert dataset[0]["dataset_index"].item() == 99


def test_official_multi_negative_indices(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [source(tmp_path / "a"), source(tmp_path / "b")])
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        for index in range(len(dataset)):
            positive, negative = dataset[index], dataset[index - len(dataset)]
            assert positive["dataset_index"].item() == negative["dataset_index"].item()
            assert positive["index"].item() == negative["index"].item()
        assert dataset.get_items([-1])[0]["dataset_index"].item() == 1
        for index in (-len(dataset) - 1, len(dataset)):
            with pytest.raises(IndexError):
                dataset[index]


def test_official_multi_disables_incompatible_shapes(tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import add_frame_feature

    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    for uri, size in zip(inputs, (2, 3)):
        add_frame_feature(uri, "joints", "float32", [[1.] * size] * 5, shape=(size,))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        assert "joints" in dataset.disabled_features
        assert "joints" not in dataset.features
        batch = next(iter(DataLoader(dataset, batch_size=10)))
        assert "joints" not in batch
        assert batch["dataset_index"].tolist() == [0] * 5 + [1] * 5
        for child, size in zip(dataset._datasets, (2, 3)):
            assert child[0]["joints"].shape == (size,)


def test_multi_excludes_reordered_action_dimensions(tmp_path):
    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    path = tmp_path / "b/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["action"]["names"] = ["y", "x"]
    path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    table = conn.get_table("robot_frames")
    with closing(pm.PaimonMultiLeRobotDataset(table)) as dataset:
        assert "action" not in dataset.features
        assert "action" not in dataset.stats
        assert "action" not in dataset[0]
        batch = next(iter(dataset.to_dataloader(batch_size=10, num_workers=0)))
        assert "action" not in batch
        assert batch["observation.state"].shape == (10, 2)
        assert batch["dataset_index"].tolist() == [0] * 5 + [1] * 5
        for child, names in zip(dataset._datasets, (["x", "y"], ["y", "x"])):
            assert child.meta.features["action"]["names"] == names
            assert "action" in child[0]
    with pytest.raises(ValueError, match="incompatible Multi features.*action"):
        pm.PaimonMultiLeRobotDataset(table, delta_timestamps={"action": [0]})


def test_official_multi_reads_legacy_episode_table(tmp_path):
    from pathlib import Path

    uri = source(tmp_path / "a", frames=8)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    data = pq.read_table(Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet")
    conn.create_table("legacy_episodes", data=data, options={
        "row-tracking.enabled": "true", "data-evolution.enabled": "true", "bucket": "-1"})
    table = conn.get_table("robot_frames").copy({
        "pypaimon.lerobot.episodes-table": "default.legacy_episodes"})
    with closing(pm.PaimonMultiLeRobotDataset(table)) as dataset, \
            closing(pm.PaimonLeRobotDataset(table)) as single:
        assert len(dataset) == len(single) == 8
        for index in range(len(single)):
            assert dataset[index]["index"].item() == single[index]["index"].item()
            assert dataset[index]["dataset_index"].item() == 0


def test_official_multi_batches_each_child_once(tmp_path):
    from contextlib import ExitStack

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [source(tmp_path / "a"), source(tmp_path / "b")])
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset, ExitStack() as stack:
        reads = [stack.enter_context(patch.object(child.reader, "get_items", wraps=child.reader.get_items))
                 for child in dataset._datasets]
        result = dataset.get_items([6, 0, -1, 6, 4])
        assert [row["dataset_index"].item() for row in result] == [1, 0, 1, 1, 0]
        assert [row["index"].item() for row in result] == [1, 0, 4, 1, 4]
        reads[0].assert_called_once_with([0, 4])
        reads[1].assert_called_once_with([1, 4, 1])
        for read in reads:
            read.reset_mock()
        batch = next(iter(DataLoader(dataset, batch_size=10)))
        assert batch["dataset_index"].tolist() == [0] * 5 + [1] * 5
        for read in reads:
            read.assert_called_once_with(list(range(5)))
        assert dataset.get_items([]) == []


def test_official_multi_rejects_disabled_time_windows(tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import add_frame_feature

    inputs = [source(tmp_path / "a"), source(tmp_path / "b")]
    for uri, size in zip(inputs, (2, 3)):
        add_frame_feature(uri, "joints", "float32", [[1.] * size] * 5, shape=(size,))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with pytest.raises(ValueError, match="delta_timestamps.*joints"):
        pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"),
                                     delta_timestamps={"joints": [-.1, 0., .1]})


@pytest.mark.parametrize("stored_unit,output_unit,expected", [("m", "mm", 1000.), ("mm", "m", 1.)])
def test_official_nullable_depth_windows(tmp_path, stored_unit, output_unit, expected):
    uri = _depth_source(tmp_path / "input", stored_unit)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), depth_output_unit=output_unit,
                                         delta_timestamps={"depth": [-.1, 0., .1]})) as dataset:
        read = dataset.reader._frame_rows.read_indices

        def nullable_read(indices, columns):
            data = read(indices, columns)
            if "depth" in columns:
                values = data["depth"].to_pylist()
                for position, index in enumerate(data["index"].to_pylist()):
                    if index == 1:
                        values[position] = None
                data = data.set_column(data.schema.get_field_index("depth"), data.schema.field("depth"),
                                       pa.array(values, type=data.schema.field("depth").type))
            return data

        with patch.object(dataset.reader._frame_rows, "read_indices", side_effect=nullable_read):
            for item in dataset.__getitems__([0, 0]):
                window = item["depth"]
                assert len(window) == 3
                assert window[2] is None
                assert window[0].flatten().tolist() == [expected] * 6
                assert window[1].flatten().tolist() == [expected] * 6


@pytest.mark.parametrize("external", [False, True])
def test_official_depth_video_rejected_without_closing_external_reader(tmp_path, external):
    from pypaimon.multimodal.lerobot.dataset import _PaimonTableDatasetReader
    from pypaimon.multimodal.lerobot.dataset_adapter import PaimonLeRobotDataset

    uri = source(tmp_path / "input", video=True)
    path = tmp_path / "input/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["camera"]["info"] = {"is_depth_map": True, "depth_unit": "m"}
    path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    table = conn.get_table("robot_frames")
    reader = _PaimonTableDatasetReader(table, video_backend="pyav")
    try:
        with patch.object(reader, "close", wraps=reader.close) as close, \
                patch.object(PaimonLeRobotDataset, "_reader_class", return_value=reader):
            with pytest.raises(ValueError, match="Depth video decoding is not supported.*camera"):
                PaimonLeRobotDataset(table=reader if external else table)
            assert close.call_count == (0 if external else 1)
    finally:
        reader.close()


def test_official_depth_stats_retry_and_lazy_storage(tmp_path):
    uri = _depth_source(tmp_path / "input", "m")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        meta = dataset.meta
        assert meta.__dict__["stats"] is None
        assert "_stats_loader" in meta.__dict__
        rescale = meta.rescale_depth_stats

        def fail_after_scaling(unit):
            meta.stats["depth"]["mean"][0][0][0] *= 1000
            rescale(unit)
            raise ValueError("injected scaling failure")

        with patch.object(meta, "rescale_depth_stats", side_effect=fail_after_scaling):
            with pytest.raises(ValueError, match="injected scaling failure"):
                _ = meta.stats
        np.testing.assert_allclose(meta.stats["depth"]["mean"], [[[3000.]]])
        np.testing.assert_allclose(meta.stats["depth"]["mean"], [[[3000.]]])
        meta._depth_stats_pending = True
        meta.stats = {"replacement": {}}
        assert meta.stats == {"replacement": {}}
        assert "_depth_stats_pending" not in meta.__dict__


def test_official_multi_video_matches_enabled_features(tmp_path):
    inputs = [source(tmp_path / "a", video=True), source(tmp_path / "b")]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", inputs)
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        assert dataset.video_frame_keys == []
        assert not dataset.video
        with patch.object(dataset._datasets[0].reader._frame_rows, "read_indices",
                          wraps=dataset._datasets[0].reader._frame_rows.read_indices) as read:
            dataset.set_image_transforms(lambda frame: pytest.fail("Disabled camera was decoded"))
            assert "camera" not in dataset[0]
            assert all("camera" not in item for item in dataset.get_items([0, 5]))
            assert read.call_count == 2
            assert all("camera" not in call.args[1] for call in read.call_args_list)
        dataset.clear_image_transforms()
        assert "camera" in dataset._datasets[0][0]


@pytest.mark.parametrize("selected", [False, True])
def test_multi_shares_frame_plan(tmp_path, selected):
    from pypaimon.multimodal.lerobot import reader

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [source(tmp_path / str(i)) for i in range(6)])
    ids = rows(conn, "robot_datasets").sort_by("id")["id"].to_pylist()
    episodes = {key: [0] if key == ids[0] else [] for key in ids} if selected else None
    with patch.object(reader, "_indexed_read_table", wraps=reader._indexed_read_table) as plan, \
            closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"), episodes=episodes)) as dataset:
        assert plan.call_count == 1
        assert len({id(child.reader._frame_locator) for child in dataset._datasets}) == 1
        assert dataset[-1]["dataset_index"].item() == (0 if selected else 5)


def test_multi_unbatched_dataloader(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [source(tmp_path / "a"), source(tmp_path / "b")])
    with closing(pm.PaimonMultiLeRobotDataset(conn.get_table("robot_frames"))) as dataset:
        item = next(iter(dataset.to_dataloader(batch_size=None)))
        assert item["dataset_index"].ndim == 0
        assert item["action"].shape == dataset[0]["action"].shape
