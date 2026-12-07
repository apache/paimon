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
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
# Legacy combined-view checks; the 0.7 public API has separate tests.
from pypaimon.multimodal.lerobot.dataset import (
    _LegacyPaimonMultiLeRobotDataset as LegacyMultiDataset,
)
from pypaimon.tests.lerobot_aggregate_test import rows, source, variant_value
from pypaimon.tests.lerobot_aggregate_test import ray_cluster  # noqa: F401
from pypaimon.multimodal.lerobot.aggregate import _batch_stats


def unresolved_source(root, video=False, indices=(17, None, 42, 17, 42)):
    uri = source(root, video=video)
    (root / "meta/subtasks.parquet").unlink()
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"),
                           "subtask_index", pa.array(indices, type=pa.int64()))
    pq.write_table(data, path)
    stats_path = root / "meta/stats.json"
    stats = json.loads(stats_path.read_text())
    stats["subtask_index"] = _batch_stats([value for value in indices if value is not None])
    stats_path.write_text(json.dumps(stats))
    return uri


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("video", [False, True])
def test_missing_vocabulary_preserves_frames_and_reader(tmp_path, multiple, video):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = unresolved_source(tmp_path / "source", video)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [uri] if multiple else uri, tag_name="train")
    data = rows(conn, "robot_frames").sort_by("index")
    assert data["subtask_index"].to_pylist() == [17, None, 42, 17, 42]
    assert rows(conn, "robot_datasets")["subtasks"].to_pylist() == [None]
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"),
                                     tag_name="train", video_backend="pyav")
    try:
        assert reader[0]["subtask_index"].item() == 17
        assert "subtask" not in reader[0]
        assert reader[1]["subtask_index"] is None
        assert "subtask" not in reader[1]
        assert reader.meta.subtasks is None
        expected_stats = json.loads((tmp_path / "source/meta/stats.json").read_text())["subtask_index"]
        assert {key: value.tolist() for key, value in reader.meta.stats["subtask_index"].items()} == expected_stats
        batch = next(iter(reader.to_dataloader(batch_size=2, num_workers=0)))
        assert batch["subtask_index"].tolist() == [17, -1]
        assert batch["subtask_index_is_valid"].tolist() == [True, False]
        if video:
            assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
    finally:
        reader.close()


@pytest.mark.parametrize("vocabulary", [False, True])
@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("parallelism", [1, 2])
def test_single_source_subtask_stats_without_dataset_summary(tmp_path, vocabulary, multiple, parallelism, request):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    if parallelism > 1:
        request.getfixturevalue("ray_cluster")
    root = tmp_path / "source"
    uri = source(root)
    if not vocabulary:
        (root / "meta/subtasks.parquet").unlink()
    indices = [0, None, 1, 0, 1]
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    pq.write_table(data.set_column(data.schema.get_field_index("subtask_index"),
                                   "subtask_index", pa.array(indices, type=pa.int64())), path)
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    del stats["subtask_index"]
    path.write_text(json.dumps(stats))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path).to_pylist()
    for episode in episodes:
        values = indices[episode["dataset_from_index"]:episode["dataset_to_index"]]
        for name, value in _batch_stats([value for value in values if value is not None]).items():
            episode["stats/subtask_index/" + name] = value
    pq.write_table(pa.Table.from_pylist(episodes), path)

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [uri] if multiple else uri, batch_size=1,
                           parallelism=parallelism)
    assert rows(conn, "robot_frames").sort_by("index")["subtask_index"].to_pylist() == indices
    assert "subtask_index" not in json.loads(rows(conn, "robot_datasets")["stats"][0].as_py())
    stored = rows(conn, "robot_episodes").sort_by("episode_index")["stats"].to_pylist()
    for original, saved in zip(episodes, stored):
        assert variant_value(saved)["subtask_index"]["count"] == original["stats/subtask_index/count"]
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        expected = _batch_stats([value for value in indices if value is not None])
        for name, value in expected.items():
            np.testing.assert_allclose(reader.meta.stats["subtask_index"][name], value)
    finally:
        reader.close()


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("missing_first", [False, True])
def test_partial_vocabularies_do_not_remap_unresolved_ids(tmp_path, append, missing_first):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    known = source(tmp_path / "known")
    unknown = unresolved_source(tmp_path / "unknown")
    sources = [unknown, known] if missing_first else [known, unknown]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    if append:
        conn.load_from_lerobot("robot", sources[0], tag_name="before")
        conn.append_to_lerobot("robot", sources[1], tag_name="after")
    else:
        conn.load_from_lerobot("robot", sources, tag_name="after")
    reader = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name="after")
    try:
        expected = ([17, None, 42, 17, 42] + [0, 1, 0, 1, 0] if missing_first
                    else [0, 1, 0, 1, 0] + [17, None, 42, 17, 42])
        assert [None if reader[i]["subtask_index"] is None
                else reader[i]["subtask_index"].item() for i in range(10)] == expected
        assert all("subtask" not in reader[i] for i in range(10))
        assert reader.meta.subtasks is None
        datasets = rows(conn, "robot_datasets")
        assert sum(value is None for value in datasets["subtasks"].to_pylist()) == 1
        for row in datasets.to_pylist():
            if row["subtasks"] is None:
                saved_stats = json.loads(row["__paimon_lerobot_read_control_stats"])["subtask_index"]
                for name, value in _batch_stats([17, 42, 17, 42]).items():
                    np.testing.assert_allclose(saved_stats[name], value)
        assert "subtask_index" not in reader.meta.stats
    finally:
        reader.close()


@pytest.mark.parametrize("dataset_summary", [False, True])
def test_selected_unresolved_dataset_statistics(tmp_path, dataset_summary):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    known = source(tmp_path / "known")
    unknown = unresolved_source(tmp_path / "unknown")
    if not dataset_summary:
        path = tmp_path / "unknown/meta/stats.json"
        stats = json.loads(path.read_text())
        del stats["subtask_index"]
        path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [known, unknown])
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), dataset_index=1)
    try:
        assert reader.meta.subtasks is None
        assert [None if reader[index]["subtask_index"] is None
                else reader[index]["subtask_index"].item() for index in range(len(reader))] \
            == [17, None, 42, 17, 42]
        expected = _batch_stats([17, 42, 17, 42])
        for name, value in expected.items():
            np.testing.assert_allclose(reader.meta.stats["subtask_index"][name], value)
    finally:
        reader.close()


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("dataset_summary", [False, True])
@pytest.mark.parametrize("parallelism", [1, 2])
def test_selected_known_dataset_retains_local_ids_in_unresolved_group(
        tmp_path, append, dataset_summary, parallelism, request):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    if parallelism > 1:
        request.getfixturevalue("ray_cluster")
    first = source(tmp_path / "first")
    second = source(tmp_path / "second", subtasks=("release", "place"))
    unknown = unresolved_source(tmp_path / "unknown")
    if not dataset_summary:
        path = tmp_path / "second/meta/stats.json"
        stats = json.loads(path.read_text())
        del stats["subtask_index"]
        path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    if append:
        conn.load_from_lerobot("robot", [first, second], parallelism=parallelism, tag_name="resolved")
        conn.append_to_lerobot("robot", unknown, parallelism=parallelism)
    else:
        conn.load_from_lerobot("robot", [first, second, unknown], parallelism=parallelism)
    selected = rows(conn, "robot_datasets").sort_by("id").to_pylist()[1]
    stored = json.loads(selected["__paimon_lerobot_read_control_stats"])["subtask_index"]
    assert stored["mean"] == [2.4]
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), dataset_index=1)
    try:
        values = [reader[index]["subtask_index"].item() for index in range(len(reader))]
        assert values == [0, 1, 0, 1, 0]
        assert reader.meta.subtasks.index.tolist() == ["release", "place"]
        for name, value in _batch_stats(values).items():
            np.testing.assert_allclose(reader.meta.stats["subtask_index"][name], value)
    finally:
        reader.close()
    if append:
        reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"),
                                         dataset_index=1, tag_name="resolved")
        try:
            values = [reader[index]["subtask_index"].item() for index in range(len(reader))]
            assert values == [0, 1, 0, 1, 0]
            assert reader.meta.subtasks is not None
            for name, value in _batch_stats(values).items():
                np.testing.assert_allclose(reader.meta.stats["subtask_index"][name], value)
        finally:
            reader.close()


def test_unresolved_ids_support_default_torch_dataloader(tmp_path):
    torch = pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = unresolved_source(tmp_path / "source", indices=(17, 42, 17, 42, 17))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        batch = next(iter(torch.utils.data.DataLoader(reader, batch_size=2, num_workers=0)))
        assert batch["subtask_index"].tolist() == [17, 42]
        assert "subtask" not in batch
    finally:
        reader.close()


def test_unresolved_negative_ids_have_null_only_masks(tmp_path):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = unresolved_source(tmp_path / "source", indices=(-1, None, -2, 17, 42))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        one = next(iter(reader.to_dataloader(batch_size=1, num_workers=0)))
        batch = next(iter(reader.to_dataloader(batch_size=5, num_workers=0)))
        assert one["subtask_index_is_valid"].tolist() == [True]
        assert batch["subtask_index"].tolist() == [-1, -1, -2, 17, 42]
        assert batch["subtask_index_is_valid"].tolist() == [True, False, True, True, True]
    finally:
        reader.close()


def test_nested_subtask_masks_track_nulls():
    torch = pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot.dataset import _collate_lerobot_batch

    batch = _collate_lerobot_batch([
        {"subtask_index": [torch.tensor(-1), None]},
        {"subtask_index": [torch.tensor(-2), torch.tensor(17)]},
    ], {})
    assert batch["subtask_index"].tolist() == [[-1, -1], [-2, 17]]
    assert batch["subtask_index_is_valid"].tolist() == [[True, False], [True, True]]


def test_unresolved_subtask_time_windows_preserve_null_only_masks(tmp_path):
    torch = pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = unresolved_source(tmp_path / "source", indices=(17, None, -1, -2, 42))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    reader = pm.PaimonLeRobotDataset(
        conn.get_table("robot_frames"), delta_timestamps={"subtask_index": [0, 0.1]})
    try:
        nullable, complete = reader.get_items([0, 2])
        assert isinstance(nullable["subtask_index"], list)
        assert nullable["subtask_index"][1] is None
        assert torch.is_tensor(complete["subtask_index"])
        assert complete["subtask_index"].tolist() == [-1, -2]
        batch = next(iter(reader.to_dataloader(batch_size=5, num_workers=0)))
        assert batch["subtask_index"].tolist() == [
            [17, -1], [-1, -1], [-1, -2], [-2, 42], [42, 42]]
        assert batch["subtask_index_is_valid"].tolist() == [
            [True, False], [False, False], [True, True], [True, True], [True, True]]
        assert "subtask" not in batch
    finally:
        reader.close()


def test_unresolved_view_drops_subtask_count(tmp_path):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    known = source(tmp_path / "known")
    unknown = unresolved_source(tmp_path / "unknown")
    path = tmp_path / "known/meta/info.json"
    info = json.loads(path.read_text())
    info["total_subtasks"] = 2
    path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [known, unknown])
    reader = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        assert reader.meta.subtasks is None
        assert "total_subtasks" not in reader.meta.info
        assert any(json.loads(row["info"]).get("total_subtasks") == 2
                   for row in rows(conn, "robot_datasets").to_pylist())
    finally:
        reader.close()


def test_present_vocabulary_still_rejects_invalid_ids(tmp_path):
    uri = source(tmp_path / "source")
    path = tmp_path / "source/data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"),
                           "subtask_index", pa.array([99] * 5, type=pa.int64()))
    pq.write_table(data, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="subtask_index 99 outside"):
        conn.load_from_lerobot("robot", uri)


def test_partial_vocabulary_still_validates_known_dictionary():
    from pypaimon.multimodal.lerobot.dataset import _source_vocabulary

    info = json.dumps({"features": {"subtask_index": {}}})
    sources = [{"info": info, "subtasks": [{"subtask_index": 99, "subtask": "bad"}]},
               {"info": info, "subtasks": None}]
    with pytest.raises(ValueError, match="invalid subtasks metadata"):
        _source_vocabulary(sources, "subtask")


@pytest.mark.usefixtures("ray_cluster")
def test_missing_vocabulary_with_ray(tmp_path):
    uri = unresolved_source(tmp_path / "source")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri, parallelism=2, batch_size=2)
    assert rows(conn, "robot_frames").sort_by("index")["subtask_index"].to_pylist() \
        == [17, None, 42, 17, 42]
