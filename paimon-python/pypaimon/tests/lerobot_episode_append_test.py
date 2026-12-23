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
import sys
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.multimodal.lerobot import aggregate, episode_append, metadata
from pypaimon.multimodal.lerobot.aggregate import _CONTROLS
from pypaimon.tests import lerobot_aggregate_test as import_tests
from pypaimon.tests.lerobot_aggregate_test import source


ray_cluster = import_tests.ray_cluster
pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")


def _rows(conn, suffix):
    table = conn.get_table("robot_" + suffix)
    if suffix == "frames":
        table = table.raw_table.copy({"blob-as-descriptor": "true"})
        builder = table.new_read_builder()
        data = builder.new_read().to_arrow(builder.new_scan().plan().splits())
        return data.sort_by([("dataset_id", "ascending"), ("index", "ascending")])
    return table.scan().to_arrow().sort_by("id" if suffix == "datasets" else "episode_index")


def _group(tmp_path, video=False):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "a", video=video),
               source(tmp_path / "b", tasks=("place", "stack"),
                      subtasks=("grasp", "release"), frames=7, value=30, video=video)]
    if video:
        for uri in sources:
            path = Path(uri[7:]) / "meta/info.json"
            info = json.loads(path.read_text())
            info.update(total_videos=1, total_chunks=1)
            path.write_text(json.dumps(info))
    conn.load_from_lerobot("robot", sources, dataset_name=["a", "b"], tag_name="before")
    return conn, sources


@pytest.mark.parametrize("ordinal", [0, 1])
def test_append_episodes_keeps_dataset_and_source_local_keys(tmp_path, ordinal):
    conn, sources = _group(tmp_path)
    before = _rows(conn, "datasets").to_pylist()
    target_id = before[ordinal]["id"]
    incoming = source(tmp_path / "incoming", tasks=("stack", "new"),
                      subtasks=("release", "new"), frames=9, value=60)
    old_frames = _rows(conn, "frames").to_pylist()
    old_info = json.loads(before[ordinal]["info"])
    conn.append_to_lerobot("robot", incoming, dataset_id=target_id,
                           batch_size=2, tag_name="after")
    datasets = _rows(conn, "datasets").to_pylist()
    assert [row["id"] for row in datasets] == [row["id"] for row in before]
    assert [row["name"] for row in datasets] == ["a", "b"]
    info = json.loads(datasets[ordinal]["info"])
    assert info["total_frames"] == old_info["total_frames"] + 9
    assert info["total_episodes"] == 4
    frames = _rows(conn, "frames").to_pylist()
    target = [row for row in frames if row["dataset_id"] == target_id]
    assert [row["index"] for row in target] == list(range(info["total_frames"]))
    assert [row["episode_index"] for row in target][-9:] == [2] * 4 + [3] * 5
    assert [row["frame_index"] for row in target][-9:] == list(range(4)) + list(range(5))
    assert [row for row in frames if row["dataset_id"] != target_id] == [
        row for row in old_frames if row["dataset_id"] != target_id]
    tasks = {row["task_index"]: row["task"] for row in datasets[ordinal]["tasks"]}
    assert [tasks[row["task_index"]] for row in target][-9:] == ["stack"] * 4 + ["new"] * 5
    local_stats = json.loads(datasets[ordinal]["stats"])
    for name in (*_CONTROLS, "action", "observation.state"):
        values = np.asarray([row[name] for row in target])
        np.testing.assert_allclose(local_stats[name]["mean"], np.atleast_1d(values.mean(0)))
        np.testing.assert_allclose(local_stats[name]["std"], np.atleast_1d(values.std(0)))
    episodes = [row for row in _rows(conn, "episodes").to_pylist() if row["dataset_id"] == target_id]
    assert [row["dataset_to_index"] for row in episodes] == [
        old_info["total_frames"] // 2, old_info["total_frames"], old_info["total_frames"] + 4,
        info["total_frames"]]
    for episode in episodes[-2:]:
        stats = GenericVariant.from_arrow_struct(episode["stats"]).to_python()
        assert stats["index"]["min"] == [episode["dataset_from_index"]]
        assert stats["episode_index"]["mean"] == [episode["episode_index"]]


@pytest.mark.parametrize("ordinal", [0, 1])
def test_append_episode_training_stats_and_tags(tmp_path, ordinal):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    conn, _ = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][ordinal].as_py()
    incoming = source(tmp_path / "incoming", tasks=("new", "pick"),
                      subtasks=("new", "reach"), frames=9)
    conn.append_to_lerobot("robot", incoming, dataset_id=target, tag_name="after", batch_size=2)
    for tag, length in (("before", 12), ("after", 21)):
        dataset = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), tag_name=tag)
        try:
            assert len(dataset) == length
            samples = dataset.reader.get_items(list(range(length)))
            for name in _CONTROLS:
                values = np.asarray([sample[name].item() for sample in samples])
                stats = dataset.reader.meta.stats[name]
                for stat, expected in (("min", values.min()), ("max", values.max()),
                                       ("mean", values.mean()), ("std", values.std()), ("count", len(values))):
                    np.testing.assert_allclose(stats[stat], [expected], atol=1e-7)
        finally:
            dataset.close()


@pytest.mark.parametrize("parallelism", [1, 2, "auto"])
@pytest.mark.parametrize("chunks_size", [1, 1000])
def test_append_multiple_video_sources_and_episode_extensions(tmp_path, parallelism, chunks_size, request):
    from pypaimon.multimodal.table import _target_schema

    if parallelism != 1:
        request.getfixturevalue("ray_cluster")
    conn, _ = _group(tmp_path, video=True)
    datasets = _rows(conn, "datasets").to_pylist()
    target = datasets[0]["id"]
    info = json.loads(datasets[0]["info"])
    info["chunks_size"] = chunks_size
    datasets[0]["info"] = json.dumps(info)
    table = conn.get_table("robot_datasets").raw_table
    metadata._overwrite_arrow(table, pa.Table.from_pylist(datasets, schema=_target_schema(table)))
    sources = [source(tmp_path / ("incoming%d" % index), video=True, value=70 + index * 30)
               for index in range(2)]
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path).append_column("vendor_note", pa.array([None, "source%d" % index]))
        episodes = episodes.append_column("vendor/detail", pa.array([None, str(index)]))
        episodes = episodes.append_column("meta/episodes/chunk_index", pa.array([0, 0]))
        episodes = episodes.append_column("meta/episodes/file_index", pa.array([0, 0]))
        pq.write_table(episodes, path)
    original = _rows(conn, "frames").to_pylist()
    conn.append_to_lerobot("robot", sources, dataset_id=target, batch_size=2, parallelism=parallelism,
                           **({"max_parallelism": 2} if parallelism == "auto" else {}))
    assert _rows(conn, "datasets").num_rows == 2
    frames = _rows(conn, "frames").to_pylist()
    assert all(row in frames for row in original)
    episodes = [row for row in _rows(conn, "episodes").to_pylist() if row["dataset_id"] == target]
    assert [row["vendor_note"] for row in episodes] == [None, None, None, "source0", None, "source1"]
    coordinates = [GenericVariant.from_arrow_struct(row["videos"]).to_python() for row in episodes]
    pairs = [(row["camera/chunk_index"], row["camera/file_index"]) for row in coordinates]
    assert pairs[0] == pairs[1]
    assert pairs[2] == pairs[3]
    assert pairs[4] == pairs[5]
    assert len(set(pairs)) == 3
    assert pairs[::2] == ([(0, 0), (1, 0), (2, 0)] if chunks_size == 1 else
                          [(0, 0), (1, 0), (1, 1)])
    for group in ("meta", "data", "videos"):
        prefix = "episodes/" if group == "meta" else "" if group == "data" else "camera/"
        values = [GenericVariant.from_arrow_struct(row[group]).to_python() for row in episodes]
        assert all(value[prefix + "file_index"] < chunks_size for value in values
                   if prefix + "file_index" in value)
    for n, row in enumerate(episodes[2:]):
        origin = GenericVariant.from_arrow_struct(row["meta"]).to_python()["pypaimon/source"]
        assert origin["path"] == sources[n // 2]
        assert origin["meta"]["episodes/chunk_index"] == origin["meta"]["episodes/file_index"] == 0
        assert origin["data"]["chunk_index"] == origin["data"]["file_index"] == 0
    info = json.loads(_rows(conn, "datasets")["info"][0].as_py())
    assert info["total_videos"] == 3
    assert info["total_chunks"] == (3 if chunks_size == 1 else 2)


def test_appended_videos_remain_readable_without_original_sources(tmp_path):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    import shutil

    conn, sources = _group(tmp_path, video=True)
    target = _rows(conn, "datasets")["id"][0].as_py()
    incoming = source(tmp_path / "incoming", video=True, value=90)
    conn.append_to_lerobot("robot", incoming, dataset_id=target)
    for uri in sources + [incoming]:
        shutil.rmtree(Path(uri[7:]))
    dataset = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        samples = dataset.reader.get_items([0, 5, 10])
        assert all(sample["camera"].shape == (3, 16, 16) for sample in samples)
        assert samples[1]["camera"].float().mean() > samples[2]["camera"].float().mean()
        assert samples[2]["camera"].float().mean() > samples[0]["camera"].float().mean()
    finally:
        dataset.close()


@pytest.mark.parametrize("failure", ["episodes", "dataset", "response"])
def test_append_episodes_recovers_using_published_dataset_counts(tmp_path, failure):
    conn, sources = _group(tmp_path)
    before = _rows(conn, "datasets").to_pylist()
    target = before[0]["id"]
    commit, overwrite = aggregate._commit_messages, metadata._overwrite_arrow
    calls = 0

    def fail_commit(owner, messages):
        nonlocal calls
        calls += 1
        if failure == "episodes" and calls == 2:
            raise RuntimeError("injected failure")
        return commit(owner, messages)

    def fail_overwrite(table, data, **kwargs):
        if failure == "response":
            overwrite(table, data, **kwargs)
        raise RuntimeError("injected failure")

    with patch.object(aggregate, "_commit_messages", side_effect=fail_commit), \
            patch.object(metadata, "_overwrite_arrow", side_effect=fail_overwrite):
        with pytest.raises(RuntimeError, match="injected failure"):
            conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    with pytest.raises(RuntimeError, match="uncertain outcome"):
        conn.recover_lerobot_append("robot")
    with pytest.raises(RuntimeError, match="append is pending"):
        conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    conn.recover_lerobot_append("robot", commits_resolved=True)
    expected = 19 if failure == "response" else 12
    assert _rows(conn, "frames").num_rows == expected
    assert _rows(conn, "episodes").num_rows == (6 if failure == "response" else 4)
    assert _rows(conn, "datasets").num_rows == 2
    assert conn.recover_lerobot_append("robot") == []
    info = json.loads(_rows(conn, "datasets")["info"][0].as_py())
    assert (info["total_frames"], info["total_episodes"]) == (
        (12, 4) if failure == "response" else (5, 2))
    if failure != "response":
        assert _rows(conn, "datasets").to_pylist() == before
        conn.append_to_lerobot("robot", sources[1], dataset_id=target)
        assert _rows(conn, "frames").num_rows == 19


@pytest.mark.parametrize("change", ["id", "fps", "feature", "name", "split"])
def test_append_episode_rejects_invalid_target_without_writing(tmp_path, change):
    conn, sources = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    before = {name: _rows(conn, name).to_pylist() for name in ("frames", "episodes", "datasets")}
    options = {"dataset_id": target}
    if change == "id":
        options["dataset_id"] = "unknown"
    elif change == "name":
        options["dataset_name"] = "renamed"
    else:
        path = Path(sources[1][7:]) / "meta/info.json"
        info = json.loads(path.read_text())
        if change == "fps":
            info["fps"] = 20
        elif change == "split":
            info["splits"] = {"train": "0:1", "test": "1:2"}
        else:
            info["features"]["action"]["names"] = ["other", "labels"]
        path.write_text(json.dumps(info))
    with pytest.raises(ValueError):
        conn.append_to_lerobot("robot", sources[1], **options)
    for name, rows in before.items():
        assert _rows(conn, name).to_pylist() == rows


def test_repeated_episode_append_then_new_dataset_append(tmp_path):
    conn, sources = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    for _ in range(2):
        conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    conn.load_from_lerobot("robot", sources[0], append=True)
    datasets = _rows(conn, "datasets").to_pylist()
    assert len(datasets) == 3
    assert json.loads(datasets[0]["info"])["total_frames"] == 19
    frames = _rows(conn, "frames").to_pylist()
    assert [row["index"] for row in frames if row["dataset_id"] == target] == list(range(19))
    assert _rows(conn, "episodes").num_rows == 10


def test_episode_append_preserves_and_extends_dataset_text(tmp_path):
    sources = [source(tmp_path / name) for name in ("a", "b", "incoming")]
    for index, uri in enumerate(sources):
        (Path(uri[7:]) / ("note%d.json" % index)).write_text('{"source": %d}\n' % index)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[:2], extra_dataset_fields={"notes": "note*.json"})
    before = _rows(conn, "datasets").to_pylist()
    target = before[0]["id"]
    conn.append_to_lerobot("robot", sources[2], dataset_id=target,
                           extra_dataset_fields={"notes": "note*.json"})
    after = _rows(conn, "datasets").to_pylist()
    assert dict(after[0]["notes"]) == {"note0": '{"source": 0}\n', "note2": '{"source": 2}\n'}
    assert after[1]["notes"] == before[1]["notes"]


@pytest.mark.parametrize("global_stats", [True, False])
def test_episode_append_preserves_unlabelled_subtasks(tmp_path, global_stats):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name) for name in ("a", "incoming")]
    for uri in sources:
        path = Path(uri[7:]) / "data/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        table = table.set_column(table.schema.get_field_index("subtask_index"), "subtask_index",
                                 pa.nulls(table.num_rows, type=pa.int64()))
        pq.write_table(table, path)
        if not global_stats:
            (Path(uri[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    batches = episode_append._batches
    frame_id = conn.get_table("robot_frames").raw_table.identifier

    def reject_subtask_scan(table, dataset_id, columns):
        if table.identifier == frame_id:
            assert "subtask_index" not in columns
        return batches(table, dataset_id, columns)

    with patch.object(episode_append, "_batches", reject_subtask_scan):
        conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    assert _rows(conn, "frames")["subtask_index"].null_count == 10
    stats = _rows(conn, "datasets")["stats"][0].as_py()
    assert stats is None if not global_stats else "subtask_index" not in json.loads(stats)


@pytest.mark.parametrize("missing_summary", [False, True])
def test_episode_append_skips_empty_vocabularies_in_heterogeneous_group(tmp_path, missing_summary):
    from pypaimon.multimodal.lerobot.aggregate import _READ_CONTROL_STATS_COLUMN
    from pypaimon.multimodal.table import _target_schema

    sources = [source(tmp_path / name) for name in ("labelled", "unlabelled")]
    root = Path(sources[1][7:])
    (root / "meta/subtasks.parquet").unlink()
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    del info["features"]["subtask_index"]
    path.write_text(json.dumps(info))
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    del stats["subtask_index"]
    path.write_text(json.dumps(stats))
    path = root / "data/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).drop(["subtask_index"]), path)
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.drop([name for name in episodes.column_names
                                 if name.startswith("stats/subtask_index/")]), path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources)
    rows = _rows(conn, "datasets").to_pylist()
    assert rows[1]["subtasks"] is None
    if missing_summary:
        rows[1][_READ_CONTROL_STATS_COLUMN] = None
        table = conn.get_table("robot_datasets").raw_table
        metadata._overwrite_arrow(table, pa.Table.from_pylist(rows, schema=_target_schema(table)))
    batches = episode_append._batches
    frame_id = conn.get_table("robot_frames").raw_table.identifier
    scans = []

    def reject_subtask_scan(table, dataset_id, columns):
        if table.identifier == frame_id:
            assert "subtask_index" not in columns
            scans.append((dataset_id, tuple(columns)))
        return batches(table, dataset_id, columns)

    for ordinal in range(2):
        scans.clear()
        with patch.object(episode_append, "_batches", reject_subtask_scan):
            conn.append_to_lerobot("robot", sources[0], dataset_id=rows[0]["id"])
        assert scans == ([(rows[1]["id"], ("index", "episode_index", "task_index"))]
                         if missing_summary and ordinal == 0 else [])
        frames = _rows(conn, "frames")
        assert frames["subtask_index"].null_count == 5
        labelled = frames.filter(pa.compute.equal(frames["dataset_id"], rows[0]["id"]))
        assert labelled["subtask_index"].to_pylist() == [0, 1, 0, 1, 0] * (ordinal + 2)
        datasets = _rows(conn, "datasets").to_pylist()
        assert "subtask_index" not in json.loads(datasets[1][_READ_CONTROL_STATS_COLUMN])
        summary = json.loads(datasets[0][_READ_CONTROL_STATS_COLUMN])["subtask_index"]
        np.testing.assert_allclose(summary["mean"], [0.4])
        assert summary["count"] == [5 * (ordinal + 2)]


def test_episode_append_rebuilds_missing_control_summaries(tmp_path):
    from pypaimon.multimodal.lerobot.aggregate import _READ_CONTROL_STATS_COLUMN
    from pypaimon.multimodal.table import _target_schema

    conn, sources = _group(tmp_path)
    rows = _rows(conn, "datasets").to_pylist()
    for row in rows:
        row[_READ_CONTROL_STATS_COLUMN] = None
    table = conn.get_table("robot_datasets").raw_table
    metadata._overwrite_arrow(table, pa.Table.from_pylist(rows, schema=_target_schema(table)))
    conn.append_to_lerobot("robot", sources[1], dataset_id=rows[0]["id"])
    for row in _rows(conn, "datasets").to_pylist():
        stats = json.loads(row[_READ_CONTROL_STATS_COLUMN])
        assert set(stats) == set(_CONTROLS) | ({"local"} if row["id"] == rows[0]["id"] else set())
        if "local" in stats:
            assert stats["local"] == {name: json.loads(row["stats"])[name] for name in _CONTROLS}


def test_episode_append_keeps_quantiles_when_task_ids_are_reordered(tmp_path):
    conn, _ = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    incoming = source(tmp_path / "incoming", tasks=("place", "pick"), frames=9)
    root = Path(incoming[7:])
    frame_path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(frame_path)
    labels = np.asarray([0, 0, 0, 1, 1, 1, 0, 0, 0])
    frames = frames.set_column(frames.schema.get_field_index("task_index"), "task_index", pa.array(labels))
    pq.write_table(frames, frame_path)
    episode_path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path).to_pylist()
    for row in episodes:
        row["tasks"] = ["place", "pick", "place"]
        values = labels[row["dataset_from_index"]:row["dataset_to_index"]]
        for key in ("q01", "q10", "q50", "q90", "q99"):
            row["stats/task_index/" + key] = [float(np.quantile(values, int(key[1:]) / 100))]
    pq.write_table(pa.Table.from_pylist(episodes), episode_path)
    conn.append_to_lerobot("robot", incoming, dataset_id=target, batch_size=2)
    for row in _rows(conn, "episodes").to_pylist():
        if row["dataset_id"] != target or row["episode_index"] < 2:
            continue
        assert row["tasks"] == ["place", "pick", "place"]
        original = episodes[row["episode_index"] - 2]
        values = 1 - labels[original["dataset_from_index"]:original["dataset_to_index"]]
        stats = GenericVariant.from_arrow_struct(row["stats"]).to_python()["task_index"]
        for key in ("q01", "q10", "q50", "q90", "q99"):
            np.testing.assert_allclose(stats[key], [np.quantile(values, int(key[1:]) / 100)])


@pytest.mark.parametrize("via_function", [False, True])
def test_load_and_append_select_dataset_or_episode(tmp_path, via_function):
    from functools import partial
    from pypaimon.multimodal.lerobot import append_to_lerobot, load_from_lerobot

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    load = partial(load_from_lerobot, conn) if via_function else conn.load_from_lerobot
    append = partial(append_to_lerobot, conn) if via_function else conn.append_to_lerobot
    incoming = source(tmp_path / "input")
    load("robot", incoming)
    first_id = _rows(conn, "datasets")["id"][0].as_py()
    load("robot", incoming, append=True, dataset_name="second")
    ids = _rows(conn, "datasets")["id"].to_pylist()
    assert len(ids) == 2 and len(set(ids)) == 2
    assert ids[0] == first_id
    append("robot", incoming, dataset_id=first_id)
    assert _rows(conn, "datasets")["id"].to_pylist() == ids
    assert json.loads(_rows(conn, "datasets")["info"][0].as_py())["total_frames"] == 10
    append("robot", incoming, dataset_name="third")
    assert _rows(conn, "datasets").num_rows == 3
    before = _rows(conn, "frames").to_pylist()
    with pytest.raises(TypeError, match="dataset_id"):
        load("robot", incoming, append=True, dataset_id=first_id)
    assert _rows(conn, "frames").to_pylist() == before


@pytest.mark.parametrize("via_function", [False, True])
@pytest.mark.parametrize("dataset_id", ["", 7])
def test_append_rejects_invalid_identity_before_creating_tables(tmp_path, via_function, dataset_id):
    from pypaimon.multimodal.lerobot import append_to_lerobot

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="dataset_id"):
        if via_function:
            append_to_lerobot(conn, "robot", "unused", dataset_id=dataset_id)
        else:
            conn.append_to_lerobot("robot", "unused", dataset_id=dataset_id)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("cached", ["complete", "missing", "no_stats"])
def test_small_appends_reuse_dataset_local_control_stats(tmp_path, cached):
    from pypaimon.multimodal.lerobot.aggregate import _READ_CONTROL_STATS_COLUMN
    from pypaimon.multimodal.table import _target_schema

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "a"), source(tmp_path / "b", frames=300, tasks=("place", "pick")),
               source(tmp_path / "incoming", tasks=("place", "pick"))]
    if cached == "no_stats":
        for uri in sources:
            (Path(uri[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("robot", sources[:2])
    rows = _rows(conn, "datasets").to_pylist()
    target = rows[1]["id"]
    if cached == "missing":
        stats = json.loads(rows[1]["stats"])
        del stats["task_index"]
        rows[1]["stats"] = json.dumps(stats)
        table = conn.get_table("robot_datasets").raw_table
        metadata._overwrite_arrow(table, pa.Table.from_pylist(rows, schema=_target_schema(table)))
    original = episode_append._batches
    scanned = []

    @contextmanager
    def observed(table, dataset_id, columns):
        with original(table, dataset_id, columns) as batches:
            def counted():
                for batch in batches:
                    if table.identifier == conn.get_table("robot_frames").raw_table.identifier:
                        scanned.append((batch.num_rows, tuple(columns)))
                    yield batch
            yield counted()

    for ordinal in range(3):
        if cached == "missing" and ordinal == 1:
            rows = _rows(conn, "datasets").to_pylist()
            controls = json.loads(rows[1][_READ_CONTROL_STATS_COLUMN])
            del controls["local"]["task_index"]
            rows[1][_READ_CONTROL_STATS_COLUMN] = json.dumps(controls)
            table = conn.get_table("robot_datasets").raw_table
            metadata._overwrite_arrow(table, pa.Table.from_pylist(rows, schema=_target_schema(table)))
        scanned.clear()
        with patch.object(episode_append, "_batches", observed):
            conn.append_to_lerobot("robot", sources[2], dataset_id=target, batch_size=2)
        expected = (300 if cached != "no_stats" and ordinal == 0 else
                    305 if cached == "missing" and ordinal == 1 else 0)
        assert sum(count for count, _ in scanned) == expected
        if expected:
            assert all(columns == ("task_index",) for _, columns in scanned)
        row = _rows(conn, "datasets").to_pylist()[1]
        info = json.loads(row["info"])
        assert info["total_frames"] == 305 + ordinal * 5
        frames = [frame for frame in _rows(conn, "frames").to_pylist() if frame["dataset_id"] == target]
        values = np.asarray([frame["task_index"] for frame in frames])
        if row["stats"] is not None:
            local = json.loads(row["stats"])["task_index"]
            np.testing.assert_allclose(local["mean"], [values.mean()])
            np.testing.assert_allclose(local["std"], [values.std()])
        training = json.loads(row[_READ_CONTROL_STATS_COLUMN])["task_index"]
        np.testing.assert_allclose(training["mean"], [(1 - values).mean()])


@pytest.mark.parametrize("sources_count", [1, 2])
def test_episode_append_ignores_stale_source_stats_with_matching_count(tmp_path, sources_count):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "a"), source(tmp_path / "b", tasks=("place", "pick"))]
    target_source = sources[sources_count - 1]
    path = Path(target_source[7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["task_index"]["mean"] = [0.5]
    path.write_text(json.dumps(stats))
    conn.load_from_lerobot("robot", sources[:sources_count])
    target = _rows(conn, "datasets").to_pylist()[-1]
    assert json.loads(target["stats"])["task_index"]["count"] == [5]
    conn.append_to_lerobot("robot", target_source, dataset_id=target["id"])
    row = _rows(conn, "datasets").to_pylist()[-1]
    frames = [frame for frame in _rows(conn, "frames").to_pylist()
              if frame["dataset_id"] == target["id"]]
    values = np.asarray([frame["task_index"] for frame in frames])
    np.testing.assert_allclose(values.mean(), 0.6)
    result = json.loads(row["stats"])["task_index"]
    np.testing.assert_allclose(result["mean"], [values.mean()])
    np.testing.assert_allclose(result["std"], [values.std()])


@pytest.mark.parametrize("global_stats", [False, True])
def test_episode_append_preserves_empty_subtask_vocabulary(tmp_path, global_stats):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    sources = [source(tmp_path / name) for name in ("old", "incoming")]
    for uri in sources:
        root = Path(uri[7:])
        path = root / "meta/info.json"
        info = json.loads(path.read_text())
        info["total_subtasks"] = 0
        path.write_text(json.dumps(info))
        path = root / "meta/subtasks.parquet"
        pq.write_table(pq.read_table(path).slice(0, 0), path)
        path = root / "data/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        table = table.set_column(table.schema.get_field_index("subtask_index"), "subtask_index",
                                 pa.nulls(table.num_rows, type=pa.int64()))
        pq.write_table(table, path)
        path = root / "meta/episodes/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        pq.write_table(table.drop([n for n in table.column_names if n.startswith("stats/subtask_index/")]), path)
        path = root / "meta/stats.json"
        if global_stats:
            stats = json.loads(path.read_text())
            stats.pop("subtask_index")
            path.write_text(json.dumps(stats))
        else:
            path.unlink()
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    for length in (5, 10, 15):
        if length > 5:
            conn.append_to_lerobot("robot", sources[1], dataset_id=target)
        row = _rows(conn, "datasets").to_pylist()[0]
        assert row["subtasks"] == []
        assert json.loads(row["info"])["total_subtasks"] == 0
        dataset = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
        try:
            assert len(dataset) == length
            assert len(dataset.reader.get_items([0, length - 1])) == 2
        finally:
            dataset.close()


@pytest.mark.parametrize("normalize", [False, True])
def test_episode_append_preserves_normalization_quantiles(tmp_path, normalize):
    lerobot = pytest.importorskip("lerobot")
    from packaging.version import Version
    from lerobot.datasets.compute_stats import aggregate_feature_stats
    if normalize:
        normalizer_module = pytest.importorskip("lerobot.processor.normalize_processor")
        from lerobot.configs.types import FeatureType, NormalizationMode, PolicyFeature
        import torch

    sources = [source(tmp_path / str(n), frames=count) for n, count in enumerate((5, 7, 9))]
    parts = []
    for uri in sources:
        root = Path(uri[7:])
        path = root / "meta/stats.json"
        stats = json.loads(path.read_text())
        frames = pq.read_table(root / "data/chunk-000/file-000.parquet")
        for name in ("action", "observation.state"):
            for key in ("q01", "q10", "q50", "q90", "q99"):
                stats[name][key] = np.quantile(frames[name].to_pylist(), int(key[1:]) / 100, axis=0).tolist()
        path.write_text(json.dumps(stats))
        parts.append(stats)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    for n, uri in enumerate(sources[1:], 2):
        conn.append_to_lerobot("robot", uri, dataset_id=target)
        dataset = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
        try:
            stored = json.loads(_rows(conn, "datasets")["stats"][0].as_py())
            for name in ("action", "observation.state"):
                expected = aggregate_feature_stats([
                    {k: np.asarray(v) for k, v in part[name].items()} for part in parts[:n]])
                for key in ("q01", "q10", "q50", "q90", "q99"):
                    reduction = np.min if int(key[1:]) <= 50 else np.max
                    bound = reduction([part[name][key] for part in parts[:n]], axis=0)
                    if Version(lerobot.__version__) >= Version("0.7.0"):
                        np.testing.assert_allclose(bound, expected[key])
                    np.testing.assert_allclose(stored[name][key], bound)
                    np.testing.assert_allclose(dataset.meta.stats[name][key], bound)
            if normalize:
                normalizer = normalizer_module.NormalizerProcessorStep.from_lerobot_dataset(
                    dataset, features={"action": PolicyFeature(type=FeatureType.ACTION, shape=(2,))},
                    norm_map={FeatureType.ACTION: NormalizationMode.QUANTILES})
                value = normalizer._normalize_action(torch.zeros(2), inverse=False)
                stats = dataset.meta.stats["action"]
                expected = -2 * stats["q01"] / (stats["q99"] - stats["q01"]) - 1
                np.testing.assert_allclose(value.numpy(), expected, rtol=1e-6)
        finally:
            dataset.close()


@pytest.mark.parametrize("missing", [(None, None), (None, 0), (0, None)])
def test_episode_append_preserves_missing_file_coordinates(tmp_path, missing):
    sources = [source(tmp_path / name) for name in ("old", "incoming")]
    for uri in sources:
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        for name, value in zip(("chunk_index", "file_index"), missing):
            table = table.append_column("meta/episodes/" + name, pa.array([0, value], type=pa.int64()))
        pq.write_table(table, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    for _ in range(2):
        conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    rows = _rows(conn, "episodes").to_pylist()
    values = [GenericVariant.from_arrow_struct(row["meta"]).to_python() for row in rows]
    assert [(row["episodes/chunk_index"], row["episodes/file_index"]) for row in values] == [
        (0, 0), missing, (1, 0), missing, (2, 0), missing]


@pytest.mark.parametrize("value", [2**62, -(2**62), 2**64 - 1])
def test_episode_append_quantile_bounds_do_not_overflow(tmp_path, value):
    sources = [source(tmp_path / name, frames=count) for name, count in (("old", 5), ("incoming", 7))]
    for uri in sources:
        path = Path(uri[7:]) / "meta/stats.json"
        stats = json.loads(path.read_text())
        for key in ("q01", "q10", "q50", "q90", "q99"):
            stats["action"][key] = [value, value]
        path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    stats = json.loads(_rows(conn, "datasets")["stats"][0].as_py())["action"]
    assert stats["count"] == [12]
    for key in ("q01", "q10", "q50", "q90", "q99"):
        np.testing.assert_allclose(stats[key], [float(value)] * 2)


@pytest.mark.parametrize("conflict", [0, 1])
def test_episode_append_rejects_source_provenance_collision_before_writing(tmp_path, conflict):
    sources = [source(tmp_path / name) for name in ("old", "incoming0", "incoming1")]
    for uri in (sources[0], sources[conflict + 1]):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        table = pq.read_table(path).append_column("meta/pypaimon/source", pa.array(["vendor", "vendor"]))
        pq.write_table(table, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    before = {kind: _rows(conn, kind).to_pylist() for kind in ("frames", "episodes", "datasets")}
    assert all(GenericVariant.from_arrow_struct(row["meta"]).to_python()["pypaimon/source"] == "vendor"
               for row in before["episodes"])
    with patch.object(aggregate, "_prepare_dataset", wraps=aggregate._prepare_dataset) as prepare:
        with pytest.raises(ValueError, match="reserved.*meta/pypaimon/source"):
            conn.append_to_lerobot("robot", sources[1:], dataset_id=before["datasets"][0]["id"])
        prepare.assert_not_called()
    for kind, rows in before.items():
        assert _rows(conn, kind).to_pylist() == rows


def test_episode_append_preserves_large_variant_integers(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name) for name in ("old", "incoming")]
    path = Path(sources[1][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    table = pq.read_table(path).append_column("data/vendor_id", pa.array([2**64 - 1, 2**64 - 2], pa.uint64()))
    table = table.append_column("stats/vendor/min", pa.array([[2**64 - 1], [2**64 - 2]], pa.list_(pa.uint64())))
    pq.write_table(table, path)
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    for n, row in enumerate(_rows(conn, "episodes").to_pylist()[2:]):
        data = GenericVariant.from_arrow_struct(row["data"]).to_python()
        stats = GenericVariant.from_arrow_struct(row["stats"]).to_python()
        assert data["vendor_id"] == stats["vendor"]["min"][0] == 2**64 - 1 - n


@pytest.mark.parametrize("key", ["info", "video_info"])
def test_episode_append_normalizes_video_metadata(tmp_path, key):
    sources = [source(tmp_path / name, video=True) for name in ("old", "incoming")]
    for n, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/info.json"
        info = json.loads(path.read_text())
        info["features"]["camera"][key] = {"video.fps": 10} if n == 0 else "producer"
        path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    info = json.loads(_rows(conn, "datasets")["info"][0].as_py())
    assert info["features"]["camera"][key] == {}
    assert _rows(conn, "frames").num_rows == 10


def test_episode_append_preserves_source_file_locations(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name, video=True) for name in ("old", "incoming")]
    path = Path(sources[1][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    original = pq.read_table(path).append_column("meta/source", pa.array(["vendor", "vendor"]))
    pq.write_table(original, path)
    conn.load_from_lerobot("robot", sources[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    root = Path(sources[1][7:])
    for n, row in enumerate(_rows(conn, "episodes").to_pylist()[2:]):
        meta = GenericVariant.from_arrow_struct(row["meta"]).to_python()
        origin = meta["pypaimon/source"]
        assert meta["source"] == origin["meta"]["source"] == "vendor"
        assert origin["path"] == root.as_uri()
        assert origin["episode_index"] == n
        assert origin["data"]["chunk_index"] == origin["data"]["file_index"] == 0
        info = json.loads((root / "meta/info.json").read_text())
        assert origin["data_path"] == info["data_path"]
        assert (root / origin["data_path"].format(**origin["data"])).is_file()
        video = origin["videos"]
        assert video["camera/chunk_index"] == video["camera/file_index"] == 0
        video_path = origin["video_path"].format(
            video_key="camera", chunk_index=video["camera/chunk_index"], file_index=video["camera/file_index"])
        assert (root / video_path).is_file()


@pytest.mark.parametrize("failure", ["feature", "quantile"])
def test_episode_append_rejects_incomplete_statistics_before_writing(tmp_path, failure):
    conn, sources = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    path = Path(sources[1][7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    if failure == "feature":
        del stats["observation.state"]
    else:
        stats["action"].pop("q50")
    path.write_text(json.dumps(stats))
    before = {name: conn.get_table("robot_" + name).raw_table.snapshot_manager().get_latest_snapshot().id
              for name in ("frames", "episodes", "datasets")}
    with patch.object(aggregate, "_prepare_dataset", side_effect=AssertionError("must not write")):
        with pytest.raises(ValueError, match="statistics|quantile"):
            conn.append_to_lerobot("robot", sources[1], dataset_id=target)
    for name, snapshot in before.items():
        assert conn.get_table("robot_" + name).raw_table.snapshot_manager().get_latest_snapshot().id == snapshot


def test_episode_append_aggregates_custom_quantiles(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    inputs = [source(tmp_path / name) for name in ("a", "b")]
    for uri, offset in zip(inputs, (0, 10)):
        path = Path(uri[7:]) / "meta/stats.json"
        stats = json.loads(path.read_text())
        stats["action"].update(q25=[1. + offset, 2.], q75=[3. + offset, 4.])
        path.write_text(json.dumps(stats))
    conn.load_from_lerobot("robot", inputs[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    stats = json.loads(_rows(conn, "datasets")["stats"][0].as_py())["action"]
    assert stats["q25"] == [1., 2.]
    assert stats["q75"] == [13., 4.]


def test_episode_append_validates_episode_range_capacity(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "input", frames=70)
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    for name in ("dataset_from_index", "dataset_to_index"):
        data = data.set_column(data.schema.get_field_index(name), pa.field(name, pa.int8()),
                               data[name].cast(pa.int8()))
    pq.write_table(data, path)
    conn.load_from_lerobot("robot", uri)
    target = _rows(conn, "datasets")["id"][0].as_py()
    with patch.object(aggregate, "_prepare_dataset", side_effect=AssertionError("must not write")):
        with pytest.raises(ValueError, match="exceeds the stored"):
            conn.append_to_lerobot("robot", uri, dataset_id=target)
    assert _rows(conn, "frames").num_rows == 70


def test_episode_append_provenance_is_parquet_compatible(tmp_path):
    conn, inputs = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    origins = []
    for value in _rows(conn, "episodes")["meta"].to_pylist():
        meta = GenericVariant.from_arrow_struct(value).to_python()
        if "pypaimon/source" in meta:
            origin = meta["pypaimon/source"]
            assert "videos" not in origin
            assert all(origin.get(name) != {} for name in ("meta", "data", "videos"))
            origins.append({"meta/pypaimon/source": origin})
    data = pa.Table.from_pylist(origins)
    pq.write_table(data, tmp_path / "exported-episodes.parquet")
    assert pq.read_table(tmp_path / "exported-episodes.parquet").to_pylist() == origins


@pytest.mark.parametrize("component", ["frames", "datasets"])
def test_uncertain_append_blocks_retry_until_late_commit_is_resolved(tmp_path, component):
    conn, inputs = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    original_commit, overwrite = aggregate._commit_messages, metadata._overwrite_arrow
    delayed = []

    def timeout_frames(owner, messages):
        if not delayed:
            delayed.extend(messages)
            raise TimeoutError("commit still running")
        return original_commit(owner, messages)

    def timeout_datasets(table, data, **kwargs):
        delayed.append((table, data, kwargs))
        raise TimeoutError("commit still running")

    injection = (patch.object(aggregate, "_commit_messages", side_effect=timeout_frames)
                 if component == "frames" else
                 patch.object(metadata, "_overwrite_arrow", side_effect=timeout_datasets))
    with injection, pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    with pytest.raises(RuntimeError, match="pending"):
        conn.append_to_lerobot("robot", inputs[0], dataset_id=target)
    with pytest.raises(RuntimeError, match="uncertain outcome"):
        conn.recover_lerobot_append("robot")
    if component == "frames":
        owner = conn.get_table("robot_frames").raw_table.new_batch_write_builder().new_commit()
        try:
            original_commit(owner, delayed)
        finally:
            owner.close()
    else:
        table, data, kwargs = delayed[0]
        overwrite(table, data, **kwargs)
        published = conn.get_table("robot_datasets").raw_table.snapshot_manager().get_latest_snapshot()
        snapshots = json.loads(published.properties[aggregate._APPEND_SNAPSHOTS])
    conn.recover_lerobot_append("robot", commits_resolved=True)
    assert _rows(conn, "frames").num_rows == (12 if component == "frames" else 19)
    assert _rows(conn, "episodes").num_rows == (4 if component == "frames" else 6)
    if component == "datasets":
        for name in ("frames", "episodes"):
            latest = conn.get_table("robot_" + name).raw_table.snapshot_manager().get_latest_snapshot()
            assert latest.id == snapshots[name]
    conn.append_to_lerobot("robot", inputs[0], dataset_id=target)


@pytest.mark.parametrize("component", ["datasets", "frames", "episodes"])
@pytest.mark.parametrize("after_create", [False, True])
def test_partial_append_pins_are_recoverable(tmp_path, component, after_create):
    conn, inputs = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    create = conn.catalog.create_tag

    def fail(identifier, name, *args, **kwargs):
        if name == aggregate._pending_tag(component) and identifier.get_table_name().endswith("_" + component):
            if after_create:
                create(identifier, name, *args, **kwargs)
            raise TimeoutError("pin response lost")
        return create(identifier, name, *args, **kwargs)

    if after_create:
        # A matching tag read-back resolves a lost create response.
        with patch.object(conn.catalog, "create_tag", side_effect=fail):
            conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
        assert _rows(conn, "frames").num_rows == 19
        assert conn.recover_lerobot_append("robot") == []
        return
    with patch.object(conn.catalog, "create_tag", side_effect=fail), \
            patch.object(aggregate, "_prepare_dataset", side_effect=AssertionError("must not write")), \
            pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    conn.recover_lerobot_append("robot", commits_resolved=True)
    assert _rows(conn, "frames").num_rows == 12
    conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    assert _rows(conn, "frames").num_rows == 19


def test_episode_append_checks_actual_narrow_starts(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "input", frames=70)
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    name = "dataset_from_index"
    data = data.set_column(data.schema.get_field_index(name), pa.field(name, pa.int8()),
                           data[name].cast(pa.int8()))
    pq.write_table(data, path)
    conn.load_from_lerobot("robot", uri)
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", uri, dataset_id=target)
    starts = _rows(conn, "episodes")[name].to_pylist()
    assert starts == [0, 35, 70, 105]
    assert _rows(conn, "frames").num_rows == 140


def test_published_append_recovery_preserves_fast_index(tmp_path):
    conn, inputs = _group(tmp_path)
    target = _rows(conn, "datasets")["id"][0].as_py()
    overwrite = metadata._overwrite_arrow

    def lose_response(*args, **kwargs):
        overwrite(*args, **kwargs)
        raise TimeoutError("publication response lost")

    def fast_rows():
        table = conn.get_table("robot_frames").raw_table.copy({"scalar-index.search-mode": "fast"})
        builder = table.new_read_builder()
        builder.with_filter(builder.new_predicate_builder().equal("dataset_id", target))
        builder.with_projection(["index"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits())["index"].to_pylist()

    with patch.object(metadata, "_overwrite_arrow", side_effect=lose_response), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    assert sorted(fast_rows()) == list(range(12))
    before = conn.get_table("robot_frames").raw_table.snapshot_manager().get_latest_snapshot().id
    conn.recover_lerobot_append("robot", commits_resolved=True)
    assert conn.get_table("robot_frames").raw_table.snapshot_manager().get_latest_snapshot().id == before
    assert sorted(fast_rows()) == list(range(12))


@pytest.mark.parametrize("failure", [None, "frames", "datasets"])
def test_jdbc_episode_append_and_recovery(tmp_path, failure):
    conn = pm.connect(options={"metastore": "jdbc", "warehouse": str(tmp_path / "warehouse"),
                               "uri": "jdbc:sqlite:" + str(tmp_path / "catalog.db"),
                               "catalog-key": "lerobot-test"})
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    target = _rows(conn, "datasets")["id"][0].as_py()
    incoming = source(tmp_path / "incoming", frames=7)
    overwrite = metadata._overwrite_arrow

    def lose_response(*args, **kwargs):
        if failure == "datasets":
            overwrite(*args, **kwargs)
        raise TimeoutError("publication failed")

    if failure:
        with patch.object(metadata, "_overwrite_arrow", side_effect=lose_response), pytest.raises(TimeoutError):
            conn.append_to_lerobot("robot", incoming, dataset_id=target)
        conn.recover_lerobot_append("robot", commits_resolved=True)
        assert _rows(conn, "frames").num_rows == (12 if failure == "datasets" else 5)
    else:
        conn.append_to_lerobot("robot", incoming, dataset_id=target)
    assert conn.recover_lerobot_append("robot") == []
    for component in ("frames", "episodes", "datasets"):
        assert aggregate._pending_tag(component) not in conn.get_table("robot_" + component).raw_table.list_tags()
    conn.append_to_lerobot("robot", incoming, dataset_id=target)


@pytest.mark.parametrize("tag", [aggregate._LEGACY_APPEND_TAG, aggregate._APPEND_TAG])
def test_public_lerobot_tags_reject_reserved_names(tmp_path, tag):
    conn, inputs = _group(tmp_path)
    with pytest.raises(ValueError, match="reserved"):
        conn.create_lerobot_tag("robot", tag)
    with pytest.raises(ValueError, match="reserved"):
        conn.load_from_lerobot("new_robot", inputs[0], tag_name=tag)
    target = _rows(conn, "datasets")["id"][0].as_py()
    with pytest.raises(ValueError, match="reserved"):
        conn.append_to_lerobot("robot", inputs[1], dataset_id=target, tag_name=tag)


@pytest.mark.parametrize("tag", [aggregate._LEGACY_APPEND_TAG, aggregate._APPEND_TAG,
                                 aggregate._DATASET_APPEND_TAG, aggregate._PUBLISHED_TAG])
def test_recovery_preserves_legacy_user_tag(tmp_path, tag):
    conn, inputs = _group(tmp_path)
    snapshots = {}
    for component in ("frames", "episodes", "datasets"):
        table = conn.get_table("robot_" + component).raw_table
        snapshots[component] = table.snapshot_manager().get_latest_snapshot().id
        table.create_tag(tag, snapshot_id=snapshots[component])
    target = _rows(conn, "datasets")["id"][0].as_py()
    with pytest.raises(RuntimeError, match="unknown ownership"):
        conn.append_to_lerobot("robot", inputs[1])
    with pytest.raises(RuntimeError, match="unknown ownership"):
        conn.append_to_lerobot("robot", inputs[1], dataset_id=target)
    with pytest.raises(RuntimeError, match="unknown ownership"):
        conn.recover_lerobot_append("robot", commits_resolved=True)
    for component, snapshot in snapshots.items():
        table = conn.get_table("robot_" + component).raw_table
        assert table.tag_manager().get(tag).id == snapshot
        assert table.snapshot_manager().get_latest_snapshot().id == snapshot


@pytest.mark.parametrize("published", [False, True])
@pytest.mark.parametrize("catalog", ["filesystem", "jdbc", "rest"])
def test_append_recovers_expired_snapshots_from_tags(tmp_path, published, catalog, request):
    options = {"warehouse": str(tmp_path / "warehouse")}
    if catalog == "jdbc":
        options.update(metastore="jdbc", uri="jdbc:sqlite:" + str(tmp_path / "catalog.db"),
                       **{"catalog-key": "expiry-test"})
    if catalog == "rest":
        from pypaimon.multimodal.connection import MultimodalConnection
        conn = MultimodalConnection(request.getfixturevalue("native_rest_catalog"))
    else:
        conn = pm.connect(options=options)
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    target = _rows(conn, "datasets")["id"][0].as_py()
    overwrite = metadata._overwrite_arrow

    def fail(*args, **kwargs):
        if published:
            overwrite(*args, **kwargs)
        raise TimeoutError("publication interrupted")

    incoming = source(tmp_path / "incoming", frames=7)
    with patch.object(metadata, "_overwrite_arrow", side_effect=fail), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming, dataset_id=target)
    tag = aggregate._PUBLISHED_TAG if published else aggregate._APPEND_TAG
    targets = {}
    for name in ("frames", "episodes"):
        table = conn.get_table("robot_" + name).raw_table
        targets[name] = metadata._tag_snapshot_id(conn.catalog, table.identifier, tag)
        if published:
            # Model later metadata snapshots before expiry of the publication snapshot.
            metadata._append_arrow(table, pa.Table.from_batches([], schema=episode_append._target_schema(table)),
                                   allow_empty=True)
        manager = table.snapshot_manager()
        table.file_io.delete(manager.get_snapshot_path(targets[name]), recursive=False)
        assert manager.get_snapshot_by_id(targets[name]) is None
    conn.recover_lerobot_append("robot", commits_resolved=True)
    for name, snapshot in targets.items():
        assert conn.get_table("robot_" + name).raw_table.snapshot_manager().get_latest_snapshot().id == snapshot
    assert _rows(conn, "frames").num_rows == (12 if published else 5)
    assert _rows(conn, "episodes").num_rows == (4 if published else 2)
    conn.append_to_lerobot("robot", incoming, dataset_id=target)


@pytest.mark.parametrize("via_function", [False, True])
@pytest.mark.parametrize("parallelism", [1, 2])
def test_legacy_dataset_append_call(tmp_path, via_function, parallelism, ray_cluster):
    from pypaimon.multimodal.lerobot import append_to_lerobot

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    uri = source(tmp_path / "incoming", frames=7)
    if via_function:
        append_to_lerobot(conn, "robot", uri, dataset_name="incoming", tag_name="after", parallelism=parallelism)
    else:
        conn.append_to_lerobot("robot", uri, dataset_name="incoming", tag_name="after", parallelism=parallelism)
    datasets = _rows(conn, "datasets")
    assert datasets.num_rows == 2
    assert datasets["name"].to_pylist()[-1] == "incoming"
    assert _rows(conn, "frames").num_rows == 12
    assert conn.get_table("robot_frames").raw_table.tag_manager().get("after") is not None


@pytest.mark.parametrize("parallelism", [1, 2])
def test_episode_append_accepts_endpoint_quantiles(tmp_path, parallelism, ray_cluster):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    inputs = [source(tmp_path / name, value=value) for name, value in (("a", 0), ("b", 20))]
    summaries = []
    for uri in inputs:
        root = Path(uri[7:])
        values = np.asarray(pq.read_table(root / "data/chunk-000/file-000.parquet")["action"].to_pylist())
        stats_path = root / "meta/stats.json"
        stats = json.loads(stats_path.read_text())
        for quantile in (0, 25, 50, 51, 75, 100):
            stats["action"]["q%02d" % quantile] = np.quantile(values, quantile / 100, axis=0).tolist()
        stats_path.write_text(json.dumps(stats))
        summaries.append(stats["action"])
    conn.load_from_lerobot("robot", inputs[0])
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", inputs[1], dataset_id=target, parallelism=parallelism)
    merged = json.loads(_rows(conn, "datasets")["stats"][0].as_py())["action"]
    for key in ("q00", "q25", "q50", "q51", "q75", "q100"):
        reduction = np.minimum if int(key[1:]) <= 50 else np.maximum
        np.testing.assert_allclose(merged[key], reduction(summaries[0][key], summaries[1][key]))
    assert merged["count"] == [10]


def test_episode_append_rejects_dataset_only_dry_run_before_io(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="dry_run"):
        conn.append_to_lerobot("unused", "unused", dataset_id="uuid", dry_run=True)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("parallelism", [1, 2])
@pytest.mark.parametrize("missing", ["old", "incoming", "both"])
def test_episode_append_preserves_raw_subtask_ids(tmp_path, parallelism, missing, ray_cluster):
    from pypaimon.tests.lerobot_missing_subtasks_test import unresolved_source

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    old = (source if missing == "incoming" else unresolved_source)(tmp_path / "old")
    incoming = (source if missing == "old" else unresolved_source)(tmp_path / "incoming")
    conn.load_from_lerobot("robot", old)
    target = _rows(conn, "datasets")["id"][0].as_py()
    if missing == "both":
        conn.append_to_lerobot("robot", incoming, dataset_id=target, parallelism=parallelism)
        row = _rows(conn, "datasets").to_pylist()[0]
        assert row["subtasks"] is None
        assert "total_subtasks" not in json.loads(row["info"])
        assert json.loads(row["stats"])["subtask_index"]["count"] == [8]
    else:
        with pytest.raises(ValueError, match="subtask vocabulary"):
            conn.append_to_lerobot("robot", incoming, dataset_id=target, parallelism=parallelism)
        assert _rows(conn, "frames").num_rows == 5
        assert conn.recover_lerobot_append("robot") == []
    pytest.importorskip("lerobot")
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        expected = [0, 1, 0, 1, 0] if missing == "incoming" else [17, None, 42, 17, 42]
        for i, value in enumerate(expected * (2 if missing == "both" else 1)):
            label = reader[i]["subtask_index"]
            assert (None if label is None else label.item()) == value
    finally:
        reader.close()


@pytest.mark.parametrize("changed", [False, True])
def test_recover_legacy_dataset_append(tmp_path, changed):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    incoming = source(tmp_path / "incoming", frames=7)
    append = aggregate._append_arrow

    def interrupt(table, *args, **kwargs):
        if table.identifier.get_table_name().endswith("_datasets"):
            raise TimeoutError("before publication")
        return append(table, *args, **kwargs)

    with patch.object(aggregate, "_append_arrow", side_effect=interrupt), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    components = aggregate._append_components(conn, "robot")
    aggregate._clear_append_tags(conn, components)
    for name in ("frames", "episodes"):
        components[name].delete_tag(aggregate._PUBLISHED_TAG)
    if changed:
        table = components["episodes"]
        metadata._append_arrow(table, _rows(conn, "episodes").slice(0, 1).cast(episode_append._target_schema(table)))
        with pytest.raises(RuntimeError, match="changed"):
            conn.recover_lerobot_append("robot", commits_resolved=True)
        assert _rows(conn, "frames").num_rows == 12
        return
    with pytest.raises(RuntimeError, match="commits_resolved"):
        conn.recover_lerobot_append("robot")
    assert conn.recover_lerobot_append("robot", commits_resolved=True) == ["frames", "episodes"]
    assert _rows(conn, "frames").num_rows == 5
    assert _rows(conn, "episodes").num_rows == 2
    conn.append_to_lerobot("robot", incoming)
    assert _rows(conn, "frames").num_rows == 12


def test_episode_append_sparse_task_ids(tmp_path):
    pytest.importorskip("datasets")
    from pypaimon.multimodal.lerobot.aggregate import _batch_stats

    root = tmp_path / "source"
    uri = source(root)
    path = root / "meta/tasks.parquet"
    tasks = pq.read_table(path)
    pq.write_table(tasks.set_column(tasks.schema.get_field_index("task_index"),
                                    "task_index", pa.array([13, 42])), path)
    path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(path)
    values = [13, 13, 42, 42, 42]
    pq.write_table(frames.set_column(frames.schema.get_field_index("task_index"),
                                     "task_index", pa.array(values)), path)
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["task_index"] = _batch_stats(values)
    path.write_text(json.dumps(stats))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    records = episodes.to_pylist()
    for record in records:
        local = values[record["dataset_from_index"]:record["dataset_to_index"]]
        for key, value in dict(_batch_stats(local), q50=[float(np.median(local))]).items():
            record["stats/task_index/" + key] = value
    pq.write_table(pa.Table.from_pylist(records, schema=episodes.schema), path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    target = _rows(conn, "datasets")["id"][0].as_py()
    conn.append_to_lerobot("robot", source(tmp_path / "next", tasks=("place", "stack")), dataset_id=target)
    expected = values + [42, 42, 43, 43, 43]
    assert _rows(conn, "frames")["task_index"].to_pylist() == expected
    stats = json.loads(_rows(conn, "datasets")["stats"][0].as_py())
    np.testing.assert_allclose(stats["task_index"]["mean"], [np.mean(expected)])
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"))
    try:
        assert [reader[i]["task"] for i in range(10)] == ["pick"] * 2 + ["place"] * 5 + ["stack"] * 3
    finally:
        reader.close()
