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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import sys
import uuid
from contextlib import closing, nullcontext
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from pypaimon.tests.catalog_errors import raises_catalog_error
from pypaimon import Schema as PaimonSchema
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.data.generic_variant import GenericVariant
import pypaimon.multimodal as pm
# Legacy combined-view checks; the 0.7 public API has separate tests.
from pypaimon.multimodal.lerobot.dataset import (
    _LegacyPaimonMultiLeRobotDataset as LegacyMultiDataset,
)
from pypaimon.multimodal.lerobot import aggregate
from pypaimon.multimodal.lerobot.aggregate import _batch_stats, _transform_frames
from pypaimon.multimodal.table import _target_schema
from pypaimon.table.row.blob import Blob, VideoFrameDescriptor


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")


def test_metadata_writers_keep_catalog_backend_on_import_and_append(setup):
    conn, sources = setup
    conn.load_from_lerobot("metadata_writers", sources[0])
    conn.append_to_lerobot("metadata_writers", sources[1])
    frames = conn.get_table("metadata_writers_frames").raw_table
    for name in ("episodes", "datasets"):
        companion = conn.get_table("metadata_writers_" + name).raw_table
        assert type(companion) is type(frames)
    assert rows(conn, "metadata_writers_frames").num_rows == 10


def test_load_creates_and_append_extends_one_group(setup):
    from pypaimon.multimodal.lerobot import load_from_lerobot

    conn, sources = setup
    conn.load_from_lerobot("robot", sources[0], options={"target-file-size": "256 mb"})
    with pytest.raises(ValueError, match="already exists"):
        conn.load_from_lerobot("robot", sources[1])
    with pytest.raises(ValueError, match="cannot change table options"):
        load_from_lerobot(conn, "robot", sources[1], append=True, options={"target-file-size": "64 mb"})
    conn.append_to_lerobot("robot", sources[1])

    assert set(conn.catalog.list_tables("default")) == {"robot_frames", "robot_episodes", "robot_datasets"}
    assert rows(conn, "robot_frames").num_rows == 10
    assert_dataset_uuids(conn, "robot", 2)


@pytest.mark.parametrize("parallelism", [1, 2, "auto"])
def test_dry_run_plans_create_without_writes_or_ray(setup, parallelism):
    from pypaimon.multimodal.lerobot import source as source_impl

    conn, sources = setup
    ready = Barrier(len(sources))
    load_metadata = aggregate._load_dataset_metadata

    def load_together(*args):
        ready.wait(timeout=10)
        return load_metadata(*args)

    with patch("pypaimon.multimodal.lerobot.ray_loader._require_ray",
               side_effect=AssertionError("dry run requires Ray")), \
            patch.object(aggregate, "_prepare_dataset",
                         side_effect=AssertionError("dry run prepares frames")), \
            patch.object(aggregate, "_load_dataset_metadata", side_effect=load_together), \
            patch.object(source_impl, "_read_remote_parquet",
                         wraps=source_impl._read_remote_parquet) as read_parquet:
        plan = conn.load_from_lerobot(
            "robot", sources, dataset_name=["a", "b"], parallelism=parallelism, dry_run=True)

    episode_reads = sorted(call.args[1] for call in read_parquet.call_args_list
                           if "/meta/episodes/" in call.args[1])
    assert episode_reads == sorted(uri + "/meta/episodes/chunk-000/file-000.parquet"
                                   for uri in sources)
    assert plan["operation"] == "create"
    assert plan["table_group"] == "default.robot"
    assert (plan["total_datasets"], plan["total_episodes"], plan["total_frames"]) == (2, 4, 10)
    assert plan["sources"] == [{"dataset_name": name, "frames": 5, "episodes": 2}
                               for name in ("a", "b")]
    assert set(plan["tables"]) == {"frames", "episodes", "datasets"}
    frames = plan["tables"]["frames"]
    assert frames["identifier"] == "default.robot_frames"
    assert {field["name"]: field["type"] for field in frames["columns"]}["action"].startswith("ARRAY<FLOAT>")
    json.dumps(plan)
    assert conn.catalog.list_databases() == []


def test_dry_run_plans_append_schema_changes_without_applying_them(setup):
    from pypaimon.multimodal.lerobot import load_from_lerobot

    conn, (first, second) = setup
    add_frame_feature(first, "score", "int32", [1] * 5)
    add_frame_feature(second, "score", "int64", [2**40] * 5)
    add_frame_feature(second, "extra", "float32", [0.0] * 5)
    conn.load_from_lerobot("robot", first)
    before = group_versions(conn, "robot")
    plan = conn.append_to_lerobot("robot", second, dry_run=True, tag_name="preview")

    assert plan == load_from_lerobot(conn, "robot", second, append=True,
                                     dry_run=True, tag_name="preview")
    assert plan["operation"] == "append"
    assert plan["total_frames"] == 5
    assert {tuple(change["fieldNames"]) for change in plan["tables"]["frames"]["changes"]} == {
        ("score",), ("extra",)}
    assert plan["tables"]["episodes"]["changes"] == []
    assert group_versions(conn, "robot") == before
    assert not conn.get_table("robot_frames").raw_table.tag_manager().tag_exists("preview")


@pytest.mark.parametrize("dry_run", [False, True])
def test_import_checks_target_options_before_creating_table(setup, dry_run):
    conn, sources = setup
    with pytest.raises(ValueError, match="default.robot.*data-evolution.enabled must be true"):
        conn.load_from_lerobot(
            "robot", sources, dry_run=dry_run, options={"data-evolution.enabled": "false"})
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("field,value", [
    ("data/file_index", 0.5), ("data/file_index", None), ("data/chunk_index", -1),
])
@pytest.mark.parametrize("missing_tasks", [False, True])
def test_preflight_rejects_invalid_episode_data_file_indices(setup, field, value, missing_tasks):
    conn, (first, _) = setup
    path = Path(first[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    episodes = episodes.set_column(episodes.schema.get_field_index(field), field, pa.array([value, 0]))
    if missing_tasks:
        episodes = episodes.set_column(episodes.schema.get_field_index("tasks"), "tasks",
                                       pa.array([[], []], type=pa.list_(pa.string())))
    pq.write_table(episodes, path)

    with pytest.raises(ValueError, match="Episode 0 %s must be a non-negative integer" % field):
        conn.load_from_lerobot("robot", first, dry_run=True)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("dry_run", [False, True])
def test_preflight_rejects_noncontiguous_episode_ranges_in_frame_file(setup, dry_run):
    conn, (first, _) = setup
    root = Path(first[7:])
    info_path = root / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["total_episodes"] = 3
    info_path.write_text(json.dumps(info))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path).to_pylist()
    episodes.append(dict(episodes[1], episode_index=2, dataset_from_index=4, length=1))
    episodes[1].update(dataset_to_index=4, length=2, **{"data/file_index": 1})
    pq.write_table(pa.Table.from_pylist(episodes), path)

    with pytest.raises(ValueError, match="non-contiguous Episode ranges"):
        conn.load_from_lerobot("robot", first, dry_run=dry_run)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_preflight_rejects_mismatched_episode_video_duration(setup, tmp_path, append, dry_run):
    conn, (first, _) = setup
    root = tmp_path / "video"
    video = source(root, video=True)
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    field = "videos/camera/to_timestamp"
    timestamps = episodes[field].to_pylist()
    timestamps[1] += 1 / 10
    pq.write_table(episodes.set_column(episodes.schema.get_field_index(field), field,
                                       pa.array(timestamps)), path)
    (root / "videos/camera/chunk-000/file-000.mp4").unlink()

    if append:
        conn.load_from_lerobot("robot", first)
        before = group_versions(conn, "robot")
        with pytest.raises(ValueError, match="Episode 1: LeRobot video feature camera has duration"):
            conn.append_to_lerobot("robot", video, dry_run=dry_run)
        assert group_versions(conn, "robot") == before
    else:
        with pytest.raises(ValueError, match="Episode 1: LeRobot video feature camera has duration"):
            conn.load_from_lerobot("robot", video, dry_run=dry_run)
        assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_append_rejects_partial_group(setup, component):
    conn, sources = setup
    conn.load_from_lerobot("robot", sources[0])
    conn.drop_table("robot_" + component)
    remaining = set(conn.catalog.list_tables("default"))
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.append_to_lerobot("robot", sources[1])
    if component == "frames":
        with pytest.raises(ValueError, match="incomplete"):
            conn.load_from_lerobot("robot", sources[1])
    assert set(conn.catalog.list_tables("default")) == remaining


def variant_value(value):
    return None if value is None else GenericVariant.from_arrow_struct(value).to_python()


def source(root, tasks=("pick", "place"), subtasks=("reach", "grasp"), video=False, value=0, fps=10, frames=5,
           timestamp_dtype="float32"):
    root.mkdir(parents=True)
    meta = root / "meta"
    (meta / "episodes/chunk-000").mkdir(parents=True)
    (root / "data/chunk-000").mkdir(parents=True)
    features = {key: {"dtype": "int64", "shape": [1], "names": None}
                for key in ("index", "episode_index", "frame_index", "task_index", "subtask_index")}
    features["timestamp"] = {"dtype": timestamp_dtype, "shape": [1], "names": None}
    features["observation.state"] = {"dtype": "float32", "shape": [2], "names": ["x", "y"]}
    features["action"] = {"dtype": "float32", "shape": [2], "names": ["x", "y"]}
    if video:
        features["camera"] = {"dtype": "video", "shape": [16, 16, 3],
                              "names": ["height", "width", "channels"],
                              "info": {"video.fps": fps}}
        av = pytest.importorskip("av")
        path = root / "videos/camera/chunk-000/file-000.mp4"
        path.parent.mkdir(parents=True)
        with av.open(str(path), "w") as container:
            stream = container.add_stream("mpeg4", rate=fps)
            stream.width = stream.height = 16
            stream.pix_fmt = "yuv420p"
            for i in range(frames):
                frame = av.VideoFrame.from_ndarray(np.full((16, 16, 3), value + i * 3, np.uint8), format="rgb24")
                for packet in stream.encode(frame):
                    container.mux(packet)
            for packet in stream.encode():
                container.mux(packet)
    info = dict(codebase_version="v3.0", fps=fps, robot_type="test", total_frames=frames,
                total_episodes=2, total_tasks=2, features=features, splits={"train": "0:2"},
                data_path="data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
                video_path="videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4")
    (meta / "info.json").write_text(json.dumps(info))
    rows = []
    episodes = []
    for ep, (start, end) in enumerate(((0, frames // 2), (frames // 2, frames))):
        ep_rows = []
        for index in range(start, end):
            row = dict(index=index, episode_index=ep, frame_index=index-start,
                       timestamp=(index-start)/fps, task_index=ep, subtask_index=index % 2)
            row["observation.state"] = [float(value + index), float(index)]
            row["action"] = [float(index), -float(index)]
            ep_rows.append(row)
        rows.extend(ep_rows)
        episode = dict(episode_index=ep, dataset_from_index=start, dataset_to_index=end,
                       length=end-start, tasks=[tasks[ep]])
        episode.update({"data/chunk_index": 0, "data/file_index": 0})
        if video:
            episode.update({"videos/camera/chunk_index": 0, "videos/camera/file_index": 0,
                            "videos/camera/from_timestamp": start/fps,
                            "videos/camera/to_timestamp": end/fps})
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            stats = _batch_stats([r[name] for r in ep_rows])
            for stat, v in stats.items():
                episode["stats/%s/%s" % (name, stat)] = v
            episode["stats/%s/q50" % name] = [0.0]
        episodes.append(episode)
    data = pa.Table.from_pylist(rows)
    data = data.set_column(data.schema.get_field_index("timestamp"), "timestamp",
                           data["timestamp"].cast(pa.from_numpy_dtype(timestamp_dtype)))
    pq.write_table(data, root / "data/chunk-000/file-000.parquet")
    pq.write_table(pa.Table.from_pylist(episodes), meta / "episodes/chunk-000/file-000.parquet")
    for kind, texts in (("task", tasks), ("subtask", subtasks)):
        pq.write_table(pa.Table.from_pandas(pd.DataFrame(
            {kind + "_index": [0, 1]}, index=pd.Index(texts, name=kind))), meta / (kind + "s.parquet"))
    stats = {name: _batch_stats([r[name] for r in rows])
             for name in ("index", "episode_index", "task_index", "subtask_index")}
    for name in ("observation.state", "action"):
        values = np.array([r[name] for r in rows])
        stats[name] = {"min": values.min(0).tolist(), "max": values.max(0).tolist(),
                       "mean": values.mean(0).tolist(), "std": values.std(0).tolist(), "count": [frames],
                       "q50": np.median(values, axis=0).tolist()}
    (meta / "stats.json").write_text(json.dumps(stats))
    return root.as_uri()


@pytest.fixture
def setup(tmp_path, request):
    a = source(tmp_path / "a")
    b = source(tmp_path / "b", tasks=("place", "stack"), subtasks=("grasp", "release"), value=20,
               fps=getattr(request, "param", 10))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    return conn, [a, b]


def rows(conn, name):
    return conn.get_table(name).scan().to_arrow()


def group_versions(conn, prefix):
    tables = [conn.get_table(prefix + "_" + component).raw_table
              for component in ("frames", "episodes", "datasets")]
    return [(table.table_schema.id, table.snapshot_manager().get_latest_snapshot().id)
            for table in tables]


def source_rows(conn, name):
    """Project physical UUIDs to source ordinals for logical test assertions."""
    data = rows(conn, name)
    prefix = name.rsplit("_", 1)[0]
    datasets = rows(conn, prefix + "_datasets").sort_by("id")
    ordinals = {identifier: ordinal
                for ordinal, identifier in enumerate(datasets["id"].to_pylist())}
    return data.set_column(
        data.schema.get_field_index("dataset_id"),
        pa.field("dataset_index", pa.int64()),
        pa.array([ordinals[value] for value in data["dataset_id"].to_pylist()],
                 type=pa.int64()))


def assert_dataset_uuids(conn, prefix, count):
    datasets = rows(conn, prefix + "_datasets").sort_by("id")
    identifiers = datasets["id"].to_pylist()
    assert len(identifiers) == count
    assert len(set(identifiers)) == count
    assert [str(uuid.UUID(value)) for value in identifiers] == identifiers
    assert [uuid.UUID(value).version for value in identifiers] == [7] * count
    for suffix in ("frames", "episodes"):
        actual = rows(conn, prefix + "_" + suffix)["dataset_id"].to_pylist()
        assert set(actual) == set(identifiers)
    return datasets


def test_dataset_uuids_preserve_order_when_clock_does_not_advance():
    with patch.object(aggregate.time, "time_ns", return_value=1_700_000_000_000_000_000):
        first = aggregate._next_dataset_uuid()
        second = aggregate._next_dataset_uuid(first)
        third = aggregate._next_dataset_uuid(second)
    assert first < second < third
    assert [uuid.UUID(value).version for value in (first, second, third)] == [7] * 3


def frame_rows(conn, name):
    return source_rows(conn, name).sort_by([
        ("dataset_index", "ascending"), ("index", "ascending")])


def episode_rows(conn, name):
    return source_rows(conn, name).sort_by([
        ("dataset_index", "ascending"), ("episode_index", "ascending")])


def metadata(conn, suffix):
    from pypaimon.multimodal.lerobot.dataset import (
        _merged_source_info, _merged_source_stats, _source_vocabulary,
    )

    sources = rows(conn, "merged_datasets").sort_by("id").to_pylist()
    tasks, task_maps = _source_vocabulary(sources, "task")
    subtasks, subtask_maps = _source_vocabulary(sources, "subtask")
    if suffix == "info":
        frames = conn.get_table("merged_frames").raw_table
        return _merged_source_info(sources, tasks, subtasks, _target_schema(frames))
    if suffix == "stats":
        maps = {"task_index": task_maps}
        if subtask_maps is not None:
            maps["subtask_index"] = subtask_maps
        return _merged_source_stats(sources, conn.get_table("merged_frames").raw_table, maps)
    return {"tasks": tasks, "subtasks": subtasks}[suffix]


def vocabulary(conn, singular):
    return metadata(conn, singular + "s")


@pytest.mark.parametrize("multiple", [False, True])
def test_import_uses_group_prefix(setup, multiple):
    conn, sources = setup
    conn.load_from_lerobot("robot", sources if multiple else sources[0])
    expected = {"robot_frames", "robot_episodes", "robot_datasets"}
    assert set(conn.catalog.list_tables("default")) == expected
    assert rows(conn, "robot_frames").num_rows == (10 if multiple else 5)
    assert set(conn.create_lerobot_tag("robot", "training")) == {
        "frames", "episodes", "datasets"}


@pytest.mark.parametrize("timestamp_dtype", ["float32", "float64"])
@pytest.mark.parametrize("mode", ["single", "merge", "append"])
@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("source_kind", ["uri", "path"])
def test_import_preserves_timestamp_dtype(tmp_path, timestamp_dtype, mode, video, source_kind):
    sources = [source(tmp_path / str(index), fps=30, video=video,
                      timestamp_dtype=timestamp_dtype)
               for index in range(1 if mode == "single" else 2)]
    expected = [value for uri in sources for value in pq.read_table(
        Path(uri[7:]) / "data/chunk-000/file-000.parquet")["timestamp"].to_pylist()]
    if source_kind == "path":
        pytest.importorskip("lerobot")
        sources = [str(Path(uri[7:])) for uri in sources]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot(
        "robot", sources if mode == "merge" else sources[0], batch_size=2)
    if mode == "append":
        conn.append_to_lerobot("robot", sources[1], batch_size=2)

    actual = frame_rows(conn, "robot_frames")
    assert actual.schema.field("timestamp").type == pa.from_numpy_dtype(timestamp_dtype)
    assert actual["timestamp"].to_pylist() == expected
    for info in rows(conn, "robot_datasets")["info"].to_pylist():
        assert json.loads(info)["features"]["timestamp"]["dtype"] == timestamp_dtype
    if video:
        assert [VideoFrameDescriptor.deserialize(value).frame_index
                for value in actual["camera"].to_pylist()] == list(range(5)) * len(sources)


@pytest.mark.parametrize("timestamp_dtype", ["float32", "float64"])
@pytest.mark.parametrize("video", [False, True])
def test_timestamp_dtype_in_training_samples(tmp_path, timestamp_dtype, video):
    torch = pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = source(tmp_path / "input", fps=30, video=video,
                 timestamp_dtype=timestamp_dtype)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri, batch_size=2)
    expected = pq.read_table(
        Path(uri[7:]) / "data/chunk-000/file-000.parquet")["timestamp"].to_pylist()
    dataset = LegacyMultiDataset(
        conn.get_table("robot_frames"), video_backend="pyav")
    try:
        samples = dataset.reader.get_items(list(range(5)))
        assert [sample["timestamp"].item() for sample in samples] == expected
        assert all(sample["timestamp"].dtype == getattr(torch, timestamp_dtype)
                   for sample in samples)
        batch = next(iter(dataset.to_dataloader(batch_size=5, num_workers=0)))
        assert batch["timestamp"].dtype == getattr(torch, timestamp_dtype)
        assert batch["timestamp"].flatten().tolist() == expected
    finally:
        dataset.close()


def test_public_multi_selects_the_supported_facade(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("robot", sources)
    table = conn.get_table("robot_frames")
    with closing(pm.PaimonMultiLeRobotDataset(table)) as dataset:
        legacy = isinstance(dataset, LegacyMultiDataset)
        if legacy:
            assert dataset[5]["index"].item() == 5
        else:
            from lerobot.datasets.multi_dataset import MultiLeRobotDataset

            assert isinstance(dataset, MultiLeRobotDataset)
            assert dataset[5]["index"].item() == 0
            assert dataset[5]["dataset_index"].item() == 1
    ids = rows(conn, "robot_datasets").sort_by("id")["id"].to_pylist()
    episodes = [2] if legacy else {ids[0]: [], ids[1]: [0]}
    with closing(pm.PaimonMultiLeRobotDataset(table, episodes=episodes)) as multi, \
            closing(pm.PaimonLeRobotDataset(table, dataset_index=1, episodes=[0])) as single:
        assert len(multi) == len(single) == 2
        assert int(single[0]["index"]) == int(single[0]["episode_index"]) == 0
        assert int(multi[0]["index"]) == (5 if legacy else 0)
        assert int(multi[0]["episode_index"]) == (2 if legacy else 0)
        if not legacy:
            assert int(multi[0]["dataset_index"]) == 1
        for i in range(len(single)):
            assert multi[i]["observation.state"].equal(single[i]["observation.state"])


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("first_dtype,second_dtype", [
    ("float32", "float64"), ("float64", "float32"),
])
def test_conflicting_timestamp_types_rejected_without_evolution(
        tmp_path, first_dtype, second_dtype, append):
    sources = [source(tmp_path / str(index), timestamp_dtype=dtype)
               for index, dtype in enumerate((first_dtype, second_dtype))]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    if append:
        conn.load_from_lerobot("robot", sources[0])
    with pytest.raises(ValueError, match="timestamp"):
        if append:
            conn.append_to_lerobot("robot", sources[1], schema_evolution=False)
        else:
            conn.load_from_lerobot("robot", sources, schema_evolution=False)
    if append:
        assert rows(conn, "robot_frames").num_rows == 5
        assert rows(conn, "robot_episodes").num_rows == 2
        assert rows(conn, "robot_datasets").num_rows == 1
    else:
        assert conn.catalog.list_databases() == []


def annotate_episode_tasks(uri, repeated):
    root = Path(uri[7:])
    tasks = pq.read_table(root / "meta/tasks.parquet")["task"].to_pylist()
    annotations = [[tasks[1], tasks[0]], [tasks[1]]]
    if repeated:
        annotations[0].append(tasks[1])
        annotations[1].append(tasks[1])
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks", pa.array(annotations)), path)
    return annotations


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("mode", ["single", "merge", "append"])
@pytest.mark.parametrize("repeated", [False, True])
def test_episode_task_annotations_are_preserved(tmp_path, import_parallelism, mode, repeated):
    sources = [source(tmp_path / "a"), source(tmp_path / "b", tasks=("place", "stack"))]
    if mode == "single":
        sources = sources[:1]
    expected = [tasks for uri in sources for tasks in annotate_episode_tasks(uri, repeated)]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources if mode == "merge" else sources[0],
                           batch_size=1, parallelism=import_parallelism)
    if mode == "append":
        conn.append_to_lerobot("robot", sources[1], batch_size=1, parallelism=import_parallelism)
    assert episode_rows(conn, "robot_episodes")["tasks"].to_pylist() == expected
    assert frame_rows(conn, "robot_frames")["task_index"].to_pylist() == [0, 0, 1, 1, 1] * len(sources)


@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("repeated", [False, True])
def test_episode_task_annotations_in_training(tmp_path, video, repeated):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = source(tmp_path / "input", video=video)
    expected = annotate_episode_tasks(uri, repeated)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri, batch_size=1)
    dataset = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), video_backend="pyav")
    try:
        samples = dataset.reader.get_items(list(range(5)))
        assert [sample["task"] for sample in samples] == ["pick"] * 2 + ["place"] * 3
        batch = next(iter(dataset.to_dataloader(batch_size=5, num_workers=0)))
        assert batch["task_index"].flatten().tolist() == [0, 0, 1, 1, 1]
    finally:
        dataset.close()
    assert episode_rows(conn, "robot_episodes")["tasks"].to_pylist() == expected


@pytest.mark.parametrize("kind", ["unknown", "undeclared"])
def test_episode_task_validation_still_rejects_invalid_references(tmp_path, kind):
    uri = source(tmp_path / "input")
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    first_tasks = ["unknown", "pick"] if kind == "unknown" else ["place"]
    pq.write_table(episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks",
        pa.array([first_tasks, ["place"]])), path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    message = "unknown task" if kind == "unknown" else "outside Episode"
    with pytest.raises(ValueError, match=message):
        conn.load_from_lerobot("robot", uri, batch_size=1)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("append", [False, True])
def test_import_repairs_missing_tasks_and_scopes_shared_dictionary(setup, import_parallelism, append):
    conn, (existing, repaired) = setup
    root = Path(repaired[7:])
    info_path = root / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["total_tasks"] = 1
    info_path.write_text(json.dumps(info))
    tasks_path = root / "meta/tasks.parquet"
    tasks = pa.table({"task_index": [3, 7, 9], "task": ["unused", "unused", "picked"]})
    pq.write_table(tasks, tasks_path)
    data_path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(data_path)
    pq.write_table(frames.set_column(
        frames.schema.get_field_index("task_index"), "task_index", pa.array([9] * 5)), data_path)
    episode_path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path)
    pq.write_table(episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks",
        pa.array([[], []], type=pa.list_(pa.null()))), episode_path)
    if append:
        conn.load_from_lerobot("robot", existing)
        conn.append_to_lerobot("robot", repaired, parallelism=import_parallelism)
    else:
        conn.load_from_lerobot("robot", repaired, parallelism=import_parallelism)

    assert frame_rows(conn, "robot_frames")["task_index"][-5:].to_pylist() == [9] * 5
    assert episode_rows(conn, "robot_episodes")["tasks"][-2:].to_pylist() == [["picked"], ["picked"]]
    stored = rows(conn, "robot_datasets").sort_by("id").to_pylist()[-1]
    assert json.loads(stored["info"]) == info
    assert stored["tasks"] == [{"task_index": 9, "task": "picked"}]
    assert pq.read_table(tasks_path).equals(tasks)
    assert pq.read_table(episode_path)["tasks"].to_pylist() == [[], []]

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), dataset_id=stored["id"])
    try:
        assert reader[0]["task"] == "picked"
        assert int(reader[0]["task_index"]) == 9
    finally:
        reader.close()


def test_import_repair_still_rejects_conflicting_task_text(tmp_path):
    uri = source(tmp_path / "input")
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks", pa.array([[], ["pick"]])), path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="Episode 1 tasks.*disagree with frame task labels"):
        conn.load_from_lerobot("robot", uri)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("robot_frames")


@pytest.mark.parametrize("conflicting_id", [3, 9])
def test_task_repair_scopes_shared_dictionary_to_referenced_tasks(tmp_path, conflicting_id):
    uri = source(tmp_path / "input")
    root = Path(uri[7:])
    pq.write_table(pa.table({
        "task_index": [9, 10, 3, conflicting_id],
        "task": ["pick", "place", "unused", "another label"],
    }), root / "meta/tasks.parquet")
    frames_path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(frames_path)
    pq.write_table(frames.set_column(
        frames.schema.get_field_index("task_index"), "task_index", pa.array([9] * 5)), frames_path)
    episodes_path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episodes_path)
    names = [["pick"], ["pick", "place"]]
    pq.write_table(episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks", pa.array(names)), episodes_path)

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    if conflicting_id == 9:
        with pytest.raises(ValueError, match="task ID 9 with conflicting labels"):
            conn.load_from_lerobot("robot", uri)
        return
    conn.load_from_lerobot("robot", uri)
    assert episode_rows(conn, "robot_episodes")["tasks"].to_pylist() == names
    assert rows(conn, "robot_datasets")["tasks"][0].as_py() == [
        {"task_index": 9, "task": "pick"}, {"task_index": 10, "task": "place"}]


def test_import_normalizes_empty_tasks_across_episode_shards(tmp_path):
    uri = source(tmp_path / "input")
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    first = episodes.slice(0, 1).set_column(
        episodes.schema.get_field_index("tasks"), "tasks", pa.array([[]], type=pa.list_(pa.null())))
    pq.write_table(first, path)
    pq.write_table(episodes.slice(1, 1), path.with_name("file-001.parquet"))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri)
    assert episode_rows(conn, "robot_episodes")["tasks"].to_pylist() == [["pick"], ["place"]]
    assert pq.read_table(path)["tasks"].type == pa.list_(pa.null())


def test_task_repair_preserves_and_fills_scalar_episode_tasks(setup):
    conn, sources = setup
    for uri, names in zip(sources, (["pick", "place"], ["place", None])):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        pq.write_table(episodes.set_column(
            episodes.schema.get_field_index("tasks"), "tasks", pa.array(names)), path)
    root = Path(sources[1][7:])
    pq.write_table(pa.table({"task_index": [9, 10], "task": ["place", "stack"]}),
                   root / "meta/tasks.parquet")
    frames_path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(frames_path)
    pq.write_table(frames.set_column(
        frames.schema.get_field_index("task_index"), "task_index",
        pa.array([9, 9, 10, 10, 10])), frames_path)

    conn.load_from_lerobot("robot", sources[0])
    conn.append_to_lerobot("robot", sources[1])
    tasks = episode_rows(conn, "robot_episodes")["tasks"]
    assert pa.types.is_string(tasks.type) or pa.types.is_large_string(tasks.type)
    assert tasks.to_pylist() == ["pick", "place", "place", "stack"]


@pytest.mark.parametrize("source_as_list", [False, True])
def test_single_source_accepts_string_episode_tasks(setup, source_as_list):
    conn, sources = setup
    episode_path = (Path(sources[0][7:]) /
                    "meta/episodes/chunk-000/file-000.parquet")
    episodes = pq.read_table(episode_path)
    names = [value[0] for value in episodes["tasks"].to_pylist()]
    episodes = episodes.set_column(
        episodes.schema.get_field_index("tasks"), "tasks",
        pa.array(names, type=pa.string()))
    pq.write_table(episodes, episode_path)

    conn.load_from_lerobot("robot", [sources[0]] if source_as_list else sources[0])
    assert rows(conn, "robot_episodes")["tasks"].to_pylist() == names
    assert_dataset_uuids(conn, "robot", 1)


def test_single_source_preserves_feature_quantiles(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    source_path = Path(sources[0][7:])
    stats_path = source_path / "meta/stats.json"
    original = json.loads(stats_path.read_text())
    original["action"]["q01"] = [0.0, -4.0]
    original["action"]["q99"] = [4.0, 0.0]
    stats_path.write_text(json.dumps(original))

    conn.load_from_lerobot("single", sources[0], tag_name="train")
    reader = pm.PaimonLeRobotDataset(
        conn.get_table("single_frames"), tag_name="train")
    try:
        for name in ("action", "observation.state"):
            quantiles = ("q50", "q01", "q99") if name == "action" else ("q50",)
            for quantile in quantiles:
                np.testing.assert_allclose(
                    reader.meta.stats[name][quantile], original[name][quantile])
        assert "q50" not in reader.meta.stats["index"]
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_append_source_preserves_existing_indices_and_tags(setup, import_parallelism):
    conn, sources = setup
    conn.load_from_lerobot("robot", [sources[0]], tag_name="before")
    conn.append_to_lerobot("robot", sources[1], dataset_name="second",
                           tag_name="after", batch_size=2,
                           parallelism=import_parallelism)

    assert set(conn.catalog.list_tables("default")) == {
        "robot_frames", "robot_episodes", "robot_datasets"}
    frames = frame_rows(conn, "robot_frames")
    assert frames["index"].to_pylist() == list(range(5)) * 2
    assert frames["dataset_index"].to_pylist() == [0] * 5 + [1] * 5
    episodes = episode_rows(conn, "robot_episodes")
    assert episodes["dataset_from_index"].to_pylist() == [0, 2, 0, 2]
    assert episodes["dataset_to_index"].to_pylist() == [2, 5, 2, 5]
    datasets = assert_dataset_uuids(conn, "robot", 2)
    assert datasets["name"].to_pylist() == [None, "second"]
    with pytest.raises(ValueError, match="already exists"):
        conn.append_to_lerobot("robot", sources[1], tag_name="before")
    assert rows(conn, "robot_datasets").num_rows == 2

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    before = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name="before")
    after = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name="after")
    try:
        assert len(before) == 5
        assert len(after) == 10
        assert after[5]["task"] == "place"
        assert after[7]["task"] == "stack"
        assert [row["index"].item() for row in after.reader.get_items([4, 5, 9])] == [4, 5, 9]
    finally:
        before.close()
        after.close()


def test_append_rejects_incompatible_source_version_without_writing(setup):
    conn, sources = setup
    conn.load_from_lerobot("robot", [sources[0]])
    info_path = Path(sources[1][7:]) / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["codebase_version"] = "v3.1"
    info_path.write_text(json.dumps(info))

    with pytest.raises(ValueError, match=r"info\.codebase_version"):
        conn.append_to_lerobot("robot", sources[1])
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 2
    assert rows(conn, "robot_datasets").num_rows == 1


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("second_robot_type", ["other_robot", None])
def test_sources_with_different_robot_types_share_a_group(setup, append, second_robot_type):
    conn, sources = setup
    info_path = Path(sources[1][7:]) / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["robot_type"] = second_robot_type
    info_path.write_text(json.dumps(info))

    if append:
        conn.load_from_lerobot("merged", sources[0], schema_evolution=False)
        assert metadata(conn, "info")["robot_type"] == "test"
        conn.append_to_lerobot("merged", sources[1], schema_evolution=False)
    else:
        conn.load_from_lerobot("merged", sources, schema_evolution=False)

    assert len(frame_rows(conn, "merged_frames")) == 10
    assert metadata(conn, "info")["robot_type"] is None
    saved = rows(conn, "merged_datasets").sort_by("id")["info"].to_pylist()
    assert [json.loads(value)["robot_type"] for value in saved] == ["test", second_robot_type]


@pytest.mark.parametrize("group_first", [False, True])
def test_append_rejects_episode_group_plain_column_collision(setup, group_first):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        grouped = (index == 0) == group_first
        name = "camera_intrinsics/head_left" if grouped else "camera_intrinsics"
        values = pa.array([[1.], [2.]] if grouped else ["plain one", "plain two"])
        pq.write_table(pq.read_table(path).append_column(name, values), path)
    conn.load_from_lerobot("robot", [sources[0]])
    before = episode_rows(conn, "robot_episodes")["camera_intrinsics"].to_pylist()

    with pytest.raises(ValueError, match="VARIANT groups conflict with plain columns"):
        conn.append_to_lerobot("robot", sources[1])

    assert episode_rows(conn, "robot_episodes")["camera_intrinsics"].to_pylist() == before
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_datasets").num_rows == 1


def test_append_preserves_episode_group_kind(setup):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        values = pa.array([[float(index)], [float(index + 1)]])
        pq.write_table(pq.read_table(path).append_column(
            "camera_intrinsics/head_left", values), path)
    conn.load_from_lerobot("robot", [sources[0]])
    conn.append_to_lerobot("robot", sources[1])
    actual = episode_rows(conn, "robot_episodes")["camera_intrinsics"].to_pylist()
    assert [variant_value(value) for value in actual] == [
        {"head_left": [0.]}, {"head_left": [1.]},
        {"head_left": [1.]}, {"head_left": [2.]},
    ]


def test_append_preserves_source_episode_stats(setup):
    conn, sources = setup
    conn.load_from_lerobot("robot", [sources[0]])
    conn.append_to_lerobot("robot", sources[1])

    episodes = episode_rows(conn, "robot_episodes").to_pylist()
    task_means = [variant_value(row["stats"])["task_index"]["mean"][0]
                  for row in episodes]
    subtask_means = [variant_value(row["stats"])["subtask_index"]["mean"][0]
                     for row in episodes]
    assert task_means == [0, 1, 0, 1]
    assert subtask_means == pytest.approx([0.5, 1 / 3, 0.5, 1 / 3])
    assert all("q50" in variant_value(row["stats"])["task_index"] for row in episodes)

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    dataset = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        frames = dataset.reader.get_items(range(10))
        assert [int(row["task_index"]) for row in frames] == [0] * 2 + [1] * 5 + [2] * 3
        assert dataset.reader.meta.stats["task_index"]["mean"] == pytest.approx([1.1])
        assert dataset.reader.meta.stats["episode_index"]["mean"] == pytest.approx([1.6])
    finally:
        dataset.close()


@pytest.mark.parametrize("combined", [False, True])
@pytest.mark.parametrize("complete", [False, True])
def test_episode_stats_require_full_coverage(setup, complete, combined):
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    del stats["index"]
    path.write_text(json.dumps(stats))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    episodes = episodes.append_column("stats/index/q25", pa.array([[0.25], [2.5]]))
    for name in episodes.column_names:
        if not complete and name.startswith("stats/index/"):
            column = episodes[name]
            episodes = episodes.set_column(episodes.schema.get_field_index(name), name,
                                           pa.array([column[0].as_py(), None], type=column.type))
    pq.write_table(episodes, path)
    conn.load_from_lerobot("robot", sources[0])
    table = conn.get_table("robot_frames")
    dataset = LegacyMultiDataset(table) if combined else pm.PaimonLeRobotDataset(table, dataset_index=0)
    with closing(dataset) as reader:
        with patch.object(dataset_module, "_local_frame_control_stats",
                          wraps=dataset_module._local_frame_control_stats) as scan:
            actual = reader.meta.stats["index"]
            assert scan.call_count == int(not complete)
        for key, value in _batch_stats(list(range(5))).items():
            np.testing.assert_allclose(actual[key], value)


@pytest.mark.parametrize("second_id", [10, 17])
@pytest.mark.parametrize("missing", [None, "index", "subtask_index"])
def test_combined_single_source_sparse_task_stats(setup, second_id, missing):
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    ids = [9] * 2 + [second_id] * 3
    pq.write_table(pa.table({"task_index": [9, second_id], "task": ["pick", "place"]}), root / "meta/tasks.parquet")
    path = root / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(path)
    pq.write_table(frames.set_column(frames.schema.get_field_index("task_index"), "task_index", pa.array(ids)), path)
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    if missing:
        del stats[missing]
    if missing == "subtask_index":
        (root / "meta/subtasks.parquet").unlink()
    stats["task_index"] = _batch_stats(ids)
    path.write_text(json.dumps(stats))
    conn.load_from_lerobot("robot", sources[0])
    with closing(LegacyMultiDataset(conn.get_table("robot_frames"))) as reader:
        actual = [int(reader[i]["task_index"]) for i in range(len(reader))]
        assert actual == [0, 0, 1, 1, 1]
        with patch.object(dataset_module, "_frame_control_stats", wraps=dataset_module._frame_control_stats) as scan:
            summary = reader.meta.stats["task_index"]
            assert scan.call_count == int(missing is not None or second_id != 10)
            np.testing.assert_allclose(reader.meta.stats["index"]["mean"], [2.0])
            if missing == "subtask_index":
                subtask = reader.meta.stats["subtask_index"]
                np.testing.assert_array_equal(subtask["count"], [5])
                np.testing.assert_allclose(subtask["mean"], [0.4])
        for key, value in _batch_stats(actual).items():
            np.testing.assert_allclose(summary[key], value)


@pytest.mark.parametrize("has_stats", [False, True])
@pytest.mark.parametrize("tag_name", [None, "train"])
def test_single_source_uses_stored_stats_without_frame_scan(setup, monkeypatch, has_stats, tag_name):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    import pickle
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    stats_path = Path(sources[0][7:]) / "meta/stats.json"
    expected = json.loads(stats_path.read_text()) if has_stats else None
    if has_stats:
        expected["index"]["q50"] = [2.]
        stats_path.write_text(json.dumps(expected))
    else:
        stats_path.unlink()
    conn.load_from_lerobot("robot", sources[0], tag_name="train")

    def unexpected_scan(*args):
        raise AssertionError("Single-source statistics must not scan frames")

    monkeypatch.setattr(dataset_module, "_frame_control_stats", unexpected_scan)
    reader = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name=tag_name)
    try:
        assert int(reader[0]["index"]) == 0
        assert "_stats_loader" not in reader.meta.__dict__
        for actual in (reader.meta.stats, pickle.loads(pickle.dumps(reader.meta)).stats):
            if expected is None:
                assert actual is None
            else:
                assert actual.keys() == expected.keys()
                for name, stats in expected.items():
                    assert actual[name].keys() == stats.keys()
                    for key, value in stats.items():
                        np.testing.assert_allclose(actual[name][key], value)
    finally:
        reader.close()


def test_combined_control_stats_use_source_offsets_without_scan(setup, monkeypatch):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/stats.json"
    summary = json.loads(path.read_text())
    summary["index"]["q25"] = [1.0]
    path.write_text(json.dumps(summary))
    conn.load_from_lerobot("robot", sources)
    stored = rows(conn, "robot_datasets").sort_by("id")["stats"][1].as_py()
    assert json.loads(stored)["index"]["q25"] == [1.0]
    monkeypatch.setattr(dataset_module, "_frame_control_stats",
                        lambda *args: pytest.fail("Unexpected Frames scan"))
    reader = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        stats = reader.meta.stats
        assert "q25" not in stats["index"]
        items = reader.get_items(range(len(reader)))
        for name in aggregate._CONTROLS:
            expected = _batch_stats([int(row[name]) for row in items])
            for key, values in expected.items():
                np.testing.assert_allclose(stats[name][key], values)
    finally:
        reader.close()


@pytest.mark.parametrize("case", ["reordered_tasks", "missing_index", "null_min"])
def test_reader_control_stats_are_lazy_cached_and_snapshot_bound(setup, monkeypatch, tmp_path, case):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    if case == "reordered_tasks":
        sources[1] = source(tmp_path / "reordered", tasks=("place", "pick"))
    else:
        path = tmp_path / "b/meta/stats.json"
        summary = json.loads(path.read_text())
        if case == "missing_index":
            del summary["index"]
        else:
            summary["index"]["min"] = None
        path.write_text(json.dumps(summary))
    conn.load_from_lerobot("robot", sources, tag_name="before")
    original = dataset_module._frame_control_stats
    scans = []

    def control_stats(*args):
        scans.append(list(args[2]))
        return original(*args)

    monkeypatch.setattr(dataset_module, "_frame_control_stats", control_stats)
    reader = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        assert scans == []
        assert int(reader[0]["index"]) == 0
        assert scans == []
        conn.append_to_lerobot("robot", source(tmp_path / "third"), tag_name="after")
        stats = reader.meta.stats
        assert stats["index"]["mean"] == pytest.approx([4.5])
        assert stats["index"]["count"].tolist() == [10]
        assert stats["index"]["min"].tolist() == [0]
        assert reader.meta.stats is stats
        assert scans == [["task_index" if case == "reordered_tasks" else "index"]]
        assert stats["task_index"]["mean"] == pytest.approx([0.5 if case == "reordered_tasks" else 1.1])
        assert "_stats_loader" not in reader.meta.__getstate__()
        assert len(scans) == 1
    finally:
        reader.close()

    for tag, mean in (("before", 4.5), ("after", 7), (None, 7)):
        reader = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name=tag)
        try:
            assert reader.meta.stats["index"]["mean"] == pytest.approx([mean])
        finally:
            reader.close()


def test_legacy_internal_cache_is_ignored_and_append_keeps_schema(setup, monkeypatch):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    name = aggregate._READ_CONTROL_STATS_COLUMN
    plan_merge = aggregate._plan_merge

    def legacy_plan(*args, **kwargs):
        metadata = plan_merge(*args, **kwargs)
        table = metadata["datasets_table"]
        metadata["datasets_table"] = table.set_column(
            table.schema.get_field_index(name), table.schema.field(name),
            pa.array(["invalid legacy cache"] * table.num_rows))
        return metadata

    with monkeypatch.context() as old_writer:
        old_writer.setattr(aggregate, "_DATASETS_SCHEMA", aggregate._DATASETS_SCHEMA.append(
            pa.field(name, pa.string(), metadata={b"description":
                     aggregate._READ_CONTROL_STATS_DESCRIPTION.encode("utf-8")})))
        old_writer.setattr(aggregate, "_plan_merge", legacy_plan)
        conn.load_from_lerobot("robot", sources[0], tag_name="before")

    (Path(sources[1][7:]) / "notes.txt").write_text("ordinary text")
    with pytest.raises(ValueError, match="reserved extra_dataset_fields"):
        conn.append_to_lerobot("robot", sources[1], extra_dataset_fields={name: "notes.txt"})
    conn.append_to_lerobot("robot", sources[1], tag_name="after")
    datasets = rows(conn, "robot_datasets").sort_by("id")
    assert datasets[name].to_pylist() == ["invalid legacy cache", None]
    assert len(datasets.column_names) == 7
    for tag, mean in (("before", 2), ("after", 4.5)):
        reader = LegacyMultiDataset(conn.get_table("robot_frames"), tag_name=tag)
        try:
            assert reader.meta.stats["index"]["mean"] == pytest.approx([mean])
        finally:
            reader.close()


def test_user_read_control_stats_remains_text(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    for uri in sources:
        (Path(uri[7:]) / "notes.txt").write_text("ordinary text")
    extra = {"read_control_stats": "notes.txt"}
    conn.load_from_lerobot("robot", sources[0], extra_dataset_fields=extra)

    conn.append_to_lerobot("robot", sources[1], extra_dataset_fields=extra)
    datasets = rows(conn, "robot_datasets")
    assert datasets["read_control_stats"].to_pylist() == ["ordinary text"] * 2
    assert aggregate._READ_CONTROL_STATS_COLUMN not in datasets.column_names
    reader = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        assert reader.reader.meta.stats["index"]["mean"] == pytest.approx([4.5])
        assert reader.reader.meta.stats["episode_index"]["mean"] == pytest.approx([1.6])
    finally:
        reader.close()
    with closing(pm.PaimonLeRobotDataset(
            conn.get_table("robot_frames"), dataset_index=0)) as selected:
        assert selected.meta.stats["index"]["mean"] == pytest.approx([2.0])
        assert selected.meta.stats["episode_index"]["mean"] == pytest.approx([0.6])


def test_append_rejects_legacy_user_column_named_internal_stats(setup):
    from pypaimon.schema.schema_change import SchemaChange

    conn, sources = setup
    path = Path(sources[0][7:]) / "notes.txt"
    path.write_text("ordinary text")
    name = aggregate._READ_CONTROL_STATS_COLUMN
    conn.load_from_lerobot("robot", sources[0], extra_dataset_fields={"notes": "notes.txt"})
    conn.catalog.alter_table("default.robot_datasets", [SchemaChange.rename_column("notes", name)])

    with pytest.raises(ValueError, match="existing column is user-defined"):
        conn.append_to_lerobot("robot", sources[1])
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 2
    datasets = rows(conn, "robot_datasets")
    assert datasets.num_rows == 1
    assert datasets[name].to_pylist() == ["ordinary text"]


@pytest.mark.parametrize("setup", [20], indirect=True)
def test_append_mixed_fps_group_remains_readable(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("robot", [sources[0]])
    conn.append_to_lerobot("robot", sources[1])

    dataset = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        assert dataset.fps is None
        assert dataset.episode_fps == (10, 10, 20, 20)
        assert "fps_mode" not in dataset.reader.meta.info
        assert [float(item["timestamp"]) for item in dataset.reader.get_items([5, 6])] == (
            pytest.approx([0, 0.05]))
    finally:
        dataset.close()


@pytest.mark.parametrize("manual_recovery", [False, True])
def test_append_recovers_after_episode_commit_failure(setup, manual_recovery):
    conn, sources = setup
    conn.load_from_lerobot("robot", [sources[0]])
    original_commit = aggregate._commit_messages
    calls = 0

    def fail_on_episode(commit, messages):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("injected Episode commit failure")
        return original_commit(commit, messages)

    recovery_patch = (patch.object(aggregate, "_recover_incomplete_append", return_value=[])
                      if manual_recovery else nullcontext())
    with patch.object(aggregate, "_commit_messages", side_effect=fail_on_episode), recovery_patch:
        with pytest.raises(RuntimeError, match="injected Episode commit failure"):
            conn.append_to_lerobot("robot", sources[1])

    if manual_recovery:
        assert rows(conn, "robot_frames").num_rows == 10
        with pytest.raises(ValueError, match="incomplete frames"):
            conn.append_to_lerobot("robot", sources[1])
        assert conn.recover_lerobot_append("robot") == ["frames"]
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 2
    assert rows(conn, "robot_datasets").num_rows == 1
    conn.append_to_lerobot("robot", sources[1])
    assert rows(conn, "robot_frames").num_rows == 10


def test_append_twice_keeps_source_keys_and_training_order(setup, tmp_path):
    conn, sources = setup
    third = source(tmp_path / "third", value=40)
    conn.load_from_lerobot("robot", [sources[0]])
    conn.append_to_lerobot("robot", sources[1])
    conn.append_to_lerobot("robot", third)

    frames = frame_rows(conn, "robot_frames")
    assert frames["dataset_index"].to_pylist() == [0] * 5 + [1] * 5 + [2] * 5
    assert frames["index"].to_pylist() == list(range(5)) * 3
    assert_dataset_uuids(conn, "robot", 3)

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    dataset = LegacyMultiDataset(conn.get_table("robot_frames"))
    try:
        assert len(dataset) == 15
        indices = [4, 5, 9, 10, 14]
        assert [item["index"].item() for item in dataset.reader.get_items(indices)] == indices
    finally:
        dataset.close()


def test_single_source_feature_named_dataset_id(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    info_path = root / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["dataset_id"] = {
        "dtype": "int64", "shape": [1], "names": None,
    }
    info_path.write_text(json.dumps(info))
    data_path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(data_path).append_column(
        "dataset_id", pa.array([7] * 5, type=pa.int64()))
    pq.write_table(data, data_path)

    with pytest.raises(ValueError, match="reserved dataset_id column"):
        conn.load_from_lerobot("single", sources[0])


def test_transform_frames_preserves_unlabelled_subtasks():
    dataset_id = str(uuid.uuid4())
    batch = pa.table({
        "index": pa.array([0, 1], type=pa.int64()),
        "episode_index": pa.array([0, 0], type=pa.int64()),
        "task_index": pa.array([0, 0], type=pa.int64()),
        "subtask_index": pa.array([0, None], type=pa.int64()),
    })

    converted = _transform_frames(dataset_id, batch, 0)

    assert converted["index"].to_pylist() == [0, 1]
    assert converted["episode_index"].to_pylist() == [0, 0]
    assert converted["dataset_id"].to_pylist() == [dataset_id] * 2
    assert "source_index" not in converted.column_names
    assert converted["task_index"].to_pylist() == [0, 0]
    assert converted["subtask_index"].to_pylist() == [0, None]


@pytest.fixture(scope="module")
def ray_cluster():
    ray = pytest.importorskip("ray")
    started = not ray.is_initialized()
    if started:
        ray.init(address="local", num_cpus=2, include_dashboard=False,
                 object_store_memory=100 * 1024 * 1024)
    try:
        yield ray
    finally:
        if started:
            ray.shutdown()


@pytest.fixture
def import_parallelism(request):
    if request.param > 1:
        request.getfixturevalue("ray_cluster")
    return request.param


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_numbering_stats_and_training(setup, import_parallelism):
    conn, sources = setup
    conn.load_from_lerobot("merged", sources, batch_size=2, tag_name="train",
                           parallelism=import_parallelism)
    data = frame_rows(conn, "merged_frames")
    assert data["index"].to_pylist() == list(range(5)) * 2
    assert data["episode_index"].to_pylist() == [0, 0, 1, 1, 1] * 2
    assert data["dataset_index"].to_pylist() == [0] * 5 + [1] * 5
    assert "source_index" not in data.column_names
    assert data["frame_index"].to_pylist() == [0, 1, 0, 1, 2] * 2
    assert data["task_index"].to_pylist() == [0, 0, 1, 1, 1] * 2
    assert data["subtask_index"].to_pylist() == [0, 1, 0, 1, 0] * 2
    assert set(conn.catalog.list_tables("default")) == {
        "merged_frames", "merged_episodes", "merged_datasets"}
    episodes = episode_rows(conn, "merged_episodes")
    assert "fps" not in episodes.column_names
    assert episodes["dataset_index"].to_pylist() == [0, 0, 1, 1]
    assert episodes["episode_index"].to_pylist() == [0, 1, 0, 1]
    assert "source_frame_from_index" not in episodes.column_names
    assert "source_frame_to_index" not in episodes.column_names
    datasets = rows(conn, "merged_datasets").sort_by("id")
    assert datasets.column_names == [
        "id", "name", "info", "tasks", "subtasks", "stats"]
    assert datasets["name"].to_pylist() == [None, None]
    assert "fps" not in datasets.column_names
    assert [json.loads(value)["fps"] for value in datasets["info"].to_pylist()] == [10, 10]
    assert [json.loads(value)["total_frames"] for value in
            datasets["info"].to_pylist()] == [5, 5]
    assert [len(value) for value in datasets["tasks"].to_pylist()] == [2, 2]
    assert [len(value) for value in datasets["subtasks"].to_pylist()] == [2, 2]
    assert [len(json.loads(value)) for value in
            datasets["stats"].to_pylist()] == [6, 6]
    assert "source_episode_patch_json" not in episodes.column_names
    assert conn.catalog.get_tag(
        conn._identifier("merged_datasets"), "train").snapshot.id == 1
    assert episodes["dataset_from_index"].to_pylist() == [0, 2, 0, 2]
    assert episodes["dataset_to_index"].to_pylist() == [2, 5, 2, 5]
    assert not any(c.startswith("stats/") for c in episodes.column_names)
    episode_stats = [variant_value(value) for value in episodes["stats"].to_pylist()]
    assert [item["index"]["mean"] for item in episode_stats] == [
        [0.5], [3.0], [0.5], [3.0]]
    assert all(item["index"]["q50"] == [0.0] for item in episode_stats)
    assert metadata(conn, "stats")["task_index"]["mean"] == pytest.approx([1.1])
    pytest.importorskip("datasets")
    torch = pytest.importorskip("torch")
    dataset = LegacyMultiDataset(
        conn.get_table("merged_frames"), tag_name="train",
        delta_timestamps={"action": [-0.1, 0, 0.1]})
    info = dataset.reader.meta.info
    assert info["fps"] == 10
    assert (info["total_frames"], info["total_episodes"], info["total_tasks"]) == (10, 4, 3)
    assert info["splits"] == {"train": "0:4"}
    assert info["total_subtasks"] == 3
    stats = dataset.reader.meta.stats
    for name in ("index", "episode_index", "task_index", "subtask_index", "observation.state", "action"):
        values = np.array(([0, 0, 1, 1, 1, 1, 1, 2, 2, 2] if name == "task_index"
                           else [0, 1, 0, 1, 0, 1, 2, 1, 2, 1] if name == "subtask_index"
                           else [0, 0, 1, 1, 1, 2, 2, 3, 3, 3]
                           if name == "episode_index"
                           else list(range(10)) if name == "index"
                           else data[name].to_pylist()))
        np.testing.assert_allclose(stats[name]["mean"], np.atleast_1d(values.mean(0)))
        np.testing.assert_allclose(stats[name]["std"], np.atleast_1d(values.std(0)))
        assert "q50" not in stats[name]
    assert dataset.reader.meta.tasks.index.tolist() == ["pick", "place", "stack"]
    assert dataset[5]["task"] == "place"
    assert dataset[7]["task"] == "stack"
    assert dataset[5]["action_is_pad"].tolist() == [True, False, False]
    batch = next(iter(dataset.to_dataloader(batch_size=3, num_workers=0)))
    assert batch["action"].shape == (3, 3, 2)
    assert batch["action"].dtype == torch.float32
    selected = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train", episodes=[2])
    assert len(selected) == 2
    assert selected[0]["episode_index"].item() == 2


def test_merge_keeps_source_specific_episode_statistics_in_variant(setup):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        name = "stats/source_%d/mean" % index
        table = table.append_column(name, pa.array([[index + 0.5]] * 2))
        table = table.append_column("meta/episodes/chunk_index", pa.array([index] * 2))
        table = table.append_column("data/vendor_%d" % index, pa.array(["source"] * 2))
        pq.write_table(table, path)

    conn.load_from_lerobot("merged", sources)
    episodes = episode_rows(conn, "merged_episodes")
    assert episodes.schema.field("stats").type == aggregate._VARIANT_TYPE
    assert next(field for field in PaimonSchema.from_pyarrow_schema(episodes.schema).fields
                if field.name == "stats").type.type == "VARIANT"
    assert all(episodes.schema.field(name).type == aggregate._VARIANT_TYPE
               for name in ("meta", "data", "videos", "stats"))
    assert not any(name.startswith(("meta/", "data/", "videos/", "stats/"))
                   for name in episodes.column_names)
    for row in episodes.to_pylist():
        stats = variant_value(row["stats"])
        source_path = Path(sources[row["dataset_index"]][7:])
        source_episodes = pq.read_table(
            source_path / "meta/episodes/chunk-000/file-000.parquet").to_pylist()
        original = source_episodes[row["episode_index"]]
        expected = {}
        for name, value in original.items():
            if name.startswith("stats/"):
                feature, statistic = name[6:].rsplit("/", 1)
                expected.setdefault(feature, {})[statistic] = value
        assert stats == expected
        assert stats["source_%d" % row["dataset_index"]]["mean"] == [
            row["dataset_index"] + 0.5]
        assert stats["index"]["q50"] == [0.0]
        assert variant_value(row["meta"]) == {"episodes/chunk_index": row["dataset_index"]}
        assert variant_value(row["data"]) == {
            "chunk_index": 0, "file_index": 0,
            "vendor_%d" % row["dataset_index"]: "source"}
        assert variant_value(row["videos"]) == {}
    merged_stats = metadata(conn, "stats")
    np.testing.assert_allclose(merged_stats["index"]["mean"], [4.5])


def test_episode_variant_preserves_uint64(setup):
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    table = pq.read_table(path).append_column(
        "meta/large_id", pa.array([2**64 - 1, None], type=pa.uint64()))
    pq.write_table(table, path)

    conn.load_from_lerobot("merged", [sources[0]])
    episodes = episode_rows(conn, "merged_episodes").to_pylist()
    assert variant_value(episodes[0]["meta"])["large_id"] == Decimal(2**64 - 1)
    assert variant_value(episodes[1]["meta"])["large_id"] is None


@pytest.mark.parametrize("name,values", [
    ("data/checksum", pa.array([b"\xff", None], type=pa.binary())),
    ("meta/captured_at", pa.array(
        [1700000000123456789, None], type=pa.timestamp("ns", tz="UTC"))),
    ("stats/measurement/mean", pa.array(
        [Decimal("123456789.123"), None], type=pa.decimal128(12, 3))),
    ("camera_intrinsics/head_left", pa.array([b"invalid", None])),
])
def test_merge_rejects_non_json_episode_fields_before_create(setup, name, values):
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column(name, values), path)

    with pytest.raises(ValueError, match=(
            "source 0 Episode field .* must use a JSON-native Arrow type")):
        conn.load_from_lerobot("merged", sources)

    for suffix in ("_frames", "_datasets", "_episodes"):
        with raises_catalog_error(conn.catalog, TableNotExistException, 404):
            conn.get_table("merged" + suffix)


def test_merge_reordered_source_tasks_match_published_stats(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/tasks.parquet"
    tasks = pq.read_table(path)
    pq.write_table(tasks.take(pa.array([1, 0])), path)

    conn.load_from_lerobot("merged", sources)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        assert reader.meta.tasks.index.tolist() == ["pick", "place", "stack"]
        task_ids = [int(row["task_index"]) for row in reader.get_items(range(len(reader)))]
        assert task_ids == [0, 0, 1, 1, 1, 1, 1, 2, 2, 2]
        np.testing.assert_allclose(reader.meta.stats["task_index"]["mean"],
                                   [np.mean(task_ids)])
        assert [reader[index]["task"] for index in (0, 2, 5, 7)] == [
            "pick", "place", "place", "stack"]
    finally:
        reader.close()


@pytest.mark.parametrize("component", ["tasks", "subtasks", "episodes"])
def test_merge_ignores_producer_metadata(setup, component):
    conn, sources = setup
    root = Path(sources[1][7:]) / "meta"
    path = root / ("episodes/chunk-000/file-000.parquet" if component == "episodes"
                   else component + ".parquet")
    table = pq.read_table(path)
    schema_metadata = dict(table.schema.metadata or {})
    if component == "episodes":
        schema_metadata[b"producer"] = b"another-exporter"
    else:
        pandas_metadata = json.loads(schema_metadata[b"pandas"])
        pandas_metadata["pandas_version"] = "1.5.0"
        schema_metadata[b"pandas"] = json.dumps(pandas_metadata).encode()
    pq.write_table(table.replace_schema_metadata(schema_metadata), path)
    conn.load_from_lerobot("merged", sources)
    assert rows(conn, "merged_frames").num_rows == 10
    assert rows(conn, "merged_episodes").num_rows == 4
    for kind, expected in (("task", ["pick", "place", "stack"]),
                           ("subtask", ["reach", "grasp", "release"])):
        assert vocabulary(conn, kind).index.tolist() == expected


@pytest.mark.parametrize("custom_source", [0, 1])
def test_merge_normalizes_task_text_columns(setup, custom_source):
    conn, sources = setup
    root = Path(sources[custom_source][7:]) / "meta"
    for kind in ("task", "subtask"):
        path = root / (kind + "s.parquet")
        frame = pq.read_table(path).to_pandas()
        frame.index.name = "instruction"
        pq.write_table(pa.Table.from_pandas(frame), path)
    conn.load_from_lerobot("merged", sources)
    data = frame_rows(conn, "merged_frames")
    assert data["task_index"].to_pylist() == [0, 0, 1, 1, 1] * 2
    assert data["subtask_index"].to_pylist() == [0, 1, 0, 1, 0] * 2
    for kind, expected in (("task", ["pick", "place", "stack"]),
                           ("subtask", ["reach", "grasp", "release"])):
        assert vocabulary(conn, kind).index.tolist() == expected
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    dataset = LegacyMultiDataset(conn.get_table("merged_frames"))
    assert dataset[5]["task"] == "place"
    assert dataset[7]["task"] == "stack"


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_invalid_commit_options_fail_before_preparing_files(setup, import_parallelism):
    from pypaimon.multimodal.lerobot import aggregate, ray_loader

    conn, sources = setup
    with patch.object(aggregate, "_prepare_dataset") as serial, \
            patch.object(ray_loader, "_prepare_sources_ray") as parallel:
        with pytest.raises(ValueError):
            conn.load_from_lerobot(
                "merged", sources, parallelism=import_parallelism,
                options={"commit.max-retries": "invalid"})
        serial.assert_not_called()
        parallel.assert_not_called()
    table = conn.get_table("merged_frames").raw_table
    assert table.snapshot_manager().get_latest_snapshot() is None


@pytest.mark.parametrize("native, key, value", [
    (False, "commit.max-retries", "invalid"),
    (False, "commit.timeout", "invalid"),
    (False, "commit.min-retry-wait", "invalid"),
    (False, "commit.max-retry-wait", "invalid"),
    (True, "commit.max-retries", "-1"),
    (True, "commit.max-retries", "4294967296"),
    (True, "commit.max-retries", " 3 "),
])
def test_invalid_commit_options_leave_no_data_files(tmp_path, native, key, value):
    if native:
        pytest.importorskip("pypaimon_rust")
    warehouse = tmp_path / "warehouse"
    conn = pm.connect(options={"warehouse": str(warehouse), "native.enabled": native})
    with pytest.raises(ValueError):
        conn.load_from_lerobot("robot", source(tmp_path / "input"), parallelism=1,
                               options={key: value})
    assert conn.get_table("robot_frames").raw_table.latest_snapshot() is None
    assert not any(path.is_file() for path in warehouse.rglob("bucket-*/*"))


def test_append_invalid_datasets_commit_option_leaves_no_new_files(setup, tmp_path):
    from pypaimon.schema.schema_change import SchemaChange

    conn, sources = setup
    conn.load_from_lerobot("robot", sources[0])
    conn.catalog.alter_table("default.robot_datasets", [
        SchemaChange.set_option("commit.max-retries", "invalid"),
    ])

    def data_files():
        return {path for path in (tmp_path / "warehouse").rglob("bucket-*/*") if path.is_file()}

    before = data_files()
    assert before
    with pytest.raises(ValueError, match="invalid"):
        conn.append_to_lerobot("robot", sources[1], parallelism=1)
    assert data_files() == before


def test_native_commit_durations_use_native_parser(tmp_path):
    pytest.importorskip("pypaimon_rust")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse"), "native.enabled": True})
    conn.load_from_lerobot("robot", source(tmp_path / "input"), parallelism=1, options={
        "commit.timeout": "9223372036854775807", "commit.min-retry-wait": "100 millis",
    })
    assert rows(conn, "robot_frames").num_rows == 5


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_accepts_reordered_fields_and_control_quantiles(setup, import_parallelism):
    conn, sources = setup
    root = Path(sources[1][7:])
    info_path = root / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"] = dict(reversed(list(info["features"].items())))
    info_path.write_text(json.dumps(info))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.select([
        name for name in reversed(episodes.column_names) if not name.endswith("/q50")]), path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    data = frame_rows(conn, "merged_frames")
    assert data["index"].to_pylist() == list(range(5)) * 2
    assert data["observation.state"].to_pylist() == [
        [float(offset + i), float(i)] for offset in (0, 20) for i in range(5)]
    episodes = episode_rows(conn, "merged_episodes")
    assert episodes["dataset_from_index"].to_pylist() == [0, 2, 0, 2]
    assert not any(name.endswith("/q50") for name in episodes.column_names)


@pytest.mark.parametrize("large_source", [0, 1])
def test_merge_accepts_large_string_labels(setup, large_source):
    conn, sources = setup
    for kind in ("task", "subtask"):
        path = Path(sources[large_source][7:]) / ("meta/" + kind + "s.parquet")
        data = pq.read_table(path)
        fields = [field.with_type(pa.large_string()) if field.name == kind else field
                  for field in data.schema]
        pq.write_table(data.cast(pa.schema(fields, metadata=data.schema.metadata)), path)
    conn.load_from_lerobot("merged", sources)
    for kind, labels in (("task", ["pick", "place", "stack"]),
                         ("subtask", ["reach", "grasp", "release"])):
        assert vocabulary(conn, kind).index.tolist() == labels
    assert rows(conn, "merged_frames").num_rows == 10


def test_merge_preserves_integer_statistics(setup):
    conn, sources = setup
    extremes = [2**53 + 1, 2**53 + 3]
    for uri, value in zip(sources, extremes):
        root = Path(uri[7:])
        path = root / "meta/info.json"
        info = json.loads(path.read_text())
        info["features"]["observation.state"]["dtype"] = "int64"
        path.write_text(json.dumps(info))
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        data = data.set_column(data.schema.get_field_index("observation.state"),
                               "observation.state", pa.array([[value, value]] * 5,
                                                             type=pa.list_(pa.int64())))
        pq.write_table(data, path)
        path = root / "meta/stats.json"
        stats = json.loads(path.read_text())
        stats["observation.state"] = {
            "min": [value, value], "max": [value, value],
            "mean": [float(value)] * 2, "std": [0.0, 0.0], "count": [5]}
        path.write_text(json.dumps(stats))
    conn.load_from_lerobot("merged", sources)
    stats = metadata(conn, "stats")["observation.state"]
    np.testing.assert_array_equal(stats["min"], [extremes[0]] * 2)
    np.testing.assert_array_equal(stats["max"], [extremes[1]] * 2)
    np.testing.assert_array_equal(stats["count"], [10])
    assert frame_rows(conn, "merged_frames")["observation.state"].to_pylist() == [
        [value, value] for value in extremes for unused in range(5)]
    assert _batch_stats(extremes)["min"] == [extremes[0]]
    from pypaimon.multimodal.lerobot.aggregate import _merge_stats
    summary = dict(stats, count=[2**53 + 1])
    assert _merge_stats([summary, summary])["count"] == [2 * (2**53 + 1)]


@pytest.mark.parametrize("field", ["codebase_version", "features"])
def test_incompatible_sources_fail_before_creation(setup, field):
    conn, sources = setup
    root = Path(sources[1][7:])
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    if field == "features":
        info[field]["action"]["dtype"] = "int64"
    else:
        info[field] = "v3.1"
    path.write_text(json.dumps(info))
    with pytest.raises(ValueError):
        conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


def test_missing_stats_and_existing_target(setup):
    conn, sources = setup
    for source in sources:
        (Path(source[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_stats")
    with pytest.raises(ValueError, match="already exists"):
        conn.load_from_lerobot("merged", sources)
    assert rows(conn, "merged_frames").num_rows == 10


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("missing_index", [0, 1])
def test_import_stores_datasets_with_and_without_statistics(setup, append, missing_index):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    (Path(sources[missing_index][7:]) / "meta/stats.json").unlink()
    if append:
        conn.load_from_lerobot("robot", sources[0], tag_name="before")
        before = group_versions(conn, "robot")
        conn.append_to_lerobot("robot", sources[1], dry_run=True)
        assert group_versions(conn, "robot") == before
        conn.append_to_lerobot("robot", sources[1])
    else:
        conn.load_from_lerobot("robot", sources, dry_run=True)
        assert conn.catalog.list_databases() == []
        conn.load_from_lerobot("robot", sources)

    table = conn.get_table("robot_frames")
    stored = rows(conn, "robot_datasets").sort_by("id")["stats"].to_pylist()
    assert stored[missing_index] is None
    assert stored[1 - missing_index] is not None
    with closing(LegacyMultiDataset(table)) as reader:
        assert len(reader) == 10
        assert int(reader[0]["index"]) == 0
        with pytest.raises(ValueError, match="Dataset %d .*missing statistics.*dataset_index" % missing_index):
            _ = reader.meta.stats
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=missing_index)) as missing:
        assert missing.meta.stats is None
        assert int(missing[0]["index"]) == 0
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=1 - missing_index)) as available:
        np.testing.assert_allclose(available.meta.stats["action"]["mean"], [2., -2.])
    if append:
        with closing(pm.PaimonLeRobotDataset(table, tag_name="before")) as tagged:
            assert len(tagged) == 5
            if missing_index == 0:
                assert tagged.meta.stats is None
            else:
                np.testing.assert_allclose(tagged.meta.stats["action"]["mean"], [2., -2.])


@pytest.mark.parametrize("summary, reason", [
    (None, "missing statistics for feature"),
    ({"count": [5], "q01": [0.0, -4.0], "q99": [4.0, 0.0]}, "missing max, mean, min, std"),
])
def test_append_allows_partial_feature_statistics(setup, summary, reason):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    if summary is None:
        del stats["action"]
    else:
        stats["action"] = summary
    path.write_text(json.dumps(stats))

    conn.load_from_lerobot("robot", sources[0])
    conn.append_to_lerobot("robot", sources[1], dataset_name="second")

    assert rows(conn, "robot_frames").num_rows == 10
    assert json.loads(rows(conn, "robot_datasets").sort_by("id")["stats"][1].as_py()) == stats
    table = conn.get_table("robot_frames")
    with closing(LegacyMultiDataset(table)) as reader:
        assert int(reader[5]["index"]) == 5
        with pytest.raises(ValueError, match="Dataset 1.*second.*" + reason):
            _ = reader.meta.stats
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=1)) as selected:
        action = selected.meta.stats.get("action")
        if summary is None:
            assert action is None
        else:
            assert {key: value.tolist() for key, value in action.items()} == summary


def test_whole_group_reuses_partial_statistics_from_a_single_feature_source(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    add_frame_feature(sources[1], "score", "float32", [0.] * 5)
    path = Path(sources[1][7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["score"] = {"count": [5], "q01": [0.0], "q99": [0.0]}
    path.write_text(json.dumps(stats))

    conn.load_from_lerobot("robot", sources)
    with closing(LegacyMultiDataset(conn.get_table("robot_frames"))) as reader:
        assert {key: value.tolist() for key, value in reader.meta.stats["score"].items()} == stats["score"]


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("changes,reason", [
    ({"count": [0]}, "count must be one positive integer"),
    ({"min": [0.0]}, "statistic shapes must match"),
    ({"min": [0.0], "max": [4.0], "mean": [2.0], "std": [1.0]},
     "statistics shapes must match across Datasets"),
])
def test_invalid_source_statistics_are_preserved_until_merge(setup, append, changes, reason):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["action"].update(changes)
    path.write_text(json.dumps(stats))

    if append:
        conn.load_from_lerobot("robot", sources[0])
        before = group_versions(conn, "robot")
        conn.append_to_lerobot("robot", sources[1], dry_run=True)
        assert group_versions(conn, "robot") == before
        conn.append_to_lerobot("robot", sources[1], dataset_name="second")
    else:
        conn.load_from_lerobot("robot", sources, dry_run=True)
        assert conn.catalog.list_databases() == []
        conn.load_from_lerobot("robot", sources, dataset_name=["first", "second"])

    assert json.loads(rows(conn, "robot_datasets").sort_by("id")["stats"][1].as_py()) == stats
    table = conn.get_table("robot_frames")
    with closing(LegacyMultiDataset(table)) as reader:
        assert len(reader) == 10
        with pytest.raises(ValueError, match="Dataset 1.*second.*'action'.*" + reason):
            _ = reader.meta.stats
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=1)) as selected:
        assert {key: value.tolist() for key, value in selected.meta.stats["action"].items()} == stats["action"]


def test_selected_source_stats_match_local_control_indices(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("robot", sources[0])
    conn.append_to_lerobot("robot", sources[1])
    original = json.loads((Path(sources[1][7:]) / "meta/stats.json").read_text())

    table = conn.get_table("robot_frames")
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=1)) as reader:
        items = reader.get_items(range(len(reader)))
        assert [int(item["index"]) for item in items] == list(range(5))
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            expected = _batch_stats([int(item[name]) for item in items])
            for metric, values in expected.items():
                np.testing.assert_allclose(reader.meta.stats[name][metric], values)
        for metric, values in original["action"].items():
            np.testing.assert_allclose(reader.meta.stats["action"][metric], values)

    stored = rows(conn, "robot_datasets").sort_by("id")["stats"][1].as_py()
    assert json.loads(stored) == original


@pytest.mark.parametrize("source_count, ordinal", [(1, 0), (2, 0), (2, 1)])
@pytest.mark.parametrize("name", ["index", "episode_index", "task_index", "subtask_index"])
def test_single_reader_scans_missing_local_statistics_once(
        setup, source_count, ordinal, name):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    root = Path(sources[ordinal][7:])
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    del stats[name]
    path.write_text(json.dumps(stats))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.select([field for field in episodes.column_names
                                   if not field.startswith("stats/%s/" % name)]), path)
    conn.load_from_lerobot("robot", sources[:source_count], tag_name="train")
    before = rows(conn, "robot_datasets").to_pylist()
    with closing(pm.PaimonLeRobotDataset(
            conn.get_table("robot_frames"), dataset_index=ordinal, tag_name="train")) as dataset:
        expected = _batch_stats([int(item[name]) for item in dataset.get_items(range(len(dataset)))])
        with patch.object(dataset_module, "_local_frame_control_stats",
                          wraps=dataset_module._local_frame_control_stats) as scan:
            actual = dataset.meta.stats[name]
            assert dataset.meta.stats[name] is actual
            scan.assert_called_once()
            assert scan.call_args[0][2] == [name]
        for metric, value in expected.items():
            np.testing.assert_allclose(actual[metric], value)
    assert rows(conn, "robot_datasets").to_pylist() == before


@pytest.mark.parametrize("tag_name", [None, "train"])
@pytest.mark.parametrize("sparse", [False, True])
def test_single_reader_rebuilds_missing_task_stats_after_vocabulary_reordering(setup, tag_name, sparse):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    import pickle
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    root = Path(sources[1][7:])
    for singular, labels in (("task", ["place", "pick"]), ("subtask", ["grasp", "reach"])):
        indices = [9, 17] if sparse and singular == "task" else [0, 1]
        pq.write_table(pa.table({singular + "_index": indices, singular: labels}),
                       root / ("meta/" + singular + "s.parquet"))
    if sparse:
        path = root / "data/chunk-000/file-000.parquet"
        frames = pq.read_table(path)
        frames = frames.set_column(frames.schema.get_field_index("task_index"), "task_index",
                                   pa.array([9, 9, 17, 17, 17]))
        frames = frames.set_column(frames.schema.get_field_index("subtask_index"), "subtask_index",
                                   pa.array([0, None, 0, 1, None], type=pa.int64()))
        pq.write_table(frames, path)
        path = root / "meta/info.json"
        info = json.loads(path.read_text())
        info["features"]["subtask_index"]["nullable"] = True
        path.write_text(json.dumps(info))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    episodes = episodes.set_column(episodes.schema.get_field_index("tasks"), "tasks",
                                   pa.array([["place"], ["pick"]]))
    missing = ("task_index", "subtask_index")
    pq.write_table(episodes.select([field for field in episodes.column_names
                                   if not any(field.startswith("stats/%s/" % name) for name in missing)]), path)
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    for name in missing:
        del stats[name]
    path.write_text(json.dumps(stats))
    conn.load_from_lerobot("robot", sources, tag_name="train")
    before = rows(conn, "robot_datasets").to_pylist()
    with closing(pm.PaimonLeRobotDataset(
            conn.get_table("robot_frames"), dataset_index=1, tag_name=tag_name)) as dataset:
        items = dataset.get_items(range(len(dataset)))
        # A later unpublished append must not change this reader's summary.
        frames = rows(conn, "robot_frames")
        extra = frames.filter(pc.equal(frames["dataset_id"], dataset.dataset_id)).slice(0, 1)
        conn.get_table("robot_frames").add(extra)
        with closing(pickle.loads(pickle.dumps(dataset))) as restored:
            with patch.object(dataset_module, "_local_frame_control_stats",
                              wraps=dataset_module._local_frame_control_stats) as read_stats:
                actual = restored.meta.stats
                assert restored.meta.stats is actual
                for name in missing:
                    expected = _batch_stats([int(item[name]) for item in items if item[name] is not None])
                    for metric, value in expected.items():
                        np.testing.assert_allclose(actual[name][metric], value)
                read_stats.assert_called_once()
                assert set(read_stats.call_args.args[2]) == set(missing)
    assert rows(conn, "robot_datasets").to_pylist() == before


@pytest.mark.parametrize("name", ["task_index", "subtask_index"])
def test_single_reader_filters_flat_episode_statistics(tmp_path, name):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    sources = [source(tmp_path / "a", frames=5), source(tmp_path / "b", frames=8)]
    path = tmp_path / "b/meta/stats.json"
    stats = json.loads(path.read_text())
    del stats[name]
    path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", sources)
    ids = rows(conn, "robot_datasets").sort_by("id")["id"].to_pylist()
    episodes = []
    for uri, identifier in zip(sources, ids):
        data = pq.read_table(Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet")
        episodes.append(data.append_column("dataset_id", pa.array([identifier] * data.num_rows)))
    conn.create_table("flat_episodes", data=pa.concat_tables(episodes), options={
        "row-tracking.enabled": "true", "data-evolution.enabled": "true", "bucket": "-1"})
    table = conn.get_table("robot_frames").copy({
        "pypaimon.lerobot.episodes-table": "default.flat_episodes"})
    with closing(pm.PaimonLeRobotDataset(table, dataset_index=1)) as dataset:
        expected = _batch_stats([int(item[name]) for item in dataset.get_items(range(len(dataset)))])
        actual = dataset.meta.stats[name]
        assert actual["count"].tolist() == [8]
        for metric, value in expected.items():
            np.testing.assert_allclose(actual[metric], value)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_single_source_metadata_opt_in(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("single", sources[0], dataset_name="single",
                           parallelism=import_parallelism)
    reader = pm.PaimonLeRobotDataset(conn.get_table("single_frames"))
    info = reader.reader.meta.info
    assert info["fps"] == 10
    assert "fps_mode" not in info
    assert [json.loads(value)["fps"] for value in
            rows(conn, "single_datasets")["info"].to_pylist()] == [10]
    assert episode_rows(conn, "single_episodes")["dataset_index"].to_pylist() == [0, 0]
    pytest.importorskip("datasets")
    assert reader.fps == 10
    assert reader.episode_fps == (10, 10)


@pytest.mark.parametrize("selector", ["dataset_id", "dataset_index"])
@pytest.mark.parametrize("ordinal", [0, 1])
@pytest.mark.parametrize("tag_name", [None, "train"])
def test_single_reader_selects_source_metadata_without_merging(setup, monkeypatch, selector, ordinal, tag_name):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    import pickle
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    conn.load_from_lerobot("group", sources, tag_name="train")
    source = rows(conn, "group_datasets").sort_by("id").to_pylist()[ordinal]
    expected = json.loads(source["stats"])

    def unexpected_merge(*args):
        raise AssertionError("A single-source reader must use stored statistics")

    monkeypatch.setattr(dataset_module, "_merged_source_stats", unexpected_merge)
    selection = {selector: source["id"] if selector == "dataset_id" else ordinal}
    reader = pm.PaimonLeRobotDataset(conn.get_table("group_frames"), tag_name=tag_name, **selection)
    try:
        assert len(reader) == 5
        assert reader.num_episodes == 2
        assert reader.dataset_id == source["id"]
        assert len(reader.meta.datasets) == 1
        assert reader.meta.info["total_frames"] == 5
        samples = reader.get_items([4, 0, 2, 2])
        assert [int(item["index"]) for item in samples] == [4, 0, 2, 2]
        assert [int(item["episode_index"]) for item in samples] == [1, 0, 1, 1]
        assert [int(item["task_index"]) for item in samples] == [1, 0, 1, 1]
        assert samples[1]["task"] == ("pick" if ordinal == 0 else "place")
        for actual in (reader.meta.stats, pickle.loads(pickle.dumps(reader.meta)).stats):
            assert actual.keys() == expected.keys()
            for name, stats in expected.items():
                assert actual[name].keys() == stats.keys()
                for key, value in stats.items():
                    np.testing.assert_allclose(actual[name][key], value)
    finally:
        reader.close()


def test_single_reader_requires_source_and_supports_local_episode_selection(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("group", sources)
    table = conn.get_table("group_frames")
    with pytest.raises(ValueError, match="PaimonMultiLeRobotDataset"):
        pm.PaimonLeRobotDataset(table)
    with pytest.raises(ValueError, match="either dataset_id or dataset_index"):
        pm.PaimonLeRobotDataset(table, dataset_id="unused", dataset_index=0)
    with pytest.raises(ValueError, match="dataset_id.*does not exist"):
        pm.PaimonLeRobotDataset(table, dataset_id="unknown")
    for index in (-1, True, 2, "1"):
        with pytest.raises(ValueError, match="dataset_index"):
            pm.PaimonLeRobotDataset(table, dataset_index=index)
    reader = pm.PaimonLeRobotDataset(table, dataset_index=1, episodes=[1])
    try:
        assert len(reader) == 3
        assert reader.num_episodes == 1
        assert [int(item["index"]) for item in reader.get_items(range(3))] == [2, 3, 4]
        assert int(reader[0]["episode_index"]) == 1
        assert reader[0]["task"] == "stack"
    finally:
        reader.close()


@pytest.mark.parametrize("num_workers", [0, 2])
def test_selected_source_dataloader_uses_local_windows(setup, num_workers):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("group", sources, tag_name="train")
    reader = pm.PaimonLeRobotDataset(
        conn.get_table("group_frames"), dataset_index=1, episodes=[1], tag_name="train",
        delta_timestamps={"action": [-0.1, 0, 0.1]})
    try:
        options = {"multiprocessing_context": "spawn"} if num_workers else {}
        batch = next(iter(reader.to_dataloader(batch_size=3, num_workers=num_workers, **options)))
        assert batch["index"].tolist() == [2, 3, 4]
        assert batch["episode_index"].tolist() == [1, 1, 1]
        assert batch["task_index"].tolist() == [1, 1, 1]
        assert batch["task"] == ["stack"] * 3
        assert batch["action"][:, :, 0].tolist() == [[2, 2, 3], [2, 3, 4], [3, 4, 4]]
    finally:
        reader.close()


def test_selected_source_without_stats_remains_none(setup, monkeypatch):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    conn, sources = setup
    for uri in sources:
        (Path(uri[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("group", sources)
    with patch.object(dataset_module, "_merged_source_stats", side_effect=AssertionError("Unexpected merge")):
        reader = pm.PaimonLeRobotDataset(conn.get_table("group_frames"), dataset_index=1)
        try:
            assert reader.meta.stats is None
            assert int(reader[0]["index"]) == 0
        finally:
            reader.close()


def test_single_reader_excludes_other_source_features(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    add_frame_feature(sources[1], "temperature", "float32", [20., 21., 22., 23., 24.])
    conn.load_from_lerobot("group", sources, tag_name="train")
    ids = rows(conn, "group_datasets").sort_by("id")["id"].to_pylist()
    first = pm.PaimonLeRobotDataset(conn.get_table("group_frames"), dataset_id=ids[0], tag_name="train")
    second = pm.PaimonLeRobotDataset(conn.get_table("group_frames"), dataset_id=ids[1], tag_name="train")
    try:
        assert "temperature" not in first.features
        assert "temperature" not in first.meta.stats
        assert "temperature" not in first[0]
        assert second[0]["temperature"].item() == 20.
        np.testing.assert_allclose(second.meta.stats["temperature"]["mean"], [22.])
    finally:
        first.close()
        second.close()


def test_source_info_remains_distinct_from_merged_info(setup):
    conn, sources = setup
    for ordinal, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/info.json"
        info = json.loads(path.read_text())
        info["vendor_extension"] = {"source": ordinal}
        path.write_text(json.dumps(info))
    conn.load_from_lerobot("merged", sources,
                           dataset_name=["move cup", "empty cup"])
    assert "vendor_extension" not in metadata(conn, "info")
    datasets = rows(conn, "merged_datasets").sort_by("id")
    assert datasets["name"].to_pylist() == ["move cup", "empty cup"]
    assert [json.loads(value)["vendor_extension"]["source"]
            for value in datasets["info"].to_pylist()] == [0, 1]


@pytest.mark.parametrize("dataset_index", [None, 0, 1])
def test_source_selection_derives_unequal_ranges_from_info(setup, dataset_index):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    path = root / "data/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).slice(0, 2), path)
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).slice(0, 1), path)
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    info.update(total_frames=2, total_episodes=1, splits={"train": "0:1"})
    path.write_text(json.dumps(info))
    for uri in sources:
        (Path(uri[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("merged", sources)
    dataset_type = LegacyMultiDataset if dataset_index is None else pm.PaimonLeRobotDataset
    selection = {} if dataset_index is None else {"dataset_index": dataset_index}
    reader = dataset_type(conn.get_table("merged_frames"), **selection)
    try:
        indices = list(range(7)) if dataset_index is None else (
            [0, 1] if dataset_index == 0 else list(range(5)))
        samples = reader.get_items(list(range(len(reader))))
        assert [int(sample["index"]) for sample in samples] == indices
        expected_episodes = ([0, 0, 1, 1, 2, 2, 2] if dataset_index is None
                             else [0, 0] if dataset_index == 0 else [0, 0, 1, 1, 1])
        assert [int(sample["episode_index"]) for sample in samples] == expected_episodes
    finally:
        reader.close()


@pytest.mark.parametrize("field,counts", [
    ("total_episodes", [1, 3]),
    ("total_frames", [4, 6]),
    ("total_frames", [6, 4]),
])
def test_source_info_counts_must_match_episode_layout(setup, field, counts):
    from pypaimon.multimodal.lerobot.dataset import _source_dataset_fps

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    conn.load_from_lerobot("merged", sources)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        for dataset, count in zip(reader.meta.datasets, counts):
            info = json.loads(dataset["info"])
            info[field] = count
            dataset["info"] = json.dumps(info)
        with pytest.raises(ValueError):
            _source_dataset_fps(reader.meta, reader.fps, 4)
    finally:
        reader.close()


def test_nested_lerobot_source_does_not_infer_business_name(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "episode-uuid" / "lerobot")
    conn.load_from_lerobot("merged", [uri])
    assert rows(conn, "merged_datasets")["name"].to_pylist() == [None]


def test_shared_business_label_does_not_merge_source_datasets(setup):
    conn, sources = setup
    conn.load_from_lerobot("merged", sources,
                           dataset_name=["same task", "same task"])
    datasets = rows(conn, "merged_datasets").sort_by("id")
    assert_dataset_uuids(conn, "merged", 2)
    assert datasets["name"].to_pylist() == ["same task", "same task"]
    assert episode_rows(conn, "merged_episodes")["episode_index"].to_pylist() == [
        0, 1, 0, 1]


def test_dataset_name_validate_before_source_access(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with patch("pypaimon.multimodal.lerobot.source._resolved_source",
               side_effect=AssertionError("source accessed")):
        with pytest.raises(ValueError, match="dataset_name"):
            conn.load_from_lerobot("merged", ["a", "b"],
                                   dataset_name=["only one name"])


@pytest.mark.parametrize("sources,parallelism", [([], 1), (["unused", "unused"], 0)])
def test_invalid_arguments_before_io(tmp_path, sources, parallelism):
    conn = pm.connect(options={"warehouse": str(tmp_path)})
    with patch("pypaimon.multimodal.lerobot.source._resolved_source", side_effect=AssertionError("source accessed")):
        with pytest.raises(ValueError):
            conn.load_from_lerobot("merged", sources, parallelism=parallelism)


@pytest.mark.parametrize("failure", ["write", "tag"])
def test_failure_does_not_publish_root_tag(setup, failure):
    from pypaimon.multimodal.lerobot import aggregate
    conn, sources = setup
    if failure == "write":
        prepare = aggregate._prepare_dataset
        calls = []

        def fail_second(*args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError("injected")
            return prepare(*args, **kwargs)
        target = patch.object(aggregate, "_prepare_dataset", side_effect=fail_second)
    else:
        target = patch("pypaimon.multimodal.lerobot.metadata._create_tag", side_effect=RuntimeError("injected"))
    with target, pytest.raises(RuntimeError, match="injected"):
        conn.load_from_lerobot("merged", sources, tag_name="train")
    table = conn.get_table("merged_frames").raw_table
    assert not table.tag_manager().tag_exists("train")
    if failure == "write":
        assert table.snapshot_manager().get_latest_snapshot() is None
    else:
        assert rows(conn, "merged_frames").num_rows == 10
    assert all(Path(uri[7:]).is_dir() for uri in sources)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_video_sources_with_identical_paths(tmp_path, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "a", video=True, value=0),
               source(tmp_path / "b", video=True, value=100)]
    conn.load_from_lerobot("merged", sources, batch_size=2, tag_name="train",
                           parallelism=import_parallelism)
    table = conn.get_table("merged_frames").raw_table
    imported = frame_rows(conn, "merged_frames")
    episodes = episode_rows(conn, "merged_episodes")
    assert not any(name.startswith("videos/") for name in episodes.column_names)
    for episode in episodes.to_pylist():
        video = variant_value(episode["videos"])
        assert set(video) == {"camera/" + suffix for suffix in (
            "chunk_index", "file_index", "from_timestamp", "to_timestamp")}
    if import_parallelism == 1:
        for source_index, uri in enumerate(sources):
            descriptor = VideoFrameDescriptor.deserialize(
                imported["camera"][source_index * 5].as_py()).payload_descriptor
            reader = table.file_io.uri_reader_factory.create(descriptor.uri)
            stored_mp4 = Blob.from_descriptor(reader, descriptor).to_data()
            original_mp4 = (Path(uri[7:]) /
                            "videos/camera/chunk-000/file-000.mp4").read_bytes()
            assert stored_mp4 == original_mp4
    dataset = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train", video_backend="pyav")
    assert dataset[0]["camera"].mean().item() < 0.05
    assert dataset[5]["camera"].mean().item() > 0.3
    assert dataset[5]["frame_index"].item() == 0
    import av
    for source_index, uri in enumerate(sources):
        path = Path(uri[7:]) / "videos/camera/chunk-000/file-000.mp4"
        with av.open(str(path)) as container:
            expected = [frame.to_ndarray(format="rgb24") for frame in container.decode(video=0)]
        for frame_index in (0, 4):
            actual = dataset[source_index * 5 + frame_index]["camera"].numpy()
            np.testing.assert_allclose(actual, expected[frame_index].transpose(2, 0, 1) / 255.0)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_mixed_fps_group_keeps_episode_rates(tmp_path, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "a", video=True, fps=25, frames=16),
               source(tmp_path / "b", video=True, fps=30, value=100, frames=16)]
    conn.load_from_lerobot("merged", sources, batch_size=2, tag_name="train",
                           parallelism=import_parallelism)
    info = metadata(conn, "info")
    assert info["fps"] is None
    assert "fps_mode" not in info
    datasets = rows(conn, "merged_datasets").sort_by("id")
    assert "fps" not in datasets.column_names
    assert [json.loads(value)["fps"] for value in
            datasets["info"].to_pylist()] == [25, 30]
    episodes = episode_rows(conn, "merged_episodes")
    assert "fps" not in episodes.column_names
    assert episodes["dataset_index"].to_pylist() == [0, 0, 1, 1]
    scoped = pm.PaimonLeRobotDataset(
        conn.get_table("merged_frames"), tag_name="train", dataset_index=1,
        video_backend="pyav")
    assert len(scoped) == 16
    assert scoped.fps == 30
    assert scoped[0]["index"].item() == 0
    assert scoped.episode_fps == (30, 30)
    dataset = LegacyMultiDataset(
        conn.get_table("merged_frames"), tag_name="train", video_backend="pyav",
        delta_timestamps={"action": [-0.2, 0, 0.2]})
    assert dataset.fps is None
    assert dataset.episode_fps == (25, 25, 30, 30)
    assert "video.fps" not in info["features"]["camera"]["info"]
    # 0.2 seconds means five frames at 25 FPS and six frames at 30 FPS.
    expected = {7: [2, 7, 7], 8: [8, 8, 13], 15: [10, 15, 15],
                16: [0, 0, 6], 23: [1, 7, 7]}
    for index, positions in expected.items():
        assert dataset[index]["action"][:, 0].tolist() == positions
    assert dataset[7]["action_is_pad"].tolist() == [False, False, True]
    assert dataset[16]["action_is_pad"].tolist() == [True, False, False]
    assert dataset[1]["timestamp"].item() == pytest.approx(1 / 25)
    assert dataset[17]["timestamp"].item() == pytest.approx(1 / 30)
    av = pytest.importorskip("av")
    for ordinal, directory in enumerate(("a", "b")):
        with av.open(str(tmp_path / directory / "videos/camera/chunk-000/file-000.mp4")) as container:
            reference = [frame.to_ndarray(format="rgb24") for frame in container.decode(video=0)]
        for index, frame in enumerate(reference):
            np.testing.assert_allclose(dataset[ordinal * 16 + index]["camera"].numpy(),
                                       frame.transpose(2, 0, 1) / 255.0)
    selected = LegacyMultiDataset(
        conn.get_table("merged_frames"), episodes=[2], video_backend="pyav",
        delta_timestamps={"action": [0, 1 / 30]})
    assert selected[0]["action"][:, 0].tolist() == [0, 1]
    assert next(iter(dataset.to_dataloader(batch_size=2, num_workers=0)))[
        "action"].shape == (2, 3, 2)
    with pytest.raises(ValueError, match="multiples of 1/25"):
        LegacyMultiDataset(
            conn.get_table("merged_frames"), tag_name="train",
            delta_timestamps={"action": [0.1]})


def test_vocabulary_columns_without_pandas_index_are_preserved(setup):
    conn, sources = setup
    for uri in sources:
        root = Path(uri[7:])
        for component in ("tasks", "subtasks"):
            path = root / ("meta/%s.parquet" % component)
            table = pq.read_table(path).replace_schema_metadata(None)
            pq.write_table(table, path)
    conn.load_from_lerobot("merged", sources)
    dataset = rows(conn, "merged_datasets").sort_by("id").to_pylist()[0]
    for component in ("tasks", "subtasks"):
        expected = pq.read_table(Path(sources[0][7:]) / ("meta/%s.parquet" % component))
        actual = dataset[component]
        assert actual == expected.select([component[:-1] + "_index", component[:-1]]).to_pylist()


def test_official_merge_reference_and_local_sources(tmp_path):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    module = pytest.importorskip("lerobot.datasets.lerobot_dataset")
    official = pytest.importorskip("lerobot.datasets.aggregate")
    roots = []
    for n in range(2):
        root = tmp_path / ("source%d" % n)
        dataset = module.LeRobotDataset.create(
            repo_id="test/source%d" % n, root=root, fps=10, use_videos=False,
            robot_type="test", features={
                "observation.state": {"dtype": "float32", "shape": (2,), "names": ["x", "y"]},
                "action": {"dtype": "float32", "shape": (2,), "names": ["x", "y"]},
            })
        for ep in range(2):
            for i in range(3):
                dataset.add_frame({
                    "observation.state": np.array([n, i], dtype=np.float32),
                    "action": np.array([i, -i], dtype=np.float32),
                    "task": ("pick", "place", "stack")[n + ep],
                })
            dataset.save_episode()
        dataset.finalize()
        roots.append(root)
    reference = tmp_path / "official"
    official.aggregate_datasets(
        repo_ids=["test/source0", "test/source1"], aggr_repo_id="test/merged",
        roots=roots, aggr_root=reference)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("merged", roots, tag_name="train", batch_size=2)
    expected = pa.concat_tables([pq.read_table(p) for p in sorted((reference / "data").rglob("*.parquet"))])
    actual = frame_rows(conn, "merged_frames")
    for name in expected.column_names:
        if name not in ("index", "episode_index", "task_index", "subtask_index"):
            np.testing.assert_allclose(actual[name].to_pylist(), expected[name].to_pylist())
    assert actual["episode_index"].to_pylist() == [0] * 3 + [1] * 3 + [0] * 3 + [1] * 3
    assert actual["dataset_index"].to_pylist() == [0] * 6 + [1] * 6
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        assert [int(sample["index"]) for sample in reader.get_items(range(12))] == (
            expected["index"].to_pylist())
        assert [int(sample["episode_index"]) for sample in reader.get_items(range(12))] == (
            expected["episode_index"].to_pylist())
    finally:
        reader.close()
    info = metadata(conn, "info")
    reference_info = json.loads((reference / "meta/info.json").read_text())
    for name in ("total_frames", "total_episodes", "total_tasks", "splits"):
        assert info[name] == reference_info[name]
    reference_stats = json.loads((reference / "meta/stats.json").read_text())
    for name in ("observation.state", "action"):
        for key in ("min", "max", "mean", "std", "count"):
            np.testing.assert_allclose(metadata(conn, "stats")[name][key], reference_stats[name][key])
    # A string source continues through the unchanged single-source importer.
    conn.load_from_lerobot("single", str(roots[0]))
    assert rows(conn, "single_frames").num_rows == 6


def test_weighted_population_statistics():
    from pypaimon.multimodal.lerobot.aggregate import _merge_stats
    result = _merge_stats([_batch_stats([0, 2]), _batch_stats([10, 10, 10])])
    np.testing.assert_allclose(result["mean"], [6.4])
    np.testing.assert_allclose(result["std"], [np.std([0, 2, 10, 10, 10])])
    assert result["count"] == [5]


def test_invalid_episode_ranges_fail_before_creation(setup):
    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("dataset_from_index"),
                           "dataset_from_index", pa.array([1, 2], type=pa.int64()))
    pq.write_table(data, path)
    with pytest.raises(ValueError, match="source 1"):
        conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


def test_ray_merge_multifile_sources_matches_serial(setup, ray_cluster):
    conn, sources = setup
    for uri in sources:
        root = Path(uri[7:])
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        pq.write_table(data.slice(0, 2), path)
        pq.write_table(data.slice(2), path.with_name("file-001.parquet"))
        episodes_path = root / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(episodes_path)
        episodes = episodes.set_column(
            episodes.schema.get_field_index("data/file_index"),
            "data/file_index", pa.array([0, 1], type=pa.int64()))
        pq.write_table(episodes, episodes_path)
    conn.load_from_lerobot("serial", sources, batch_size=1)
    conn.load_from_lerobot("parallel", sources, batch_size=1, parallelism=2)
    for suffix, reader in (("_frames", frame_rows), ("_episodes", episode_rows)):
        assert reader(conn, "serial" + suffix).equals(reader(conn, "parallel" + suffix))
    serial = rows(conn, "serial_datasets").sort_by("id").drop(["id"])
    parallel = rows(conn, "parallel_datasets").sort_by("id").drop(["id"])
    assert serial.equals(parallel)
    assert_dataset_uuids(conn, "serial", 2)
    assert_dataset_uuids(conn, "parallel", 2)


def test_ray_worker_failure_does_not_commit(setup, ray_cluster):
    conn, sources = setup
    path = Path(sources[1][7:]) / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("index"), "index",
                           pa.array([9, 1, 2, 3, 4], type=pa.int64()))
    pq.write_table(data, path)
    with pytest.raises(Exception, match="index"):
        conn.load_from_lerobot("merged", sources, parallelism=2, tag_name="train")
    table = conn.get_table("merged_frames").raw_table
    assert table.snapshot_manager().get_latest_snapshot() is None
    assert not table.tag_manager().tag_exists("train")
    assert all(Path(uri[7:]).is_dir() for uri in sources)


@pytest.mark.parametrize("setup", [20], indirect=True)
@pytest.mark.parametrize("rate", [None, 0, -1, True, 10.5, 20])
def test_source_fps_conflicts_before_creation(setup, tmp_path, rate):
    conn, sources = setup
    path = tmp_path / "a/meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path).append_column("fps", pa.array([rate, rate]))
    pq.write_table(data, path)
    with pytest.raises(ValueError, match="fps"):
        conn.load_from_lerobot("invalid", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("invalid_frames")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("multiple", [False, True])
def test_existing_source_episode_fps(setup, tmp_path, import_parallelism, multiple):
    conn, sources = setup
    path = tmp_path / "a/meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column("fps", pa.array([10, 10])), path)
    conn.load_from_lerobot("merged", sources if multiple else [sources[0]],
                           parallelism=import_parallelism)
    episodes = episode_rows(conn, "merged_episodes")
    assert episodes["fps"].to_pylist() == (
        [10, 10, None, None] if multiple else [10, 10])
    assert episodes["dataset_index"].to_pylist() == (
        [0, 0, 1, 1] if multiple else [0, 0])
    assert [json.loads(value)["fps"] for value in
            rows(conn, "merged_datasets")["info"].to_pylist()] == (
        [10, 10] if multiple else [10])


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("all_null", [False, True])
def test_merge_nullable_subtask_import(setup, tmp_path, import_parallelism, all_null):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    for directory in ("a", "b"):
        path = tmp_path / directory / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        values = [None] * 5 if all_null else [0, None, 0, 1, None]
        data = data.set_column(data.schema.get_field_index("subtask_index"),
                               "subtask_index", pa.array(values, type=pa.int64()))
        pq.write_table(data, path)
        if all_null:
            path = tmp_path / directory / "meta/subtasks.parquet"
            pq.write_table(pq.read_table(path).slice(0, 0), path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    expected = [None] * 10 if all_null else [0, None, 0, 1, None] * 2
    assert frame_rows(conn, "merged_frames")["subtask_index"].to_pylist() == expected
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    assert reader[1]["subtask"] is None
    batch = next(iter(reader.to_dataloader(batch_size=5, num_workers=0)))
    assert batch["subtask_index"][1].item() == -1
    assert not batch["subtask_index_is_valid"][1].item()
    if all_null:
        assert "subtask_index" not in metadata(conn, "stats")
        assert all(variant_value(value)["subtask_index"]["mean"] is not None
                   for value in rows(conn, "merged_episodes")["stats"].to_pylist())
    if not all_null:
        windowed = LegacyMultiDataset(
            conn.get_table("merged_frames"), delta_timestamps={"subtask_index": [-0.1, 0, 0.1]})
        first, second = windowed.get_items([0, 0])
        first["subtask_index"][0].fill_(-100)
        assert first["subtask_index"][1].item() == 0
        assert second["subtask_index"][0].item() == 0


@pytest.mark.parametrize("rate", [None, 0, -1, True, 10.5])
@pytest.mark.parametrize("setup", [20], indirect=True)
def test_reader_rejects_invalid_source_fps(setup, rate):

    pytest.importorskip("datasets")
    pytest.importorskip("torch")

    class Reader(pm.PaimonDatasetReader):
        def read_indices(self, indices, columns):
            raise AssertionError("Invalid FPS must fail before reading frames")

    conn, sources = setup
    conn.load_from_lerobot("merged", sources)
    meta = LegacyMultiDataset(conn.get_table("merged_frames")).meta
    info = json.loads(meta.datasets[0]["info"])
    info["fps"] = rate
    meta.datasets[0]["info"] = json.dumps(info)
    with pytest.raises(ValueError, match="fps"):
        Reader(meta)


def test_reader_requires_fps_without_episode_column(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow
    conn, sources = setup
    conn.load_from_lerobot("merged", sources)
    original = rows(conn, "merged_datasets")
    info = original.to_pylist()
    for row in info:
        source_info = json.loads(row["info"])
        source_info["fps"] = None
        row["info"] = json.dumps(source_info)
    from pypaimon.multimodal.table import _target_schema
    target = conn.get_table("merged_datasets").raw_table
    _overwrite_arrow(target, pa.Table.from_pylist(info, schema=_target_schema(target)))
    with pytest.raises(ValueError, match="missing fps"):
        LegacyMultiDataset(conn.get_table("merged_frames"))


def test_episode_fps_rejects_conflicting_video_feature(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "source", video=True, fps=25)
    path = tmp_path / "source/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["camera"]["info"]["video.fps"] = 30
    path.write_text(json.dumps(info))
    with pytest.raises(ValueError, match="FPS"):
        conn.load_from_lerobot("invalid", [uri])
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("invalid_frames")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("empty_episode", [False, True])
def test_source_subtask_stats_are_preserved(setup, import_parallelism, empty_episode):
    conn, sources = setup
    for uri in sources:
        root = Path(uri[7:])
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        values = [None, None, 0, 1, 0] if empty_episode else [0, None, 0, 1, 0]
        data = data.set_column(data.schema.get_field_index("subtask_index"), "subtask_index",
                               pa.array(values, type=pa.int64()))
        pq.write_table(data, path)
        path = root / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        key = "stats/subtask_index/mean"
        if not empty_episode:
            episodes = episodes.set_column(episodes.schema.get_field_index(key), key,
                                           pa.array([None, [0.5]], type=pa.list_(pa.float64())))
        schema = pa.schema([
            field.with_nullable(not empty_episode and field.name == key)
            if field.name.startswith("stats/subtask_index/") else field
            for field in episodes.schema])
        pq.write_table(episodes.cast(schema), path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    episodes = episode_rows(conn, "merged_episodes")
    stats = [variant_value(value) for value in episodes["stats"].to_pylist()]
    assert [value.get("subtask_index", {}).get("mean") for value in stats[::2]] == (
        [[0.5], [0.5]] if empty_episode else [None, None])
    assert not any(name.startswith("stats/") for name in episodes.column_names)
    assert rows(conn, "merged_frames").num_rows == 10


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_episode_validation_failure_aborts_before_frames_commit(setup, import_parallelism):
    from pypaimon.multimodal.lerobot import aggregate
    conn, sources = setup
    original = aggregate._merged_episodes

    def invalid(plans, schema):
        for table in original(plans, schema):
            # A malformed replacement must be rejected before any Frames commit.
            yield table.drop(["episode_index"])

    with patch.object(aggregate, "_merged_episodes", side_effect=invalid):
        with pytest.raises(ValueError, match="episode_index"):
            conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    table = conn.get_table("merged_frames").raw_table
    assert table.snapshot_manager().get_latest_snapshot() is None
    assert not table.tag_manager().tag_exists("train")


@pytest.mark.parametrize("reverse", [False, True])
def test_float_extrema_propagate_nan(setup, reverse):
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/stats.json"
    stats = json.loads(path.read_text())
    for key in ("min", "max"):
        stats["observation.state"][key][0] = float("nan")
    path.write_text(json.dumps(stats))
    conn.load_from_lerobot("merged", sources[::-1] if reverse else sources)
    merged = metadata(conn, "stats")["observation.state"]
    assert np.isnan(merged["min"][0])
    assert np.isnan(merged["max"][0])
    assert merged["min"][1] == 0
    assert merged["max"][1] == 4


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("video_rate", ["10", 10.000005])
def test_default_fps_preserves_importer_contract(tmp_path, multiple, video_rate):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "source", video=True)
    path = tmp_path / "source/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["camera"]["info"]["video.fps"] = video_rate
    path.write_text(json.dumps(info))
    path = tmp_path / "source/meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column("fps", pa.array([10.0, 10.0])), path)
    conn.load_from_lerobot("merged", [uri] if multiple else uri)
    episodes = rows(conn, "merged_episodes")
    assert episodes["fps"].to_pylist() == [10.0, 10.0]
    assert "fps_mode" not in metadata(conn, "info")
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), video_backend="pyav")
    try:
        assert reader.episode_fps == (10, 10)
        assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_nullable_batch_type_stays_stable_after_import(setup, import_parallelism):
    pytest.importorskip("datasets")
    torch = pytest.importorskip("torch")
    conn, sources = setup
    path = Path(sources[0][7:]) / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"), "subtask_index",
                           pa.array([0, None, 0, 1, 0], type=pa.int64()))
    pq.write_table(data, path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        batches = list(reader.to_dataloader(batch_size=2, num_workers=0))
        assert batches[0]["subtask_index"].tolist() == [0, -1]
        assert batches[0]["subtask_index_is_valid"].tolist() == [True, False]
        for batch in batches:
            assert batch["subtask_index"].dtype == torch.int64
            assert batch["subtask_index_is_valid"].dtype == torch.bool
            assert batch["subtask_index"].shape == batch["subtask_index_is_valid"].shape
        assert batches[1]["subtask_index_is_valid"].all()
    finally:
        reader.close()


@pytest.mark.parametrize("mode", ["episode", "source"])
def test_single_source_preserves_episode_extensions(setup, mode):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    info["fps_mode"] = mode
    path.write_text(json.dumps(info))
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path).append_column("vendor_note", pa.array(["a", "b"]))
    pq.write_table(data, path)
    conn.load_from_lerobot("single", sources[0], tag_name="train")
    reader = pm.PaimonLeRobotDataset(conn.get_table("single_frames"), tag_name="train")
    try:
        assert reader.episode_fps == (10, 10)
        assert episode_rows(conn, "single_episodes")["vendor_note"].to_pylist() == ["a", "b"]
        assert int(reader[2]["episode_index"]) == 1
    finally:
        reader.close()


@pytest.mark.parametrize("setup", [20], indirect=True)
def test_source_mode_rejects_broken_episode_link(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    from datasets import Dataset

    class Reader(pm.PaimonDatasetReader):
        def read_indices(self, indices, columns):
            raise AssertionError("Invalid metadata must fail before reading")

    conn, sources = setup
    conn.load_from_lerobot("merged", sources)
    meta = LegacyMultiDataset(conn.get_table("merged_frames")).meta
    episodes = meta.episodes.to_dict()
    episodes["dataset_index"][0] = 1
    meta.episodes = Dataset.from_dict(episodes)
    with pytest.raises(ValueError, match="dataset_index"):
        Reader(meta)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_archives_standard_vocabulary_columns(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    originals = {}
    for index, uri in enumerate(sources):
        for kind in ("tasks", "subtasks"):
            path = Path(uri[7:]) / ("meta/%s.parquet" % kind)
            table = pq.read_table(path).append_column(
                "native_bytes", pa.array([b"\xff" + bytes([index]), None], type=pa.binary()))
            if index == 1:
                table = table.append_column("source_note", pa.array(["extra", "column"]))
            pq.write_table(table, path)
            originals[index, kind] = pq.read_table(path).select([kind[:-1] + "_index", kind[:-1]])
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    datasets = rows(conn, "merged_datasets").sort_by("id").to_pylist()
    for index, dataset in enumerate(datasets):
        for kind in ("tasks", "subtasks"):
            restored = dataset[kind]
            assert restored == originals[index, kind].to_pylist()
            assert all(set(item) == {kind[:-1] + "_index", kind[:-1]} for item in restored)
    assert set(conn.catalog.list_tables("default")) == {
        "merged_frames", "merged_episodes", "merged_datasets"}
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        samples = reader.get_items([0, 5])
        assert [sample["task"] for sample in samples] == ["pick", "place"]
        assert [sample["subtask"] for sample in samples] == ["reach", "grasp"]
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_preserves_arrow_native_episode_extensions(setup, import_parallelism):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        table = pq.read_table(path)
        table = table.append_column("native_bytes", pa.array([b"\xff" + bytes([index]), None]))
        table = table.append_column("captured_at", pa.array(
            [1700000000123456789 + index, None], type=pa.timestamp("ns", tz="UTC")))
        table = table.append_column("measurement", pa.array(
            [Decimal("123456789.123"), None], type=pa.decimal128(12, 3)))
        table = table.replace_schema_metadata({b"producer": b"native-source"})
        pq.write_table(table, path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    episodes = episode_rows(conn, "merged_episodes")
    names = ["native_bytes", "captured_at", "measurement"]
    for index, uri in enumerate(sources):
        expected = pq.read_table(Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet")
        assert episodes.slice(index * 2, 2).select(names).to_pylist() == (
            expected.select(names).to_pylist())
    assert rows(conn, "merged_frames").num_rows == 10


def test_training_metadata_ignores_episode_map_extension(setup):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    values = pa.array([[("vendor", 1)], [("vendor", 2)]],
                      type=pa.map_(pa.string(), pa.int64()))
    pq.write_table(pq.read_table(path).append_column("vendor_map", values), path)

    conn.load_from_lerobot("merged", sources, tag_name="train")
    episodes = episode_rows(conn, "merged_episodes")
    assert episodes.schema.field("vendor_map").type == values.type
    assert episodes["vendor_map"].to_pylist() == values.to_pylist() + [None, None]

    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        assert reader.num_episodes == 4
        assert "vendor_map" not in reader.meta.episodes.column_names
        assert int(reader[0]["episode_index"]) == 0
    finally:
        reader.close()


@pytest.mark.parametrize("dataset_index", [None, 1])
def test_training_projects_out_source_archives(setup, dataset_index):
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    conn, sources = setup
    conn.load_from_lerobot("merged", sources, tag_name="train")
    reads = {}
    read_arrow = dataset_module._read_arrow

    def checked_read(table, projection=None, predicate=None):
        name = table.identifier.object
        if name.endswith(("_datasets", "_episodes")):
            assert projection is not None
            assert "source_episode_patch_json" not in projection
            if name.endswith("_datasets"):
                assert "tasks" in projection
                assert "subtasks" in projection
                assert "stats" in projection
            elif projection != ["stats"]:
                assert "stats" not in projection
            if projection != ["stats"]:
                reads[name.rsplit("_", 1)[1]] = projection
        result = read_arrow(table, projection, predicate)
        if name.endswith(("_datasets", "_episodes")):
            assert result.column_names == projection
        return result

    with patch.object(dataset_module, "_read_arrow", side_effect=checked_read):
        dataset_type = LegacyMultiDataset if dataset_index is None else pm.PaimonLeRobotDataset
        selection = {} if dataset_index is None else {"dataset_index": dataset_index}
        dataset = dataset_type(conn.get_table("merged_frames"), tag_name="train", **selection)
        try:
            assert dataset[0]["task"] == ("pick" if dataset_index is None else "place")
            assert "source_episode_patch_json" not in dataset.meta.episodes.column_names
            assert "stats" not in dataset.meta.episodes.column_names
            assert all("tasks" not in row and "subtasks" not in row
                       for row in dataset.meta.datasets)
        finally:
            dataset.close()
    assert set(reads) == {"datasets", "episodes"}
    assert "tasks" in rows(conn, "merged_datasets").column_names
    assert "subtasks" in rows(conn, "merged_datasets").column_names
    assert "source_episode_patch_json" not in episode_rows(conn, "merged_episodes").column_names


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_preserves_episode_timestamp(setup, import_parallelism):
    conn, sources = setup
    for uri in sources:
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path).append_column("capture_time", pa.array(
            [1700000000123, None], type=pa.timestamp("ms", tz="America/New_York")))
        pq.write_table(data, path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    data = episode_rows(conn, "merged_episodes")
    expected = pq.read_table(Path(sources[0][7:]) / "meta/episodes/chunk-000/file-000.parquet")
    assert data["capture_time"].to_pylist() == expected["capture_time"].to_pylist() * 2
    assert conn.catalog.get_tag(conn._identifier("merged_frames"), "train") is not None


@pytest.mark.parametrize("kind", ["task", "subtask"])
@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_rejects_ambiguous_source_labels(setup, kind, import_parallelism):
    conn, sources = setup
    path = Path(sources[0][7:]) / ("meta/%ss.parquet" % kind)
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(
        {kind + "_index": [0, 1]}, index=pd.Index(["same", "same"], name=kind))), path)
    if kind == "task":
        episodes_path = path.parent / "episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(episodes_path)
        pq.write_table(episodes.set_column(
            episodes.schema.get_field_index("tasks"), "tasks",
            pa.array([["same"], ["same"]])), episodes_path)
    message = "repeats a name for used task IDs" if kind == "task" else "source 0 has duplicate subtask text"
    with pytest.raises(ValueError, match=message):
        conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_archives_vocabulary_without_arrow_schema(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    originals = {}
    for index, uri in enumerate(sources):
        for kind in ("task", "subtask"):
            path = Path(uri[7:]) / ("meta/%ss.parquet" % kind)
            data = pq.read_table(path).select([kind + "_index", kind])
            schema = pa.schema([
                data.schema.field(kind + "_index"),
                pa.field(kind, pa.string(), nullable=False, metadata={b"label": b"original"}),
            ], metadata={b"producer": b"arrow"})
            pq.write_table(data.cast(schema), path)
            originals[index, kind] = pq.read_table(path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    for ordinal, row in enumerate(rows(conn, "merged_datasets").sort_by("id").to_pylist()):
        for kind in ("task", "subtask"):
            restored = row[kind + "s"]
            assert restored == originals[ordinal, kind].to_pylist()
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        assert reader[0]["task"] == "pick"
        assert reader[5]["subtask"] == "grasp"
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_nullable_mask_preserves_source_feature(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    for uri in sources:
        root = Path(uri[7:])
        path = root / "meta/info.json"
        info = json.loads(path.read_text())
        info["features"]["subtask_index_is_valid"] = {
            "dtype": "bool", "shape": [1], "names": None}
        path.write_text(json.dumps(info))
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path).append_column(
            "subtask_index_is_valid", pa.array([False, True, False, True, False]))
        data = data.set_column(data.schema.get_field_index("subtask_index"), "subtask_index",
                               pa.array([0, None, 0, 1, 0], type=pa.int64()))
        pq.write_table(data, path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        batch = next(iter(reader.to_dataloader(batch_size=2, num_workers=0)))
        assert batch["subtask_index_is_valid"].tolist() == [False, True]
        assert batch["_subtask_index_is_valid"].tolist() == [True, False]
        assert batch["subtask_index"].tolist() == [0, -1]
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("video_rate", ["10", 10.000005])
def test_merge_normalizes_video_fps(setup, tmp_path, import_parallelism, video_rate):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, unused = setup
    sources = [source(tmp_path / "video_a", video=True),
               source(tmp_path / "video_b", video=True)]
    path = tmp_path / "video_b/meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["camera"]["info"]["video.fps"] = video_rate
    path.write_text(json.dumps(info))
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), video_backend="pyav")
    try:
        assert reader.episode_fps == (10, 10, 10, 10)
        assert tuple(reader[5]["camera"].shape) == (3, 16, 16)
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("reverse", [False, True])
def test_merge_source_specific_episode_extensions(setup, import_parallelism, reverse):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    original = sources[:]
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        if index == 1:
            data = data.append_column("vendor_note", pa.array(["note", None]))
            data = data.append_column("camera_intrinsics/head_left", pa.array(
                [[1.] * 8, [2.] * 8], type=pa.list_(pa.float32(), 8)))
        data = data.append_column("vendor_value", pa.array(
            [1, 2] if index == 0 else [3, 4]))
        field = pa.field("shared_note", pa.string(), nullable=index == 1)
        data = data.append_column(field, pa.array(["shared", "note"] if index == 0 else [None, "note"]))
        pq.write_table(data, path)
    if reverse:
        sources.reverse()
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    data = episode_rows(conn, "merged_episodes")
    assert data.schema.field("vendor_note").nullable
    assert data.schema.field("camera_intrinsics").type == aggregate._VARIANT_TYPE
    assert data.schema.field("camera_intrinsics").nullable
    for ordinal, uri in enumerate(sources):
        source_index = original.index(uri)
        values = data.slice(ordinal * 2, 2)
        assert values["vendor_note"].to_pylist() == (
            [None, None] if source_index == 0 else ["note", None])
        assert values["vendor_value"].to_pylist() == (
            [1, 2] if source_index == 0 else [3, 4])
        assert values["shared_note"].to_pylist() == (
            ["shared", "note"] if source_index == 0 else [None, "note"])
        assert [None if value is None else variant_value(value)
                for value in values["camera_intrinsics"].to_pylist()] == (
                    [None, None] if source_index == 0 else [
                        {"head_left": [1.] * 8}, {"head_left": [2.] * 8}])
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        assert [int(sample["episode_index"]) for sample in reader.get_items([0, 2, 5, 7])] == [0, 1, 2, 3]
    finally:
        reader.close()


def test_merge_rejects_conflicting_episode_extension_types(setup):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path).append_column(
            "vendor_value", pa.array([1, 2] if index == 0 else [b"a", b"b"]))
        pq.write_table(data, path)
    with pytest.raises(ValueError, match="incompatible type.*vendor_value"):
        conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


def test_merge_rejects_episode_json_group_column_collision(setup):
    conn, sources = setup
    for index, uri in enumerate(sources):
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path).append_column(
            "camera_intrinsics" if index == 0 else "camera_intrinsics/head_left",
            pa.array(["already a column"] * 2 if index == 0 else [[1.] * 8] * 2))
        pq.write_table(data, path)
    with pytest.raises(ValueError, match="reserved columns:.*camera_intrinsics"):
        conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("name,values,error", [
    ("dataset_id/vendor", pa.array([1, 2]), "reserved column dataset_id"),
    ("vendor_flag", pa.array([1, 2], type=pa.uint8()), "Unsupported pyarrow type: uint8"),
])
def test_merge_rejects_unwritable_episode_extensions_before_create(setup, name, values, error):
    conn, sources = setup
    path = Path(sources[0][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column(name, values), path)
    with pytest.raises(ValueError, match=error):
        conn.load_from_lerobot("merged", sources)
    for component in ("frames", "episodes", "datasets"):
        with raises_catalog_error(conn.catalog, TableNotExistException, 404):
            conn.get_table("merged_" + component)


def test_merge_rejects_incompatible_episode_controls(setup):
    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("length"), "length", data["length"].cast(pa.int32()))
    pq.write_table(data, path)
    with pytest.raises(ValueError, match="incompatible type.*length"):
        conn.load_from_lerobot("merged", sources)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("key", ["info", "video_info"])
@pytest.mark.parametrize("value", [None, "producer", []])
@pytest.mark.parametrize("reverse", [False, True])
def test_merge_optional_video_metadata(tmp_path, key, value, reverse):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name, video=True, value=i * 30)
               for i, name in enumerate(("a", "b"))]
    for i, name in enumerate(("a", "b")):
        path = tmp_path / name / "meta/info.json"
        info = json.loads(path.read_text())
        info["features"]["camera"].pop(key, None)
        if i == 0:
            info["features"]["camera"][key] = value
        path.write_text(json.dumps(info))
    if reverse:
        sources.reverse()
    conn.load_from_lerobot("merged", sources, tag_name="train")
    assert metadata(conn, "info")["features"]["camera"][key] == {}
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train", video_backend="pyav")
    try:
        assert tuple(reader[5]["camera"].shape) == (3, 16, 16)
        assert reader.episode_fps == (10, 10, 10, 10)
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_reserves_fps_mode(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    for uri in sources:
        path = Path(uri[7:]) / "meta/info.json"
        info = json.loads(path.read_text())
        info["fps_mode"] = "episode"
        path.write_text(json.dumps(info))
    conn.load_from_lerobot("merged", sources,
                           parallelism=import_parallelism, tag_name="train")
    info = metadata(conn, "info")
    assert "fps_mode" not in info
    for row in rows(conn, "merged_datasets").to_pylist():
        assert json.loads(row["info"])["fps_mode"] == "episode"
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        assert int(reader[5]["episode_index"]) == 2
        assert reader.episode_fps == (10, 10, 10, 10)
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_merge_int32_source_episode_ids(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    for uri in sources:
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        data = data.set_column(data.schema.get_field_index("episode_index"), "episode_index",
                               data["episode_index"].cast(pa.int32()))
        pq.write_table(data, path)
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    data = episode_rows(conn, "merged_episodes")
    assert data.schema.field("episode_index").type == pa.int32()
    assert data["episode_index"].to_pylist() == [0, 1, 0, 1]
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
    try:
        assert [int(s["episode_index"]) for s in reader.get_items([0, 2, 5, 7])] == [0, 1, 2, 3]
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_episode_sources_read_only_before_commit(setup, import_parallelism):
    from pypaimon.multimodal.lerobot import aggregate
    conn, sources = setup
    original = aggregate._source_episode_tables
    committed = []
    real_commit = aggregate._commit_messages

    def read_episodes(metadata):
        if committed:
            raise OSError("Episode source unavailable after Frames commit")
        return original(metadata)

    def commit(committer, messages):
        snapshot = real_commit(committer, messages)
        committed.append(snapshot)
        return snapshot

    with patch.object(aggregate, "_source_episode_tables", side_effect=read_episodes), \
            patch.object(aggregate, "_commit_messages", side_effect=commit):
        conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    assert rows(conn, "merged_frames").num_rows == 10
    assert rows(conn, "merged_episodes").num_rows == 4
    assert len(committed) == 2


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("parallelism", [2, "auto"])
def test_ray_groups_within_each_source(setup, ray_cluster, multiple, parallelism):
    from pypaimon.multimodal.lerobot.source import _RemoteLeRobotDataset

    conn, sources = setup
    for uri in sources:
        root = Path(uri[7:])
        path = root / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        episodes = episodes.set_column(episodes.schema.get_field_index("data/file_index"),
                                       "data/file_index", pa.array([0, 1]))
        pq.write_table(episodes, path)
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        pq.write_table(data.slice(0, 2), path)
        pq.write_table(data.slice(2), path.with_name("file-001.parquet"))
    dispatched = []
    remote = ray_cluster.remote

    def track_remote(**options):
        def decorate(function):
            worker = remote(**options)(function)
            if isinstance(function, type):
                return worker

            class TrackedWorker:
                def remote(self, *args):
                    dispatched.append(args[-1])
                    return worker.remote(*args)

            return TrackedWorker()
        return decorate

    with patch.object(ray_cluster, "remote", side_effect=track_remote), \
            patch("pypaimon.multimodal.lerobot.ray_loader._AUTO_TASK_BYTES", 1), \
            patch.object(_RemoteLeRobotDataset, "_load_episodes",
                         side_effect=AssertionError("Ray planning rereads Episode metadata")):
        conn.load_from_lerobot("merged", sources if multiple else sources[0],
                               dataset_name=["A", "B"] if multiple else ["A"], parallelism=parallelism)
    assert dispatched == [[0], [1]] * (2 if multiple else 1)
    assert rows(conn, "merged_frames").num_rows == (10 if multiple else 5)
    assert rows(conn, "merged_episodes").num_rows == (4 if multiple else 2)


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_episode_prepare_io_failure_publishes_no_snapshots(setup, import_parallelism):
    from pypaimon.multimodal.lerobot import aggregate
    conn, sources = setup
    original = aggregate._merged_episodes

    def fail_after_first_batch(plans, schema):
        batches = original(plans, schema)
        yield next(batches)
        raise OSError("Episode source read failed")

    with patch.object(aggregate, "_merged_episodes", side_effect=fail_after_first_batch):
        with pytest.raises(OSError, match="Episode source read failed"):
            conn.load_from_lerobot("merged", sources, parallelism=import_parallelism, tag_name="train")
    for name in ("merged_frames", "merged_episodes"):
        table = conn.get_table(name).raw_table
        assert table.snapshot_manager().get_latest_snapshot() is None
        assert not table.tag_manager().tag_exists("train")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("fail_commit", [1, 2])
def test_uncertain_commit_preserves_published_files(setup, tmp_path, fail_commit, import_parallelism):
    from pypaimon.multimodal.lerobot import aggregate
    conn, sources = setup
    original = aggregate._commit_messages
    calls = []

    def lose_response(committer, messages):
        result = original(committer, messages)
        calls.append(result)
        if len(calls) == fail_commit:
            raise OSError("Lost commit response")
        return result

    with patch.object(aggregate, "_commit_messages", side_effect=lose_response):
        with pytest.raises(OSError, match="Lost commit response"):
            conn.load_from_lerobot("merged", sources, tag_name="train", parallelism=import_parallelism)
    assert rows(conn, "merged_frames").num_rows == 10
    if fail_commit == 2:
        assert rows(conn, "merged_episodes").num_rows == 4
    else:
        assert conn.get_table("merged_episodes").raw_table.snapshot_manager().get_latest_snapshot() is None
    assert not conn.get_table("merged_frames").raw_table.tag_manager().tag_exists("train")
    files = list((tmp_path / "warehouse").rglob("*.parquet"))
    assert any("merged_frames" in path.parts for path in files)
    episode_files = [path for path in files if "merged_episodes" in path.parts]
    assert bool(episode_files) == (fail_commit == 2)


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_extra_dataset_text_fields(setup, multiple, import_parallelism):
    from pypaimon.multimodal.lerobot import dataset as dataset_module

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    expected = []
    for ordinal, uri in enumerate(sources):
        root = Path(uri[7:])
        (root / "config").mkdir()
        contents = {"model_a": '{ "value": %d }\r\n' % ordinal,
                    "model_b": '{ "label": "示例" }\n'}
        for name, text in contents.items():
            (root / "config" / (name + ".json")).write_bytes(text.encode("utf-8"))
        notes = "# Dataset %d\r\nNotes.\n" % ordinal
        (root / "notes.md").write_bytes(notes.encode("utf-8"))
        expected.append((contents, notes))
    conn.load_from_lerobot(
        table_name="merged", source=sources if multiple else sources[0],
        dataset_name=["A", "B"] if multiple else "A", parallelism=import_parallelism,
        extra_dataset_fields={"config": "config/*.json", "notes": "notes.md"}, tag_name="train")
    data = rows(conn, "merged_datasets").sort_by("id")
    assert pa.types.is_map(data.schema.field("config").type)
    assert data.schema.field("notes").type == pa.string()
    assert data["name"].to_pylist() == (["A", "B"] if multiple else ["A"])
    for actual, (config, notes) in zip(data.to_pylist(), expected):
        assert dict(actual["config"]) == config
        assert actual["notes"] == notes
    read_arrow = dataset_module._read_arrow

    def checked_read(table, projection=None, predicate=None):
        if table.identifier.object.endswith("_datasets"):
            assert "config" not in projection
            assert "notes" not in projection
        return read_arrow(table, projection, predicate)

    with patch.object(dataset_module, "_read_arrow", side_effect=checked_read):
        reader = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="train")
        try:
            assert len(reader) == (10 if multiple else 5)
            assert "config" not in reader.meta.datasets[0]
            assert reader[0]["task"] == "pick"
        finally:
            reader.close()


@pytest.mark.parametrize("suffix", ["json", "txt", "md", "yaml", "yml", "jsonl", "ndjson", "csv", "tsv"])
def test_extra_dataset_supported_text_suffixes(setup, suffix):
    conn, sources = setup
    root = Path(sources[0][7:])
    text = "Unparsed text\r\n示例\n"
    filename = "notes." + suffix
    (root / filename).write_bytes(text.encode("utf-8"))
    conn.load_from_lerobot(table_name="merged", source=sources[0],
                           extra_dataset_fields={"notes": filename})
    assert rows(conn, "merged_datasets")["notes"].to_pylist() == [text]


@pytest.mark.parametrize("fields", [
    {aggregate._READ_CONTROL_STATS_COLUMN: "notes.txt"},
    [], {"info": "notes.txt"}, {"name": "notes.txt"}, {"": "notes.txt"},
    {1: "notes.txt"}, {"notes": None}, {"notes": "../notes.txt"},
    {"notes": "/notes.txt"}, {"notes": "notes.bin"},
])
def test_extra_dataset_fields_validate_before_source_access(tmp_path, fields):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with patch("pypaimon.multimodal.lerobot.aggregate._resolved_source",
               side_effect=AssertionError("source accessed")):
        with pytest.raises(ValueError):
            conn.load_from_lerobot("merged", "unused", extra_dataset_fields=fields)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("failure", ["unsupported", "encoding", "duplicate"])
def test_invalid_extra_dataset_text_fails_before_table_creation(setup, failure):
    conn, sources = setup
    root = Path(sources[0][7:])
    (root / "config").mkdir()
    (root / "config/model.json").write_text("{}")
    fields = {"config": "config/*"}
    if failure == "unsupported":
        (root / "config/model.bin").write_bytes(b"binary")
    elif failure == "encoding":
        (root / "config/model.json").write_bytes(b"\xff")
    elif failure == "duplicate":
        (root / "config/model.txt").write_text("same key")
    with pytest.raises(ValueError):
        conn.load_from_lerobot("merged", sources[0],
                               extra_dataset_fields=fields)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("name", ["A", ["A"]])
def test_single_dataset_name_forms(setup, name):
    conn, sources = setup
    conn.load_from_lerobot("merged", sources[0], dataset_name=name)
    assert rows(conn, "merged_datasets")["name"].to_pylist() == ["A"]


@pytest.mark.parametrize("name", ["A", ["A"], ["A", ""], ["A", 1], 1])
def test_invalid_dataset_name_for_multiple_sources(tmp_path, name):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="dataset_name"):
        conn.load_from_lerobot("merged", ["a", "b"], dataset_name=name)
    assert conn.catalog.list_databases() == []


def add_frame_feature(uri, name, dtype, values, shape=(1,)):
    root = Path(uri[7:])
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    info["features"][name] = {"dtype": dtype, "shape": list(shape), "names": None}
    path.write_text(json.dumps(info))
    path = root / "data/chunk-000/file-000.parquet"
    from pypaimon.multimodal.lerobot.schema import _schema_from_info
    field = _schema_from_info(info).field(name)
    pq.write_table(pq.read_table(path).append_column(field, pa.array(values, type=field.type)), path)
    if shape == (1,) and dtype.startswith("float"):
        path = root / "meta/stats.json"
        stats = json.loads(path.read_text())
        stats[name] = _batch_stats(values)
        path.write_text(json.dumps(stats))


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("reverse", [False, True])
def test_schema_evolution_unions_three_tables(setup, import_parallelism, reverse):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    original = sources[:]
    add_frame_feature(sources[0], "temperature", "float32", [1., 2., 3., 4., 5.])
    add_frame_feature(sources[1], "pressure", "float64", [6., 7., 8., 9., 10.])
    for index, uri in enumerate(sources):
        root = Path(uri[7:])
        path = root / "meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        data = data.append_column("meta/note", pa.array(["a", "b"])) if index == 0 else (
            data.append_column("meta/score", pa.array([0.5, 0.8])))
        pq.write_table(data, path)
        if index == 0:
            (root / "config").mkdir()
            (root / "config/model.json").write_text('{"name":"model"}')
        else:
            (root / "notes.md").write_text("# Notes")
    if reverse:
        sources.reverse()
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism,
                           extra_dataset_fields={"config": "config/*.json", "notes": "notes.md"})
    data = frame_rows(conn, "merged_frames")
    episodes = episode_rows(conn, "merged_episodes").to_pylist()
    datasets = rows(conn, "merged_datasets").sort_by("id").to_pylist()
    for ordinal, uri in enumerate(sources):
        first = uri == original[0]
        assert data["temperature"].slice(ordinal * 5, 5).to_pylist() == (
            [1., 2., 3., 4., 5.] if first else [None] * 5)
        assert data["pressure"].slice(ordinal * 5, 5).to_pylist() == (
            [None] * 5 if first else [6., 7., 8., 9., 10.])
        assert variant_value(episodes[ordinal * 2]["meta"]).get("note") == ("a" if first else None)
        assert variant_value(episodes[ordinal * 2]["meta"]).get("score") == (None if first else 0.5)
        assert datasets[ordinal]["notes"] == (None if first else "# Notes")
        assert datasets[ordinal]["config"] == ([("model", '{"name":"model"}')] if first else None)
    assert metadata(conn, "stats")["temperature"]["count"] == [5]
    assert metadata(conn, "stats")["pressure"]["mean"] == [8.]
    assert data.schema.field("temperature").nullable
    reader = LegacyMultiDataset(
        conn.get_table("merged_frames"), delta_timestamps={"temperature": [-0.1, 0., 0.1]})
    try:
        samples = reader.get_items([0, 5])
        for item, uri in zip(samples, sources):
            assert (item["temperature"] is None) == (uri != original[0])
            assert (item["pressure"] is None) == (uri == original[0])
        batch = next(iter(reader.to_dataloader(batch_size=10, num_workers=0)))
        assert isinstance(batch["temperature"], list)
    finally:
        reader.close()


@pytest.mark.parametrize("add_new", [False, True])
def test_schema_evolution_disabled_keeps_first_source_schema(setup, add_new):
    conn, sources = setup
    add_frame_feature(sources[1 if add_new else 0], "temperature", "float32", [1.] * 5)
    if add_new:
        with pytest.raises(ValueError, match="schema_evolution disabled"):
            conn.load_from_lerobot("merged", sources, schema_evolution=False)
        with raises_catalog_error(conn.catalog, TableNotExistException, 404):
            conn.get_table("merged_frames")
    else:
        conn.load_from_lerobot("merged", sources, schema_evolution=False)
        assert rows(conn, "merged_frames")["temperature"].null_count == 5


def test_schema_evolution_disabled_rejects_new_episode_json_group(setup):
    conn, sources = setup
    path = Path(sources[1][7:]) / "meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column(
        "camera_intrinsics/head_left", pa.array([[1.] * 8] * 2)), path)
    with pytest.raises(ValueError, match="schema_evolution disabled"):
        conn.load_from_lerobot("merged", sources, schema_evolution=False)
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("append", [False, True])
def test_frame_numeric_widening(setup, tmp_path, import_parallelism, append):
    conn, (narrow, _) = setup
    wide = source(tmp_path / "wide", timestamp_dtype="float64")
    add_frame_feature(narrow, "joints", "float32", [[0.1, 2.]] * 5, (2,))
    add_frame_feature(wide, "joints", "float64", [[1.000000000001, 2.]] * 5, (2,))
    add_frame_feature(narrow, "gripper", "int32", [[3, 4]] * 5, (2,))
    add_frame_feature(wide, "gripper", "int64", [[2**40 + 1, 4]] * 5, (2,))
    if append:
        conn.load_from_lerobot("merged", narrow, tag_name="narrow")
        old_field_ids = {f.name: f.id for f in conn.get_table("merged_frames").raw_table.fields}
        conn.append_to_lerobot("merged", wide, parallelism=import_parallelism)
        conn.append_to_lerobot("merged", narrow, parallelism=import_parallelism)
        before = conn.get_table("merged_frames").scan(tag_name="narrow").select(["joints"]).to_arrow()
        assert before.num_rows == 5
        assert before["joints"].type == pa.list_(pa.float32())
        assert {f.name: f.id for f in conn.get_table("merged_frames").raw_table.fields} == old_field_ids
    else:
        conn.load_from_lerobot("merged", [narrow, wide], parallelism=import_parallelism)

    frames = frame_rows(conn, "merged_frames")
    assert frames["timestamp"].type == pa.float64()
    assert frames["joints"].type == pa.list_(pa.float64())
    assert frames["gripper"].type == pa.list_(pa.int64())
    assert frames["joints"][0].as_py() == [float(np.float32(0.1)), 2.]
    assert frames["joints"][5].as_py() == [1.000000000001, 2.]
    assert frames["gripper"][5].as_py() == [2**40 + 1, 4]
    if append:
        assert frames["gripper"][10].as_py() == [3, 4]
    datasets = rows(conn, "merged_datasets").sort_by("id")
    source_infos = [json.loads(info) for info in datasets["info"].to_pylist()]
    assert [info["features"]["timestamp"]["dtype"] for info in source_infos] == (
        ["float32", "float64", "float32"] if append else ["float32", "float64"])
    info = metadata(conn, "info")
    assert info["features"]["joints"]["dtype"] == "float64"
    assert info["total_frames"] == frames.num_rows == (15 if append else 10)


def test_numeric_widening_append_can_retry_after_write_failure(setup):
    conn, (narrow, wide) = setup
    add_frame_feature(narrow, "joints", "float32", [[0.1, 2.]] * 5, (2,))
    add_frame_feature(wide, "joints", "float64", [[1.000000000001, 2.]] * 5, (2,))
    conn.load_from_lerobot("merged", narrow)
    with patch.object(aggregate, "_prepare_dataset", side_effect=RuntimeError("write failed")):
        with pytest.raises(RuntimeError, match="write failed"):
            conn.append_to_lerobot("merged", wide)
    assert_dataset_uuids(conn, "merged", 1)
    assert metadata(conn, "info")["total_frames"] == rows(conn, "merged_frames").num_rows == 5
    conn.append_to_lerobot("merged", wide)
    assert frame_rows(conn, "merged_frames")["joints"][5].as_py() == [1.000000000001, 2.]


@pytest.mark.parametrize("column", ["score", "joints"])
def test_stale_reader_casts_widened_columns_to_its_schema(setup, column):
    conn, (narrow, wide) = setup
    for uri, dtype, value in ((narrow, "int32", 1), (wide, "int64", 2**40)):
        add_frame_feature(uri, "score", dtype, [value] * 5)
        add_frame_feature(uri, "joints", dtype, [[value, 2]] * 5, (2,))
    conn.load_from_lerobot("merged", narrow, tag_name="before")
    old = conn.get_table("merged_frames")
    builder = old.raw_table.new_read_builder().with_projection([column])
    old_splits = builder.new_scan().plan().splits()
    conn.append_to_lerobot("merged", wide)

    reader = builder.new_read()
    assert reader.to_arrow(old_splits).num_rows == 5
    latest_splits = builder.new_scan().plan().splits()
    # Java's Number.intValue() keeps the low 32 bits, including for array elements.
    narrowed = [0] * 5 + [1] * 5
    if column == "joints":
        narrowed = [[value, 2] for value in narrowed]
    assert sorted(reader.to_arrow(latest_splits)[column].to_pylist()) == narrowed
    with reader.to_arrow_batch_reader(latest_splits) as batches:
        assert sorted(batches.read_all()[column].to_pylist()) == narrowed
    assert sorted(row.get_field(0) for row in reader.to_iterator(latest_splits)) == narrowed
    assert old.scan().select(["timestamp"]).to_arrow().num_rows == 10
    if column == "score":
        indices = old.scan().where("score >= 1").select(["index"]).to_arrow()["index"]
        assert sorted(indices.to_pylist()) == list(range(5))
    fresh = conn.get_table("merged_frames")
    assert fresh.scan(tag_name="before").select([column]).to_arrow().num_rows == 5
    expected = 2**40 if column == "score" else [2**40, 2]
    assert expected in fresh.scan().select([column]).to_arrow()[column].to_pylist()


@pytest.mark.parametrize("operation", ["_prepare_dataset", "_append_arrow"])
def test_failed_widening_append_preserves_training_read_and_shape(setup, operation):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, (narrow, wide) = setup
    add_frame_feature(narrow, "joints", "float32", [[1., 2.]] * 5, (2,))
    add_frame_feature(wide, "joints", "float64", [[3., 4., 5.]] * 5, (3,))
    conn.load_from_lerobot("merged", narrow, tag_name="before")
    original = conn.get_table("merged_frames")
    original_comment = _target_schema(original.raw_table).field("joints").metadata
    with patch.object(aggregate, operation, side_effect=RuntimeError("injected append failure")):
        with pytest.raises(RuntimeError, match="injected append failure"):
            conn.append_to_lerobot("merged", wide)
    assert not conn.recover_lerobot_append("merged")
    assert_dataset_uuids(conn, "merged", 1)
    frames = conn.get_table("merged_frames")
    field = _target_schema(frames.raw_table).field("joints")
    assert field.type == pa.list_(pa.float64())
    assert field.metadata == original_comment
    for tag in (None, "before"):
        with closing(pm.PaimonLeRobotDataset(frames, tag_name=tag)) as dataset:
            assert len(dataset) == 5
            assert dataset[0]["joints"].tolist() == [1., 2.]
    conn.append_to_lerobot("merged", wide)
    with closing(pm.PaimonLeRobotDataset(conn.get_table("merged_frames"), dataset_index=1)) as dataset:
        assert dataset[0]["joints"].tolist() == [3., 4., 5.]


@pytest.mark.parametrize("index_type,columns", [
    ("btree", "score"), ("bitmap", "score"), ("btree", "score,rank"),
    pytest.param("btree", ["frame_index", "score"], id="composite-btree"),
    pytest.param("btree", ["frame_index", "index", "score,rank"], id="composite-comma"),
])
def test_append_rejects_widening_an_indexed_frame_column(setup, index_type, columns):
    conn, (narrow, wide) = setup
    column = columns if isinstance(columns, str) else columns[-1]
    add_frame_feature(narrow, column, "int32", [1] * 5)
    add_frame_feature(wide, column, "int64", [2**40] * 5)
    conn.load_from_lerobot("merged", narrow)
    raw = conn.get_table("merged_frames").raw_table
    index_table = raw
    if isinstance(columns, list):
        # Only Rust builds composite keys. Both backends must check them on append.
        pytest.importorskip("pypaimon_rust")
        from pypaimon.tests.table_utils import rust_table
        index_table = rust_table(raw)
    assert index_table.create_global_index(columns, index_type=index_type) > 0
    assert raw.create_global_index("frame_index", index_type="btree") > 0
    before = raw.snapshot_manager().get_latest_snapshot().id
    with pytest.raises(ValueError, match="%s.*existing %s index" % (column, index_type)):
        conn.append_to_lerobot("merged", wide)
    raw = conn.get_table("merged_frames").raw_table
    assert raw.snapshot_manager().get_latest_snapshot().id == before
    assert _target_schema(raw).field(column).type == pa.int32()
    assert_dataset_uuids(conn, "merged", 1)
    assert index_table.drop_global_index(columns, index_type=index_type) > 0
    conn.append_to_lerobot("merged", wide)
    assert frame_rows(conn, "merged_frames")[column].to_pylist() == [1] * 5 + [2**40] * 5


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("narrow_dtype,wide_dtype,value", [
    ("float16", "float64", 1.0), ("uint16", "int64", 1),
    ("int32", "uint32", 1),
])
def test_import_rejects_widening_storage_aliases(setup, append, narrow_dtype, wide_dtype, value):
    conn, (narrow, wide) = setup
    add_frame_feature(narrow, "score", narrow_dtype, [value] * 5)
    add_frame_feature(wide, "score", wide_dtype, [value] * 5)
    if append:
        conn.load_from_lerobot("merged", narrow)
        schema_id = conn.get_table("merged_frames").raw_table.table_schema.id
    with pytest.raises(ValueError, match="Cannot widen LeRobot frame column score with declared dtypes"):
        if append:
            conn.append_to_lerobot("merged", wide)
        else:
            conn.load_from_lerobot("merged", [narrow, wide])
    if append:
        assert conn.get_table("merged_frames").raw_table.table_schema.id == schema_id
        assert_dataset_uuids(conn, "merged", 1)
    else:
        with raises_catalog_error(conn.catalog, TableNotExistException, 404):
            conn.get_table("merged_frames")


def test_widened_timestamp_uses_source_precision(tmp_path):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    narrow = source(tmp_path / "narrow", fps=30, frames=2 * 61442)
    wide = source(tmp_path / "wide", fps=30, timestamp_dtype="float64")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("merged", narrow)
    conn.append_to_lerobot("merged", wide)
    for dataset_index in (None, 0):
        reader = (LegacyMultiDataset(conn.get_table("merged_frames"))
                  if dataset_index is None else pm.PaimonLeRobotDataset(
                      conn.get_table("merged_frames"), dataset_index=dataset_index))
        try:
            assert reader[61441]["timestamp"].item() == float(np.float32(61441 / 30))
        finally:
            reader.close()


@pytest.mark.parametrize("append", [False, True])
def test_import_keeps_each_dataset_feature_definition_and_stats(setup, append):
    conn, sources = setup
    for position, uri in enumerate(sources):
        length = 6 + position
        root = Path(uri[7:])
        add_frame_feature(uri, "joint_positions", "float32", [list(range(length))] * 5, (length,))
        info_path = root / "meta/info.json"
        info = json.loads(info_path.read_text())
        info["features"]["joint_positions"]["names"] = [f"joint_{i}" for i in range(length)]
        if position == 1:
            info["features"]["frame_index"]["fps"] = 30
        info_path.write_text(json.dumps(info))
        stats_path = root / "meta/stats.json"
        stats = json.loads(stats_path.read_text())
        stats["joint_positions"] = {"min": [0.] * length, "max": [1.] * length,
                                    "mean": [0.5] * length, "std": [0.2] * length, "count": [5]}
        stats_path.write_text(json.dumps(stats))
    if append:
        conn.load_from_lerobot("merged", sources[0])
        conn.append_to_lerobot("merged", sources[1])
    else:
        conn.load_from_lerobot("merged", sources)

    frames = frame_rows(conn, "merged_frames")
    assert frames["joint_positions"].type == pa.list_(pa.float32())
    assert frames["joint_positions"].to_pylist() == [list(range(6))] * 5 + [list(range(7))] * 5
    for row, uri in zip(rows(conn, "merged_datasets").sort_by("id").to_pylist(), sources):
        root = Path(uri[7:]) / "meta"
        assert json.loads(row["info"]) == json.loads((root / "info.json").read_text())
        assert json.loads(row["stats"]) == json.loads((root / "stats.json").read_text())
    with pytest.raises(ValueError, match="different definitions across Datasets"):
        metadata(conn, "info")


@pytest.mark.parametrize("append", [False, True])
def test_training_selects_heterogeneous_dataset_before_merging_features(setup, append):
    pytest.importorskip("datasets")
    torch = pytest.importorskip("torch")
    conn, sources = setup
    for ordinal, (dtype, values) in enumerate((("float32", [1., 2.]), ("float64", [3., 4., 5.]))):
        uri = sources[ordinal]
        size = len(values)
        add_frame_feature(uri, "joints", dtype, [values] * 5, (size,))
        root = Path(uri[7:]) / "meta"
        path = root / "info.json"
        info = json.loads(path.read_text())
        info["robot_type"] = "robot-%d" % ordinal
        info["features"]["joints"]["names"] = ["joint_%d" % n for n in range(size)]
        path.write_text(json.dumps(info))
        path = root / "stats.json"
        stats = json.loads(path.read_text())
        stats["joints"] = {"min": values, "max": values, "mean": values,
                           "std": [0.] * size, "count": [5]}
        path.write_text(json.dumps(stats))
    if append:
        conn.load_from_lerobot("merged", sources[0])
        conn.append_to_lerobot("merged", sources[1])
    else:
        conn.load_from_lerobot("merged", sources)

    frames = conn.get_table("merged_frames")
    with pytest.raises(ValueError, match="different definitions across Datasets"):
        LegacyMultiDataset(frames)
    for ordinal, values in enumerate(([1., 2.], [3., 4., 5.])):
        with closing(pm.PaimonLeRobotDataset(frames, dataset_index=ordinal)) as dataset:
            assert len(dataset) == 5
            assert dataset.meta.info["robot_type"] == "robot-%d" % ordinal
            assert dataset.meta.stats["joints"]["mean"].tolist() == values
            assert dataset.features["joints"]["names"] == ["joint_%d" % n for n in range(len(values))]
            samples = dataset.get_items([0, 4])
            assert [int(row["index"]) for row in samples] == [0, 4]
            assert [int(row["episode_index"]) for row in samples] == [0, 1]
            assert samples[0]["joints"].tolist() == values
            assert samples[0]["joints"].dtype == torch.float64


def test_training_source_selection_reads_values_written_after_widening(setup):
    pytest.importorskip("datasets")
    torch = pytest.importorskip("torch")
    conn, (narrow, wide) = setup
    add_frame_feature(narrow, "score", "int32", [1] * 5)
    add_frame_feature(wide, "score", "int64", [1] * 5)
    add_frame_feature(narrow, "joints", "float32", [[1., 2.]] * 5, (2,))
    add_frame_feature(wide, "joints", "float64", [[1., 2.]] * 5, (2,))
    conn.load_from_lerobot("merged", narrow, tag_name="before_widening")
    conn.append_to_lerobot("merged", wide)

    precise_value = 1.0 + 2 ** -35
    updated = pa.table({
        "_ROW_ID": [0],
        "score": pa.array([2 ** 40], type=pa.int64()),
        "joints": pa.array([[precise_value, 2.]], type=pa.list_(pa.float64())),
    })
    conn.get_table("merged_frames").update_columns_by_row_id(updated, columns=["score", "joints"])
    frames = conn.get_table("merged_frames")
    for ordinal in (None, 0):
        reader = (LegacyMultiDataset(frames) if ordinal is None
                  else pm.PaimonLeRobotDataset(frames, dataset_index=ordinal))
        with closing(reader) as dataset:
            sample = dataset[0]
            assert sample["score"].dtype == torch.int64
            assert sample["score"].item() == 2 ** 40
            assert sample["joints"].dtype == torch.float64
            assert sample["joints"].tolist() == [precise_value, 2.]
    with closing(pm.PaimonLeRobotDataset(frames, tag_name="before_widening", dataset_index=0)) as dataset:
        sample = dataset[0]
        assert sample["score"].dtype == torch.int32
        assert sample["score"].item() == 1
        assert sample["joints"].dtype == torch.float32
    source_info = json.loads(rows(conn, "merged_datasets").sort_by("id")["info"][0].as_py())
    assert source_info["features"]["score"]["dtype"] == "int32"
    assert source_info["features"]["joints"]["dtype"] == "float32"


@pytest.mark.parametrize("append", [False, True])
def test_import_rejects_same_column_as_image_and_video(tmp_path, append):
    import io
    from PIL import Image

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    video_source = source(tmp_path / "video", video=True)
    image_source = source(tmp_path / "image")
    with io.BytesIO() as content:
        Image.new("RGB", (16, 16)).save(content, format="PNG")
        add_frame_feature(image_source, "camera", "image", [content.getvalue()] * 5, (16, 16, 3))
    if append:
        conn.load_from_lerobot("merged", video_source)
    with pytest.raises(ValueError, match="incompatible video storage.*camera"):
        if append:
            conn.append_to_lerobot("merged", image_source)
        else:
            conn.load_from_lerobot("merged", [video_source, image_source])
    if append:
        assert rows(conn, "merged_frames").num_rows == 5
    else:
        with raises_catalog_error(conn.catalog, TableNotExistException, 404):
            conn.get_table("merged_frames")


@pytest.mark.parametrize("kind", ["frame", "shape", "nested", "disabled"])
def test_schema_evolution_rejects_type_changes(setup, kind):
    conn, sources = setup
    for index, uri in enumerate(sources):
        if kind == "frame":
            add_frame_feature(uri, "temperature", "float32" if index == 0 else "int64", [1] * 5)
        elif kind == "shape":
            if index == 0:
                add_frame_feature(uri, "vector", "float32", [1.] * 5)
            else:
                add_frame_feature(uri, "vector", "float32", [[1., 2.]] * 5, (2,))
        else:
            dtype = "float32" if index == 0 else "float64"
            if kind == "nested":
                add_frame_feature(uri, "nested", dtype, [[[1., 2.], [3., 4.]]] * 5, (2, 2))
            else:
                add_frame_feature(uri, "temperature", dtype, [1.] * 5)
    with pytest.raises(ValueError, match="incompatible"):
        conn.load_from_lerobot("merged", sources, schema_evolution=kind != "disabled")
    with raises_catalog_error(conn.catalog, TableNotExistException, 404):
        conn.get_table("merged_frames")


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_schema_evolution_allows_missing_video(tmp_path, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / "with_video", video=True), source(tmp_path / "without_video")]
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    assert rows(conn, "merged_frames")["camera"].null_count == 5
    reader = LegacyMultiDataset(
        conn.get_table("merged_frames"), video_backend="pyav",
        delta_timestamps={"camera": [-0.1, 0., 0.1]})
    try:
        samples = reader.get_items([0, 5])
        assert tuple(samples[0]["camera"].shape) == (3, 3, 16, 16)
        assert samples[1]["camera"] is None
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_schema_evolution_allows_missing_images(setup, import_parallelism):
    from PIL import Image
    import io

    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    buffer = io.BytesIO()
    Image.new("RGB", (2, 2), color="red").save(buffer, format="PNG")
    add_frame_feature(sources[0], "image", "image", [buffer.getvalue()] * 5, (2, 2, 3))
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        samples = reader.get_items([0, 5])
        assert tuple(samples[0]["image"].shape) == (3, 2, 2)
        assert samples[1]["image"] is None
    finally:
        reader.close()


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
def test_schema_evolution_allows_optional_subtask_column(setup, import_parallelism):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    root = Path(sources[0][7:])
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    del info["features"]["subtask_index"]
    path.write_text(json.dumps(info))
    path = root / "data/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).drop(["subtask_index"]), path)
    (root / "meta/subtasks.parquet").unlink()
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    del stats["subtask_index"]
    path.write_text(json.dumps(stats))
    conn.load_from_lerobot("merged", sources, parallelism=import_parallelism)
    assert rows(conn, "merged_frames")["subtask_index"].null_count == 5
    reader = LegacyMultiDataset(conn.get_table("merged_frames"))
    try:
        samples = reader.get_items([0, 5])
        assert samples[0]["subtask"] is None
        assert samples[1]["subtask"] == "grasp"
    finally:
        reader.close()


@pytest.mark.parametrize("value", [None, 1, "true"])
def test_schema_evolution_option_requires_boolean(tmp_path, value):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="schema_evolution"):
        conn.load_from_lerobot("merged", "unused", schema_evolution=value)
    assert conn.catalog.list_databases() == []


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("via_module", [False, True])
def test_append_evolves_frame_and_dataset_columns(setup, tmp_path, import_parallelism, via_module):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn, sources = setup
    add_frame_feature(sources[0], "temperature", "float32", [1.] * 5)
    add_frame_feature(sources[1], "pressure", "float64", [2.] * 5)
    conn.load_from_lerobot("merged", sources, tag_name="before",
                           extra_dataset_fields={"config": "config/*.json"})
    before = frame_rows(conn, "merged_frames")
    field_ids = {f.name: f.id for f in conn.get_table("merged_frames").raw_table.fields}
    third = source(tmp_path / "third", fps=20)
    add_frame_feature(third, "humidity", "float32", [40., 41., 42., 43., 44.])
    (tmp_path / "third/notes.md").write_text("# Third dataset")
    kwargs = dict(parallelism=import_parallelism, tag_name="after", dataset_name="third",
                  extra_dataset_fields={"notes": "notes.md"})
    if via_module:
        from pypaimon.multimodal.lerobot import load_from_lerobot
        load_from_lerobot(conn, "merged", third, append=True, **kwargs)
    else:
        conn.append_to_lerobot("merged", third, **kwargs)

    frames = frame_rows(conn, "merged_frames")
    assert frames.slice(0, 10).select(before.column_names).equals(before)
    assert frames["humidity"].to_pylist() == [None] * 10 + [40., 41., 42., 43., 44.]
    assert frames["temperature"].slice(10).to_pylist() == [None] * 5
    assert frames["pressure"].slice(10).to_pylist() == [None] * 5
    assert frames["dataset_index"].to_pylist() == [0] * 5 + [1] * 5 + [2] * 5
    assert frames["index"].to_pylist() == list(range(5)) * 3
    current = conn.get_table("merged_frames").raw_table
    assert {f.name: f.id for f in current.fields if f.name in field_ids} == field_ids
    assert next(f.type.nullable for f in current.fields if f.name == "humidity")
    datasets = rows(conn, "merged_datasets").sort_by("id")
    assert datasets["notes"].to_pylist() == [None, None, "# Third dataset"]
    assert datasets["config"].to_pylist() == [None, None, None]
    assert_dataset_uuids(conn, "merged", 3)
    assert metadata(conn, "stats")["humidity"]["count"] == [5]
    assert metadata(conn, "stats")["temperature"]["count"] == [5]
    assert set(conn.catalog.list_tables("default")) == {
        "merged_frames", "merged_episodes", "merged_datasets"}
    old = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="before")
    new = LegacyMultiDataset(conn.get_table("merged_frames"), tag_name="after")
    try:
        assert len(old) == 10
        assert "humidity" not in old[0]
        assert len(new) == 15
        samples = new.reader.get_items([0, 5, 10])
        assert samples[0]["humidity"] is None and samples[1]["humidity"] is None
        assert float(samples[2]["humidity"]) == 40.
        assert samples[2]["temperature"] is None
        assert new.episode_fps == (10, 10, 10, 10, 20, 20)
    finally:
        old.close()
        new.close()


@pytest.mark.parametrize("schema_evolution", [False, True])
def test_append_missing_optional_columns_uses_existing_schema(setup, tmp_path, schema_evolution):
    conn, sources = setup
    add_frame_feature(sources[0], "temperature", "float32", [1.] * 5)
    third = source(tmp_path / "third")
    add_frame_feature(third, "temperature", "float32", [3.] * 5)
    conn.load_from_lerobot("merged", [sources[0]])
    conn.append_to_lerobot("merged", [sources[1], third], schema_evolution=schema_evolution)
    assert frame_rows(conn, "merged_frames")["temperature"].to_pylist() == (
        [1.] * 5 + [None] * 5 + [3.] * 5)


@pytest.mark.parametrize("kind", ["frame", "dataset"])
def test_append_disabled_evolution_rejects_new_columns(setup, tmp_path, kind):
    conn, sources = setup
    conn.load_from_lerobot("merged", [sources[0]])
    kwargs = {}
    if kind == "frame":
        add_frame_feature(sources[1], "humidity", "float32", [1.] * 5)
    else:
        (Path(sources[1][7:]) / "notes.md").write_text("notes")
        kwargs["extra_dataset_fields"] = {"notes": "notes.md"}
    with patch.object(conn.catalog, "alter_table", side_effect=AssertionError("must not alter")):
        with pytest.raises(ValueError, match="schema_evolution disabled"):
            conn.append_to_lerobot("merged", sources[1], schema_evolution=False, **kwargs)
    assert rows(conn, "merged_frames").num_rows == 5
    assert rows(conn, "merged_datasets").num_rows == 1


@pytest.mark.parametrize("conflict", ["dtype", "shape", "dataset_type", "episode_type"])
def test_append_conflicts_are_rejected_before_any_schema_changes(setup, tmp_path, conflict):
    conn, sources = setup
    add_frame_feature(sources[1], "temperature", "float32", [[1., 2.]] * 5, (2,))
    conn.load_from_lerobot("merged", sources,
                           extra_dataset_fields={"config": "config/*.json"})
    third = source(tmp_path / "third")
    add_frame_feature(third, "humidity", "float32", [1.] * 5)
    kwargs = {}
    if conflict == "dtype":
        add_frame_feature(third, "temperature", "int64", [[1, 2]] * 5, (2,))
    elif conflict == "shape":
        add_frame_feature(third, "temperature", "float32", [1.] * 5)
    elif conflict == "dataset_type":
        (tmp_path / "third/config.json").write_text("{}")
        kwargs["extra_dataset_fields"] = {"config": "config.json"}
    else:
        path = tmp_path / "third/meta/episodes/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        data = data.set_column(data.schema.get_field_index("length"), "length", data["length"].cast(pa.int32()))
        pq.write_table(data, path)
    with patch.object(conn.catalog, "alter_table", side_effect=AssertionError("must not alter")):
        with pytest.raises(ValueError, match="incompatible"):
            conn.append_to_lerobot("merged", third, **kwargs)
    assert "humidity" not in rows(conn, "merged_frames").column_names
    assert rows(conn, "merged_frames").num_rows == 10
    assert rows(conn, "merged_datasets").num_rows == 2


@pytest.mark.parametrize("import_parallelism", [1, 2], indirect=True)
@pytest.mark.parametrize("media", ["image", "video"])
@pytest.mark.parametrize("add_new", [False, True])
def test_append_nullable_visual_features(tmp_path, import_parallelism, media, add_new):
    pytest.importorskip("datasets")
    pytest.importorskip("torch")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name, video=media == "video" and index == int(add_new))
               for index, name in enumerate(("first", "second"))]
    key = "camera" if media == "video" else "image"
    if media == "image":
        import io
        from PIL import Image
        content = io.BytesIO()
        Image.new("RGB", (2, 2), "red").save(content, format="PNG")
        add_frame_feature(sources[int(add_new)], key, "image", [content.getvalue()] * 5, (2, 2, 3))
    conn.load_from_lerobot("merged", [sources[0]])
    conn.append_to_lerobot("merged", sources[1], parallelism=import_parallelism)
    assert rows(conn, "merged_frames")[key].null_count == 5
    if media == "video":
        assert conn.get_table("merged_frames").raw_table.options.video_frame_fields() == {key}
    reader = LegacyMultiDataset(conn.get_table("merged_frames"), video_backend="pyav")
    try:
        samples = reader.reader.get_items([0, 5])
        assert samples[1 - int(add_new)][key] is None
        assert tuple(samples[int(add_new)][key].shape) == ((3, 16, 16) if media == "video" else (3, 2, 2))
    finally:
        reader.close()


def test_append_recovery_keeps_new_columns_nullable_and_allows_retry(setup):
    conn, sources = setup
    conn.load_from_lerobot("merged", [sources[0]])
    add_frame_feature(sources[1], "humidity", "float32", [1.] * 5)
    original_commit = aggregate._commit_messages
    calls = 0

    def fail_on_episode(commit, messages):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("injected Episode commit failure")
        return original_commit(commit, messages)

    with patch.object(aggregate, "_commit_messages", side_effect=fail_on_episode):
        with pytest.raises(RuntimeError, match="injected Episode commit failure"):
            conn.append_to_lerobot("merged", sources[1])
    assert rows(conn, "merged_frames")["humidity"].to_pylist() == [None] * 5
    assert rows(conn, "merged_datasets").num_rows == 1
    path = Path(sources[1][7:]) / "meta/info.json"
    original_info = path.read_text()
    changed_info = json.loads(original_info)
    changed_info["features"]["humidity"]["dtype"] = "int64"
    path.write_text(json.dumps(changed_info))
    with pytest.raises(ValueError, match="incompatible type.*humidity"):
        conn.append_to_lerobot("merged", sources[1])
    path.write_text(original_info)
    conn.append_to_lerobot("merged", sources[1])
    assert frame_rows(conn, "merged_frames")["humidity"].to_pylist() == [None] * 5 + [1.] * 5
