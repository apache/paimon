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
import shutil
import sys
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("torch")

import pypaimon.multimodal as pm
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader
from pypaimon.multimodal.lerobot import merge as merge_module
from pypaimon.multimodal.table import _target_schema
from pypaimon.tests.lerobot_aggregate_test import add_frame_feature, source, rows, variant_value


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot requires Python 3.10+")


def stored(tmp_path, video=False, fps=10):
    uris = [source(tmp_path / "a", video=video),
            source(tmp_path / "b", video=video, value=100, fps=fps,
                   tasks=("place", "stack"), subtasks=("grasp", "release"))]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", uris, dataset_name=["a", "b"], tag_name="original")
    ids = rows(conn, "stored_datasets").sort_by("id")["id"].to_pylist()
    return conn, ids, uris


@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_merge_stored_datasets(tmp_path, video, reverse):
    conn, ids, uris = stored(tmp_path, video)
    order = ids[::-1] if reverse else ids
    before = {name: rows(conn, "stored_" + name) for name in ("frames", "episodes", "datasets")}
    for uri in uris:
        shutil.rmtree(Path(uri[7:]))
    new_id = conn.merge_lerobot_datasets(
        "merged", "stored_frames", dataset_ids=order if reverse else None,
        dataset_name="combined", batch_size=1, source_tag="original", tag_name="result")
    assert new_id not in ids
    assert uuid.UUID(new_id).version == 7
    datasets = rows(conn, "merged_datasets").to_pylist()
    assert len(datasets) == 1
    assert datasets[0]["id"] == new_id
    assert datasets[0]["name"] == "combined"
    assert _target_schema(conn.get_table("merged_datasets").raw_table).equals(
        _target_schema(conn.get_table("stored_datasets").raw_table), check_metadata=True)
    info = json.loads(datasets[0]["info"])
    assert (info["total_frames"], info["total_episodes"], info["total_tasks"]) == (10, 4, 3)
    actual = rows(conn, "merged_frames").sort_by("index")
    assert actual["index"].to_pylist() == list(range(10))
    assert actual["episode_index"].to_pylist() == [0, 0, 1, 1, 1, 2, 2, 3, 3, 3]
    assert actual["frame_index"].to_pylist() == [0, 1, 0, 1, 2] * 2
    expected_tasks = ([0, 0, 1, 1, 1, 2, 2, 0, 0, 0] if reverse
                      else [0, 0, 1, 1, 1, 1, 1, 2, 2, 2])
    assert actual["task_index"].to_pylist() == expected_tasks
    expected_states = [row for identifier in order
                       for row in before["frames"].filter(
                           pa.compute.equal(before["frames"]["dataset_id"], identifier)).sort_by("index")
                       ["observation.state"].to_pylist()]
    assert actual["observation.state"].to_pylist() == expected_states
    episodes = rows(conn, "merged_episodes").sort_by("episode_index").to_pylist()
    assert [row["dataset_from_index"] for row in episodes] == [0, 2, 5, 7]
    assert [row["dataset_to_index"] for row in episodes] == [2, 5, 7, 10]
    stats = json.loads(datasets[0]["stats"])
    assert stats["index"]["mean"] == [4.5]
    np.testing.assert_allclose(stats["task_index"]["mean"], [np.mean(expected_tasks)])
    for episode in episodes:
        values = actual.slice(episode["dataset_from_index"], episode["length"])
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            np.testing.assert_allclose(variant_value(episode["stats"])[name]["mean"],
                                       [np.mean(values[name].to_numpy())])
    for name, original in before.items():
        assert rows(conn, "stored_" + name).equals(original)
    if video:
        from pypaimon.table.row.blob import Blob, VideoFrameDescriptor
        file_io = conn.get_table("merged_frames").raw_table.file_io
        for index, identifier in enumerate(order):
            original = before["frames"].filter(pa.compute.equal(
                before["frames"]["dataset_id"], identifier)).sort_by("index")
            descriptors = [VideoFrameDescriptor.deserialize(value.as_py())
                           for value in actual["camera"].slice(index * 5, 5)]
            assert [value.frame_index for value in descriptors] == list(range(5))
            assert Blob.from_descriptor_bytes(actual["camera"][index * 5].as_py(), file_io=file_io).to_data() == \
                Blob.from_descriptor_bytes(original["camera"][0].as_py(), file_io=file_io).to_data()
            assert descriptors[0].uri != VideoFrameDescriptor.deserialize(original["camera"][0].as_py()).uri
        assert [variant_value(row["videos"])["camera/file_index"] for row in episodes] == [0, 0, 1, 1]


def test_merge_subset_and_tag_isolation(tmp_path):
    conn, ids, uris = stored(tmp_path)
    conn.append_to_lerobot("stored", source(tmp_path / "c", value=200))
    conn.merge_lerobot_datasets("subset", "stored", dataset_ids=[ids[1]], source_tag="original", batch_size=2)
    actual = rows(conn, "subset_frames").sort_by("index")
    assert actual["index"].to_pylist() == list(range(5))
    assert actual["observation.state"][0].as_py()[0] == 100
    assert len(rows(conn, "stored_datasets")) == 3


@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("readback", [False, True])
def test_merge_subset_projects_selected_features(tmp_path, video, readback):
    if readback:
        pytest.importorskip("datasets")
    conn, ids, _ = stored(tmp_path)
    incoming = source(tmp_path / "later", video=video)
    add_frame_feature(incoming, "pressure", "float32", [1., 2., 3., 4., 5.])
    conn.append_to_lerobot("stored", incoming)
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids)
    dataset = rows(conn, "merged_datasets").to_pylist()[0]
    features = json.loads(dataset["info"])["features"]
    frames = rows(conn, "merged_frames")
    assert set(frames.column_names) == set(features) | {"dataset_id"}
    assert "pressure" not in frames.column_names
    assert "camera" not in frames.column_names
    if readback:
        with closing(pm.PaimonLeRobotDataset(conn.get_table("merged_frames"))) as reader:
            assert len(reader) == 10
            assert reader[0]["index"] == 0


@pytest.mark.parametrize("component", ["episodes", "datasets"])
def test_merge_checks_companions_before_creation(tmp_path, component):
    conn, _, _ = stored(tmp_path)
    conn.create_table("merged_" + component, schema=pa.schema([pa.field("business", pa.string())]))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="incomplete"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.parametrize("component", ["frames", "episodes"])
def test_merge_requires_source_local_keys(tmp_path, component):
    from pypaimon.schema.schema_change import SchemaChange

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_" + component).raw_table
    if component == "frames":
        table.drop_global_index("dataset_id")
    conn.catalog.alter_table(table.identifier, [SchemaChange.drop_column("dataset_id")])
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="source-local.*dataset_id"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.parametrize("name, expected", [(None, None), (" combined ", "combined")])
def test_merge_dataset_name(tmp_path, name, expected):
    conn, _, _ = stored(tmp_path)
    conn.merge_lerobot_datasets("merged", "stored", dataset_name=name)
    assert rows(conn, "merged_datasets")["name"].to_pylist() == [expected]


@pytest.mark.parametrize("chunk_size", [1, 1000])
def test_merge_remaps_episode_metadata_file_coordinates(tmp_path, chunk_size):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uris = [source(tmp_path / name) for name in ("a", "b")]
    for uri in uris:
        path = Path(uri[7:]) / "meta/info.json"
        info = json.loads(path.read_text())
        info["chunks_size"] = chunk_size
        path.write_text(json.dumps(info))
        path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        for name, values in (("chunk_index", [0, 0]), ("file_index", [0, 0])):
            episodes = episodes.append_column("meta/episodes/" + name, pa.array(values))
        episodes = episodes.append_column("meta/vendor/chunk_index", pa.array([7, None]))
        episodes = episodes.append_column("meta/vendor/file_index", pa.array([9, None], type=pa.int64()))
        pq.write_table(episodes, path)
    conn.load_from_lerobot("stored", uris)
    conn.merge_lerobot_datasets("merged", "stored")
    metadata = [variant_value(row["meta"]) for row in rows(conn, "merged_episodes")
                .sort_by("episode_index").to_pylist()]
    assert [(row["episodes/chunk_index"], row["episodes/file_index"]) for row in metadata] == [
        divmod(index, chunk_size) for index in (0, 0, 1, 1)]
    assert [row["vendor/file_index"] for row in metadata] == [9, None, 9, None]


@pytest.mark.parametrize("chunk_size", [0, -1, None, True, False, 1.5, "1", "invalid"])
def test_merge_rejects_invalid_chunk_size_before_creation(tmp_path, chunk_size):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_datasets").raw_table
    datasets = rows(conn, "stored_datasets").sort_by("id").to_pylist()
    info = json.loads(datasets[0]["info"])
    info["chunks_size"] = chunk_size
    datasets[0]["info"] = json.dumps(info)
    _overwrite_arrow(table, pa.Table.from_pylist(datasets, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="chunks_size must be a positive integer"):
        conn.merge_lerobot_datasets("invalid", "stored")
    assert set(conn.catalog.list_tables("default")) == before


def test_merge_discards_unselected_episode_rows(tmp_path):

    conn, ids, _ = stored(tmp_path)
    episodes = rows(conn, "stored_episodes")
    episode_table = conn.get_table("stored_episodes").raw_table
    episode_id = episode_table.identifier
    TableRead = type(episode_table.new_read_builder().new_read())
    stream = TableRead._to_managed_arrow_batch_reader

    @contextmanager
    def pruning_only(read, *args, **kwargs):
        if read.table.identifier == episode_id:
            yield iter(episodes.to_batches(max_chunksize=1))
        else:
            with stream(read, *args, **kwargs) as batches:
                yield batches

    with patch.object(TableRead, "_to_managed_arrow_batch_reader", pruning_only):
        conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids[1:])
    assert rows(conn, "merged_frames").num_rows == 5
    assert rows(conn, "merged_episodes").num_rows == 2


def test_merge_tag_after_snapshot_files_expire(tmp_path):
    conn, _, _ = stored(tmp_path)
    conn.append_to_lerobot("stored", source(tmp_path / "later", value=200))
    for component, count in (("frames", 10), ("episodes", 4), ("datasets", 2)):
        table = conn.get_table("stored_" + component)
        snapshot = table.raw_table.tag_manager().get("original")
        path = table.raw_table.snapshot_manager().get_snapshot_path(snapshot.id)
        table.raw_table.file_io.delete(path)
        assert not table.raw_table.file_io.exists(path)
        assert table.scan(tag_name="original").to_arrow().num_rows == count
    conn.merge_lerobot_datasets("merged", "stored", source_tag="original", batch_size=1)
    assert rows(conn, "stored_frames").num_rows == 15
    assert rows(conn, "merged_frames").sort_by("index")["index"].to_pylist() == list(range(10))
    assert rows(conn, "merged_episodes").num_rows == 4


def replace_stored_subtasks(conn, identifiers, vocabulary, indices):
    from pypaimon.multimodal.lerobot.aggregate import _batch_stats, _variant_value
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    for component in ("frames", "episodes", "datasets"):
        table = conn.get_table("stored_" + component)
        data = table.scan().with_row_id().to_arrow()
        records = data.to_pylist()
        for row in records:
            if row["id" if component == "datasets" else "dataset_id"] not in identifiers:
                continue
            if component == "frames":
                row["subtask_index"] = indices[row["index"]]
                continue
            values = indices if component == "datasets" else indices[
                row["dataset_from_index"]:row["dataset_to_index"]]
            summary = _batch_stats([value for value in values if value is not None]) \
                if any(value is not None for value in values) else None
            for field in (("stats", "__paimon_lerobot_read_control_stats")
                          if component == "datasets" else ("stats",)):
                stats = json.loads(row[field]) if component == "datasets" else variant_value(row[field])
                if summary is None:
                    stats.pop("subtask_index", None)
                else:
                    stats["subtask_index"] = summary
                row[field] = json.dumps(stats) if component == "datasets" else _variant_value(stats)
            if component == "datasets":
                row["subtasks"] = vocabulary
                info = json.loads(row["info"])
                info["total_subtasks"] = 2 if vocabulary is None else len(vocabulary)
                row["info"] = json.dumps(info)
        updated = pa.Table.from_pylist(records, schema=data.schema)
        if component == "frames":
            table.update_columns_by_row_id(updated, columns=["subtask_index"])
        else:
            _overwrite_arrow(table.raw_table, pa.Table.from_pylist(records, schema=_target_schema(table.raw_table)))


@pytest.mark.parametrize("selection", ["single", "mixed", "all_missing"])
@pytest.mark.parametrize("reverse", [False, True])
def test_merge_missing_subtask_vocabulary(tmp_path, selection, reverse):
    from pypaimon.multimodal.lerobot.aggregate import _batch_stats

    conn, ids, _ = stored(tmp_path)
    missing = ids if selection == "all_missing" else [ids[int(reverse)]]
    replace_stored_subtasks(conn, missing, None, [17, None, 42, 17, 42])
    selected = missing if selection == "single" else ids[::-1] if reverse else ids
    before = {component: rows(conn, "stored_" + component)
              for component in ("frames", "episodes", "datasets")}
    expected = [value for identifier in selected for value in before["frames"].filter(
        pa.compute.equal(before["frames"]["dataset_id"], identifier)).sort_by("index")
        ["subtask_index"].to_pylist()]
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=selected, batch_size=1)
    actual = rows(conn, "merged_frames").sort_by("index")
    assert actual["subtask_index"].to_pylist() == expected
    assert actual["index"].to_pylist() == list(range(len(expected)))
    dataset = rows(conn, "merged_datasets").to_pylist()[0]
    assert dataset["subtasks"] is None
    assert "total_subtasks" not in json.loads(dataset["info"])
    for column in ("stats", "__paimon_lerobot_read_control_stats"):
        stats = json.loads(dataset[column])
        if selection == "single":
            for name, value in _batch_stats([value for value in expected if value is not None]).items():
                np.testing.assert_allclose(stats["subtask_index"][name], value)
        else:
            assert "subtask_index" not in stats
    for episode in rows(conn, "merged_episodes").to_pylist():
        values = expected[episode["dataset_from_index"]:episode["dataset_to_index"]]
        summary = variant_value(episode["stats"])["subtask_index"]
        assert summary["count"] == [sum(value is not None for value in values)]
    with closing(_PaimonTableFrameReader(conn.get_table("merged_frames").raw_table,
                                         columns=["dataset_id", "index", "subtask_index"])) as reader:
        decoded = reader.read_keys([(dataset["id"], index) for index in range(len(expected))],
                                   ["dataset_id", "index", "subtask_index"]).sort_by("index")
        assert decoded["subtask_index"].to_pylist() == expected
    for component, original in before.items():
        assert rows(conn, "stored_" + component).equals(original)


@pytest.mark.parametrize("all_null", [False, True])
def test_merge_empty_subtask_vocabulary(tmp_path, all_null):
    conn, ids, _ = stored(tmp_path)
    replace_stored_subtasks(conn, ids[:1], [], [None] * 5 if all_null else [17] * 5)
    if not all_null:
        with pytest.raises(ValueError, match="subtask_index 17 outside"):
            conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids[:1])
        return
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids[:1])
    assert rows(conn, "merged_datasets")["subtasks"].to_pylist() == [[]]
    assert rows(conn, "merged_frames")["subtask_index"].null_count == 5


def test_merge_subset_filters_and_batches_episode_metadata(tmp_path):
    from pypaimon.multimodal.lerobot.aggregate import _batch_stats

    large = source(tmp_path / "large", frames=1200)
    root = Path(large[7:])
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    for name, values in (("episode_index", range(1200)), ("frame_index", [0] * 1200),
                         ("timestamp", pa.array([0] * 1200, type=pa.float32()))):
        data = data.set_column(data.schema.get_field_index(name), name, pa.array(values))
    pq.write_table(data, path)
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    template = pq.read_table(path).to_pylist()[0]
    episodes = []
    for index, frame in enumerate(data.to_pylist()):
        row = dict(template, episode_index=index, dataset_from_index=index,
                   dataset_to_index=index + 1, length=1, tasks=[("pick", "place")[frame["task_index"]]])
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            row.update({"stats/%s/%s" % (name, stat): value
                        for stat, value in _batch_stats([frame[name]]).items()})
            row["stats/%s/q50" % name] = [frame[name]]
        episodes.append(row)
    pq.write_table(pa.Table.from_pylist(episodes), path)
    path = root / "meta/info.json"
    info = json.loads(path.read_text())
    info.update(total_episodes=1200, splits={"train": "0:1200"})
    path.write_text(json.dumps(info))
    path = root / "meta/stats.json"
    stats = json.loads(path.read_text())
    stats["episode_index"] = _batch_stats(range(1200))
    path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", [large, source(tmp_path / "small")])
    target = rows(conn, "stored_datasets").sort_by("id")["id"][1].as_py()
    episode_table = conn.get_table("stored_episodes").raw_table
    episode_id = episode_table.identifier
    TableRead = type(episode_table.new_read_builder().new_read())
    read_all, stream = merge_module._read_arrow, TableRead._to_managed_arrow_batch_reader
    observed = []

    def reject_full_read(table, *args, **kwargs):
        assert table.identifier != episode_id, "Episodes must be filtered and streamed"
        return read_all(table, *args, **kwargs)

    @contextmanager
    def observed_stream(read, *args, **kwargs):
        with stream(read, *args, **kwargs) as batches:
            def counted():
                for batch in batches:
                    if read.table.identifier == episode_id:
                        assert read.predicate is not None
                        assert batch.num_rows <= 1
                        observed.extend(batch["dataset_id"].to_pylist())
                    yield batch
            yield counted()

    with patch.object(merge_module, "_read_arrow", reject_full_read), \
            patch.object(TableRead, "_to_managed_arrow_batch_reader", observed_stream), \
            patch("tempfile.tempdir", str(tmp_path)):
        conn.merge_lerobot_datasets("subset", "stored", dataset_ids=[target], batch_size=1)
    assert observed == [target] * 2
    assert rows(conn, "subset_frames")["index"].to_pylist() == list(range(5))
    assert rows(conn, "subset_episodes").num_rows == 2
    assert not list(tmp_path.glob("paimon_lerobot_merge_*"))


def test_merge_orders_shuffled_episode_metadata(tmp_path):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, ids, _ = stored(tmp_path)
    original = rows(conn, "stored_episodes")
    shuffled = original.take(pa.array([3, 0, 2, 1]))
    table = conn.get_table("stored_episodes").raw_table
    _overwrite_arrow(table, pa.Table.from_pylist(shuffled.to_pylist(), schema=_target_schema(table)))
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids[::-1], batch_size=1)
    episodes = rows(conn, "merged_episodes").sort_by("episode_index")
    assert episodes["episode_index"].to_pylist() == [0, 1, 2, 3]
    assert episodes["dataset_from_index"].to_pylist() == [0, 2, 5, 7]
    assert rows(conn, "stored_episodes").equals(shuffled)


@pytest.mark.parametrize("invalid", ["duplicate", "range", "null"])
def test_invalid_episode_metadata_fails_before_creation_and_cleans_sort(tmp_path, invalid):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_episodes").raw_table
    episodes = rows(conn, "stored_episodes").to_pylist()
    if invalid == "duplicate":
        episodes[1]["episode_index"] = episodes[0]["episode_index"]
    elif invalid == "range":
        episodes[1]["dataset_from_index"] += 1
    else:
        episodes[1]["episode_index"] = None
    _overwrite_arrow(table, pa.Table.from_pylist(episodes, schema=_target_schema(table)))
    with patch("tempfile.tempdir", str(tmp_path)), pytest.raises(ValueError, match="Source"):
        conn.merge_lerobot_datasets("invalid", "stored", batch_size=1)
    assert not any("invalid" in str(name) for name in conn.catalog.list_tables("default"))
    assert not list(tmp_path.glob("paimon_lerobot_merge_*"))


@pytest.mark.parametrize("kwargs", [
    {"batch_size": 0}, {"batch_size": True}, {"dataset_ids": []},
    {"dataset_ids": "bad"}, {"dataset_ids": ["bad"]}, {"dataset_ids": ["a", "a"]},
    {"dataset_name": ""}, {"source_tag": "missing"},
])
def test_merge_invalid_arguments_do_not_create_tables(tmp_path, kwargs):
    conn, _, _ = stored(tmp_path)
    with pytest.raises((ValueError, KeyError)):
        conn.merge_lerobot_datasets("invalid", "stored", **kwargs)
    assert not any("invalid" in str(name) for name in conn.catalog.list_tables("default"))


def test_merge_rejects_mixed_fps_before_creating_tables(tmp_path):
    conn, _, _ = stored(tmp_path, fps=30)
    with pytest.raises(ValueError, match="same fps"):
        conn.merge_lerobot_datasets("invalid", "stored")
    assert not any("invalid" in str(name) for name in conn.catalog.list_tables("default"))


def test_merge_rejects_partial_feature_statistics_before_creation(tmp_path):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_datasets").raw_table
    datasets = rows(conn, "stored_datasets").sort_by("id").to_pylist()
    stats = json.loads(datasets[1]["stats"])
    del stats["observation.state"]
    datasets[1]["stats"] = json.dumps(stats)
    _overwrite_arrow(table, pa.Table.from_pylist(datasets, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="observation.state.*missing statistics"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.parametrize("counts", [(1, 5), (4, 6)])
def test_merge_rejects_incomplete_feature_counts_before_creation(tmp_path, counts):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_datasets").raw_table
    datasets = rows(conn, "stored_datasets").sort_by("id").to_pylist()
    for dataset, count in zip(datasets, counts):
        stats = json.loads(dataset["stats"])
        stats["observation.state"]["count"] = [count]
        dataset["stats"] = json.dumps(stats)
    _overwrite_arrow(table, pa.Table.from_pylist(datasets, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="observation.state.*statistics.*cover"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.parametrize("incomplete", [False, True])
def test_merge_checks_sampled_image_statistics_against_episodes(tmp_path, incomplete):
    pytest.importorskip("lerobot")
    from pypaimon.multimodal.lerobot import PaimonLeRobotWriter
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    features = {"camera": {"dtype": "image", "shape": (4, 5, 3),
                           "names": ["height", "width", "channels"]}}
    writer = PaimonLeRobotWriter(conn, "recorded", fps=10, features=features)
    for value in (0, 255):
        for _ in range(256):
            writer.add_frame({"camera": np.full((4, 5, 3), value, np.uint8), "task": "inspect"})
        writer.save_episode()
    writer.finalize()
    episodes = rows(conn, "recorded_episodes")
    image_count = sum(count[0] for count in episodes["stats/camera/count"].to_pylist())
    if incomplete:
        table = conn.get_table("recorded_datasets").raw_table
        dataset = rows(conn, "recorded_datasets").to_pylist()[0]
        stats = json.loads(dataset["stats"])
        stats["camera"]["count"] = [image_count - 1]
        dataset["stats"] = json.dumps(stats)
        _overwrite_arrow(table, pa.Table.from_pylist([dataset], schema=_target_schema(table)))
        before = set(conn.catalog.list_tables("default"))
        with pytest.raises(ValueError, match="camera.*statistics.*cover"):
            conn.merge_lerobot_datasets("merged", "recorded")
        assert set(conn.catalog.list_tables("default")) == before
    else:
        conn.merge_lerobot_datasets("merged", "recorded")
        stats = json.loads(rows(conn, "merged_datasets")["stats"][0].as_py())
        assert stats["camera"]["count"] == [image_count]
        np.testing.assert_allclose(stats["camera"]["mean"], 0.5)


def test_merge_failure_preserves_commit_after_empty_snapshot_check(tmp_path):
    from pypaimon.multimodal.lerobot.metadata import _append_arrow
    from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil

    conn, _, _ = stored(tmp_path)
    row = rows(conn, "stored_frames").slice(0, 1)
    resolve = TimeTravelUtil.resolve_snapshot
    failed = published = False

    def publish(table):
        nonlocal published
        published = True
        _append_arrow(table, row.cast(_target_schema(table)))

    def stale_empty_snapshot(table):
        snapshot = resolve(table)
        if failed and not published and str(table.table_path).endswith("/failed_frames") and snapshot is None:
            publish(table)
        return snapshot

    def read_failure(*args):
        nonlocal failed
        failed = True
        raise OSError("injected source read")

    with patch.object(TimeTravelUtil, "resolve_snapshot", side_effect=stale_empty_snapshot), \
            patch.object(merge_module, "_copy_frames", side_effect=read_failure):
        with pytest.raises(OSError, match="injected source read"):
            conn.merge_lerobot_datasets("failed", "stored")
    if not published:
        publish(conn.get_table("failed_frames").raw_table)
    assert rows(conn, "failed_frames").num_rows == 1


@pytest.mark.parametrize("group", ["meta", "data", "videos"])
def test_merge_preserves_uint64_episode_extensions(tmp_path, group):
    uri = source(tmp_path / "source")
    path = Path(uri[7:]) / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path).append_column(
        group + "/vendor_id", pa.array([2 ** 64 - 1, 2 ** 63], type=pa.uint64()))
    pq.write_table(episodes, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", uri)
    conn.merge_lerobot_datasets("merged", "stored")
    actual = rows(conn, "merged_episodes").sort_by("episode_index")[group].to_pylist()
    assert [variant_value(value)["vendor_id"] for value in actual] == [2 ** 64 - 1, 2 ** 63]


def test_merge_group_prefix_can_coexist_with_ordinary_table(tmp_path):
    from pypaimon import Schema

    conn, _, _ = stored(tmp_path)
    schema = Schema.from_pyarrow_schema(pa.schema([pa.field("business", pa.int64())]),
                                        options={"bucket": "-1"})
    conn.catalog.create_table(conn._identifier("stored"), schema, False)
    before = conn.catalog.get_table(conn._identifier("stored")).table_schema
    conn.merge_lerobot_datasets("merged", "stored")
    assert rows(conn, "merged_frames").num_rows == 10
    assert conn.catalog.get_table(conn._identifier("stored")).table_schema == before


@pytest.mark.parametrize("multiple", [False, True])
def test_merge_preserves_variant_control_quantiles(tmp_path, multiple):
    conn, ids, _ = stored(tmp_path)
    before = rows(conn, "stored_episodes").sort_by([("dataset_id", "ascending"),
                                                    ("episode_index", "ascending")]).to_pylist()
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids if multiple else ids[:1], batch_size=1)
    frames = rows(conn, "merged_frames").sort_by("index")
    episodes = rows(conn, "merged_episodes").sort_by("episode_index").to_pylist()
    for index, episode in enumerate(episodes):
        original = variant_value(before[index]["stats"])
        actual = variant_value(episode["stats"])
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            if index < 2:
                expected = original[name]["q50"]
            elif name in ("index", "episode_index"):
                expected = [original[name]["q50"][0] + (5 if name == "index" else 2)]
            else:
                values = frames.slice(episode["dataset_from_index"], episode["length"])[name].to_numpy()
                expected = [np.quantile(values, .5)]
            np.testing.assert_allclose(actual[name]["q50"], expected)


@pytest.mark.parametrize("name", ["index", "task_index", "subtask_index"])
def test_merge_rebuilds_null_episode_control_statistics(tmp_path, name):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_episodes").raw_table
    episodes = rows(conn, "stored_episodes").to_pylist()
    for episode in episodes:
        stats = variant_value(episode["stats"])
        stats[name] = None
        episode["stats"] = merge_module._encode_variant(stats)
    _overwrite_arrow(table, pa.Table.from_pylist(episodes, schema=_target_schema(table)))
    conn.merge_lerobot_datasets("merged", "stored")
    frames = rows(conn, "merged_frames").sort_by("index")
    for episode in rows(conn, "merged_episodes").to_pylist():
        actual = variant_value(episode["stats"])[name]
        values = frames.slice(episode["dataset_from_index"], episode["length"])[name].to_numpy()
        assert actual["count"] == [len(values)]
        np.testing.assert_allclose(actual["mean"], [np.mean(values)])


def test_merge_rejects_null_sampled_episode_statistics_before_creation(tmp_path):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path, video=True)
    datasets = conn.get_table("stored_datasets").raw_table
    sources = rows(conn, "stored_datasets").to_pylist()
    for dataset in sources:
        stats = json.loads(dataset["stats"])
        stats["camera"] = merge_module._batch_stats([0.0])
        dataset["stats"] = json.dumps(stats)
    _overwrite_arrow(datasets, pa.Table.from_pylist(sources, schema=_target_schema(datasets)))
    table = conn.get_table("stored_episodes").raw_table
    episodes = rows(conn, "stored_episodes").to_pylist()
    for episode in episodes:
        stats = variant_value(episode["stats"])
        stats["camera"] = None
        episode["stats"] = merge_module._encode_variant(stats)
    _overwrite_arrow(table, pa.Table.from_pylist(episodes, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="camera.*statistics.*coverage"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.python_only
def test_merge_aborts_prepared_files_after_read_failure(tmp_path):
    conn, ids, _ = stored(tmp_path)
    original = _PaimonTableFrameReader.read_keys
    calls = 0

    def failed(reader, keys, columns):
        nonlocal calls
        calls += 1
        if calls == len(ids) + 3:
            assert list((tmp_path / "warehouse").glob("default.db/failed_frames/bucket-0/*.parquet"))
            raise OSError("injected source read")
        return original(reader, keys, columns)

    with patch.object(_PaimonTableFrameReader, "read_keys", failed), patch("tempfile.tempdir", str(tmp_path)):
        with pytest.raises(OSError, match="injected source read"):
            conn.merge_lerobot_datasets("failed", "stored", batch_size=1,
                                        options={"target-file-row-num": "1"})
    assert not list(tmp_path.glob("paimon_lerobot_merge_*"))
    assert all("failed_" + name in conn.catalog.list_tables("default")
               for name in ("frames", "episodes", "datasets"))
    assert not list((tmp_path / "warehouse").glob("default.db/failed_frames/bucket-0/*.parquet"))
    conn.merge_lerobot_datasets("retry", "stored", batch_size=1)
    assert rows(conn, "retry_frames").num_rows == 10


@pytest.mark.parametrize("prepared", [False, True])
def test_merge_abort_failure_preserves_original_error(tmp_path, monkeypatch, caplog, prepared):
    from pypaimon.execution.common.commit import Commit as TableCommit

    conn, _, _ = stored(tmp_path)
    copy_frames = merge_module._copy_frames
    abort_commit = TableCommit.abort
    aborted = []
    failure = OSError("injected merge failure")

    def fail_abort(abort):
        abort()
        aborted.append("frames")
        raise OSError("injected abort failure")

    def fail_prepared_abort(commit, messages):
        fail_abort(lambda: abort_commit(commit, messages))

    def fail():
        raise failure

    def fail_after_copy(reader, frame_write, episode_write, *args):
        copy_frames(reader, frame_write, episode_write, *args)
        frame_abort, episode_abort = frame_write.abort, episode_write.abort

        def abort_episode():
            episode_abort()
            aborted.append("episodes")

        monkeypatch.setattr(frame_write, "abort", lambda: fail_abort(frame_abort))
        monkeypatch.setattr(episode_write, "abort", abort_episode)
        if prepared:
            monkeypatch.setattr(episode_write, "prepare_commit", fail)
        else:
            fail()

    with patch.object(merge_module, "_copy_frames", side_effect=fail_after_copy), \
            patch.object(TableCommit, "abort", fail_prepared_abort):
        with pytest.raises(OSError) as error:
            conn.merge_lerobot_datasets("failed", "stored", options={"target-file-row-num": "1"})
    assert error.value is failure
    assert aborted == ["frames", "episodes"]
    assert "Failed to abort unpublished LeRobot files" in caplog.text
    for component in ("frames", "episodes"):
        assert not list((tmp_path / "warehouse").glob("default.db/failed_%s/bucket-0/*.parquet" % component))


def test_merge_preserves_tables_after_uncertain_commit(tmp_path):
    conn, _, _ = stored(tmp_path)
    commit = merge_module._commit_messages

    def lost_response(*args):
        commit(*args)
        raise OSError("lost commit response")

    with patch.object(merge_module, "_commit_messages", side_effect=lost_response):
        with pytest.raises(OSError, match="lost commit response"):
            conn.merge_lerobot_datasets("merged", "stored")
    assert rows(conn, "merged_frames").num_rows == 10
    assert all("merged_" + name in conn.catalog.list_tables("default")
               for name in ("frames", "episodes", "datasets"))


def test_merge_preserves_tables_after_partial_creation_failure(tmp_path):
    conn, _, _ = stored(tmp_path)
    prepare = merge_module._prepare_metadata_tables

    def fail_dataset(connection, schemas):
        if "datasets" in schemas:
            raise OSError("injected companion creation failure")
        return prepare(connection, schemas)

    with patch.object(merge_module, "_prepare_metadata_tables", side_effect=fail_dataset):
        with pytest.raises(OSError, match="companion creation failure"):
            conn.merge_lerobot_datasets("failed", "stored")
    assert "failed_frames" in conn.catalog.list_tables("default")
    assert "failed_episodes" in conn.catalog.list_tables("default")
    assert "failed_datasets" not in conn.catalog.list_tables("default")
    conn.merge_lerobot_datasets("retry", "stored")
    assert rows(conn, "retry_frames").num_rows == 10


def test_merge_cleanup_preserves_replaced_table(tmp_path):
    conn, _, _ = stored(tmp_path)

    def replace(*args):
        conn.drop_table("failed_datasets")
        conn.create_table("failed_datasets", data=pa.table({"business": [99]}))
        raise OSError("injected replacement")

    with patch.object(merge_module, "_copy_frames", side_effect=replace):
        with pytest.raises(OSError, match="injected replacement"):
            conn.merge_lerobot_datasets("failed", "stored")
    assert rows(conn, "failed_datasets")["business"].to_pylist() == [99]


def test_merge_training_samples_match_source(tmp_path):
    pytest.importorskip("datasets")
    conn, _, _ = stored(tmp_path, video=True)
    conn.merge_lerobot_datasets("merged", "stored", batch_size=2)
    source_reader = pm.PaimonMultiLeRobotDataset(conn.get_table("stored_frames"), video_backend="pyav")
    result = pm.PaimonLeRobotDataset(conn.get_table("merged_frames"), video_backend="pyav")
    try:
        for index in (0, 4, 5, 9):
            original = source_reader[index]
            merged = result[index]
            for name in ("camera", "observation.state", "action"):
                np.testing.assert_array_equal(merged[name], original[name])
            assert merged["index"].item() == index
            episode_offset = (sum(child.num_episodes for child in source_reader._datasets[
                :original["dataset_index"].item()]) if "dataset_index" in original else 0)
            assert merged["episode_index"].item() == original["episode_index"].item() + episode_offset
            assert merged["task_index"].item() == result.meta.get_task_index(original["task"])
    finally:
        source_reader.close()
        result.close()


@pytest.fixture
def merged_quantiles(tmp_path):
    uris = [source(tmp_path / "a", frames=5), source(tmp_path / "b", frames=7, value=100)]
    summaries = {}
    for uri in uris:
        root = Path(uri[7:])
        path = root / "meta/stats.json"
        stats = json.loads(path.read_text())
        data = pq.read_table(root / "data/chunk-000/file-000.parquet")
        for name in ("action", "observation.state"):
            values = np.asarray(data[name].to_pylist())
            for key, quantile in (("q01", .01), ("q10", .1), ("q50", .5), ("q90", .9), ("q99", .99)):
                stats[name][key] = np.quantile(values, quantile, axis=0).tolist()
            summaries.setdefault(name, []).append(stats[name])
        path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", uris)
    conn.merge_lerobot_datasets("merged", "stored", batch_size=2)
    return conn, summaries


def test_merge_preserves_weighted_quantiles(merged_quantiles):
    conn, summaries = merged_quantiles
    stats = json.loads(rows(conn, "merged_datasets")["stats"][0].as_py())
    for name, parts in summaries.items():
        for key in ("q01", "q10", "q50", "q90", "q99"):
            expected = (np.asarray(parts[0][key]) * 5 + np.asarray(parts[1][key]) * 7) / 12
            np.testing.assert_allclose(stats[name][key], expected)


def test_merged_quantile_normalization(merged_quantiles):
    processor = pytest.importorskip("lerobot.processor.normalize_processor")
    from lerobot.configs.types import FeatureType, NormalizationMode, PolicyFeature

    conn, summaries = merged_quantiles
    stats = json.loads(rows(conn, "merged_datasets")["stats"][0].as_py())
    TransitionKey = processor.TransitionKey
    reader = pm.PaimonLeRobotDataset(conn.get_table("merged_frames"))
    try:
        for name in summaries:
            for key in ("q01", "q10", "q50", "q90", "q99"):
                np.testing.assert_allclose(reader.meta.stats[name][key], stats[name][key])
        types = {"action": FeatureType.ACTION, "observation.state": FeatureType.STATE}
        normalizer = processor.NormalizerProcessorStep(
            features={name: PolicyFeature(type=kind, shape=(2,)) for name, kind in types.items()},
            norm_map={kind: NormalizationMode.QUANTILES for kind in types.values()},
            stats=reader.meta.stats)
        sample = reader[0]
        output = normalizer({TransitionKey.ACTION: sample["action"],
                             TransitionKey.OBSERVATION: {"observation.state": sample["observation.state"]}})
        for name in summaries:
            q01, q99 = (reader.meta.stats[name][key] for key in ("q01", "q99"))
            expected = 2 * (sample[name].numpy() - q01) / (q99 - q01) - 1
            actual = output[TransitionKey.ACTION] if name == "action" else output[TransitionKey.OBSERVATION][name]
            np.testing.assert_allclose(actual.numpy(), expected, rtol=1e-5)
    finally:
        reader.close()


def test_merge_integer_quantiles_do_not_overflow():
    from pypaimon.multimodal.lerobot.aggregate import _batch_stats

    parts = [dict(_batch_stats([2 ** 62] * count), q01=[2 ** 62], q99=[2 ** 62]) for count in (5, 7)]
    sources = [{"stats": json.dumps({"action": part}), "info": json.dumps({
        "total_frames": part["count"][0], "features": {"action": {"dtype": "int64"}}})} for part in parts]
    actual = merge_module._source_stats(sources)["action"]
    assert actual["q01"] == actual["q99"] == [2 ** 62]


def test_merge_retains_episode_extensions_and_annotations(tmp_path):
    uris = [source(tmp_path / name) for name in ("a", "b")]
    for uri in uris:
        root = Path(uri[7:])
        (root / "annotation.json").write_text('{"team":"robotics"}')
        path = root / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        episodes = episodes.set_column(episodes.schema.get_field_index("tasks"), "tasks",
                                       pa.array([["pick", "place", "place"], ["place"]]))
        episodes = episodes.append_column("vendor_note", pa.array(["first", "second"]))
        for group in ("data", "videos"):
            episodes = episodes.append_column(group + "/vendor/chunk_index", pa.array([42, 42]))
            episodes = episodes.append_column(group + "/vendor/file_index", pa.array([99, 99]))
        episodes = episodes.append_column("vendor_map", pa.array(
            [[("key", 1)], [("key", 2)]], type=pa.map_(pa.string(), pa.int64())))
        pq.write_table(episodes, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", uris, extra_dataset_fields={"annotation": "annotation.json"})
    conn.merge_lerobot_datasets("merged", "stored", batch_size=2)
    episodes = rows(conn, "merged_episodes").sort_by("episode_index")
    assert episodes["vendor_note"].to_pylist() == ["first", "second"] * 2
    assert episodes["vendor_map"].to_pylist() == [[("key", 1)], [("key", 2)]] * 2
    assert episodes["tasks"].to_pylist() == [["pick", "place", "place"], ["place"]] * 2
    for group in ("data", "videos"):
        assert all(variant_value(value.as_py())["vendor/chunk_index"] == 42 for value in episodes[group])
        assert all(variant_value(value.as_py())["vendor/file_index"] == 99 for value in episodes[group])
    assert rows(conn, "merged_datasets")["annotation"].to_pylist() == ['{"team":"robotics"}']
    conn.append_to_lerobot("merged", source(tmp_path / "c"))
    assert rows(conn, "merged_frames").num_rows == 15
    assert rows(conn, "merged_datasets").num_rows == 2


def test_merge_image_payloads_without_original_files(tmp_path):
    import io
    image = pytest.importorskip("PIL.Image")
    uri = source(tmp_path / "a", timestamp_dtype="float64")
    root = Path(uri[7:])
    image_bytes = io.BytesIO()
    image.new("RGB", (16, 16), (255, 0, 0)).save(image_bytes, format="PNG")
    payload = image_bytes.getvalue()
    info = json.loads((root / "meta/info.json").read_text())
    info["features"]["camera"] = {"dtype": "image", "shape": [16, 16, 3]}
    (root / "meta/info.json").write_text(json.dumps(info))
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path).append_column("camera", pa.array([payload] * 5))
    pq.write_table(data, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("stored", uri)
    shutil.rmtree(root)
    conn.merge_lerobot_datasets("merged", "stored", batch_size=2)
    for component in ("frames", "episodes", "datasets"):
        conn.catalog.drop_table("default.stored_" + component, False)
    _, bodies = conn.get_table("merged_frames").scan().select(["index", "camera"]).read_blobs()
    assert bodies["camera"] == [payload] * 5
    assert rows(conn, "merged_frames")["timestamp"].type == pa.float64()


def test_merge_existing_output_keeps_source_and_output(tmp_path):
    conn, _, _ = stored(tmp_path)
    conn.merge_lerobot_datasets("merged", "stored")
    before = rows(conn, "merged_frames")
    with pytest.raises(ValueError, match="already exists"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert rows(conn, "merged_frames").equals(before)
    assert rows(conn, "stored_frames").num_rows == 10


def test_merge_rejects_unowned_control_stats_column(tmp_path):
    from pypaimon.schema.schema_change import SchemaChange
    from pypaimon.multimodal.lerobot.aggregate import _READ_CONTROL_STATS_COLUMN

    conn, _, _ = stored(tmp_path)
    conn.catalog.alter_table("default.stored_datasets", [SchemaChange.update_column_comment(
        _READ_CONTROL_STATS_COLUMN, "business extension")])
    with pytest.raises(ValueError, match="conflicts with internal control statistics"):
        conn.merge_lerobot_datasets("invalid", "stored")
    assert not any("invalid" in str(name) for name in conn.catalog.list_tables("default"))


@pytest.mark.parametrize("kind,invalid", [
    (kind, invalid) for kind in ("task", "subtask")
    for invalid in ("empty", "sparse", "duplicate_id", "duplicate_label")
    if (kind, invalid) not in (("subtask", "empty"), ("task", "sparse"))])
def test_merge_rejects_invalid_vocabulary_before_creation(tmp_path, kind, invalid):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    metadata = rows(conn, "stored_datasets").sort_by("id").to_pylist()
    entries = [{kind + "_index": 0, kind: "first"}, {kind + "_index": 1, kind: "second"}]
    if invalid == "empty":
        entries = []
    elif invalid in ("sparse", "duplicate_id"):
        entries[1][kind + "_index"] = {"sparse": 3, "duplicate_id": 0}[invalid]
    else:
        entries[1][kind] = "first"
    metadata[0][kind + "s"] = entries
    if kind == "subtask":
        metadata[1]["subtasks"] = None
    table = conn.get_table("stored_datasets").raw_table
    _overwrite_arrow(table, pa.Table.from_pylist(metadata, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="invalid.*%ss metadata" % kind):
        conn.merge_lerobot_datasets("invalid", "stored")
    assert set(conn.catalog.list_tables("default")) == before


@pytest.mark.parametrize("kind,invalid", [
    ("task", "missing"), ("task", "null_label"), ("task", "null_id"),
    ("subtask", "null_label"), ("subtask", "null_id")])
def test_merge_vocabulary_rejects_missing_values(kind, invalid):
    entry = {kind + "_index": 0, kind: "first"}
    if invalid == "null_label":
        entry[kind] = None
    elif invalid == "null_id":
        entry[kind + "_index"] = None
    sources = [{kind + "s": None if invalid == "missing" else [entry]}]
    with pytest.raises(ValueError, match="invalid.*%ss metadata" % kind):
        merge_module._vocabulary(sources, kind)


def test_merge_sparse_task_ids(tmp_path):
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
    conn.load_from_lerobot("stored", uri)
    assert rows(conn, "stored_frames")["task_index"].to_pylist() == values
    conn.merge_lerobot_datasets("merged", "stored", batch_size=2)
    assert rows(conn, "merged_frames")["task_index"].to_pylist() == [0, 0, 1, 1, 1]
    with closing(pm.PaimonLeRobotDataset(conn.get_table("merged_frames"))) as reader:
        assert [reader[index]["task"] for index in range(5)] == ["pick"] * 2 + ["place"] * 3


def test_merge_subset_retains_widened_frame_dtype(tmp_path):
    pytest.importorskip("datasets")
    conn, ids, _ = stored(tmp_path)
    uri = source(tmp_path / "wide")
    path = Path(uri[7:]) / "meta/info.json"
    info = json.loads(path.read_text())
    info["features"]["observation.state"]["dtype"] = "float64"
    path.write_text(json.dumps(info))
    conn.append_to_lerobot("stored", uri)
    conn.merge_lerobot_datasets("merged", "stored", dataset_ids=ids[:1])
    features = json.loads(rows(conn, "merged_datasets")["info"][0].as_py())["features"]
    assert features["observation.state"]["dtype"] == "float64"
    with closing(pm.PaimonLeRobotDataset(conn.get_table("merged_frames"))) as reader:
        np.testing.assert_array_equal(reader[0]["observation.state"], [0., 0.])


def test_merge_reads_writer_whitespace_labels(tmp_path):
    pytest.importorskip("lerobot")
    pytest.importorskip("datasets")
    from pypaimon.multimodal.lerobot import PaimonLeRobotWriter

    features = {"action": {"dtype": "float32", "shape": (1,), "names": None},
                "subtask_index": {"dtype": "int64", "shape": (1,), "names": None}}
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    writer = PaimonLeRobotWriter(conn, "recorded", fps=10, features=features, subtasks=[" ", "grasp"])
    for index in range(3):
        writer.add_frame({"action": np.array([index], dtype=np.float32), "task": "pick",
                          "subtask_index": np.array([index % 2], dtype=np.int64)})
    writer.save_episode()
    writer.finalize()
    conn.merge_lerobot_datasets("merged", "recorded")
    for table in ("recorded", "merged_frames"):
        with closing(pm.PaimonLeRobotDataset(conn.get_table(table))) as reader:
            assert [reader[index]["subtask"] for index in range(3)] == [" ", "grasp", " "]


def test_merge_zero_count_statistics_are_rejected_before_creation(tmp_path):
    from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow

    conn, _, _ = stored(tmp_path)
    table = conn.get_table("stored_datasets").raw_table
    metadata = rows(conn, "stored_datasets").to_pylist()
    for row in metadata:
        stats = json.loads(row["stats"])
        stats["action"]["count"] = [0]
        row["stats"] = json.dumps(stats)
    _overwrite_arrow(table, pa.Table.from_pylist(metadata, schema=_target_schema(table)))
    before = set(conn.catalog.list_tables("default"))
    with pytest.raises(ValueError, match="count must be one positive integer"):
        conn.merge_lerobot_datasets("invalid", "stored")
    assert set(conn.catalog.list_tables("default")) == before


def test_merge_recorded_sources_remaps_flat_control_quantiles(tmp_path):
    pytest.importorskip("lerobot")
    from pypaimon.multimodal.lerobot import PaimonLeRobotWriter
    from pypaimon.multimodal.lerobot.metadata import _append_arrow

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    features = {"action": {"dtype": "float32", "shape": (1,), "names": None},
                "subtask_index": {"dtype": "int64", "shape": (1,), "names": None}}
    for name, tasks, subtasks in (
            ("recorded", ["pick"] * 5 + ["place"] * 3, ["reach", "grasp"]),
            ("other", ["place"] * 6 + ["pick", "stack"], ["grasp", "reach"])):
        writer = PaimonLeRobotWriter(conn, name, fps=10, features=features, subtasks=subtasks)
        for index, task in enumerate(tasks):
            writer.add_frame({"action": np.array([index], dtype=np.float32), "task": task,
                              "subtask_index": np.array([int(index >= 6)], dtype=np.int64)})
        writer.save_episode()
        writer.finalize()
    original = rows(conn, "other_episodes").to_pylist()[0]
    for component in ("frames", "episodes", "datasets"):
        suffix = "" if component == "frames" else "_" + component
        table = conn.get_table("recorded" + suffix).raw_table
        _append_arrow(table, rows(conn, "other" + suffix).cast(_target_schema(table)))
    for column in ("dataset_id", "index"):
        conn.get_table("recorded").raw_table.create_global_index(column, index_type="btree")
    conn.merge_lerobot_datasets("merged", "recorded", batch_size=2)
    frames = rows(conn, "merged_frames").sort_by("index")
    episodes = rows(conn, "merged_episodes").sort_by("episode_index").to_pylist()
    for episode in episodes:
        if episode["episode_index"] == 0:
            continue
        values = frames.slice(episode["dataset_from_index"], episode["length"])
        for name in ("index", "episode_index", "task_index", "subtask_index"):
            for quantile in ("q01", "q10", "q50", "q90", "q99"):
                column = "stats/%s/%s" % (name, quantile)
                if name in ("index", "episode_index"):
                    offset = episode["dataset_from_index"] if name == "index" else episode["episode_index"]
                    expected = np.asarray(original[column]) + offset
                else:
                    expected = [np.quantile(values[name].to_numpy(), int(quantile[1:]) / 100)]
                np.testing.assert_allclose(episode[column], expected)


@pytest.mark.parametrize("episode_frames", [1, 3])
@pytest.mark.parametrize("with_subtasks", [False, True])
def test_merge_recorded_dataset(tmp_path, episode_frames, with_subtasks):
    pytest.importorskip("lerobot")
    from pypaimon.multimodal.lerobot import PaimonLeRobotWriter

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    features = {"action": {"dtype": "float32", "shape": (1,), "names": None}}
    if with_subtasks:
        features["subtask_index"] = {"dtype": "int64", "shape": (1,), "names": None}
    options = {"subtasks": ["reach", "grasp"]} if with_subtasks else {}
    writer = PaimonLeRobotWriter(conn, "recorded", fps=10, features=features, **options)
    for task in ("pick", "place"):
        for index in range(episode_frames):
            frame = {"action": np.array([index], dtype=np.float32), "task": task}
            if with_subtasks:
                frame["subtask_index"] = np.array([index % 2], dtype=np.int64)
            writer.add_frame(frame)
        writer.save_episode()
    writer.finalize()
    reopened_source = PaimonLeRobotWriter(conn, "recorded", fps=10, features=features, **options)
    assert reopened_source.num_frames == episode_frames * 2
    reopened_source.finalize()
    before = rows(conn, "recorded_episodes")
    conn.merge_lerobot_datasets("merged", "recorded", batch_size=1)
    after = rows(conn, "merged_episodes")
    assert after.schema.equals(before.schema, check_metadata=True)
    for name in before.column_names:
        if name != "dataset_id":
            if name.startswith("stats/"):
                np.testing.assert_allclose(after[name].to_pylist(), before[name].to_pylist(), atol=1e-12)
            else:
                np.testing.assert_equal(after[name].to_pylist(), before[name].to_pylist())
    original = pm.PaimonLeRobotDataset(conn.get_table("recorded"))
    merged = pm.PaimonLeRobotDataset(conn.get_table("merged_frames"))
    try:
        assert len(merged) == len(original) == episode_frames * 2
        for index in range(len(merged)):
            for name in ("action", "timestamp", "frame_index", "index", "episode_index", "task_index"):
                np.testing.assert_array_equal(merged[index][name], original[index][name])
    finally:
        original.close()
        merged.close()
    target = rows(conn, "merged_datasets").to_pylist()[0]
    resumed = PaimonLeRobotWriter(conn, "merged_frames", fps=10, features=features, **options)
    assert (resumed.num_frames, resumed.num_episodes) == (episode_frames * 2, 2)
    before_stats = json.loads(rows(conn, "recorded_datasets")["stats"][0].as_py())
    after_stats = json.loads(target["stats"])
    for name in ("index", "episode_index", "task_index") + (("subtask_index",) if with_subtasks else ()):
        for key in ("q01", "q10", "q50", "q90", "q99"):
            assert after_stats[name][key] == before_stats[name][key]
    frame = {"action": np.array([42], dtype=np.float32), "task": "stack"}
    if with_subtasks:
        frame["subtask_index"] = np.array([1], dtype=np.int64)
    resumed.add_frame(frame)
    resumed.save_episode()
    resumed.finalize()
    again = PaimonLeRobotWriter(conn, "merged_frames", fps=10, features=features, **options)
    assert (again.num_frames, again.num_episodes) == (episode_frames * 2 + 1, 3)
    again.finalize()
    dataset = rows(conn, "merged_datasets").to_pylist()[0]
    assert dataset["id"] == target["id"]
    assert [row["task"] for row in dataset["tasks"]] == ["pick", "place", "stack"]
    assert rows(conn, "recorded").num_rows == episode_frames * 2


def test_merge_without_source_stats_allows_later_append(tmp_path):
    from pypaimon.multimodal.lerobot.aggregate import _READ_CONTROL_STATS_COLUMN

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    sources = [source(tmp_path / name) for name in ("a", "b", "incoming")]
    for uri in sources:
        (Path(uri[7:]) / "meta/stats.json").unlink()
    conn.load_from_lerobot("stored", sources[:2])
    conn.merge_lerobot_datasets("merged", "stored")
    dataset = rows(conn, "merged_datasets").to_pylist()[0]
    assert dataset["stats"] is None
    assert json.loads(dataset[_READ_CONTROL_STATS_COLUMN])["index"]["mean"] == [4.5]
    conn.append_to_lerobot("merged", sources[2])
    assert rows(conn, "merged_datasets")["stats"].to_pylist() == [None, None]
    assert rows(conn, "merged_frames").num_rows == 15


@pytest.mark.python_only
@pytest.mark.parametrize("wide", [False, True])
def test_merge_reuses_decoded_parquet_row_groups(tmp_path, wide):
    from pypaimon.execution.python.read.reader.format_pyarrow_reader import FormatPyArrowReader
    from pypaimon.execution.python.read.reader.parquet_page_index_reader import ParquetPageIndexReader

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    uri = source(tmp_path / "a", frames=4200)
    if wide:
        root = Path(uri[7:])
        path = root / "data/chunk-000/file-000.parquet"
        data = pq.read_table(path)
        values = np.arange(4200 * 4096, dtype=np.float32).reshape(4200, 4096)
        data = data.set_column(data.schema.get_field_index("observation.state"), "observation.state",
                               pa.ListArray.from_arrays(pa.array(np.arange(4201) * 4096, type=pa.int32()),
                                                        pa.array(values.ravel())))
        pq.write_table(data, path)
        info_path = root / "meta/info.json"
        info = json.loads(info_path.read_text())
        info["features"]["observation.state"].update(shape=[4096], names=None)
        info_path.write_text(json.dumps(info))
        stats_path = root / "meta/stats.json"
        stats = json.loads(stats_path.read_text())
        stats["observation.state"] = {name: getattr(values, name)(axis=0).tolist()
                                      for name in ("min", "max", "mean", "std")}
        stats["observation.state"]["count"] = [4200]
        stats_path.write_text(json.dumps(stats))
    conn.load_from_lerobot("stored", uri)
    decoded = []
    original = FormatPyArrowReader._read_parquet_row_group_batches

    def tracked(reader, row_group, columns):
        for batch in original(reader, row_group, columns):
            if "stored_frames/" in reader._row_group_cache_path:
                decoded.append(batch.num_rows)
            yield batch

    with patch.object(FormatPyArrowReader, "_read_parquet_row_group_batches", tracked), \
            patch.object(ParquetPageIndexReader, "read_row_group", autospec=True,
                         side_effect=ParquetPageIndexReader.read_row_group) as pages:
        conn.merge_lerobot_datasets("merged", "stored")
    if wide:
        assert sum(decoded) == 0
        assert pages.call_count >= 7
    else:
        assert sum(decoded) == 4200
    result = rows(conn, "merged_frames")
    assert result["index"].to_pylist() == list(range(4200))
    if wide:
        np.testing.assert_array_equal(result["observation.state"].combine_chunks().values.to_numpy(),
                                      values.ravel())


def test_merge_checks_readable_index_before_creating_tables(tmp_path):
    conn, _, _ = stored(tmp_path)
    frames = conn.get_table("stored_frames").raw_table
    for name in ("index", "dataset_id"):
        assert frames.drop_global_index(name) > 0
    with pytest.raises(RuntimeError, match="readable global index"):
        conn.merge_lerobot_datasets("merged", "stored")
    assert not any("merged" in str(name) for name in conn.catalog.list_tables("default"))
    for name in ("index", "dataset_id"):
        assert frames.create_global_index(name) > 0
    conn.merge_lerobot_datasets("merged", "stored")
    assert rows(conn, "merged_frames").num_rows == 10
