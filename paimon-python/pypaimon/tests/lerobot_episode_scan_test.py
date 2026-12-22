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

"""Local Episode scans, including indexed video and the regular frame reader."""

import json
import sys
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.execution.python.read.split_read import DataEvolutionSplitRead
from pypaimon.multimodal import MultimodalConnection, VideoClipDescriptor, VideoClipError, VideoFrameDescriptor, connect
from pypaimon.multimodal.lerobot.episode_clips import _spans, append_video_columns, read_episode_spans
from pypaimon.multimodal.lerobot.episode_scan import _predicate
from pypaimon.read.split import DataSplit
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.schema.schema_change import SchemaChange


def frame(n, uri="oss://bucket/robot/shared.video", *, offset=5):
    return VideoFrameDescriptor(uri, offset, 1000, n, 902, 98)


def test_descriptor_validates_order_and_payload():
    d = VideoClipDescriptor.from_frames([frame(9).serialize(), frame(10), frame(11)])
    assert d.first_frame == frame(9)
    assert d.frame_count == 3
    assert VideoClipDescriptor.from_struct(pa.scalar(d.to_struct())) == d
    assert VideoClipDescriptor.merge([d, VideoClipDescriptor(frame(12), 10)]).frame_count == 13
    with pytest.raises(VideoClipError, match="empty_frame"):
        VideoClipDescriptor.from_frames([])
    for second in (frame(10), frame(13), frame(12, offset=6), frame(12, "oss://bucket/robot/other.video")):
        with pytest.raises(VideoClipError, match="discontinuous"):
            VideoClipDescriptor.merge([d, VideoClipDescriptor(second, 2)])
    with pytest.raises(TypeError):
        VideoClipDescriptor(frame(9).payload_descriptor, 3)
    with pytest.raises(ValueError):
        VideoClipDescriptor(frame(9), True)
    with pytest.raises(ValueError, match="unsigned"):
        VideoClipDescriptor(frame(7, "oss://bucket/robot/shared.video?signature=secret"), 1)


def test_assemble_across_unordered_batches():
    def batch(keys):
        return pa.record_batch({
            "episode_index": [5] * len(keys), "frame_index": keys,
            "left": [frame(i + 2).serialize() for i in keys],
            "top": [frame(i + 300).serialize() for i in keys],
        })

    names = ["top", "left"]
    meta = {"dataset_id": "x", "episode_index": 5, "length": 4, "tasks": ["move"]}
    metadata = pa.Table.from_pylist([meta])
    spans = [span for indices in ([3, 1], [0, 2]) for span in _spans(batch(indices), names, None)]
    result, = append_video_columns(metadata, spans, names, ["tasks"]).to_pylist()
    assert list(result) == ["tasks", "top", "left"]
    assert result["tasks"] == meta["tasks"]
    assert [VideoClipDescriptor.from_struct(result[name]) for name in names] == [
        VideoClipDescriptor(frame(300), 4), VideoClipDescriptor(frame(2), 4)]
    for invalid in ([], spans[:-1], spans + spans[:1], [spans[0]] * 4):
        with pytest.raises(VideoClipError, match="incomplete_frame_sequence"):
            append_video_columns(metadata, invalid, names, [])
    spans[-1][3][0] = frame(200).serialize()
    with pytest.raises(VideoClipError, match="discontinuous"):
        append_video_columns(metadata, spans, names, [])


@pytest.fixture
def group(tmp_path):
    # Reuse the real LeRobot importer, including its managed companion options.
    if sys.version_info < (3, 10):
        pytest.skip("LeRobot import requires Python 3.10+")
    from pypaimon.tests.lerobot_aggregate_test import source

    opts = {"warehouse": str(tmp_path / "warehouse")}
    connection = connect(options=opts)
    connection.load_from_lerobot("robot", [
        source(tmp_path / "a", video=True, frames=8),
        source(tmp_path / "b", video=True, frames=12, value=20),
    ], dataset_name=["short", "long"])
    identifier = "default.robot_frames"
    catalog = CatalogFactory.create(opts)
    frames = catalog.get_table(identifier)
    episodes = catalog.get_table("default.robot_episodes")
    datasets = catalog.get_table("default.robot_datasets")
    builder = datasets.new_read_builder().with_projection(["id"])
    ids = builder.new_read().to_arrow(builder.new_scan().plan().splits())["id"].to_pylist()
    return identifier, opts, frames, episodes, datasets, sorted(ids)[-1]


def test_source_selection_and_projection(group):
    _, opts, _, _, _, dataset_id = group
    conn = connect(options=opts)
    for selector in ({"dataset_name": "long"}, {"dataset_id": dataset_id}, {"dataset_index": 1}):
        query = conn.scan_lerobot_episodes("robot", **selector, episodes=[1])
        assert query.select(["length", "tasks", "dataset_id"]).to_arrow().to_pylist() == [
            dict(dataset_id=dataset_id, length=6, tasks=["place"])]
    other = conn.scan_lerobot_episodes("robot", dataset_index=0, episodes=[1])
    assert other.select("length").to_arrow().to_pylist() == [{"length": 4}]
    for selector in ({}, {"dataset_name": "lon"}, {"dataset_id": "missing"}, {"dataset_index": 2}):
        with pytest.raises(ValueError):
            conn.scan_lerobot_episodes("robot", **selector).to_arrow()
    with pytest.raises(ValueError, match="Not a video"):
        conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["action"]).to_arrow()
    with pytest.raises(ValueError, match="Missing Episode"):
        conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, episodes=[2]).to_arrow()


@pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")
def test_rest_episode_scan_preserves_nested_database(native_rest_catalog, tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import source

    conn = MultimodalConnection(native_rest_catalog)
    conn.load_from_lerobot("sales.cn.robot", source(tmp_path / "nested", frames=8))
    conn.load_from_lerobot("sales.`cn.robot`", source(tmp_path / "flat", frames=12))
    for name, expected in [("sales.cn.robot", [4, 4]), ("sales.`cn.robot`", [6, 6])]:
        rows = conn.scan_lerobot_episodes(name).select("length").to_arrow()
        assert rows["length"].to_pylist() == expected


@pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")
def test_rest_episode_scan_reads_legacy_companion_names(native_rest_catalog, tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import source

    database = "sales$branch_uk"
    conn = MultimodalConnection(native_rest_catalog, database)
    conn.load_from_lerobot("robot", source(tmp_path / "legacy", frames=8))
    # Older writers only quoted database names containing dots.
    native_rest_catalog.alter_table(conn.get_table("robot_frames").raw_table.identifier, [
        SchemaChange.set_option(f"pypaimon.lerobot.{name}-table", f"{database}.robot_{name}")
        for name in ("episodes", "datasets")
    ])
    rows = conn.scan_lerobot_episodes("robot").select("length").to_arrow()
    assert rows["length"].to_pylist() == [4, 4]


def test_single_source_default_and_snapshot_after_append(tmp_path):
    if sys.version_info < (3, 10):
        pytest.skip("LeRobot import requires Python 3.10+")
    from pypaimon.tests.lerobot_aggregate_test import source

    opts = {"warehouse": str(tmp_path / "warehouse")}
    connection = connect(options=opts)
    connection.load_from_lerobot("robot", source(tmp_path / "a", video=True), dataset_name="one")
    snapshots = connection.create_lerobot_tag("robot", "before")
    scan = connection.scan_lerobot_episodes("robot", video_columns=["camera"])
    baseline = scan.to_arrow()
    assert len(baseline) == 2
    connection.append_to_lerobot("robot", source(tmp_path / "b", video=True, value=10), dataset_name="two")
    for version in ({"tag_name": "before"}, {"snapshot_ids": snapshots}):
        previous = connection.scan_lerobot_episodes("robot", video_columns=["camera"], **version)
        assert previous.to_arrow().equals(baseline)
    assert scan.to_arrow().equals(baseline)
    with pytest.raises(ValueError, match="Multiple LeRobot sources"):
        connection.scan_lerobot_episodes("robot").to_arrow()


@pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")
def test_historical_scan_keeps_original_companions(tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import source

    conn = connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "a", frames=8))
    conn.load_from_lerobot("other", source(tmp_path / "b", frames=12))
    snapshots = conn.create_lerobot_tag("robot", "before")
    # Both the tag and snapshot IDs exist on the wrong group as well.
    assert conn.create_lerobot_tag("other", "before") == snapshots
    columns = ["dataset_id", "length"]
    original = conn.scan_lerobot_episodes("robot").select(columns).to_arrow()
    conn.catalog.alter_table("default.robot_frames", [
        SchemaChange.set_option(f"pypaimon.lerobot.{name}-table", f"default.other_{name}")
        for name in ("episodes", "datasets")
    ], False)
    assert conn.scan_lerobot_episodes("robot").select("length").to_arrow()["length"].to_pylist() == [6, 6]
    for version in ({"tag_name": "before"}, {"snapshot_ids": snapshots}):
        scan = conn.scan_lerobot_episodes("robot", **version)
        assert scan.select(columns).to_arrow().equals(original)


@pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")
def test_full_scan_after_adding_variant_column(tmp_path):
    from pypaimon.tests.lerobot_aggregate_test import source

    conn = connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "a", video=True), dataset_name="old")
    second = source(tmp_path / "b", video=True, value=20)
    path = tmp_path / "b/meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column("intrinsics/foo", pa.array([48, 82])), path)
    conn.append_to_lerobot("robot", second, dataset_name="new")
    for name, nulls in (("old", 2), ("new", 0)):
        for views in ([], ["camera"]):
            table = conn.scan_lerobot_episodes("robot", dataset_name=name, video_columns=views).to_arrow()
            table.validate(full=True)
            assert table.num_rows == 2
            assert table["intrinsics"].null_count == nulls
            assert not table.schema.field("stats").nullable


def test_scan_preserves_null_mask_on_required_variant(group, monkeypatch):
    _, opts, _, _, _, dataset_id = group
    conn = connect(options=opts)
    get_table = conn.catalog.get_table
    mask = TableQueryAuthResult(None, {"stats": json.dumps({"name": "NULL"})})

    def authorized(name):
        table = get_table(name)
        if table.identifier.get_full_name() == "default.robot_episodes":
            table = table.copy({"query-auth.enabled": "true"})
            table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: mask
        return table

    monkeypatch.setattr(conn.catalog, "get_table", authorized)
    for views in ([], ["camera"]):
        scan = conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=views)
        with scan.select(["stats", "dataset_id"]).to_arrow_batch_reader(batch_size=1) as reader:
            assert reader.schema.field("stats").nullable
            assert not reader.schema.field("dataset_id").nullable
            table = reader.read_all()
        table.validate(full=True)
        assert table["stats"].to_pylist() == [None, None]
        assert table["dataset_id"].to_pylist() == [dataset_id, dataset_id]


def test_video_index_matches_regular_read(group, monkeypatch):
    _, _, frames, _, _, dataset_id = group
    table = frames.copy_without_time_travel({"blob-as-descriptor": "true"})
    names = ["camera"]
    predicate = _predicate(table, dataset_id, [1])
    builder = table.new_read_builder().with_filter(predicate).with_projection([
        "dataset_id", "episode_index", "frame_index", *names])
    splits = builder.new_scan().plan().splits()
    assert splits and all(DataEvolutionSplitRead.video_indexes(table, split, names) for split in splits)
    indexed = list(read_episode_spans(table, splits, predicate, names))
    assert len(indexed) == 1
    ep, start, count, heads = indexed[0]
    assert (ep, start, count) == (1, 0, 6)
    assert VideoFrameDescriptor.deserialize(heads[0]).frame_index == 6
    assert DataEvolutionSplitRead.video_indexes(table, splits[0], ["action"]) is None
    # Existing column versions or query authorization must use the standard
    # reader. A descriptor lookup based solely on the file name is unsafe.
    from pypaimon.read.query_auth_split import QueryAuthSplit
    assert DataEvolutionSplitRead.video_indexes(table, QueryAuthSplit(splits[0], None), names) is None
    files = splits[0].files
    video = next(f for f in files if f.file_name.endswith(".video"))
    overlapping = DataSplit(files + [video], None, 0)
    assert DataEvolutionSplitRead.video_indexes(table, overlapping, names) is None
    monkeypatch.setattr(DataEvolutionSplitRead, "video_indexes", lambda *a: None)
    assert list(read_episode_spans(table, splits, predicate, names)) == indexed


def test_local_episode_scan(group, monkeypatch):
    from pypaimon.multimodal.lerobot import episode_scan

    _, opts, _, episodes, _, dataset_id = group
    conn = connect(options=opts)
    plan = Mock(wraps=episode_scan.plan_episode_spans)
    monkeypatch.setattr(episode_scan, "plan_episode_spans", plan)
    scan = conn.scan_lerobot_episodes("default.robot", dataset_name="long")
    metadata = scan.to_arrow()
    assert metadata.schema.equals(PyarrowFieldParser.from_paimon_schema(episodes.fields))
    assert metadata["dataset_id"].to_pylist() == [dataset_id] * 2
    assert scan.select("tasks").to_arrow().equals(metadata.select(["tasks"]))
    plan.assert_not_called()

    scan = conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["camera"])
    with scan.select(["tasks", "episode_index"]).to_arrow_batch_reader(batch_size=1) as reader:
        assert reader.schema.names == ["tasks", "episode_index", "camera"]
        chunks = list(reader)
        assert [len(batch) for batch in chunks] == [1, 1]
    plan.assert_called_once()
    result = pa.Table.from_batches(chunks).sort_by("episode_index")
    assert result["tasks"].to_pylist() == [["pick"], ["place"]]
    clips = [VideoClipDescriptor.from_struct(value) for value in result["camera"]]
    assert [(clip.first_frame.frame_index, clip.frame_count) for clip in clips] == [(0, 6), (6, 6)]
    assert scan.select([]).to_arrow().column_names == ["camera"]
    with clips[1].bind(conn.get_table("robot_frames")) as clip:
        assert clip.frame_count == 6
        assert clip.first_frame.frame_index == 6
    empty = conn.scan_lerobot_episodes("robot", dataset_index=1, episodes=[], video_columns=["camera"])
    assert empty.select(["tasks", "episode_index"]).to_arrow().equals(result.slice(0, 0))
    with pytest.raises(ValueError, match="Unknown Episode columns"):
        scan.select("missing").to_arrow()


def test_stream_close_releases_metadata_reader(group, monkeypatch):
    from contextlib import contextmanager
    from pypaimon.read.table_read import TableRead

    _, opts, _, episodes, _, dataset_id = group
    original = TableRead._to_managed_arrow_batch_reader
    closed = []

    @contextmanager
    def observe(read, *args, **kwargs):
        try:
            with original(read, *args, **kwargs) as reader:
                yield reader
        finally:
            if read.table.identifier == episodes.identifier:
                closed.append(True)

    monkeypatch.setattr(TableRead, "_to_managed_arrow_batch_reader", observe)
    scan = connect(options=opts).scan_lerobot_episodes("robot", dataset_id=dataset_id)
    with scan.to_arrow_batch_reader(batch_size=1) as reader:
        assert len(reader.read_next_batch()) == 1
        assert not closed
    assert closed == [True]


def test_local_video_windows_do_not_materialize_all_metadata():
    from pypaimon.multimodal.lerobot.episode_scan import _metadata_windows

    def stream():
        yield pa.record_batch({"episode_index": [10]})
        yield pa.record_batch({"episode_index": [11, 12, 13]})
        raise AssertionError("Read past the current window")

    windows = _metadata_windows(stream(), max_episodes=2)
    assert next(windows)["episode_index"].to_pylist() == [10, 11]
    assert next(windows)["episode_index"].to_pylist() == [12, 13]
    windows.close()


@pytest.mark.parametrize("kwargs", [
    {"dataset_name": "also"}, {"dataset_index": 0}, {"episodes": [1, 1]}, {"episodes": [True]},
    {"episodes": [-1]}, {"video_columns": ["a", "a"]}, {"video_columns": "camera"},
    {"snapshot_ids": {"frames": 1}}, {"tag_name": "v1", "snapshot_ids": {}},
])
def test_invalid_inputs_before_opening_a_table(kwargs):
    with pytest.raises(ValueError):
        MultimodalConnection(Mock()).scan_lerobot_episodes("db.robot", dataset_id="id", **kwargs)


def test_scan_construction_is_lazy():
    catalog = Mock()
    conn = MultimodalConnection(catalog)
    scan = conn.scan_lerobot_episodes("robot", video_columns=["camera"])
    scan.select("tasks")
    for columns in (["camera"], ["tasks", "tasks"], [""], None):
        with pytest.raises(ValueError):
            scan.select(columns)
    with pytest.raises(ValueError):
        conn.scan_lerobot_episodes("robot").select([])
    with pytest.raises(ValueError):
        scan.to_arrow_batch_reader(batch_size=0)
    catalog.get_table.assert_not_called()


@pytest.mark.parametrize("views", [[], ["camera"]])
def test_full_scan_rejects_duplicate_across_windows(tmp_path, views):
    conn = connect(options={"warehouse": str(tmp_path / "warehouse")})
    info = {"features": {"camera": {"dtype": "video"}}}
    conn.create_table("robot_datasets", data=pa.table({"id": ["only"], "info": [json.dumps(info)]}))
    keys = list(range(1024))
    conn.create_table("robot_episodes", data=pa.table({
        "episode_index": keys + [0], "length": [1] * 1025,
    }))
    conn.create_table("robot_frames", data=pa.table({
        "episode_index": keys, "frame_index": [0] * 1024, "camera": [frame(i).serialize() for i in keys],
    }))
    scan = conn.scan_lerobot_episodes("robot", video_columns=views).select("length")
    with pytest.raises(ValueError, match="Duplicate"):
        scan.to_arrow()


def test_single_source_without_managed_links(tmp_path):
    conn = connect(options={"warehouse": str(tmp_path / "warehouse")})
    cameras = ["observation.images.wrist", "observation.images.top"]
    info = {"features": {name: {"dtype": "video"} for name in cameras}}
    conn.create_table("robot_datasets", data=pa.table({"id": ["only"], "info": [json.dumps(info)]}))
    conn.create_table("robot_episodes", data=pa.table({
        "episode_index": [0, 2], "length": [2, 2], "tasks": [["pick"], ["place"]],
    }))
    conn.create_table("robot_frames", data=pa.table({
        "episode_index": [2, 0, 2, 0], "frame_index": [1, 0, 0, 1],
        cameras[0]: [frame(i).serialize() for i in (3, 0, 2, 1)],
        cameras[1]: [frame(i).serialize() for i in (9, 6, 8, 7)],
    }))
    assert conn.scan_lerobot_episodes("robot").select("tasks").to_arrow().num_rows == 2
    scan = conn.scan_lerobot_episodes("robot", episodes=[2], video_columns=cameras)
    row, = scan.select("tasks").to_arrow().to_pylist()
    assert row["tasks"] == ["place"]
    assert [VideoClipDescriptor.from_struct(row[c]) for c in cameras] == [
        VideoClipDescriptor(frame(2), 2), VideoClipDescriptor(frame(8), 2)]
    for views in ([], cameras):
        scan = conn.scan_lerobot_episodes("robot", episodes=[0, 1], video_columns=views)
        with pytest.raises(ValueError, match="Missing Episode indices"):
            scan.select("tasks").to_arrow()
