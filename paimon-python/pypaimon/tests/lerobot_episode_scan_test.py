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

"""LeRobot Episode scans with Arrow and Ray Data."""

import json
import sys
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon.table.source.split import DataSplit
from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.execution.python.read.split_read import DataEvolutionSplitRead
from pypaimon.multimodal import MultimodalConnection, VideoClipDescriptor, VideoClipError, VideoFrameDescriptor, connect
from pypaimon.execution.python.read.episode_reader import _spans, EpisodeReader, EpisodeVideoIndex, read_episode_spans
from pypaimon.multimodal.lerobot.episode_clips import append_video_columns
from pypaimon.multimodal.lerobot.episode_scan import _predicate
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests.lerobot_aggregate_test import ray_cluster  # noqa: F401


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
    spans[-1].first_frames[0] = frame(200).serialize()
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


def test_episode_and_frame_planning_keep_captured_splits(group):
    from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader

    _, opts, frames, _, _, dataset_id = group
    conn = connect(options=opts)
    with patch("pypaimon_rust.Plan.splits",
               side_effect=AssertionError("materialized episode splits")):
        query = conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["camera"])
        assert sorted(query.select(["episode_index"]).to_arrow()["episode_index"].to_pylist()) == [0, 1]
        reader = _PaimonTableFrameReader(frames, columns=["index"])
        reader.close()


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


@pytest.fixture
def evolved_group(tmp_path):
    if sys.version_info < (3, 10):
        pytest.skip("LeRobot import requires Python 3.10+")
    from pypaimon.tests.lerobot_aggregate_test import source

    conn = connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "a", video=True), dataset_name="old")
    second = source(tmp_path / "b", video=True, value=20)
    path = tmp_path / "b/meta/episodes/chunk-000/file-000.parquet"
    calibration = pa.array([{"x": 48}, {"x": 82}], type=pa.struct([pa.field("x", pa.int64(), nullable=False)]))
    metadata = pq.read_table(path).append_column("intrinsics/foo", pa.array([48, 82]))
    pq.write_table(metadata.append_column("calibration", calibration), path)
    conn.append_to_lerobot("robot", second, dataset_name="new")
    return conn, calibration


def test_full_scan_after_adding_variant_and_nested_columns(evolved_group):
    conn, calibration = evolved_group
    for name, nulls in (("old", 2), ("new", 0)):
        for views in ([], ["camera"]):
            table = conn.scan_lerobot_episodes("robot", dataset_name=name, video_columns=views).to_arrow()
            table.validate(full=True)
            assert table.num_rows == 2
            assert table["intrinsics"].null_count == nulls
            assert table.schema.field("calibration") == pa.field("calibration", calibration.type)
            values = table.select(["episode_index", "calibration"]).sort_by("episode_index")["calibration"]
            assert values.to_pylist() == ([None, None] if name == "old" else calibration.to_pylist())
            assert not table.schema.field("stats").nullable


def test_scan_preserves_null_mask_on_required_variant(group, monkeypatch):
    _, opts, _, _, _, dataset_id = group
    conn = connect(options={**opts, "native.enabled": False})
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
    from pypaimon.table.table_factory import is_rust_table
    from pypaimon.tests.table_utils import python_table

    _, _, frames, _, _, dataset_id = group
    source = frames.copy_without_time_travel({"blob-as-descriptor": "true"})
    table = python_table(source)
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
    from pypaimon.table.source.query_auth_split import QueryAuthSplit
    assert DataEvolutionSplitRead.video_indexes(table, QueryAuthSplit(splits[0], None), names) is None
    files = splits[0].files
    video = next(f for f in files if f.file_name.endswith(".video"))
    overlapping = DataSplit(files + [video], None, 0)
    assert DataEvolutionSplitRead.video_indexes(table, overlapping, names) is None
    monkeypatch.setattr(DataEvolutionSplitRead, "video_indexes", lambda *a: None)
    assert list(read_episode_spans(table, splits, predicate, names)) == indexed
    if is_rust_table(source):
        from pypaimon.execution.native.read.episode_reader import EpisodeReader as NativeReader
        from pypaimon.multimodal.lerobot.episode_clips import plan_episode_spans

        native = plan_episode_spans(source, predicate, names)
        span, = NativeReader.read_episode_spans(source, native, predicate, names)
        assert (span.episode_index, span.frame_index, span.frame_count, span.first_frames) == indexed[0]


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

    # Exercise bounded windows even when the frame table has no usable global index.
    monkeypatch.setattr(EpisodeVideoIndex, "create", lambda *args: None)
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


@pytest.mark.parametrize("legacy_arrow", [False, True])
def test_stream_close_releases_metadata_reader(group, monkeypatch, legacy_arrow):
    from contextlib import contextmanager
    _, opts, _, episodes, _, dataset_id = group
    TableRead = type(episodes.new_read_builder().new_read())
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
    if legacy_arrow:
        from types import SimpleNamespace
        from pypaimon.utils import arrow_utils
        monkeypatch.setattr(arrow_utils, "pa", SimpleNamespace(RecordBatchReader=object))
    with scan.to_arrow_batch_reader(batch_size=1) as reader:
        if not legacy_arrow:
            assert isinstance(reader, pa.RecordBatchReader)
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
        scan.to_ray(concurrency=0)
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
        with pytest.raises(ValueError, match="Missing Episode indices"):
            scan._plan(distributed=True)


def _check_ray_scan(scan):
    expected = scan.to_arrow().sort_by("episode_index")
    batches = scan.to_ray(concurrency=2).iter_batches(batch_format="pyarrow", batch_size=None)
    actual = pa.concat_tables(list(batches)).sort_by("episode_index")
    actual.validate(full=True)
    assert actual.equals(expected)


@pytest.mark.usefixtures("ray_cluster")
def test_ray_scan_after_adding_variant_and_nested_columns(evolved_group):
    pytest.importorskip("ray.data")
    conn, _ = evolved_group
    for name in ("old", "new"):
        for views in ([], ["camera"]):
            _check_ray_scan(conn.scan_lerobot_episodes("robot", dataset_name=name, video_columns=views))


@pytest.mark.usefixtures("ray_cluster")
def test_read_episodes_with_ray(group, monkeypatch):
    ray_data = pytest.importorskip("ray.data")
    _, opts, _, _, _, dataset_id = group
    conn = connect(options=opts)
    snapshots = conn.create_lerobot_tag("robot", "train")

    # Only the Episode metadata should be distributed, with no frame shuffle.
    for name in ("groupby", "repartition", "join"):
        monkeypatch.setattr(ray_data.Dataset, name, Mock(side_effect=AssertionError(name)), raising=False)

    scan = conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, tag_name="train").select("tasks")
    assert scan._plan(distributed=True).schema.names == ["tasks"]
    assert sorted(r["tasks"][0] for r in scan.to_ray().take_all()) == ["pick", "place"]

    def videos(episodes=None):
        return conn.scan_lerobot_episodes(
            "robot", dataset_index=1, snapshot_ids=snapshots, episodes=episodes, video_columns=["camera"])

    _check_ray_scan(videos().select(["episode_index", "tasks"]))
    assert videos([]).to_ray().take_all() == []
    row, = videos([1]).select([]).to_ray().take_all()
    assert list(row) == ["camera"]
    descriptor = VideoClipDescriptor.from_struct(row["camera"])
    assert (descriptor.first_frame.frame_index, descriptor.frame_count) == (6, 6)
    with descriptor.bind(conn.get_table("robot_frames")) as clip:
        assert [round(f.time * 10) for f in clip.iter_frames(indices=[0, 5])] == [6, 11]
    with pytest.raises(ValueError, match="Missing Episode"):
        videos([0, 2]).to_ray()


@pytest.mark.python_only
def test_index_lookup_does_not_read_frame_rows(group, monkeypatch):
    from pypaimon.ray.episodes import _resolve_block

    _, opts, _, _, _, dataset_id = group
    scan = connect(options=opts).scan_lerobot_episodes(
        "robot", dataset_id=dataset_id, video_columns=["camera"]).select(["tasks", "episode_index"])
    with patch.object(EpisodeVideoIndex, "create", return_value=None):
        expected = scan.to_arrow().sort_by("episode_index")

    monkeypatch.setattr(EpisodeReader, "read_episode_spans", Mock(side_effect=AssertionError("frame scan")))
    assert scan.to_arrow().sort_by("episode_index").equals(expected)
    plan = scan._plan(distributed=True)
    metadata = plan.read.to_arrow(plan.metadata_plan).sort_by("episode_index")
    for positions in ([1, 0], [1]):
        blocks = _resolve_block(metadata.take(positions), frames=plan.frames, dataset_id=dataset_id,
                                names=plan.video_columns, columns=plan.columns, schema=plan.schema)
        assert pa.concat_tables(list(blocks)).equals(expected.take(positions))


@pytest.mark.execution_defaults
def test_episode_read_uses_only_native_frame_execution(group, monkeypatch):
    from pypaimon_rust import data
    _, options, _, _, _, dataset_id = group
    scan = connect(options=options).scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["camera"])
    monkeypatch.setattr(EpisodeVideoIndex, "create", Mock(side_effect=AssertionError("Python BTree lookup")))
    monkeypatch.setattr(DataEvolutionSplitRead, "video_indexes", Mock(side_effect=AssertionError("Python split read")))
    spans = Mock(wraps=data.lerobot_video_spans)
    monkeypatch.setattr(data, "lerobot_video_spans", spans)
    assert scan.to_arrow().num_rows == 2
    spans.assert_called()


def test_partial_frame_key_updates_use_current_episode_membership(group):
    _, opts, frames, _, _, dataset_id = group
    conn = connect(options=opts)
    # The second source has two six-frame Episodes at physical rows 8..19.
    builder = frames.new_batch_write_builder()
    updates = pa.table({"_ROW_ID": range(8, 20), "episode_index": [1] * 6 + [0] * 6})
    messages = builder.new_update().update_by_arrow_with_row_id(updates)
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    scan = conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, episodes=[0], video_columns=["camera"])
    row, = scan.to_arrow().to_pylist()
    assert VideoClipDescriptor.from_struct(row["camera"]).first_frame.frame_index == 6


@pytest.mark.python_only
def test_truncated_index_uses_regular_reader(group, tmp_path):

    _, opts, _, _, _, dataset_id = group
    scan = connect(options=opts).scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["camera"])
    expected = scan.to_arrow().sort_by("episode_index")
    index = EpisodeVideoIndex.create(scan._plan().frames, dataset_id, ["camera"])
    path = next(tmp_path.rglob(index.shards[0][2].file_name))
    path.write_bytes(path.read_bytes()[:10])
    assert scan.to_arrow().sort_by("episode_index").equals(expected)


@pytest.mark.python_only
def test_unusable_indexes_fall_back_on_the_pinned_snapshot(group):
    from pypaimon.execution.python.read import episode_index

    _, opts, frames, _, _, dataset_id = group
    conn = connect(options=opts)

    def scan():
        return conn.scan_lerobot_episodes("robot", dataset_id=dataset_id, video_columns=["camera"])

    pinned = scan()
    expected = pinned.to_arrow()
    index = episode_index.EpisodeVideoIndex
    with patch.object(EpisodeReader, "read_episode_spans", wraps=read_episode_spans) as regular:
        with patch.object(episode_index, "key_indexes_are_fresh", return_value=False):
            assert pinned.to_arrow().equals(expected)
        with patch.object(index, "_entries", return_value=iter(())):
            assert pinned.to_arrow().equals(expected)
        with patch.object(index, "lookup", side_effect=OSError("unavailable")):
            assert pinned.to_arrow().equals(expected)
        assert frames.drop_global_index("index", index_type="btree") > 0
        assert scan().to_arrow().equals(expected)
        assert regular.call_count == 4
        # The original scan still has the index.
        assert pinned.to_arrow().equals(expected)
        assert regular.call_count == 4


def test_index_ranges_check_each_key_and_skip_unselected_gaps():
    from pypaimon.utils.range import Range

    metadata = pa.table({
        "episode_index": [4, 0, 1], "length": [2, 2, 1],
        "dataset_from_index": [10000, 0, 2], "dataset_to_index": [10002, 2, 3],
    })
    index = Mock()
    index._entries.return_value = [(0, 30), (1, 31), (2, 17), (10000, 40), (10001, 41)]
    assert EpisodeVideoIndex._locate(index, metadata) == [(17, 18, 1), (30, 32, 0), (40, 42, 4)]
    index._entries.assert_called_once_with([Range(0, 2), Range(10000, 10001)])
    # A duplicate key or a permutation of interior rows invalidates the shortcut.
    contiguous = pa.table({"episode_index": [0], "length": [4], "dataset_from_index": [0], "dataset_to_index": [4]})
    for keys, rows in [([0, 0, 2, 3], [10, 11, 12, 13]), ([0, 1, 2, 3], [10, 12, 11, 13])]:
        index._entries.return_value = zip(keys, rows)
        assert EpisodeVideoIndex._locate(index, contiguous) is None
