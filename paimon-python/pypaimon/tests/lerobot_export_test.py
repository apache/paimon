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
import io
import inspect
import os
import shutil
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon import Schema
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
from pypaimon.execution.python.filesystem.local_file_io import FuseLocalFileIO
from pypaimon.multimodal.lerobot import PaimonLeRobotWriter
from pypaimon.multimodal.lerobot import export as export_module
from pypaimon.multimodal.lerobot.export import (
    _safe_path, _video_episode_offset, _write_v3_episodes,
)
from pypaimon.execution.python.read.lerobot import _FrameLocator
from pypaimon.multimodal.table import _target_schema
from pypaimon.execution.python.table.object.object_table import ObjectTable
from pypaimon.tests.lerobot_aggregate_test import source


def _open_video_frames(path):
    av = pytest.importorskip("av")
    with av.open(str(path)) as container:
        return len(list(container.decode(video=0)))


class MemoryOss:
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.lock = threading.Lock()

    def exists(self, uri):
        with self.lock:
            found = uri in self.objects or any(
                key.startswith(uri.rstrip("/") + "/") for key in self.objects)
        return found

    def list_status(self, uri):
        with self.lock:
            entries = [key for key in self.objects
                       if key.startswith(uri.rstrip("/") + "/")]
        return entries

    def new_output_stream(self, uri):
        store = self

        class Output(io.BytesIO):
            def close(self):
                if not self.closed:
                    with store.lock:
                        store.objects[uri] = self.getvalue()
                        store.writes.append(uri)
                super().close()

        return Output()

    def new_input_stream(self, uri):
        with self.lock:
            return io.BytesIO(self.objects[uri])

    def try_to_write_atomic(self, uri, content):
        with self.lock:
            if uri in self.objects:
                return False
            self.objects[uri] = content.encode("utf-8")
            self.writes.append(uri)
            return True

    def delete(self, uri, recursive=False):
        with self.lock:
            keys = [key for key in self.objects
                    if key == uri or (recursive and key.startswith(uri + "/"))]
            for key in keys:
                del self.objects[key]
            return bool(keys)

    def close(self):
        pass


def _target_object_table(conn, file_io):
    table = mock.Mock(spec=ObjectTable, _table_type_name=ObjectTable._table_type_name)
    table.location.return_value = "oss://test-bucket/lerobot"
    table.file_io = file_io
    original_get = conn.catalog.get_table
    return mock.patch.object(
        conn.catalog, "get_table",
        side_effect=lambda name: table if str(name) == "default.exports"
        else original_get(name))


def _fuse_target(root, cached):
    file_io = FuseLocalFileIO("oss://test-bucket/lerobot", str(root))
    if not cached:
        return file_io
    options = Options({"local-cache.enabled": "true", "local-cache.max-size": "1 mb"})
    return CachingFileIO.wrap_with_caching_if_needed(
        file_io, options, CachingFileIO.create_cache_manager(options))


def _export_to_disk(conn, table_name, path, **kwargs):
    """Exercise Object Table output, then materialize it for reader assertions."""
    target = MemoryOss()
    with _target_object_table(conn, target):
        prefix = conn.export_to_lerobot(
            table_name, output_table="exports", **kwargs)
    for uri, payload in target.objects.items():
        destination = path / uri[len(prefix) + 1:]
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(payload)
    return path


def test_export_v3_keeps_shared_mp4_and_reimports(tmp_path):
    original = Path(source(tmp_path / "input", video=True)[7:])
    episode_path = original / "meta/episodes/chunk-000/file-000.parquet"
    source_episodes = pq.read_table(episode_path).append_column(
        "vendor/note", pa.array([None, "second episode"]))
    pq.write_table(source_episodes, episode_path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    assert output == tmp_path / "v3"
    source_mp4 = original / "videos/camera/chunk-000/file-000.mp4"
    exported_mp4 = output / "videos/camera/chunk-000/file-000.mp4"
    assert exported_mp4.read_bytes() == source_mp4.read_bytes()
    assert list(output.glob("videos/**/*.mp4")) == [exported_mp4]
    assert pq.read_table(output / "data/chunk-000/file-000.parquet").num_rows == 5
    restored_episodes = pq.read_table(
        output / "meta/episodes/chunk-000/file-000.parquet")
    assert restored_episodes.num_rows == 2
    assert restored_episodes["vendor/note"].to_pylist() == [None, "second episode"]

    conn.load_from_lerobot("roundtrip", output.as_uri())
    assert conn.get_table("roundtrip_frames").scan().to_arrow().num_rows == 5


@pytest.mark.parametrize("version", ["v2.0", "v2.1", "v3.0"])
def test_video_export_checks_pyav_before_staging(tmp_path, version):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input", video=True))
    target = MemoryOss()
    with _target_object_table(conn, target), mock.patch.dict("sys.modules", {"av": None}), \
            mock.patch.object(export_module.tempfile, "mkdtemp", side_effect=AssertionError("staged")):
        with pytest.raises(ImportError, match="video export requires PyAV"):
            conn.export_to_lerobot("robot", output_table="exports", version=version)
    assert not target.writes


@pytest.mark.parametrize("version", ["v2.0", "v2.1", "v3.0"])
@pytest.mark.parametrize("kind", ["task", "subtask"])
def test_export_rejects_sparse_vocabulary_before_staging(tmp_path, version, kind):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    datasets = conn.get_table("robot_datasets")
    original = datasets.scan().to_arrow()
    rows = original.to_pylist()
    for entry in rows[0][kind + "s"]:
        entry[kind + "_index"] += 9
    datasets.overwrite(pa.Table.from_pylist(
        rows, schema=_target_schema(datasets.raw_table)))
    frames = conn.get_table("robot_frames")
    data = frames.scan().to_arrow()
    name = kind + "_index"
    data = data.set_column(data.schema.get_field_index(name), data.schema.field(name),
                           pa.compute.add(data[name], 9))
    frames.overwrite(data)
    target = MemoryOss()
    with _target_object_table(conn, target), \
            mock.patch.object(export_module.tempfile, "mkdtemp", side_effect=AssertionError("staged")):
        with pytest.raises(ValueError, match="requires %s IDs contiguous from zero" % kind):
            conn.export_to_lerobot("robot", output_table="exports", version=version)
    assert not target.writes


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
def test_export_v2_decodes_shared_mp4_once(tmp_path, version):
    av = pytest.importorskip("av")
    original = Path(source(tmp_path / "input", video=True, frames=64)[7:])
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info.update(total_episodes=32, splits={"train": "0:32"})
    info_path.write_text(json.dumps(info))
    frame_path = original / "data/chunk-000/file-000.parquet"
    frames = pq.read_table(frame_path).to_pylist()
    for row in frames:
        row.update(episode_index=row["index"] // 2,
                   frame_index=row["index"] % 2, timestamp=(row["index"] % 2) / 10)
    table = pa.Table.from_pylist(frames)
    table = table.set_column(table.schema.get_field_index("timestamp"), "timestamp",
                             table["timestamp"].cast(pa.float32()))
    pq.write_table(table, frame_path)
    episodes = []
    for index in range(32):
        episodes.append({
            "episode_index": index, "dataset_from_index": index * 2,
            "dataset_to_index": index * 2 + 2, "length": 2,
            "tasks": ["pick" if index < 16 else "place"],
            "data/chunk_index": 0, "data/file_index": 0,
            "videos/camera/chunk_index": 0, "videos/camera/file_index": 0,
            "videos/camera/from_timestamp": index * 0.2,
            "videos/camera/to_timestamp": (index + 1) * 0.2,
        })
    pq.write_table(pa.Table.from_pylist(episodes),
                   original / "meta/episodes/chunk-000/file-000.parquet")
    with av.open(str(original / "videos/camera/chunk-000/file-000.mp4")) as video:
        expected = [frame.to_ndarray(format="rgb24") for frame in video.decode(video=0)]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    original_open = av.open
    counts = {"opens": 0, "frames": 0}

    class TracedVideo:
        def __init__(self, video):
            self.video = video

        def __getattr__(self, name):
            return getattr(self.video, name)

        def decode(self, *args, **kwargs):
            for frame in self.video.decode(*args, **kwargs):
                counts["frames"] += 1
                yield frame

    def traced_open(path, *args, **kwargs):
        video = original_open(path, *args, **kwargs)
        if ".source-videos" not in str(path):
            return video
        counts["opens"] += 1
        return TracedVideo(video)

    with mock.patch.object(av, "open", side_effect=traced_open):
        output = _export_to_disk(conn, "robot", tmp_path / version, version=version)
    assert counts == {"opens": 1, "frames": 64}
    for index in range(32):
        path = output / ("videos/chunk-000/camera/episode_%06d.mp4" % index)
        with av.open(str(path)) as video:
            actual = [frame.to_ndarray(format="rgb24") for frame in video.decode(video=0)]
        assert len(actual) == 2
        np.testing.assert_allclose(actual, expected[index * 2:index * 2 + 2], atol=3)


def test_export_video_decoder_rewinds_and_changes_payload(tmp_path):
    av = pytest.importorskip("av")
    first = Path(source(tmp_path / "first", video=True)[7:])
    second = Path(source(tmp_path / "second", video=True, value=90)[7:])
    paths = [root / "videos/camera/chunk-000/file-000.mp4" for root in (first, second)]
    decoder = export_module._EpisodeVideoDecoder()
    try:
        for path, wanted in [(paths[0], [2, 4]), (paths[0], [0, 1, 1]),
                             (paths[1], [1, 3])]:
            decoder.prepare(path, wanted[0])
            with av.open(str(path)) as video:
                expected = [frame.to_ndarray(format="rgb24") for frame in video.decode(video=0)]
            for index in wanted:
                np.testing.assert_array_equal(
                    decoder.read(index).to_ndarray(format="rgb24"), expected[index])
        with pytest.raises(ValueError, match="beyond the MP4 frames"):
            decoder.read(5)
    finally:
        decoder.close()
    assert decoder.source is None and decoder.frame is None


def test_export_v3_preserves_map_episode_extension(tmp_path):
    original = Path(source(tmp_path / "input")[7:])
    episode_path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path).append_column(
        "vendor_map", pa.array(
            [[("left", 1)], [("right", 2)]],
            type=pa.map_(pa.string(), pa.int64())))
    pq.write_table(episodes, episode_path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    restored = pq.read_table(
        output / "meta/episodes/chunk-000/file-000.parquet")
    assert restored.schema.field("vendor_map").type == pa.map_(
        pa.string(), pa.int64())
    assert restored["vendor_map"].to_pylist() == [
        [("left", 1)], [("right", 2)]]
    conn.load_from_lerobot("roundtrip", output.as_uri())
    roundtrip = conn.get_table("roundtrip_episodes").scan().to_arrow()
    assert roundtrip.schema.field("vendor_map").type == pa.map_(
        pa.string(), pa.int64())


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
def test_export_v2_creates_one_exact_video_per_episode(tmp_path, version):
    original = source(tmp_path / "input", video=True)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original)

    output = _export_to_disk(conn, "robot", tmp_path / "v2", version=version)
    info = json.loads((output / "meta/info.json").read_text())
    assert info["codebase_version"] == version
    assert info["fps"] == 10
    assert info["total_videos"] == 2
    assert (output / "meta/episodes_stats.jsonl").exists() == (version == "v2.1")
    if version == "v2.1":
        stats = [json.loads(line)["stats"] for line in
                 (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
        assert len(stats) == 2
        for name in ("action", "observation.state"):
            assert all(name in item for item in stats)
            assert sum(item[name]["count"][0] for item in stats) == 5
        assert stats[0]["action"]["mean"] == [0.5, -0.5]
        assert stats[1]["action"]["mean"] == [3.0, -3.0]
    assert len((output / "meta/episodes.jsonl").read_text().splitlines()) == 2
    assert _open_video_frames(output / "videos/chunk-000/camera/episode_000000.mp4") == 2
    assert _open_video_frames(output / "videos/chunk-000/camera/episode_000001.mp4") == 3
    av = pytest.importorskip("av")
    video_path = output / "videos/chunk-000/camera/episode_000000.mp4"
    with av.open(str(video_path)) as video:
        assert video.streams.video[0].average_rate == 10
    assert pq.read_table(output / "data/chunk-000/episode_000000.parquet").num_rows == 2
    assert pq.read_table(output / "data/chunk-000/episode_000001.parquet").num_rows == 3


def _export_v21_partial_episode_stats(tmp_path, sparse=False):
    original = Path(source(tmp_path / "input")[7:])
    episode_path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path)
    quantiles = [[0.5, -0.5], None if sparse else [3.0, -3.0]]
    episodes = episodes.append_column("stats/action/q50", pa.array(quantiles))
    pq.write_table(episodes, episode_path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / "v2.1", version="v2.1")
    return output, quantiles


@pytest.mark.parametrize("sparse", [False, True])
def test_export_v21_completes_partial_episode_stats(tmp_path, sparse):
    output, quantiles = _export_v21_partial_episode_stats(tmp_path, sparse)
    rows = [json.loads(line)["stats"] for line in
            (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
    required = {"min", "max", "mean", "std", "count"}
    for row, q50 in zip(rows, quantiles):
        assert required.issubset(row["action"])
        if q50 is None:
            assert "q50" not in row["action"]
        else:
            assert row["action"]["q50"] == q50


@pytest.mark.parametrize("sparse", [False, True])
def test_export_v21_partial_stats_read_by_legacy_reader(tmp_path, sparse):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2.1 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output, _ = _export_v21_partial_episode_stats(tmp_path, sparse)
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-stats", root=output)
    assert metadata.stats["action"]["count"].item() == 5


def _export_v21_video_stats(tmp_path, version="v2.1"):
    original = Path(source(tmp_path / "input", video=True, value=40)[7:])
    stats_path = original / "meta/stats.json"
    stats = json.loads(stats_path.read_text())
    values = np.arange(40, 55, 3, dtype=np.float64) / 255

    def channels(value):
        return np.full((3, 1, 1), value).tolist()

    stats["camera"] = {
        "min": channels(values.min()), "max": channels(values.max()),
        "mean": channels(values.mean()), "std": channels(values.std()),
        "count": [5]}
    stats_path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    return _export_to_disk(conn, "robot", tmp_path / version, version=version)


def test_export_v21_computes_missing_video_episode_stats(tmp_path):
    output = _export_v21_video_stats(tmp_path)
    rows = [json.loads(line)["stats"] for line in
            (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
    assert [row["camera"]["count"] for row in rows] == [[2], [3]]
    means = [np.asarray(row["camera"]["mean"]) for row in rows]
    assert all(mean.shape == (3, 1, 1) for mean in means)
    assert np.all(means[0] < means[1])


def test_export_v21_video_stats_read_by_legacy_reader(tmp_path):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2.1 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output = _export_v21_video_stats(tmp_path)
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-video", root=output)
    assert metadata.stats["camera"]["count"].item() == 5
    global_stats = json.loads((output / "meta/stats.json").read_text())["camera"]
    for name in ("min", "max", "mean", "std", "count"):
        np.testing.assert_allclose(global_stats[name], metadata.stats["camera"][name])


def test_export_v20_video_stats_read_by_legacy_reader(tmp_path):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2.0 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output = _export_v21_video_stats(tmp_path, version="v2.0")
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-video", root=output)
    assert metadata.stats["camera"]["count"].item() == 5


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
def test_export_video_stats_match_decoded_output(tmp_path, version):
    av = pytest.importorskip("av")
    original = Path(source(tmp_path / "input", video=True)[7:])
    video_path = original / "videos/camera/chunk-000/file-000.mp4"
    checkerboard = np.zeros((16, 16, 3), dtype=np.uint8)
    checkerboard[::2, ::2, 0] = 255
    checkerboard[1::2, 1::2, 0] = 255
    checkerboard[::2, 1::2, 2] = 255
    checkerboard[1::2, ::2, 2] = 255
    with av.open(str(video_path), mode="w") as container:
        stream = container.add_stream("libx264", rate=10)
        stream.width, stream.height = 16, 16
        stream.pix_fmt = "yuv444p"
        for index in range(5):
            pixels = (checkerboard if index < 2 else
                      np.full((16, 16, 3), (30, 120, 200), dtype=np.uint8))
            frame = av.VideoFrame.from_ndarray(pixels, format="rgb24")
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["camera"]["shape"] = [16, 16, 3]
    info["features"]["camera"]["info"]["video.pix_fmt"] = "yuv444p"
    info_path.write_text(json.dumps(info))
    stats_path = original / "meta/stats.json"
    stats = json.loads(stats_path.read_text())
    stats["camera"] = {
        "count": [5], "q01": [[[0.0]]] * 3, "q99": [[[1.0]]] * 3,
    }
    stats_path.write_text(json.dumps(stats))
    episode_path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path).append_column(
        "stats/camera/count", pa.array([[999], [999]]))
    episodes = episodes.append_column(
        "stats/camera/q99", pa.array([[[[1.0]]] * 3] * 2))
    pq.write_table(episodes, episode_path)

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / version, version=version)
    rows = ([json.loads(line)["stats"]["camera"] for line in
             (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
            if version == "v2.1" else
            [json.loads((output / "meta/stats.json").read_text())["camera"]])
    global_stats = json.loads((output / "meta/stats.json").read_text())
    assert global_stats["action"] == stats["action"]
    all_frames = export_module._RunningImageStats()
    for row_index, row in enumerate(rows):
        actual = export_module._RunningImageStats()
        episode_indices = ([row_index] if version == "v2.1" else [0, 1])
        for episode_index in episode_indices:
            encoded = output / ("videos/chunk-000/camera/episode_%06d.mp4"
                                % episode_index)
            with av.open(str(encoded)) as container:
                for frame in container.decode(video=0):
                    pixels = frame.to_ndarray(format="rgb24")
                    actual.update_pixels(pixels)
                    all_frames.update_pixels(pixels)
        assert set(row) == {"min", "max", "mean", "std", "count"}
        for name in row:
            assert np.allclose(row[name], actual.result()[name])
    assert set(global_stats["camera"]) == {"min", "max", "mean", "std", "count"}
    for name in global_stats["camera"]:
        np.testing.assert_allclose(global_stats["camera"][name], all_frames.result()[name])


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
def test_export_v2_preserves_odd_rgb_video_dimensions(tmp_path, version):
    av = pytest.importorskip("av")
    original = Path(source(tmp_path / "input", video=True)[7:])
    path = original / "videos/camera/chunk-000/file-000.mp4"
    with av.open(str(path), mode="w") as container:
        stream = container.add_stream("libx264", rate=10)
        stream.width, stream.height = 17, 15
        stream.pix_fmt = "yuv444p"
        for index in range(5):
            frame = av.VideoFrame.from_ndarray(
                np.full((15, 17, 3), index * 20, dtype=np.uint8),
                format="rgb24")
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["camera"]["shape"] = [15, 17, 3]
    info["features"]["camera"]["info"]["video.pix_fmt"] = "yuv444p"
    info_path.write_text(json.dumps(info))

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / version, version=version)
    exported = output / "videos/chunk-000/camera/episode_000000.mp4"
    with av.open(str(exported)) as container:
        stream = container.streams.video[0]
        assert (stream.width, stream.height, stream.pix_fmt) == (17, 15, "yuv444p")
    exported_info = json.loads((output / "meta/info.json").read_text())
    assert exported_info["features"]["camera"]["info"]["video.pix_fmt"] == "yuv444p"


def test_export_rejects_fractional_dataset_fps(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    original_read = export_module._read_arrow

    def fractional_info(table, columns):
        rows = original_read(table, columns)
        if "info" not in rows.column_names:
            return rows
        info = json.loads(rows["info"][0].as_py())
        info["fps"] = 29.97
        return rows.set_column(
            rows.schema.get_field_index("info"), "info",
            pa.array([json.dumps(info)]))

    with mock.patch.object(
            export_module, "_read_arrow", side_effect=fractional_info):
        with pytest.raises(ValueError, match="fps must be an integer"):
            _export_to_disk(conn, "robot", tmp_path / "fractional")
    assert not (tmp_path / "fractional").exists()


def test_safe_path_on_python36(tmp_path):
    assert _safe_path(tmp_path, "data/file.parquet") == (
        tmp_path / "data/file.parquet").resolve()
    with pytest.raises(ValueError, match="escapes the output directory"):
        _safe_path(tmp_path, "../outside.parquet")

    python36 = shutil.which("python3.6")
    if python36 is None:
        pytest.skip("Python 3.6 interpreter is unavailable")
    script = "from pathlib import Path\n" + inspect.getsource(_safe_path) + "\n" + (
        "root = Path(%r)\n"
        "assert _safe_path(root, 'data/file.parquet') == (root / 'data/file.parquet').resolve()\n"
        "try:\n"
        "    _safe_path(root, '../outside.parquet')\n"
        "except ValueError:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('path traversal accepted')\n" % str(tmp_path))
    subprocess.run([python36, "-c", script], check=True, capture_output=True)


def test_export_requires_dataset_id_for_multi_source_group(tmp_path):
    first = source(tmp_path / "a")
    second = source(tmp_path / "b", value=20)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [first, second])
    with pytest.raises(ValueError, match="dataset_id is required"):
        _export_to_disk(conn, "robot", tmp_path / "ambiguous")
    ids = conn.get_table("robot_datasets").scan().to_arrow()["id"].to_pylist()
    output = _export_to_disk(
        conn, "robot", tmp_path / "selected", dataset_id=ids[1])
    assert pq.read_table(output / "data/chunk-000/file-000.parquet")[
        "observation.state"][0].as_py()[0] == 20.0
    assert not (tmp_path / "ambiguous").exists()


def test_export_v3_remuxed_episode_videos(tmp_path):
    original = Path(source(tmp_path / "input", video=True)[7:])
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["chunks_size"] = 1
    info_path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot(
        "robot", original.as_uri(),
        options={"write.lerobot.remux-episodes": "true"})

    # A later table option change must not move timestamps in stored MP4s.
    original_get = conn.get_table

    def get_without_remux_option(name):
        table = original_get(name)
        if name == "robot":
            table.raw_table = table.raw_table.copy(
                {"write.lerobot.remux-episodes": "false"})
        return table

    with mock.patch.object(conn, "get_table", side_effect=get_without_remux_option):
        output = _export_to_disk(conn, "robot", tmp_path / "v3")
    assert sorted(path.relative_to(output).as_posix()
                  for path in output.glob("videos/**/*.mp4")) == [
        "videos/camera/chunk-000/file-000.mp4",
        "videos/camera/chunk-001/file-000.mp4"]
    episodes = pq.read_table(output / "meta/episodes/chunk-000/file-000.parquet")
    assert episodes["videos/camera/chunk_index"].to_pylist() == [0, 1]
    assert episodes["videos/camera/from_timestamp"].to_pylist() == [0.0, 0.0]
    conn.load_from_lerobot("roundtrip", output.as_uri())
    assert conn.get_table("roundtrip_frames").scan().to_arrow().num_rows == 5


def test_export_v3_rewrites_noncanonical_data_path(tmp_path):
    original = Path(source(tmp_path / "input")[7:])
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["data_path"] = "frames/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet"
    info_path.write_text(json.dumps(info))
    data = original / "data/chunk-000/file-000.parquet"
    moved = original / "frames/chunk-000/file-000.parquet"
    moved.parent.mkdir(parents=True)
    data.rename(moved)

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    exported_info = json.loads((output / "meta/info.json").read_text())
    assert exported_info["data_path"] == export_module._V3_DATA_PATH
    assert (output / "data/chunk-000/file-000.parquet").exists()
    conn.load_from_lerobot("roundtrip", output.as_uri())


def test_export_v3_remuxed_literal_video_path(tmp_path):
    original = Path(source(tmp_path / "input", video=True)[7:])
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["video_path"] = "videos/camera/all.mp4"
    info_path.write_text(json.dumps(info))
    video = original / "videos/camera/chunk-000/file-000.mp4"
    video.rename(original / "videos/camera/all.mp4")

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot(
        "robot", original.as_uri(),
        options={"write.lerobot.remux-episodes": "true"})
    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    paths = sorted(output.glob("videos/**/*.mp4"))
    assert len(paths) == 2
    assert len({path.read_bytes() for path in paths}) == 2
    assert json.loads((output / "meta/info.json").read_text())[
        "video_path"] == export_module._V3_VIDEO_PATH
    conn.load_from_lerobot("roundtrip", output.as_uri())


def test_export_video_offset_checks_every_episode_frame():
    descriptors = [SimpleNamespace(frame_index=0),
                   SimpleNamespace(frame_index=1)]
    times = [0.200075, 0.299925]
    timestamps = [0.0, 0.1]
    assert _video_episode_offset(
        times, descriptors, timestamps, 0.2, pa.float32()) == 0.2
    with pytest.raises(ValueError, match="no common Episode offset"):
        _video_episode_offset(
            [0.200075, 0.2997], descriptors,
            timestamps, 0.2, pa.float32())


def test_export_reads_one_tagged_group_snapshot(tmp_path):
    first = source(tmp_path / "a")
    second = source(tmp_path / "b", value=20)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [first])
    conn.create_lerobot_tag("robot", "before-append")
    conn.append_to_lerobot("robot", second)

    output = _export_to_disk(
        conn, "robot", tmp_path / "before", tag_name="before-append")
    assert json.loads((output / "meta/info.json").read_text())["total_frames"] == 5
    assert pq.read_table(output / "data/chunk-000/file-000.parquet").num_rows == 5


def _export_image_source(tmp_path, version):
    image = pytest.importorskip("PIL.Image")
    original = Path(source(tmp_path / "input")[7:])
    buffer = io.BytesIO()
    image.new("RGB", (8, 8), (10, 20, 30)).save(buffer, format="PNG")
    payload = buffer.getvalue()
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["camera.image"] = {
        "dtype": "image", "shape": [8, 8, 3],
        "names": ["height", "width", "channels"]}
    info_path.write_text(json.dumps(info))
    data_path = original / "data/chunk-000/file-000.parquet"
    table = pq.read_table(data_path)
    table = table.append_column("camera.image", pa.array([
        {"bytes": payload, "path": None}] * table.num_rows))
    pq.write_table(table, data_path)

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / version,
                             version=version)
    data_files = sorted(output.glob("data/**/*.parquet"))
    return conn, output, data_files, payload


@pytest.mark.parametrize("version", ["v2.0", "v2.1", "v3.0"])
def test_export_image_feature_roundtrip(tmp_path, version):
    conn, output, data_files, payload = _export_image_source(tmp_path, version)
    images = [value for path in data_files for value in
              pq.read_table(path)["camera.image"].to_pylist()]
    assert [value["bytes"] for value in images] == [payload] * 5
    metadata = pq.read_schema(data_files[0]).metadata
    assert json.loads(metadata[b"huggingface"])["info"]["features"][
        "camera.image"] == {"_type": "Image"}
    if version == "v3.0":
        conn.load_from_lerobot("roundtrip", output.as_uri())
        assert conn.get_table("roundtrip_frames").scan().to_arrow().num_rows == 5


def _export_v21_image_stats(tmp_path):
    image = pytest.importorskip("PIL.Image")
    original = Path(source(tmp_path / "input")[7:])
    colors = [(10, 20, 30), (40, 50, 60)]
    payloads = []
    for color in colors:
        buffer = io.BytesIO()
        image.new("RGB", (8, 8), color).save(buffer, format="PNG")
        payloads.append(buffer.getvalue())
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["camera.image"] = {
        "dtype": "image", "shape": [8, 8, 3],
        "names": ["height", "width", "channels"]}
    info_path.write_text(json.dumps(info))
    data_path = original / "data/chunk-000/file-000.parquet"
    data = pq.read_table(data_path)
    data = data.append_column("camera.image", pa.array([
        {"bytes": payload, "path": None}
        for payload in [payloads[0]] * 2 + [payloads[1]] * 3]))
    pq.write_table(data, data_path)
    stats_path = original / "meta/stats.json"
    stats = json.loads(stats_path.read_text())
    values = np.array([colors[0]] * 2 + [colors[1]] * 3) / 255

    def shaped(value):
        return value.reshape(3, 1, 1).tolist()

    stats["camera.image"] = {
        "min": shaped(values.min(axis=0)),
        "max": shaped(values.max(axis=0)),
        "mean": shaped(values.mean(axis=0)),
        "std": shaped(values.std(axis=0)), "count": [5]}
    stats_path.write_text(json.dumps(stats))

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    output = _export_to_disk(conn, "robot", tmp_path / "v2.1", version="v2.1")
    return output, stats, colors


def test_export_v21_preserves_image_normalization_stats(tmp_path):
    output, _, colors = _export_v21_image_stats(tmp_path)
    rows = [json.loads(line)["stats"] for line in
            (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
    assert [row["camera.image"]["count"] for row in rows] == [[2], [3]]
    for row, color in zip(rows, colors):
        assert np.allclose(row["camera.image"]["mean"],
                           (np.array(color) / 255).reshape(3, 1, 1))


def test_export_v21_image_stats_read_by_legacy_reader(tmp_path):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2.1 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output, stats, _ = _export_v21_image_stats(tmp_path)
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-image", root=output)
    assert np.allclose(metadata.stats["camera.image"]["mean"],
                       stats["camera.image"]["mean"])


@pytest.mark.parametrize("version", ["v2.0", "v2.1", "v3.0"])
def test_export_image_decodes_with_datasets(tmp_path, version):
    datasets = pytest.importorskip("datasets")
    from PIL import Image
    _, _, data_files, _ = _export_image_source(tmp_path, version)
    loaded = datasets.load_dataset(
        "parquet", data_files=[str(path) for path in data_files],
        split="train")
    assert isinstance(loaded[0]["camera.image"], Image.Image)


def test_export_direct_writer_group(tmp_path):
    pytest.importorskip("lerobot.datasets.compute_stats")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    writer = PaimonLeRobotWriter(
        conn, "robot_frames", fps=10,
        features={"action": {"dtype": "float32", "shape": (1,),
                             "names": None}})
    writer.add_frame({"action": np.array([1.0], dtype=np.float32),
                      "task": "pick"})
    writer.save_episode()
    writer.finalize()

    for version in ("v3.0", "v2.1", "v2.0"):
        output = _export_to_disk(
            conn, "robot_frames", tmp_path / version, version=version)
        assert pq.read_table(next(output.glob("data/**/*.parquet"))).num_rows == 1
        if version == "v3.0":
            from lerobot.datasets.lerobot_dataset import LeRobotDataset

            dataset = LeRobotDataset(repo_id="pypaimon/export-writer", root=output)
            assert len(dataset) == 1
            assert dataset[0]["action"].item() == 1.0
            conn.load_from_lerobot("writer_roundtrip", output.as_uri())
            assert conn.get_table("writer_roundtrip_frames").scan().to_arrow().num_rows == 1
        else:
            assert "robot_type" in json.loads(
                (output / "meta/info.json").read_text())


def test_export_v3_preserves_uint64_episode_extension(tmp_path):
    original = Path(source(tmp_path / "input")[7:])
    path = original / "meta/episodes/chunk-000/file-000.parquet"
    pq.write_table(pq.read_table(path).append_column(
        "meta/large_id", pa.array([2**64 - 1, None], type=pa.uint64())), path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    exported = pq.read_table(
        output / "meta/episodes/chunk-000/file-000.parquet")
    assert exported.schema.field("meta/large_id").type == pa.uint64()
    assert exported["meta/large_id"].to_pylist() == [2**64 - 1, None]
    conn.load_from_lerobot("roundtrip", output.as_uri())


def test_export_v3_preserves_nested_uint64_episode_extensions(tmp_path):
    original = Path(source(tmp_path / "input")[7:])
    path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    episodes = episodes.append_column("vendor/nested_ids", pa.array(
        [[2**64 - 1], [7]], type=pa.list_(pa.uint64())))
    episodes = episodes.append_column("vendor/details", pa.array(
        [{"large_id": 2**64 - 1}, {"large_id": 7}],
        type=pa.struct([("large_id", pa.uint64())])))
    pq.write_table(episodes, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    restored = pq.read_table(
        output / "meta/episodes/chunk-000/file-000.parquet")
    assert restored.schema.field("vendor/nested_ids").type == pa.list_(pa.uint64())
    assert restored.schema.field("vendor/details").type == pa.struct([
        ("large_id", pa.uint64())])
    conn.load_from_lerobot("roundtrip", output.as_uri())


def test_export_preserves_extra_dataset_text(tmp_path):
    original = Path(source(tmp_path / "input")[7:])
    (original / "notes.txt").write_text("operator note\n", encoding="utf-8")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot(
        "robot", original.as_uri(), dataset_name="source A",
        extra_dataset_fields={"notes": "notes.txt"})

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    identity = json.loads((output / "meta/paimon_source.json").read_text())
    assert identity["name"] == "source A"
    assert identity["notes"] == "operator note\n"
    assert identity["id"] == conn.get_table("robot_datasets").scan().to_arrow()[
        "id"][0].as_py()


@pytest.mark.parametrize("video", [False, True])
def test_export_v20_aggregates_episode_statistics(tmp_path, video):
    original = Path(source(tmp_path / "input", video=video)[7:])
    expected = json.loads((original / "meta/stats.json").read_text())
    episode_path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(episode_path).to_pylist()
    frames = pq.read_table(original / "data/chunk-000/file-000.parquet").to_pylist()
    for episode in episodes:
        rows = [row for row in frames
                if row["episode_index"] == episode["episode_index"]]
        for name in ("action", "observation.state"):
            values = np.asarray([row[name] for row in rows])
            stats = {"min": values.min(0).tolist(), "max": values.max(0).tolist(),
                     "mean": values.mean(0).tolist(), "std": values.std(0).tolist(),
                     "count": [len(rows)]}
            for key, value in stats.items():
                episode["stats/%s/%s" % (name, key)] = value
        if video:
            for key in ("min", "max", "mean", "std"):
                episode["stats/camera/" + key] = [[[1.0]]] * 3
            episode["stats/camera/count"] = [len(rows)]
    pq.write_table(pa.Table.from_pylist(episodes), episode_path)
    (original / "meta/stats.json").unlink()
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    assert conn.get_table("robot_datasets").scan().to_arrow()["stats"].to_pylist() == [None]
    output = _export_to_disk(conn, "robot", tmp_path / "v20", version="v2.0")
    actual = json.loads((output / "meta/stats.json").read_text())
    for name, stats in expected.items():
        assert set(actual[name]) == {"min", "max", "mean", "std", "count"}
        for key in actual[name]:
            np.testing.assert_allclose(actual[name][key], stats[key])
    if video:
        av = pytest.importorskip("av")
        decoded_stats = export_module._RunningImageStats()
        for path in sorted(output.glob("videos/**/*.mp4")):
            with av.open(str(path)) as container:
                for frame in container.decode(video=0):
                    decoded_stats.update_pixels(frame.to_ndarray(format="rgb24"))
        for key, value in decoded_stats.result().items():
            np.testing.assert_allclose(actual["camera"][key], value)


def _export_v20_without_global_stats(tmp_path, partial):
    original = Path(source(tmp_path / "input")[7:])
    expected = json.loads((original / "meta/stats.json").read_text())
    if partial:
        path = original / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(path)
        for key, value in {"min": [0.0, -1.0], "max": [1.0, 0.0],
                           "mean": [0.5, -0.5], "std": [0.5, 0.5], "count": [2]}.items():
            episodes = episodes.append_column("stats/action/" + key, pa.array([value, None]))
        pq.write_table(episodes, path)
    (original / "meta/stats.json").unlink()
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    return _export_to_disk(conn, "robot", tmp_path / "v20", version="v2.0"), expected


@pytest.mark.parametrize("partial", [False, True])
def test_export_v20_completes_missing_global_statistics(tmp_path, partial):
    output, expected = _export_v20_without_global_stats(tmp_path, partial)
    actual = json.loads((output / "meta/stats.json").read_text())
    for name, stats in expected.items():
        for key in ("min", "max", "mean", "std", "count"):
            np.testing.assert_allclose(actual[name][key], stats[key])


@pytest.mark.parametrize("partial", [False, True])
def test_export_v20_missing_stats_read_by_legacy_reader(tmp_path, partial):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2.0 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output, expected = _export_v20_without_global_stats(tmp_path, partial)
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-stats", root=output)
    for name in ("action", "observation.state"):
        np.testing.assert_allclose(metadata.stats[name]["mean"], expected[name]["mean"])
        assert metadata.stats[name]["count"].item() == 5


def _export_nullable_subtasks(tmp_path, version, labels):
    original = Path(source(tmp_path / "input")[7:])
    path = original / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"), "subtask_index",
                           pa.array(labels, type=pa.int64()))
    pq.write_table(data, path)
    path = original / "meta/episodes/chunk-000/file-000.parquet"
    episodes = pq.read_table(path)
    pq.write_table(episodes.drop([name for name in episodes.column_names
                                 if name.startswith("stats/subtask_index/")]), path)
    path = original / "meta/stats.json"
    if version == "v2.0":
        path.unlink()
    else:
        stats = json.loads(path.read_text())
        present = np.asarray([value for value in labels if value is not None])
        stats.pop("subtask_index")
        if len(present):
            stats["subtask_index"] = {key: [value] for key, value in (
                ("min", int(present.min())), ("max", int(present.max())), ("mean", present.mean()),
                ("std", present.std()), ("count", len(present)))}
        path.write_text(json.dumps(stats))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    return _export_to_disk(conn, "robot", tmp_path / version, version=version, batch_size=2)


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
@pytest.mark.parametrize("labels", [[0, None, 0, 1, None], [None, None, 0, 1, None], [None] * 5])
def test_export_nullable_subtask_statistics(tmp_path, version, labels):
    output = _export_nullable_subtasks(tmp_path, version, labels)
    restored = [value for path in sorted(output.glob("data/**/*.parquet"))
                for value in pq.read_table(path)["subtask_index"].to_pylist()]
    assert restored == labels
    if version == "v2.0":
        statistics = [json.loads((output / "meta/stats.json").read_text())]
        groups = [labels]
    else:
        statistics = [json.loads(line)["stats"] for line in
                      (output / "meta/episodes_stats.jsonl").read_text().splitlines()]
        groups = [labels[:2], labels[2:]]
    for stats, values in zip(statistics, groups):
        present = np.asarray([value for value in values if value is not None])
        if not len(present):
            assert "subtask_index" not in stats
            continue
        actual = stats["subtask_index"]
        for key, expected in (("min", present.min()), ("max", present.max()), ("mean", present.mean()),
                              ("std", present.std()), ("count", len(present))):
            np.testing.assert_allclose(actual[key], [expected])


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
@pytest.mark.parametrize("labels", [[0, None, 0, 1, None], [None, None, 0, 1, None], [None] * 5])
def test_export_nullable_stats_read_by_legacy_reader(tmp_path, version, labels):
    lerobot = pytest.importorskip("lerobot")
    if not lerobot.__version__.startswith("0.3."):
        pytest.skip("This LeRobot version does not read v2 metadata.")
    from lerobot.datasets.lerobot_dataset import LeRobotDatasetMetadata

    output = _export_nullable_subtasks(tmp_path, version, labels)
    metadata = LeRobotDatasetMetadata(repo_id="pypaimon/export-nullable", root=output)
    present = [value for value in labels if value is not None]
    if present:
        assert metadata.stats["subtask_index"]["count"].item() == len(present)
        np.testing.assert_allclose(metadata.stats["subtask_index"]["mean"], [np.mean(present)])
    else:
        assert "subtask_index" not in metadata.stats


@pytest.mark.parametrize("version", ["v3.0", "v2.1"])
def test_export_to_object_table(tmp_path, version):
    original = source(tmp_path / "input", video=True)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original)
    target = MemoryOss()
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    prefix = "oss://test-bucket/lerobot/" + dataset_id
    with _target_object_table(conn, target):
        assert conn.export_to_lerobot(
            "robot", output_table="exports", version=version) == prefix
        assert target.writes[-1] == prefix + "/meta/info.json"
        assert len([key for key in target.objects if key.endswith(".mp4")]) == (
            1 if version == "v3.0" else 2)
        data_file = next(value for key, value in target.objects.items()
                         if key.endswith(".parquet") and "/data/" in key)
        assert pq.read_table(io.BytesIO(data_file)).num_rows > 0
        before = len(target.writes)
        with pytest.raises(FileExistsError):
            conn.export_to_lerobot(
                "robot", output_table="exports", version=version)
        assert len(target.writes) == before


def test_export_rejects_plain_oss_uri(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(TypeError):
        conn.export_to_lerobot("robot", "oss://target-bucket/lerobot/export")


def test_export_uses_object_table_wrapped_file_io(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    wrapped = SimpleNamespace(
        exists=target.exists, list_status=target.list_status,
        new_output_stream=target.new_output_stream,
        try_to_write_atomic=target.try_to_write_atomic)
    with _target_object_table(conn, wrapped):
        output = conn.export_to_lerobot(
            "robot", output_table="exports")
    assert output + "/meta/info.json" in target.objects


@pytest.mark.parametrize("cached", [False, True])
def test_export_to_fuse_object_table(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    with _target_object_table(conn, fuse):
        output = conn.export_to_lerobot("robot", output_table="exports")
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    assert output == "oss://test-bucket/lerobot/" + dataset_id
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("version", ["v2.0", "v2.1", "v3.0"])
@pytest.mark.parametrize("cached", [False, True])
def test_export_rejects_marker_directory_before_staging(tmp_path, cached, version):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    fuse_root = tmp_path / "fuse"
    marker = fuse_root / dataset_id / "meta/info.json"
    marker.mkdir(parents=True)
    fuse = _fuse_target(fuse_root, cached)

    with _target_object_table(conn, fuse), mock.patch.object(
            export_module.tempfile, "mkdtemp", wraps=export_module.tempfile.mkdtemp) as staging:
        with pytest.raises(FileExistsError):
            conn.export_to_lerobot("robot", output_table="exports", version=version)
        staging.assert_not_called()
    assert marker.is_dir()
    assert not list(marker.iterdir())
    assert not any(path.is_file() for path in fuse_root.rglob("*"))


@pytest.mark.parametrize("cached", [False, True])
def test_export_rechecks_marker_directory_before_upload(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    marker = fuse_root / dataset_id / "meta/info.json"
    fuse = _fuse_target(fuse_root, cached)
    original_write = export_module._write_dataset

    def create_directory_after_staging(*args, **kwargs):
        original_write(*args, **kwargs)
        marker.mkdir(parents=True)

    with _target_object_table(conn, fuse), mock.patch.object(
            export_module, "_write_dataset", side_effect=create_directory_after_staging), \
            mock.patch.object(export_module, "_upload_file") as upload:
        with pytest.raises(FileExistsError):
            conn.export_to_lerobot("robot", output_table="exports")
        upload.assert_not_called()
    assert marker.is_dir()
    assert not list(marker.iterdir())
    assert not any(path.is_file() for path in fuse_root.rglob("*"))


@pytest.mark.parametrize("error_type", [OSError, KeyboardInterrupt])
def test_export_to_fuse_retries_after_interrupted_upload(tmp_path, error_type):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = FuseLocalFileIO("oss://test-bucket/lerobot", str(fuse_root))
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    original_upload = export_module._upload_file

    def interrupted_upload(path, uri, file_io):
        original_upload(path, uri, file_io)
        raise error_type("upload interrupted")

    with _target_object_table(conn, fuse):
        with mock.patch.object(export_module, "_upload_file",
                               side_effect=interrupted_upload):
            with pytest.raises(error_type, match="upload interrupted"):
                conn.export_to_lerobot("robot", output_table="exports")
        assert not (fuse_root / dataset_id).exists()
        conn.export_to_lerobot("robot", output_table="exports")
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("cached", [False, True])
def test_export_to_fuse_retains_data_after_info_rename_error(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    original_rename = Path.rename
    failed = [False]

    def fail_info_rename(path, target):
        if str(target).endswith("/meta/info.json") and not failed[0]:
            failed[0] = True
            raise OSError("injected rename EIO")
        return original_rename(path, target)

    with _target_object_table(conn, fuse):
        with mock.patch.object(Path, "rename", fail_info_rename):
            with pytest.raises(RuntimeError, match="status is uncertain"):
                conn.export_to_lerobot("robot", output_table="exports")
        assert failed[0]
        assert pq.read_table(fuse_root / dataset_id / "data").num_rows == 5
        assert not (fuse_root / dataset_id / "meta/info.json").exists()
        # This injected failure sent no remote request. Only after resolving
        # that outcome may the caller discard the unpublished prefix.
        shutil.rmtree(fuse_root / dataset_id)
        conn.export_to_lerobot("robot", output_table="exports")
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("cached", [False, True])
def test_export_to_fuse_retries_after_empty_directory_cleanup_error(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    backend = fuse._delegate if cached else fuse
    original_output = backend.new_output_stream
    original_rmdir = Path.rmdir
    failed = [False]

    def fail_info_preparation(path):
        if "/.info.json." in path:
            raise OSError("injected marker preparation EIO")
        return original_output(path)

    def fail_root_rmdir(path):
        if path == fuse_root / dataset_id and not failed[0]:
            failed[0] = True
            raise OSError("injected rmdir EIO")
        return original_rmdir(path)

    with _target_object_table(conn, fuse):
        with mock.patch.object(backend, "new_output_stream", side_effect=fail_info_preparation), \
                mock.patch.object(Path, "rmdir", fail_root_rmdir):
            with pytest.raises(OSError, match="marker preparation EIO"):
                conn.export_to_lerobot("robot", output_table="exports")
        assert failed[0]
        assert (fuse_root / dataset_id).is_dir()
        assert not list((fuse_root / dataset_id).iterdir())
        conn.export_to_lerobot("robot", output_table="exports")
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("cached", [False, True])
def test_export_to_fuse_retries_after_empty_nested_directory(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    backend = fuse._delegate if cached else fuse
    original_output = backend.new_output_stream
    original_rmdir = Path.rmdir
    failed = [False]

    def fail_info_preparation(path):
        if "/.info.json." in path:
            raise OSError("injected marker preparation EIO")
        return original_output(path)

    def fail_meta_rmdir(path):
        if path == fuse_root / dataset_id / "meta" and not failed[0]:
            failed[0] = True
            raise OSError("injected rmdir EIO")
        return original_rmdir(path)

    with _target_object_table(conn, fuse):
        with mock.patch.object(backend, "new_output_stream", side_effect=fail_info_preparation), \
                mock.patch.object(Path, "rmdir", fail_meta_rmdir):
            with pytest.raises(OSError, match="marker preparation EIO"):
                conn.export_to_lerobot("robot", output_table="exports")
        assert failed[0]
        assert (fuse_root / dataset_id / "meta").is_dir()
        assert not list((fuse_root / dataset_id / "meta").iterdir())
        conn.export_to_lerobot("robot", output_table="exports")
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("error_type", [OSError, KeyboardInterrupt])
def test_export_to_fuse_cleans_pre_publish_marker_error(tmp_path, cached, error_type):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    original_open = __import__("builtins").open
    failed = [False]

    def fail_temp_open(path, *args, **kwargs):
        if "/.info.json." in str(path) and not failed[0]:
            failed[0] = True
            raise error_type("injected temp creation EIO")
        return original_open(path, *args, **kwargs)

    with _target_object_table(conn, fuse):
        with mock.patch("builtins.open", side_effect=fail_temp_open):
            with pytest.raises(error_type, match="temp creation EIO"):
                conn.export_to_lerobot("robot", output_table="exports")
        assert failed[0]
        assert not (fuse_root / dataset_id).exists()
        conn.export_to_lerobot("robot", output_table="exports")
    assert (fuse_root / dataset_id / "meta/info.json").exists()


@pytest.mark.parametrize("cached", [False, True])
def test_cancelled_fuse_export_keeps_published_dataset(tmp_path, cached):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    backend = fuse._delegate if cached else fuse
    original_rename = backend.rename

    def interrupted_after_rename(src, dst):
        result = original_rename(src, dst)
        if dst.endswith("/meta/info.json"):
            assert result
            raise KeyboardInterrupt("published before cancellation")
        return result

    with _target_object_table(conn, fuse), \
            mock.patch.object(backend, "rename", side_effect=interrupted_after_rename):
        with pytest.raises(KeyboardInterrupt, match="published before cancellation"):
            conn.export_to_lerobot("robot", output_table="exports")
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    assert (fuse_root / dataset_id / "meta/info.json").exists()
    assert pq.read_table(fuse_root / dataset_id / "data").num_rows == 5


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("outcome", [KeyboardInterrupt, OSError, False])
def test_fuse_export_keeps_payload_until_delayed_rename_completes(tmp_path, cached, outcome):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = _fuse_target(fuse_root, cached)
    backend = fuse._delegate if cached else fuse
    pending = []

    def delayed_rename(src, dst):
        # The backing object store has accepted the copy; it becomes visible
        # only after the exporter handles the failed/cancelled response.
        pending.append((backend._to_file(dst), backend._to_file(src).read_bytes()))
        if outcome is False:
            return False
        raise outcome("copy accepted before response loss")

    error = KeyboardInterrupt if outcome is KeyboardInterrupt else RuntimeError
    with _target_object_table(conn, fuse), \
            mock.patch.object(backend, "rename", side_effect=delayed_rename):
        with pytest.raises(error):
            conn.export_to_lerobot("robot", output_table="exports")
    assert len(pending) == 1
    marker, content = pending[0]
    assert not marker.exists()
    data = marker.parent.parent / "data"
    assert pq.read_table(data).num_rows == 5
    marker.write_bytes(content)
    assert json.loads(marker.read_text())["total_frames"] == pq.read_table(data).num_rows


def test_export_to_fuse_accepts_published_info_after_false_rename(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = FuseLocalFileIO("oss://test-bucket/lerobot", str(fuse_root))
    original_rename = fuse.rename
    published = [False]

    def published_but_false(src, dst):
        result = original_rename(src, dst)
        if dst.endswith("/meta/info.json"):
            published[0] = result
            return False
        return result

    with _target_object_table(conn, fuse), \
            mock.patch.object(fuse, "rename", side_effect=published_but_false):
        prefix = conn.export_to_lerobot("robot", output_table="exports")
    assert published[0]
    dataset_id = prefix.rsplit("/", 1)[1]
    assert (fuse_root / dataset_id / "meta/info.json").exists()
    assert list((fuse_root / dataset_id / "data").glob("**/*.parquet"))


def test_failed_fuse_export_does_not_delete_another_publication(tmp_path):
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = FuseLocalFileIO("oss://test-bucket/lerobot", str(fuse_root))
    prefix = "oss://test-bucket/lerobot/dataset-a"
    stages = [tmp_path / "stage-a", tmp_path / "stage-b"]
    for stage, payload in zip(stages, (b"a", b"b")):
        (stage / "data").mkdir(parents=True)
        (stage / "meta").mkdir()
        (stage / "data/file.parquet").write_bytes(payload)
        (stage / "meta/info.json").write_bytes(payload)
    paused, resume = threading.Event(), threading.Event()
    original_upload = export_module._upload_file

    def pause_first_upload(path, uri, file_io):
        if stages[0] in path.parents:
            paused.set()
            assert resume.wait(10)
        original_upload(path, uri, file_io)

    with mock.patch.object(export_module, "_upload_file",
                           side_effect=pause_first_upload):
        with ThreadPoolExecutor(1) as pool:
            first = pool.submit(
                export_module._upload_to_object_table, stages[0], prefix, fuse)
            assert paused.wait(10)
            export_module._upload_to_object_table(stages[1], prefix, fuse)
            resume.set()
            with pytest.raises(FileExistsError):
                first.result()
    assert (fuse_root / "dataset-a/data/file.parquet").read_bytes() == b"b"
    assert (fuse_root / "dataset-a/meta/info.json").read_bytes() == b"b"


def test_fuse_info_marker_is_invisible_until_complete(tmp_path):
    fuse_root = tmp_path / "fuse"
    fuse_root.mkdir()
    fuse = FuseLocalFileIO("oss://test-bucket/lerobot", str(fuse_root))
    stage = tmp_path / "stage"
    (stage / "meta").mkdir(parents=True)
    (stage / "meta/info.json").write_text('{"complete":true}')
    prefix = "oss://test-bucket/lerobot/dataset-a"
    paused, resume = threading.Event(), threading.Event()
    original_rename = fuse.rename

    def pause_rename(src, dst):
        if dst == prefix + "/meta/info.json":
            paused.set()
            assert resume.wait(10)
        return original_rename(src, dst)

    with mock.patch.object(fuse, "rename", side_effect=pause_rename):
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(
                export_module._upload_to_object_table, stage, prefix, fuse)
            assert paused.wait(10)
            assert not (fuse_root / "dataset-a/meta/info.json").exists()
            resume.set()
            future.result()
    assert (fuse_root / "dataset-a/meta/info.json").read_text() == \
        '{"complete":true}'


def test_export_rejects_unsafe_dataset_id(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    original_read = export_module._read_arrow

    def unsafe_id(table, columns):
        rows = original_read(table, columns)
        return rows.set_column(
            rows.schema.get_field_index("id"), "id", pa.array(["../escape"]))

    with _target_object_table(conn, MemoryOss()), \
            mock.patch.object(export_module, "_read_arrow", side_effect=unsafe_id):
        with pytest.raises(ValueError, match="safe directory name"):
            conn.export_to_lerobot("robot", output_table="exports")


def test_export_rejects_non_object_table(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    with pytest.raises(ValueError, match="must name an Object Table"):
        conn.export_to_lerobot(
            "robot", output_table="robot_frames")


def test_export_v3_episode_chunks_share_schema(tmp_path):
    episodes = [{"episode_index": i, "vendor/note": None,
                 "vendor_map": None}
                for i in range(1000)]
    episodes.append(dict(episode_index=1000, **{
        "vendor/note": "later", "vendor_map": [("last", 7)]}))
    _write_v3_episodes(tmp_path, episodes, pa.schema([
        pa.field("vendor_map", pa.map_(pa.string(), pa.int64()))]))

    paths = sorted((tmp_path / "meta/episodes").glob("**/*.parquet"))
    assert len(paths) == 2
    assert all(pq.read_schema(path).field("vendor/note").type == pa.string()
               for path in paths)
    assert all(pq.read_schema(path).field("vendor_map").type ==
               pa.map_(pa.string(), pa.int64()) for path in paths)
    table = pq.read_table(tmp_path / "meta/episodes")
    assert table.num_rows == 1001
    assert table["vendor/note"].to_pylist()[-1] == "later"
    assert table["vendor_map"].to_pylist()[-1] == [("last", 7)]


@pytest.mark.parametrize("container,marker", [
    ("info", "is_depth_map"),
    ("video_info", "is_depth_map"),
    ("info", "video.is_depth_map"),
    ("video_info", "has_audio"),
])
def test_export_v2_rejects_depth_and_audio_metadata(tmp_path, container, marker):
    original = Path(source(tmp_path / "input", video=True)[7:])
    info_path = original / "meta/info.json"
    info = json.loads(info_path.read_text())
    info["features"]["camera"].setdefault(container, {})[marker] = True
    info_path.write_text(json.dumps(info))
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    with pytest.raises(ValueError, match="has depth or audio"):
        _export_to_disk(conn, "robot", tmp_path / "v2", version="v2.1")
    assert not (tmp_path / "v2").exists()


@pytest.mark.parametrize("version", ["v2.0", "v2.1"])
def test_export_v2_rejects_unmarked_audio_track(tmp_path, version):
    av = pytest.importorskip("av")
    original = Path(source(tmp_path / "input", video=True)[7:])
    video_path = original / "videos/camera/chunk-000/file-000.mp4"
    with av.open(str(video_path), mode="w") as container:
        video = container.add_stream("mpeg4", rate=10)
        video.width = video.height = 16
        video.pix_fmt = "yuv420p"
        audio = container.add_stream("aac", rate=48000)
        audio.layout = "mono"
        for index in range(5):
            frame = av.VideoFrame.from_ndarray(
                np.full((16, 16, 3), index * 3, dtype=np.uint8),
                format="rgb24")
            for packet in video.encode(frame):
                container.mux(packet)
        for _ in range(10):
            frame = av.AudioFrame.from_ndarray(
                np.zeros((1, 1024), dtype=np.float32),
                format="fltp", layout="mono")
            frame.sample_rate = 48000
            for packet in audio.encode(frame):
                container.mux(packet)
        for stream in (video, audio):
            for packet in stream.encode():
                container.mux(packet)
    with av.open(str(video_path)) as container:
        assert len(container.streams.audio) == 1
    info = json.loads((original / "meta/info.json").read_text())
    assert not info["features"]["camera"]["info"].get("has_audio")

    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original.as_uri())
    with pytest.raises(ValueError, match="audio track"):
        _export_to_disk(conn, "robot", tmp_path / version, version=version)
    assert not (tmp_path / version).exists()


def test_export_to_object_table_rejects_existing_name(tmp_path):
    original = source(tmp_path / "input")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", original)
    target = MemoryOss()
    dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
    target.objects[
        "oss://test-bucket/lerobot/" + dataset_id + "/unrelated"] = b"old"
    with _target_object_table(conn, target):
        with pytest.raises(FileExistsError):
            conn.export_to_lerobot("robot", output_table="exports")
    assert len(target.objects) == 1


def test_export_resolves_group_when_plain_table_has_same_name(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    conn.catalog.create_table(
        "default.robot",
        Schema.from_pyarrow_schema(pa.schema([("id", pa.int64())])), False)

    output = _export_to_disk(conn, "robot", tmp_path / "v3")
    assert pq.read_table(
        output / "data/chunk-000/file-000.parquet").num_rows == 5


def test_export_cleans_unpublished_upload_after_failure(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    original_upload = export_module._upload_file
    failed = False

    def interrupted_upload(path, uri, file_io):
        nonlocal failed
        original_upload(path, uri, file_io)
        if not failed:
            failed = True
            raise OSError("upload response lost")

    with _target_object_table(conn, target):
        with mock.patch.object(export_module, "_upload_file",
                               side_effect=interrupted_upload):
            with pytest.raises(RuntimeError, match="upload result is uncertain") as error:
                conn.export_to_lerobot("robot", output_table="exports")
            assert str(error.value.__cause__) == "upload response lost"
        assert not target.objects
        prefix = conn.export_to_lerobot("robot", output_table="exports")
    assert prefix + "/meta/info.json" in target.objects


def test_export_reports_delayed_data_upload_and_manual_recovery(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    pending = []
    original_output = target.new_output_stream

    def delayed_output(uri):
        if not uri.endswith(".parquet"):
            return original_output(uri)

        class Output(io.BytesIO):
            def close(self):
                if not self.closed:
                    pending.append((uri, self.getvalue()))
                    super().close()
                    raise OSError("data upload timed out")

        return Output()

    with _target_object_table(conn, target):
        with mock.patch.object(target, "new_output_stream", side_effect=delayed_output):
            with pytest.raises(RuntimeError, match="upload result is uncertain") as error:
                conn.export_to_lerobot("robot", output_table="exports")
        assert str(error.value.__cause__) == "data upload timed out"
        assert not target.objects
        assert len(pending) == 1
        uri, payload = pending.pop()
        target.objects[uri] = payload  # The timed-out request finishes after cleanup.
        dataset_id = conn.get_table("robot_datasets").scan().to_arrow()["id"][0].as_py()
        prefix = "oss://test-bucket/lerobot/" + dataset_id
        assert prefix in str(error.value)
        assert len(target.objects) == 1
        assert not target.exists(prefix + "/meta/info.json")
        with pytest.raises(FileExistsError):
            conn.export_to_lerobot("robot", output_table="exports")

        # No requests remain, and the marker is absent: discard this unpublished
        # prefix before retrying. Never remove a published Dataset this way.
        target.delete(prefix, recursive=True)
        assert conn.export_to_lerobot("robot", output_table="exports") == prefix
        assert target.exists(prefix + "/meta/info.json")
        assert any(key.startswith(prefix + "/data/") for key in target.objects)


def test_export_checks_info_after_lost_upload_response(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    original_write = target.try_to_write_atomic

    def interrupted_info(uri, content):
        original_write(uri, content)
        raise OSError("info response lost")

    with _target_object_table(conn, target):
        with mock.patch.object(target, "try_to_write_atomic",
                               side_effect=interrupted_info):
            prefix = conn.export_to_lerobot("robot", output_table="exports")
    assert prefix + "/meta/info.json" in target.objects


def test_export_keeps_payload_after_uncertain_info_write(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    pending = []

    def delayed_info(uri, content):
        pending.append((uri, content.encode("utf-8")))
        raise OSError("OSS response timed out")

    with _target_object_table(conn, target):
        with mock.patch.object(target, "try_to_write_atomic",
                               side_effect=delayed_info):
            with pytest.raises(RuntimeError, match="status is uncertain"):
                conn.export_to_lerobot("robot", output_table="exports")
    assert len(pending) == 1
    info_uri, content = pending[0]
    prefix = info_uri.rsplit("/meta/info.json", 1)[0]
    assert any(key.startswith(prefix + "/data/") for key in target.objects)
    target.objects[info_uri] = content
    assert any(key.startswith(prefix + "/data/") for key in target.objects)


def test_export_keeps_payload_after_ambiguous_false_info_write(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", source(tmp_path / "input"))
    target = MemoryOss()
    pending = []

    def delayed_rename(uri, content):
        pending.append((uri, content.encode("utf-8")))
        return False

    with _target_object_table(conn, target):
        with mock.patch.object(target, "try_to_write_atomic",
                               side_effect=delayed_rename):
            with pytest.raises(RuntimeError, match="status is uncertain"):
                conn.export_to_lerobot("robot", output_table="exports")
    assert len(pending) == 1
    info_uri, content = pending[0]
    prefix = info_uri.rsplit("/meta/info.json", 1)[0]
    assert any(key.startswith(prefix + "/data/") for key in target.objects)
    target.objects[info_uri] = content
    assert any(key.startswith(prefix + "/data/") for key in target.objects)


@pytest.mark.parametrize("exact", [True, False])
def test_frame_locator_retains_filter_for_inexact_index(exact):
    locator = _FrameLocator.__new__(_FrameLocator)
    locator._process_id = os.getpid()
    locator._table = SimpleNamespace(options=CoreOptions(Options.from_none()))
    locator._splits = []
    locator._split_ranges = []
    locator._split_range_index = SimpleNamespace(find=lambda ranges: [])
    result = SimpleNamespace(
        results=lambda: SimpleNamespace(to_range_list=lambda: []),
        is_exact=lambda: exact)
    scanner = SimpleNamespace(
        scan_with_coverage=lambda predicate: SimpleNamespace(
            result=result, contributing_field_ids=[]),
        unindexed_ranges=lambda *args, **kwargs: [])
    with mock.patch.object(locator, "_index_scanner", return_value=scanner):
        _, needs_filter = locator.locate_predicate(object())
    assert needs_filter is not exact


def test_concurrent_datasets_export_to_separate_directories(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("first", source(tmp_path / "first", value=10))
    conn.load_from_lerobot("second", source(tmp_path / "second", value=20))
    target = MemoryOss()
    ids = [conn.get_table(name + "_datasets").scan().to_arrow()["id"][0].as_py()
           for name in ("first", "second")]
    with _target_object_table(conn, target):
        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(
                conn.export_to_lerobot, name, output_table="exports")
                for name in ("first", "second")]
            results = [future.result() for future in futures]
    assert results == ["oss://test-bucket/lerobot/" + value for value in ids]
    assert len(target.writes) == len(set(target.writes))
    for prefix, expected in zip(results, (10, 20)):
        assert prefix + "/meta/info.json" in target.objects
        data = next(value for key, value in target.objects.items()
                    if key.startswith(prefix + "/data/") and key.endswith(".parquet"))
        assert pq.read_table(io.BytesIO(data))["observation.state"][0].as_py()[0] \
            == expected
