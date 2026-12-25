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

import importlib.util
import io
import json
import os
import tempfile
import time
import unittest
from collections import Counter
from contextlib import contextmanager
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from urllib.parse import urlparse

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow.fs import FileInfo, FileType
from PIL import Image

import pypaimon.multimodal as pm
from pypaimon.multimodal.lerobot.ray_loader import (
    _prepare_group, _ray_source_uri, _task_groups,
)


def _counted_prepare_group(trace_path, *args):
    from pypaimon.multimodal.lerobot import source as source_module
    from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source

    original = source_module._read_remote_parquet

    def counted(file_io, path, *read_args, **read_kwargs):
        with open(trace_path, "a") as trace:
            trace.write(path + "\n")
        return original(file_io, path, *read_args, **read_kwargs)

    source_module._read_remote_parquet = counted
    try:
        return _prepare_merged_source(*args)
    finally:
        source_module._read_remote_parquet = original


def _bucket_files(table):
    bucket = Path(urlparse(table.table_path).path).resolve() / "bucket-0"
    return sorted(path for path in bucket.rglob("*") if path.is_file())


@contextmanager
def _track_ray_tasks():
    import ray

    tasks = set()

    class TrackingRay:
        def __getattr__(self, name):
            return getattr(ray, name)

        def wait(self, pending, **kwargs):
            tasks.update(pending)
            return ray.wait(pending, **kwargs)

    with patch("pypaimon.multimodal.lerobot.ray_loader._require_ray",
               return_value=TrackingRay()):
        yield tasks


def _wait_for_worker_cleanup(test, tasks):
    import ray

    if tasks:
        # A cancelled sibling can still be closing an unprepared writer after
        # the driver has aborted all registered and acknowledged files.
        _, pending = ray.wait(list(tasks), num_returns=len(tasks), timeout=10)
        test.assertFalse(pending, "Cancelled workers did not finish cleanup")


def _counted_video_prepare_group(trace_path, *args):
    from pypaimon.execution.python.write.video_format_writer import VideoFormatWriter
    from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source

    original = VideoFormatWriter._write_video_payload

    def record(event):
        with open(trace_path, "a") as trace:
            trace.write(json.dumps(event) + "\n")

    def copied(writer, blob):
        length = original(writer, blob)
        record({"video": blob.to_descriptor().payload_descriptor.uri, "bytes": length})
        return length

    record({"episodes": args[-1]})
    with patch.object(VideoFormatWriter, "_write_video_payload", copied):
        return _prepare_merged_source(*args)


class LeRobotRayPlanningTest(unittest.TestCase):
    def test_cut_prefers_video_boundary_near_balanced_size(self):
        from pypaimon.multimodal.lerobot.ray_loader import _shared_video_files, _video_file_spans

        episodes = [
            {"length": 100, "videos/camera/chunk_index": 0,
             "videos/camera/file_index": int(index >= 19),
             "videos/wrist/chunk_index": 0, "videos/wrist/file_index": 0}
            for index in range(40)
        ]
        cameras = ("camera", "wrist")
        spans = _video_file_spans(episodes, cameras)
        groups = _task_groups({}, episodes, cameras, 2, video_spans=spans)
        self.assertEqual([list(range(19)), list(range(19, 40))], groups)
        self.assertEqual({("wrist", 0, 0)}, _shared_video_files(groups, spans))

        # Align both cameras at 19 so copying whole videos can use two tasks.
        spans[("wrist", 0, 0)] = (0, 18)
        spans[("wrist", 0, 1)] = (19, 39)
        groups = _task_groups({}, episodes, cameras, 2, video_spans=spans)
        self.assertEqual([list(range(19)), list(range(19, 40))], groups)
        self.assertFalse(_shared_video_files(groups, spans))

    def test_task_video_span_includes_single_episodes_and_gaps(self):
        from pypaimon.multimodal.lerobot.ray_loader import _task_video_intervals

        key = ("camera", 0, 0)
        episodes = [{"videos/camera/chunk_index": 0, "videos/camera/file_index": 0,
                     "videos/camera/from_timestamp": start, "videos/camera/to_timestamp": start + 1}
                    for start in (0, 4)]
        self.assertEqual({key: (4.0, 5.0, 1)}, _task_video_intervals(episodes, [1], ("camera",), {key}))
        self.assertEqual({key: (0.0, 5.0, 1)}, _task_video_intervals(episodes, [0, 1], ("camera",), {key}))

    def test_auto_uses_four_gib_target_with_or_without_videos(self):
        episodes = [{"length": 2}] * 4
        with patch("pypaimon.multimodal.lerobot.ray_loader._source_bytes", return_value=8 * 1024 ** 3):
            self.assertEqual([[0, 1], [2, 3]], _task_groups({}, episodes, (), "auto"))
            self.assertEqual([[0, 1], [2, 3]], _task_groups({}, episodes, ("camera",), "auto"))

    def test_auto_uses_bytes_when_available_and_frames_when_listing_fails(self):
        episodes = [{"length": 2}] * 4
        file_io = MagicMock()
        file_io.list_status.return_value = [FileInfo("data/frames.parquet", FileType.File, size=25)]
        source = SimpleNamespace(path="oss://bucket/dataset", file_io=file_io)
        with patch("pypaimon.multimodal.lerobot.ray_loader._AUTO_TASK_BYTES", 10):
            groups = _task_groups({}, episodes, (), "auto", source=source, data_paths=["data/frames.parquet"])
            self.assertEqual(3, len(groups))
            self.assertEqual(list(range(4)), [episode for group in groups for episode in group])
            file_io.list_status.return_value = [FileInfo("data/frames.parquet", FileType.File, size=21)]
            self.assertEqual([[0, 1], [2, 3]],
                             _task_groups({}, episodes, (), "auto", source=source, data_paths=["data/frames.parquet"]))
            file_io.list_status.side_effect = PermissionError("Listing unavailable")
            self.assertEqual([[0, 1, 2, 3]],
                             _task_groups({}, episodes, (), "auto", source=source, data_paths=["data/frames.parquet"]))
        with patch("pypaimon.multimodal.lerobot.ray_loader._AUTO_TASK_FRAMES", 4):
            self.assertEqual([[0, 1], [2, 3]], _task_groups({}, episodes, (), "auto"))

    def test_shared_files_do_not_collapse_parallelism(self):
        info = {
            "data_path": "data/{chunk_index}/{file_index}.parquet",
            "video_path": "{video_key}/{chunk_index}/{file_index}.mp4",
        }
        episodes = []
        for a, b in ((0, 0), (0, 1), (2, 1), (3, 3)):
            episodes.append({
                "data/chunk_index": 0, "data/file_index": len(episodes),
                "videos/a/chunk_index": 0, "videos/a/file_index": a,
                "videos/b/chunk_index": 0, "videos/b/file_index": b,
            })
        self.assertEqual([[0, 1], [2, 3]],
                         _task_groups(info, episodes, ("a", "b"), 2))
        for episode in episodes:
            episode["data/file_index"] = 0
        self.assertEqual([[0, 1], [2, 3]],
                         _task_groups(info, episodes, (), 2))

    def test_frame_balancing_keeps_ranges_contiguous_and_nonempty(self):
        episodes = [{"length": length} for length in (9, 1, 1, 1, 4, 4)]
        for parallelism in (1, 2, 3, 6, 10):
            groups = _task_groups({}, episodes, (), parallelism)
            self.assertEqual(min(parallelism, len(episodes)), len(groups))
            self.assertEqual(list(range(len(episodes))),
                             [index for group in groups for index in group])
            self.assertTrue(all(group for group in groups))
        groups = _task_groups({}, episodes, (), 2)
        weights = [sum(episodes[index]["length"] for index in group) for group in groups]
        self.assertLessEqual(max(weights) - min(weights), 9)
        self.assertEqual([], _task_groups({}, [], (), 4))

    def test_reject_hub_id(self):
        with self.assertRaisesRegex(ValueError, "Hub repo_id"):
            _ray_source_uri("lerobot/example")

    def test_cancel_after_prepare_aborts_worker_files(self):
        table = object()
        messages = [object()]
        dataset = MagicMock()
        dataset.close.side_effect = KeyboardInterrupt
        with patch("pypaimon.multimodal.lerobot.ray_loader._resolved_source") as resolved, \
                patch("pypaimon.multimodal.lerobot.ray_loader._RemoteLeRobotDataset",
                      return_value=dataset), \
                patch("pypaimon.multimodal.lerobot.ray_loader._prepare_dataset",
                      return_value=messages), \
                patch("pypaimon.multimodal.lerobot.ray_loader._abort_messages") as abort:
            resolved.return_value.__enter__.return_value = (object(), {})
            with self.assertRaises(KeyboardInterrupt):
                _prepare_group(table, "ignored", None, {}, None, 1, {}, (), [0])
        abort.assert_called_once_with(table, messages)
        dataset.close.assert_called_once()

    def test_validate_options_before_creating_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            conn = pm.connect(options={"warehouse": Path(directory).as_uri()})
            for options in ({"parallelism": 0}, {"parallelism": -1},
                            {"parallelism": True}, {"parallelism": 1.5},
                            {"parallelism": "2"}):
                with self.subTest(options=options):
                    with self.assertRaises(ValueError):
                        conn.load_from_lerobot("invalid", "missing", **options)
            self.assertEqual([], conn.catalog.list_databases())


@unittest.skipUnless(importlib.util.find_spec("ray"), "Ray is not installed")
class LeRobotRayImportTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import ray
        cls.owns_ray = not ray.is_initialized()
        if cls.owns_ray:
            ray.init(num_cpus=2, include_dashboard=False,
                     object_store_memory=100 * 1024 * 1024)

    @classmethod
    def tearDownClass(cls):
        if cls.owns_ray:
            import ray
            ray.shutdown()

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name).resolve()
        self.source = self.root / "source"
        self.conn = pm.connect(options={"warehouse": (self.root / "lake").as_uri()})

    def tearDown(self):
        self.directory.cleanup()

    def _source(self, video=False, data_files=1, path_backed=False, video_start_tick=0):
        root = self.source
        (root / "meta/episodes/chunk-000").mkdir(parents=True, exist_ok=True)
        (root / "data/chunk-000").mkdir(parents=True, exist_ok=True)
        features = {key: {"dtype": "int64", "shape": [1]} for key in
                    ("index", "episode_index", "frame_index", "task_index")}
        features.update({
            "timestamp": {"dtype": "float32", "shape": [1]},
            "observation.state": {"dtype": "float32", "shape": [2]},
            "camera": {"dtype": "video" if video else "image", "shape": [16, 16, 3]},
        })
        info = {
            "codebase_version": "v3.0", "fps": 10, "total_frames": 8,
            "total_episodes": 4, "total_tasks": 1, "features": features,
            "data_path": "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
            "video_path": "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4",
        }
        (root / "meta/info.json").write_text(json.dumps(info))
        pq.write_table(pa.Table.from_pandas(pd.DataFrame(
            {"task_index": [0]}, index=pd.Index(["pick"], name="task"))),
            root / "meta/tasks.parquet")
        episodes = []
        for e in range(4):
            row = {"episode_index": e, "dataset_from_index": e * 2,
                   "dataset_to_index": e * 2 + 2, "length": 2, "tasks": ["pick"],
                   "data/chunk_index": 0,
                   "data/file_index": e // (4 // data_files)}
            if video:
                row.update({"videos/camera/chunk_index": 0,
                            "videos/camera/file_index": e // 2,
                            "videos/camera/from_timestamp": (e % 2) * 0.2,
                            "videos/camera/to_timestamp": (e % 2 + 1) * 0.2})
            episodes.append(row)
        pq.write_table(pa.Table.from_pylist(episodes),
                       root / "meta/episodes/chunk-000/file-000.parquet")
        rows = pa.table({
            "index": pa.array(range(8), type=pa.int64()),
            "episode_index": pa.array([i // 2 for i in range(8)], type=pa.int64()),
            "frame_index": pa.array([i % 2 for i in range(8)], type=pa.int64()),
            "task_index": pa.array([0] * 8, type=pa.int64()),
            "timestamp": pa.array([i % 2 / 10 for i in range(8)], type=pa.float32()),
            "observation.state": pa.array([[i, -i] for i in range(8)], type=pa.list_(pa.float32(), 2)),
        })
        if video:
            import av
            for v in range(2):
                path = root / ("videos/camera/chunk-000/file-%03d.mp4" % v)
                path.parent.mkdir(parents=True, exist_ok=True)
                time_base = Fraction(1, 20000)
                with av.open(str(path), "w", options={
                        "video_track_timescale": "20000", "movie_timescale": "20000"}) as container:
                    stream = container.add_stream("mpeg4", rate=10)
                    stream.width = stream.height = 16
                    stream.pix_fmt = "yuv420p"
                    stream.codec_context.time_base = time_base
                    for i in range(4):
                        frame = av.VideoFrame.from_ndarray(
                            np.full((16, 16, 3), (v * 4 + i) * 20, dtype=np.uint8), format="rgb24")
                        frame.pts = video_start_tick + 2000 * i
                        frame.time_base = time_base
                        for packet in stream.encode(frame):
                            container.mux(packet)
                    for packet in stream.encode():
                        container.mux(packet)
        else:
            images = []
            for i in range(8):
                buffer = io.BytesIO()
                Image.new("RGB", (16, 16), (i * 20, 0, 0)).save(buffer, format="PNG")
                if path_backed:
                    path = root / ("image-%d.png" % i)
                    path.write_bytes(buffer.getvalue())
                    images.append({"bytes": None, "path": str(path.resolve())})
                else:
                    images.append({"bytes": buffer.getvalue(), "path": None})
            rows = rows.append_column("camera", pa.array(images))
        for file_index in range(data_files):
            episode_count = 4 // data_files
            pq.write_table(
                rows.slice(file_index * episode_count * 2, episode_count * 2),
                root / ("data/chunk-000/file-%03d.parquet" % file_index))
        return rows

    def test_auto_bounds_outstanding_tasks_across_sources(self):
        import ray

        sources = []
        for ordinal in range(2):
            self.source = self.root / ("source-%d" % ordinal)
            self._source()
            sources.append(self.source.as_uri())
        with patch("pypaimon.multimodal.lerobot.ray_loader._source_bytes", return_value=None), \
                patch("pypaimon.multimodal.lerobot.ray_loader._AUTO_TASK_FRAMES", 3), \
                patch.object(ray, "wait", wraps=ray.wait) as wait:
            self.conn.load_from_lerobot("auto", sources, parallelism="auto", max_parallelism=3)
        waiting = [call.args[0] for call in wait.call_args_list]
        self.assertEqual(3, max(map(len, waiting)))
        self.assertEqual(6, len({task for batch in waiting for task in batch}))
        self.conn.append_to_lerobot("auto", sources[0], parallelism="auto")
        table = self.conn.get_table("auto_frames").raw_table
        builder = table.new_read_builder()
        frames = builder.new_read().to_arrow(builder.new_scan().plan().splits())
        self.assertEqual([3] * 8, [count for _, count in sorted(Counter(frames["index"].to_pylist()).items())])
        self.assertEqual(3, len(set(frames["dataset_id"].to_pylist())))

    def test_workers_share_source_metadata_and_cache_data_files(self):
        trace_path = self.root / "reads.txt"

        def counted_prepare(*args):
            return _counted_prepare_group(str(trace_path), *args)

        with patch(
                "pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source",
                counted_prepare):
            for data_files in (1, 4):
                with self.subTest(data_files=data_files):
                    self._source(data_files=data_files)
                    if trace_path.exists():
                        trace_path.unlink()
                    self.conn.load_from_lerobot(
                        "counted_%d" % data_files, self.source,
                        parallelism=2, batch_size=1)
                    reads = Counter(
                        str(Path(urlparse(path).path).resolve().relative_to(
                            self.source.resolve()))
                        for path in trace_path.read_text().splitlines())
                    self.assertEqual(0, reads["meta/tasks.parquet"])
                    self.assertEqual(0, reads["meta/episodes/chunk-000/file-000.parquet"])
                    for file_index in range(data_files):
                        self.assertEqual(
                            2 if data_files == 1 else 1,
                            reads["data/chunk-000/file-%03d.parquet" % file_index])

    def _staggered_video_source(self, video_start_tick=0):
        import av

        self._source(video=True, video_start_tick=video_start_tick)
        info_path = self.source / "meta/info.json"
        info = json.loads(info_path.read_text())
        episode_path = self.source / "meta/episodes/chunk-000/file-000.parquet"
        episodes = pq.read_table(episode_path).to_pylist()
        for camera, file_ids in (("camera_b", [0, 1, 1, 2]),
                                 ("camera_c", [0, 0, 0, 0])):
            info["features"][camera] = dict(info["features"]["camera"])
            for file_id in sorted(set(file_ids)):
                episode_ids = [index for index, value in enumerate(file_ids) if value == file_id]
                begin, end = episode_ids[0] * 2, (episode_ids[-1] + 1) * 2
                path = self.source / ("videos/%s/chunk-000/file-%03d.mp4" % (camera, file_id))
                path.parent.mkdir(parents=True, exist_ok=True)
                with av.open(str(path), "w") as container:
                    stream = container.add_stream("mpeg4", rate=10)
                    stream.width = stream.height = 16
                    stream.pix_fmt = "yuv420p"
                    for frame_index in range(begin, end):
                        frame = av.VideoFrame.from_ndarray(
                            np.full((16, 16, 3), frame_index * 20, dtype=np.uint8), format="rgb24")
                        for packet in stream.encode(frame):
                            container.mux(packet)
                    for packet in stream.encode():
                        container.mux(packet)
                for episode_id in episode_ids:
                    episodes[episode_id].update({
                        "videos/%s/chunk_index" % camera: 0,
                        "videos/%s/file_index" % camera: file_id,
                        "videos/%s/from_timestamp" % camera: (episode_id * 2 - begin) / 10,
                        "videos/%s/to_timestamp" % camera: ((episode_id + 1) * 2 - begin) / 10,
                    })
        info_path.write_text(json.dumps(info))
        pq.write_table(pa.Table.from_pylist(episodes), episode_path)

    def _check_staggered_video_frames(self, name):
        import av
        from pypaimon.table.row.blob import Blob, VideoFrameDescriptor

        episodes = pq.read_table(
            self.source / "meta/episodes/chunk-000/file-000.parquet").to_pylist()
        expected = {}
        for path in self.source.rglob("*.mp4"):
            with av.open(str(path)) as container:
                expected[path] = [frame.to_ndarray(format="rgb24").transpose(2, 0, 1)
                                  for frame in container.decode(video=0)]
        table = self.conn.get_table(name + "_frames")
        imported = table.scan().select(
            ["index", "camera", "camera_b", "camera_c"]).to_arrow().sort_by("index").to_pylist()
        self.assertEqual(list(range(8)), [row["index"] for row in imported])
        decoded = {}
        for index in (7, 0, 3, 4, 1, 6, 2, 5):
            sample = imported[index]
            episode = episodes[index // 2]
            for camera in ("camera", "camera_b", "camera_c"):
                descriptor = VideoFrameDescriptor.deserialize(sample[camera])
                payload = descriptor.payload_descriptor
                if payload not in decoded:
                    reader = table.raw_table.file_io.uri_reader_factory.create(payload.uri)
                    data = Blob.from_descriptor(reader, payload).to_data()
                    with av.open(io.BytesIO(data)) as container:
                        decoded[payload] = [frame.to_ndarray(format="rgb24").transpose(2, 0, 1)
                                            for frame in container.decode(video=0)]
                path = self.source / ("videos/%s/chunk-000/file-%03d.mp4" % (
                    camera, episode["videos/%s/file_index" % camera]))
                ordinal = round(episode["videos/%s/from_timestamp" % camera] * 10) + index % 2
                self.assertTrue(np.array_equal(
                    decoded[payload][descriptor.frame_index], expected[path][ordinal]),
                    (index, camera))

    @unittest.skipUnless(importlib.util.find_spec("av"), "PyAV is required")
    def test_parallel_video_round_trip(self):
        self._staggered_video_source()
        self.conn.load_from_lerobot("parallel", self.source.as_uri(), batch_size=1, parallelism=2)
        self._check_staggered_video_frames("parallel")

    @unittest.skipUnless(importlib.util.find_spec("av"), "PyAV is required")
    @pytest.mark.python_write
    def test_oversized_videos_reused_across_staggered_episodes(self):
        from pypaimon.execution.python.write.video_format_writer import VideoFormatWriter

        self._staggered_video_source()
        copies = []
        original = VideoFormatWriter._write_video_payload

        def copied(writer, blob):
            copies.append(blob.to_descriptor().payload_descriptor.uri)
            return original(writer, blob)

        with patch.object(VideoFormatWriter, "_write_video_payload", copied):
            self.conn.load_from_lerobot(
                "reused", self.source.as_uri(), batch_size=1,
                options={"blob.target-file-size": "1 b"})
        # Six distinct physical videos across three staggered cameras, rather
        # than three complete payload copies for each of the four Episodes.
        self.assertEqual(6, len(copies))
        self.assertTrue(all(count == 1 for count in Counter(copies).values()))
        self._check_staggered_video_frames("reused")

    @unittest.skipUnless(importlib.util.find_spec("av"), "PyAV is required")
    @pytest.mark.python_write
    def test_shared_videos_keep_normal_buffer_size_rolling(self):
        from pypaimon.execution.python.write.writer.dedicated_format_writer import DedicatedFormatWriter

        self._staggered_video_source()
        flushes = []
        original = DedicatedFormatWriter._close_current_writers

        def flushed(writer):
            if not writer._normal_buffer.is_empty:
                flushes.append(writer._normal_buffer.num_rows)
            return original(writer)

        with patch.object(DedicatedFormatWriter, "_close_current_writers", flushed):
            self.conn.load_from_lerobot(
                "bounded", self.source.as_uri(), batch_size=1,
                options={"target-file-size": "1 b", "blob.target-file-size": "1 gb"})
        # The normal-data size limit still flushes at each Episode boundary,
        # even when all cameras reuse videos and video-size rolling is deferred.
        self.assertEqual([2, 2, 2, 2], flushes)
        self._check_staggered_video_frames("bounded")

    @unittest.skipUnless(importlib.util.find_spec("av"), "PyAV is required")
    @pytest.mark.python_write
    def test_parallel_remux_modes(self):
        self._staggered_video_source()
        for mode, clip_prefix, clip_count, whole_count in (
                (True, "paimon-remux:episode-", 12, 0), (False, "paimon-remux:task-", 4, 4)):
            with self.subTest(mode=mode):
                name = "remux_" + str(mode).lower()
                trace_path = self.root / (name + ".jsonl")

                def counted_prepare(*args):
                    return _counted_video_prepare_group(str(trace_path), *args)

                with patch(
                        "pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source", counted_prepare), patch(
                        "pypaimon.multimodal.lerobot.ray_loader._source_bytes", return_value=8 * 1024 ** 3):
                    self.conn.load_from_lerobot(
                        name, self.source.as_uri(), batch_size=1, parallelism="auto",
                        options={"write.lerobot.remux-episodes": mode, "blob.target-file-size": "1 b"})
                events = [json.loads(line) for line in trace_path.read_text().splitlines()]
                self.assertEqual([[0, 1], [2, 3]], sorted(
                    event["episodes"] for event in events if "episodes" in event))
                copies = [event["video"] for event in events if "video" in event]
                self.assertEqual(clip_count + whole_count, len(copies))
                self.assertEqual(clip_count, sum(uri.startswith(clip_prefix) for uri in copies))
                self.assertEqual(whole_count, len({uri for uri in copies if uri.startswith("file:")}))
                self._check_staggered_video_frames(name)

    @unittest.skipUnless(importlib.util.find_spec("av"), "PyAV is required")
    @pytest.mark.python_write
    def test_parallel_remux_when_first_video_pts_follows_episode_start(self):
        self._staggered_video_source(video_start_tick=1)
        trace_path = self.root / "shifted.jsonl"

        def counted_prepare(*args):
            return _counted_video_prepare_group(str(trace_path), *args)

        with patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source",
                   counted_prepare):
            self.conn.load_from_lerobot(
                "shifted", self.source.as_uri(), batch_size=1, parallelism=3)
        events = [json.loads(line) for line in trace_path.read_text().splitlines()]
        self.assertEqual([[0], [1, 2], [3]], sorted(
            event["episodes"] for event in events if "episodes" in event))
        copies = [event["video"] for event in events if "video" in event]
        self.assertEqual(7, sum(uri.startswith("paimon-remux:task-") for uri in copies))
        self.assertEqual(3, sum(uri.startswith("file:") for uri in copies))
        self._check_staggered_video_frames("shifted")

    def _import_serial(self):
        # FileIO sources use the native Parquet reader, not the LeRobot class.
        with patch("pypaimon.multimodal.lerobot.aggregate._import_lerobot_dataset", return_value=None):
            self.conn.load_from_lerobot("serial", self.source.as_uri(),
                                        batch_size=1, parallelism=1)

    def test_images_match_serial_import(self):
        self._check_image_import(False)

    def test_absolute_image_paths_match_serial_import(self):
        self._check_image_import(True)

    def test_home_string_path_matches_serial_import(self):
        with patch.dict(os.environ, {"HOME": str(self.root)}):
            self._check_image_import(True, "  ~/source  ")

    def _check_image_import(self, path_backed, source=None):
        self._source(path_backed=path_backed, data_files=4)
        self._import_serial()
        self.conn.load_from_lerobot("parallel", source or self.source, parallelism=2,
                                    batch_size=1, tag_name="imported")
        for suffix in ("_frames", "_episodes", "_datasets"):
            def read(name, tag=None):
                table = self.conn.catalog.get_table("default." + name)
                if tag:
                    table = table.copy({"scan.tag-name": tag})
                builder = table.new_read_builder()
                return builder.new_read().to_arrow(builder.new_scan().plan().splits())

            left = read("serial" + suffix)
            right = read("parallel" + suffix, "imported")
            if suffix == "_frames":
                from pypaimon.table.row.blob import Blob
                left, right = left.sort_by("index"), right.sort_by("index")
                file_io = self.conn.get_table("parallel_frames").raw_table.file_io
                for original, imported in zip(left["camera"], right["camera"]):
                    self.assertEqual(
                        Blob.from_descriptor_bytes(original.as_py(), file_io=file_io).to_data(),
                        Blob.from_descriptor_bytes(imported.as_py(), file_io=file_io).to_data())
                left, right = left.drop(["camera", "dataset_id"]), right.drop(
                    ["camera", "dataset_id"])
            else:
                left = left.sort_by(left.column_names[0])
                right = right.sort_by(right.column_names[0])
                field = "id" if suffix == "_datasets" else "dataset_id"
                left, right = left.drop([field]), right.drop([field])
            self.assertTrue(left.equals(right), suffix)
        # Parallel import publishes the same number of snapshots as serial import.
        table = self.conn.get_table("parallel_frames").raw_table
        serial = self.conn.get_table("serial_frames").raw_table
        self.assertEqual(serial.snapshot_manager().get_latest_snapshot().id,
                         table.snapshot_manager().get_latest_snapshot().id)

    @unittest.skipUnless(
        importlib.util.find_spec("av")
        and importlib.util.find_spec("torch")
        and importlib.util.find_spec("datasets"),
        "PyAV, PyTorch, and datasets are required",
    )
    def test_real_videos_are_readable_after_parallel_import(self):
        self._source(video=True)
        self.conn.load_from_lerobot("videos", self.source, parallelism=2, batch_size=1)
        self._import_serial()
        from pypaimon.multimodal.lerobot import PaimonLeRobotDataset
        first = PaimonLeRobotDataset(self.conn.get_table("videos_frames"), video_backend="pyav", return_uint8=True)
        second = PaimonLeRobotDataset(self.conn.get_table("serial_frames"), video_backend="pyav", return_uint8=True)
        try:
            for i in (7, 0, 3, 4, 1, 6, 2, 5):
                self.assertTrue(np.array_equal(first[i]["camera"], second[i]["camera"]))
        finally:
            first.close()
            second.close()

    def test_worker_failure_does_not_publish_frames_or_tags(self):
        rows = self._source(data_files=4)
        # Corruption in the last Episode is detected by its worker, after planning.
        rows = rows.set_column(rows.schema.get_field_index("frame_index"), "frame_index",
                               pa.array([0, 1, 0, 1, 0, 1, 0, 99], type=pa.int64()))
        pq.write_table(rows.slice(6, 2),
                       self.source / "data/chunk-000/file-003.parquet")
        import ray
        from pypaimon.multimodal.lerobot.ray_loader import _abort_messages
        received = self.root / "success_received"
        files_before_failure = []
        connection = self.conn

        class MarkingRay:
            def __getattr__(self, name):
                return getattr(ray, name)

            def get(self, ref, **kwargs):
                result = ray.get(ref, **kwargs)
                prepared = result[0] if isinstance(result, tuple) else result
                if prepared and hasattr(prepared[0], "new_files"):
                    table = connection.get_table("broken_frames").raw_table
                    files_before_failure.extend(_bucket_files(table))
                    received.touch()
                return result

        def prepare(*args):
            if 3 in args[-1]:
                deadline = time.monotonic() + 30
                while not received.exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Successful task result was not received.")
                    time.sleep(0.01)
            from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source
            return _prepare_merged_source(*args)

        with patch("pypaimon.multimodal.lerobot.ray_loader._require_ray",
                   return_value=MarkingRay()), \
                patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source",
                      prepare), \
                patch("pypaimon.multimodal.lerobot.ray_loader._abort_messages",
                      wraps=_abort_messages) as abort:
            with self.assertRaisesRegex(Exception, "frame_index"):
                self.conn.load_from_lerobot("broken", self.source, parallelism=2,
                                            tag_name="imported")
        self.assertTrue(files_before_failure)
        abort.assert_called_once()
        self.assertTrue(abort.call_args[0][1])
        table = self.conn.get_table("broken_frames").raw_table
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertFalse(table.tag_manager().tag_exists("imported"))
        self.assertEqual([], _bucket_files(table))
        self.assertTrue(all(not path.exists() for path in files_before_failure))

    def test_writer_close_failure_aborts_prepared_files(self):
        self._source()
        for error_type in (RuntimeError, KeyboardInterrupt):
            with self.subTest(error_type=error_type):
                table_name = "close_" + error_type.__name__.lower()
                trace = self.root / (table_name + ".json")

                def prepare(*args):
                    from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source
                    from pypaimon.write.table_write import BatchTableWrite
                    from pypaimon.execution.native.write.native_write import NativeBatchTableWrite

                    def failing_close(original):
                        def fail_close(write):
                            original(write)
                            with trace.open("a") as record:
                                record.write(json.dumps(
                                    [path.name for path in _bucket_files(args[0])]) + "\n")
                            raise error_type("injected writer close")
                        return fail_close

                    with patch.object(BatchTableWrite, 'close', failing_close(BatchTableWrite.close)), \
                            patch.object(NativeBatchTableWrite, 'close', failing_close(NativeBatchTableWrite.close)):
                        return _prepare_merged_source(*args)

                with _track_ray_tasks() as tasks, \
                        patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source", prepare):
                    with self.assertRaisesRegex(BaseException, "injected writer close"):
                        self.conn.load_from_lerobot(
                            table_name, self.source, parallelism=2)
                _wait_for_worker_cleanup(self, tasks)
                before = [name for line in trace.read_text().splitlines() for name in json.loads(line)]
                self.assertTrue(any(name.endswith(".parquet") for name in before), before)
                self.assertFalse(any(".vector." in name for name in before), before)
                self.assertTrue(any(name.endswith(".blob") for name in before), before)
                table = self.conn.get_table(table_name + "_frames").raw_table
                self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
                self.assertEqual([], _bucket_files(table))

    def test_cancel_after_preparing_before_delivering_result_aborts_files(self):
        self._source()
        prepared = self.root / "sibling_prepared.json"
        stopped = self.root / "sibling_stopped"
        from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source

        def prepare(*args):
            if args[-1][0] == 0:
                deadline = time.monotonic() + 30
                while not prepared.exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Sibling did not prepare its files")
                    time.sleep(0.01)
                raise ValueError("failure before sibling result delivery")
            result = _prepare_merged_source(*args)
            prepared.write_text(json.dumps([str(path) for path in _bucket_files(args[0])]))
            try:
                # Files are prepared, but the Ray task has not delivered its
                # result. Cancellation here must not lose their cleanup owner.
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    time.sleep(0.01)
                return result
            finally:
                stopped.touch()

        with _track_ray_tasks() as tasks, \
                patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source", prepare):
            with self.assertRaisesRegex(Exception, "failure before sibling result delivery"):
                self.conn.load_from_lerobot(
                    "undelivered", self.source, parallelism=2, tag_name="imported")
        table = self.conn.get_table("undelivered_frames").raw_table
        self.assertEqual([], _bucket_files(table))
        _wait_for_worker_cleanup(self, tasks)
        self.assertTrue(stopped.exists())
        before = json.loads(prepared.read_text())
        self.assertTrue(any(path.endswith(".parquet") for path in before), before)
        self.assertTrue(any(path.endswith(".blob") for path in before), before)
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertFalse(table.tag_manager().tag_exists("imported"))
        self.assertEqual([], _bucket_files(table))

    def test_files_prepared_after_driver_failure_are_aborted(self):
        self._source()
        started = self.root / "late_worker_started"
        release = self.root / "release_late_worker"
        prepared = self.root / "late_worker_files.json"
        from pypaimon.multimodal.lerobot.ray_loader import _prepare_merged_source

        def prepare(*args):
            if args[-1][0] == 0:
                deadline = time.monotonic() + 30
                while not started.exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Late worker did not start")
                    time.sleep(0.01)
                raise ValueError("failure before late worker prepares")
            started.touch()
            deadline = time.monotonic() + 30
            while not release.exists():
                if time.monotonic() > deadline:
                    raise TimeoutError("Late worker was not released")
                time.sleep(0.01)
            # Record actual file creation before handing ownership over.
            from pypaimon.write.table_write import BatchTableWrite
            from pypaimon.execution.native.write.native_write import NativeBatchTableWrite

            def recorded(original):
                def commit(write):
                    messages = original(write)
                    prepared.write_text(json.dumps([str(path) for path in _bucket_files(args[0])]))
                    return messages
                return commit

            with patch.object(BatchTableWrite, "prepare_commit", recorded(BatchTableWrite.prepare_commit)), \
                    patch.object(NativeBatchTableWrite, "prepare_commit",
                                 recorded(NativeBatchTableWrite.prepare_commit)):
                return _prepare_merged_source(*args)

        try:
            with _track_ray_tasks() as tasks, \
                    patch("ray.cancel"), \
                    patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source", prepare):
                # Simulate a worker that has not observed soft cancellation.
                # The driver must return without waiting for it to prepare.
                with self.assertRaisesRegex(Exception, "failure before late worker prepares"):
                    self.conn.load_from_lerobot("late", self.source, parallelism=2)
            self.assertFalse(prepared.exists())
        finally:
            release.touch()
            _wait_for_worker_cleanup(self, tasks)
        import ray
        successful = []
        for task in tasks:
            try:
                successful.append(ray.get(task))
            except ray.exceptions.RayTaskError as error:
                self.assertIn("failure before late worker prepares", str(error))
        self.assertEqual(1, len(successful))
        self.assertTrue(successful[0][0])
        files = json.loads(prepared.read_text())
        self.assertTrue(any(path.endswith(".parquet") for path in files), files)
        self.assertTrue(any(path.endswith(".blob") for path in files), files)
        table = self.conn.get_table("late_frames").raw_table
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertEqual([], _bucket_files(table))

    def test_interrupt_during_result_delivery_aborts_ready_task(self):
        import ray
        self._source()
        delivered = []

        class InterruptingRay:
            def __getattr__(self, name):
                return getattr(ray, name)

            def get(self, task, **kwargs):
                result = ray.get(task, **kwargs)
                if not delivered:
                    delivered.extend(result)
                    raise KeyboardInterrupt("interrupted result delivery")
                return result

        with patch("pypaimon.multimodal.lerobot.ray_loader._require_ray",
                   return_value=InterruptingRay()):
            with self.assertRaisesRegex(KeyboardInterrupt, "interrupted result delivery"):
                self.conn.load_from_lerobot("interrupted", self.source, parallelism=2)
        self.assertTrue(delivered)
        table = self.conn.get_table("interrupted_frames").raw_table
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertEqual([], _bucket_files(table))

    def test_source_close_interrupt_aborts_prepared_files(self):
        self._source()
        trace = self.root / "source-close.json"

        def prepare(*args):
            from contextlib import contextmanager
            from pypaimon.multimodal.lerobot import ray_loader

            original = ray_loader._resolved_source

            @contextmanager
            def interrupted_source(*source_args):
                with original(*source_args) as source:
                    yield source
                with trace.open("a") as record:
                    record.write(json.dumps(
                        [path.name for path in _bucket_files(args[0])]) + "\n")
                raise KeyboardInterrupt("interrupted source close")

            with patch.object(ray_loader, "_resolved_source", interrupted_source):
                return ray_loader._prepare_merged_source(*args)

        with _track_ray_tasks() as tasks, \
                patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source", prepare):
            with self.assertRaisesRegex(BaseException, "interrupted source close"):
                self.conn.load_from_lerobot("source_close", self.source, parallelism=2)
        _wait_for_worker_cleanup(self, tasks)
        self.assertTrue([name for line in trace.read_text().splitlines() for name in json.loads(line)])
        table = self.conn.get_table("source_close_frames").raw_table
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertEqual([], _bucket_files(table))

    def test_invalid_commit_options_fail_before_preparing(self):
        self._source()
        for parallelism in (1, 2):
            with self.subTest(parallelism=parallelism):
                name = "invalid_commit_%d" % parallelism
                with patch("pypaimon.multimodal.lerobot.aggregate._import_lerobot_dataset",
                           return_value=None), \
                        patch("pypaimon.multimodal.lerobot.loader._prepare_dataset") as prepare, \
                        patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source") as group:
                    with self.assertRaises(ValueError):
                        self.conn.load_from_lerobot(
                            name, self.source.as_uri(), parallelism=parallelism,
                            options={"commit.max-retries": "typo"})
                    prepare.assert_not_called()
                    group.assert_not_called()
                table = self.conn.get_table(name + "_frames").raw_table
                self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
                self.assertEqual([], _bucket_files(table))

    def test_worker_failure_does_not_wait_for_blocked_task(self):
        import ray
        if ray.cluster_resources().get("CPU", 0) < 2:
            self.skipTest("Two Ray CPUs are required to run both tasks")
        self._source(data_files=2)
        started = self.root / "blocked_task_started"
        triggered = self.root / "failure_triggered"
        release = self.root / "release_blocked_task"
        stopped = self.root / "blocked_task_stopped"
        refs = set()

        class TrackingRay:
            def __getattr__(self, name):
                return getattr(ray, name)

            def wait(self, tasks, **kwargs):
                refs.update(tasks)
                return ray.wait(tasks, **kwargs)

        def prepare(*args):
            if args[-1][0] == 0:
                deadline = time.monotonic() + 30
                while not started.exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Blocked worker did not start.")
                    time.sleep(0.01)
                triggered.write_text(str(time.monotonic()))
                raise ValueError("planned worker failure")
            started.touch()
            try:
                deadline = time.monotonic() + 15
                while not release.exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Blocked task was not released.")
                    time.sleep(0.05)
                return []
            finally:
                stopped.touch()

        from pypaimon.multimodal.lerobot.ray_loader import _abort_messages
        try:
            with patch("pypaimon.multimodal.lerobot.ray_loader._require_ray",
                       return_value=TrackingRay()), \
                    patch("pypaimon.multimodal.lerobot.ray_loader._prepare_merged_source",
                          prepare), \
                    patch("pypaimon.multimodal.lerobot.ray_loader._abort_messages",
                          wraps=_abort_messages) as abort:
                with self.assertRaisesRegex(Exception, "planned worker failure"):
                    self.conn.load_from_lerobot(
                        "blocked", self.source, parallelism=2)
            elapsed = time.monotonic() - float(triggered.read_text())
            abort.assert_called_once()
            self.assertEqual([], abort.call_args[0][1])
            self.assertLess(elapsed, 6)
        finally:
            release.touch()
            deadline = time.monotonic() + 5
            while not stopped.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            if not stopped.exists():
                for ref in refs:
                    ray.cancel(ref, force=True)
            if refs:
                ray.wait(list(refs), num_returns=len(refs), timeout=2)
        self.assertTrue(stopped.exists())
