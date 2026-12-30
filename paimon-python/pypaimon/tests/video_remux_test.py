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

import io
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pytest

from pypaimon.multimodal.video_remux import remux_video_interval

av = pytest.importorskip("av")


@pytest.fixture(params=[0, 2])
def video(tmp_path, request):
    path = tmp_path / "input.mp4"
    with av.open(str(path), "w") as container:
        stream = container.add_stream("libx264", rate=10)
        stream.width = 64
        stream.height = 48
        stream.pix_fmt = "yuv420p"
        stream.codec_context.gop_size = 10
        stream.codec_context.max_b_frames = request.param
        for i in range(50):
            pixels = np.full((48, 64, 3), (i * 5) % 255, dtype=np.uint8)
            frame = av.VideoFrame.from_ndarray(pixels, format="rgb24")
            frame.pts = i
            frame.time_base = Fraction(1, 10)
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    return path


@pytest.mark.parametrize("start,end", [(0, 0.4), (0.7, 2.3), (4.4, 5)])
def test_remux_preserves_requested_frames(video, start, end):
    with av.open(str(video)) as source:
        expected = {f.pts * f.time_base: f.to_ndarray(format="rgb24")
                    for f in source.decode(video=0)
                    if start <= float(f.pts * f.time_base) < end}
    payload, mapping = remux_video_interval(str(video), start, end)
    with av.open(io.BytesIO(payload)) as source:
        frames = list(source.decode(video=0))
    mapping = [(t, ordinal) for t, ordinal in mapping if start <= float(t) < end]
    assert set(t for t, unused in mapping) == set(expected)
    for timestamp, ordinal in mapping:
        np.testing.assert_array_equal(frames[ordinal].to_ndarray(format="rgb24"),
                                      expected[timestamp])


def test_remux_uses_larger_input_buffer(video, monkeypatch):
    stream = io.BytesIO(video.read_bytes())
    original_open = av.open
    input_buffers = []

    def opened(source, *args, **kwargs):
        if source is stream:
            input_buffers.append(kwargs["buffer_size"])
        return original_open(source, *args, **kwargs)

    monkeypatch.setattr(av, "open", opened)
    remux_video_interval(stream, 0, 0.4)
    assert input_buffers == [1024 * 1024]


def test_remux_omits_following_gop_when_required_packets_are_present(video):
    with av.open(str(video)) as source:
        expected = [f.to_ndarray(format="rgb24") for f in source.decode(video=0)
                    if f.pts * f.time_base < 1]
    required = [i / 10 for i in range(len(expected))]
    original, original_map = remux_video_interval(str(video), 0, 1)
    payload, mapping = remux_video_interval(
        str(video), 0, 1, required_timestamps=required)

    assert [float(pts) for pts, _ in mapping] == required
    assert len(mapping) < len(original_map)
    assert len(payload) < len(original)
    with av.open(io.BytesIO(payload)) as source:
        for actual, pixels in zip(source.decode(video=0), expected):
            np.testing.assert_array_equal(actual.to_ndarray(format="rgb24"), pixels)


def test_remux_reuses_remote_source_blocks_between_episodes(video):
    from unittest.mock import Mock

    from pypaimon.common.uri_reader import FileUriReader
    from pypaimon.multimodal.video_remux import _EpisodeVideoSources
    from pypaimon.table.row.blob import VideoFrameDescriptor

    source = video.read_bytes()
    from pypaimon.common.options import Options
    from pypaimon.execution.python.filesystem.source_file_io import SourceFileIO
    file_io = SourceFileIO(Options({}))
    file_io.new_input_stream = Mock(side_effect=lambda _: io.BytesIO(source))
    factory = Mock()
    factory.create.return_value = FileUriReader(file_io)
    sources = _EpisodeVideoSources(factory)
    uri = "oss://bucket/shared.mp4"

    for start, end in ((0.7, 2.3), (2.3, 4.4)):
        sources.next_episode()
        descriptors = sources.descriptors(uri, start, end, [start], source_length=len(source))
        descriptor = VideoFrameDescriptor.deserialize(descriptors[0].as_py())
        expected, mapping = remux_video_interval(str(video), start, end)
        with sources.new_input_stream(descriptor.uri) as clip:
            assert clip.read() == expected
        assert float(mapping[descriptor.frame_index][0]) == start

    file_io.new_input_stream.assert_called_once_with(uri)


@pytest.mark.execution_defaults
def test_remux_uses_source_storage_cache_for_remote_clips(tmp_path, monkeypatch):
    from pypaimon.execution.native.file_io import RustSourceFileIO
    from pypaimon.multimodal.lerobot.source import _SourceUriReaderFactory
    from pypaimon.multimodal.video_remux import _EpisodeVideoSources

    path = tmp_path / "source.mp4"
    path.write_bytes(b"0123456789")
    source = RustSourceFileIO({})
    # Keep a remote URI at the remux boundary and use local storage for the test.
    monkeypatch.setattr(RustSourceFileIO, "to_filesystem_path", staticmethod(lambda uri: str(path)))
    clips = _EpisodeVideoSources(_SourceUriReaderFactory(source))
    uri = "s3://source/clip.mp4"
    try:
        with clips._open_source(uri, 10) as first:
            first.seek(2)
            assert first.read(4) == b"2345"
            path.unlink()
            with clips._open_source(uri, 10) as second:
                second.seek(1)
                assert second.read(3) == b"123"
                assert first.tell() == 6
    finally:
        clips.close()
        source.close()


def test_remux_bounds_output(video):
    with pytest.raises(ValueError, match="memory limit"):
        remux_video_interval(str(video), 0, 5, max_bytes=32)


def test_remux_rejects_empty_interval(video):
    with pytest.raises(ValueError, match="Invalid video interval"):
        remux_video_interval(str(video), 2, 1)


def test_remux_accepts_episode_boundary_roundoff(video):
    payload, mapping = remux_video_interval(str(video), 0.70000000000002, 2.30000000000002)
    assert set(Fraction(i, 10) for i in range(7, 23)).issubset(t for t, unused in mapping)


@pytest.mark.parametrize("failure", ["keyframe", "missing_sample", "decode"])
def test_task_remux_copies_original_when_clip_is_unsafe(video, monkeypatch, failure):
    import pyarrow as pa
    from pypaimon.common.uri_reader import UriReaderFactory
    from pypaimon.multimodal import video_remux
    from pypaimon.multimodal.lerobot.loader import _video_frame_descriptors
    from pypaimon.table.row.blob import VideoFrameDescriptor

    def unsafe_remux(source, start, end, output, *args, **kwargs):
        output.write(b"partial")
        if failure == "missing_sample":
            return [(Fraction(0), 0)]
        if failure == "decode":
            raise av.EOFError(0, "Unexpected end of clip")
        raise ValueError("Cannot find a preceding keyframe.")

    remux = Mock(side_effect=unsafe_remux)
    monkeypatch.setattr(video_remux, "_remux_to", remux)
    key = ("camera", 0, 0)
    uri = video.as_uri()
    dataset = SimpleNamespace(
        video_source=lambda name, episode: (uri, video.stat().st_size),
        video_sample_timestamps=lambda unused: [i / 10 for i in range(4)],
    )
    episode = {
        "dataset_from_index": 0, "dataset_to_index": 4,
        "videos/camera/chunk_index": 0, "videos/camera/file_index": 0,
        "videos/camera/from_timestamp": 0.0, "videos/camera/to_timestamp": 0.4,
    }
    factory = UriReaderFactory({})
    cache = video_remux._EpisodeVideoSources(factory, {key}, {key: (0.0, 0.4, 0)})
    try:
        for frame in range(4):
            descriptors = _video_frame_descriptors(
                dataset, {"fps": 10}, episode, [(frame, frame / 10)], "camera", {},
                frame, frame + 1, cache, pa.float32())
            descriptor = VideoFrameDescriptor.deserialize(descriptors[0].as_py())
            assert descriptor.uri == uri
            assert descriptor.length == video.stat().st_size
            assert descriptor.frame_index == frame
        assert remux.call_count == 1
        assert not list(Path(cache._temporary.name).iterdir())
    finally:
        cache.close()
        factory.close()


@pytest.mark.parametrize("version", ["12.0.0", "13.1.0", "14.1.0"])
def test_remux_requires_supported_av_before_open(monkeypatch, version):
    from unittest.mock import Mock
    from pypaimon.multimodal.lerobot.loader import _prepare_dataset

    monkeypatch.setattr(av, "__version__", version)
    opened = Mock(side_effect=AssertionError("Source must not be opened"))
    monkeypatch.setattr(av, "open", opened)
    with pytest.raises(ImportError, match="PyAV 14.2"):
        remux_video_interval("unused.mp4", 0, 1)
    table = Mock()
    table.options.options.get.return_value = True
    with pytest.raises(ImportError, match="PyAV 14.2"):
        _prepare_dataset(table, Mock(), {}, None, None, 1, {}, video_fields=("camera",))
    table.new_batch_write_builder.assert_not_called()
    opened.assert_not_called()


@pytest.mark.parametrize("b_frames", [0, 2])
def test_remux_preserves_float32_episode_bounds(tmp_path, b_frames):
    import pyarrow as pa
    from pypaimon.multimodal.lerobot.loader import (
        _video_frame_ordinal, _validate_video_timestamp_range)
    from pypaimon.multimodal.video_remux import _EpisodeVideoSources
    from pypaimon.table.row.blob import VideoFrameDescriptor
    from pypaimon.common.uri_reader import UriReaderFactory

    path = tmp_path / "float32.mp4"
    with av.open(str(path), "w") as container:
        stream = container.add_stream("libx264", rate=30)
        stream.width, stream.height = 64, 48
        stream.pix_fmt = "yuv420p"
        stream.codec_context.gop_size = 12
        stream.codec_context.max_b_frames = b_frames
        for i in range(156):
            frame = av.VideoFrame.from_ndarray(
                np.full((48, 64, 3), i, dtype=np.uint8), format="rgb24")
            frame.pts, frame.time_base = i, Fraction(1, 30)
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    with av.open(str(path)) as container:
        original = list(container.decode(video=0))
    times = [float(frame.pts * frame.time_base) for frame in original]
    start, end = float(np.float32(4.8)), float(np.float32(4.9))
    _validate_video_timestamp_range(start, end, 30, 3, "camera")
    ordinals = [_video_frame_ordinal(times, float(np.float32(i / 30)), start,
                                     pa.float32(), "camera") for i in range(3)]
    assert ordinals == [144, 145, 146]
    factory = UriReaderFactory({})
    sources = _EpisodeVideoSources(factory)
    try:
        # Split calls also exercise reuse of the Episode mapping across batches.
        rows = [sources.descriptors(path.as_uri(), start, end, [times[i]])[0] for i in ordinals]
        descriptors = [VideoFrameDescriptor.deserialize(row.as_py()) for row in rows]
        payload = sources.payloads[descriptors[0].uri][:descriptors[0].length]
        with av.open(io.BytesIO(payload)) as container:
            decoded = list(container.decode(video=0))
        for ordinal, descriptor in zip(ordinals, descriptors):
            np.testing.assert_array_equal(
                decoded[descriptor.frame_index].to_ndarray(format="rgb24"),
                original[ordinal].to_ndarray(format="rgb24"))
    finally:
        factory.close()
