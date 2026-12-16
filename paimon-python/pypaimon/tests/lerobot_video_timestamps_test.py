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
import struct
from fractions import Fraction
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pytest

from pypaimon.multimodal.lerobot.loader import _video_sample_timestamps


class _ObservedSource(io.BytesIO):
    def __init__(self, payload):
        super().__init__(payload)
        self.reads = []

    def read(self, size=-1):
        start = self.tell()
        data = super().read(size)
        self.reads.append((start, len(data)))
        return data


def _dataset(source):
    reader = SimpleNamespace(new_input_stream=lambda uri: source)
    return SimpleNamespace(video_uri_reader_factory=SimpleNamespace(create=lambda uri: reader))


def _packet_timestamps(payload):
    import av
    with av.open(io.BytesIO(payload)) as container:
        stream = container.streams.video[0]
        return sorted(float(packet.pts * (packet.time_base or stream.time_base))
                      for packet in container.demux(stream)
                      if packet.pts is not None and not packet.is_discard)


@pytest.fixture
def video(request, tmp_path):
    av = pytest.importorskip("av")
    path = tmp_path / "source.video"
    options = {}
    if request.param == "front":
        options["movflags"] = "+faststart"
    elif request.param == "fragmented":
        options["movflags"] = "frag_keyframe+empty_moov+default_base_moof"
    fmt = "matroska" if request.param == "matroska" else "mp4"
    with av.open(str(path), "w", format=fmt, options=options) as container:
        stream = container.add_stream("libx264", rate=30)
        stream.width, stream.height = 64, 48
        stream.pix_fmt = "yuv420p"
        stream.codec_context.gop_size = 12
        stream.codec_context.max_b_frames = 2
        pts = 0
        for i in range(60):
            pixels = np.random.RandomState(i).randint(0, 256, (48, 64, 3), dtype=np.uint8)
            frame = av.VideoFrame.from_ndarray(pixels, format="rgb24")
            frame.pts, frame.time_base = pts, Fraction(1, 30)
            pts += 1 + (i % 3 == 0) if request.param == "vfr" else 1
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    return request.param, path.read_bytes()


@pytest.mark.parametrize("video", ["cfr", "vfr", "front", "fragmented", "matroska"], indirect=True)
def test_remote_timestamps_match_packet_scan(video):
    kind, payload = video
    expected = _packet_timestamps(payload)
    source = _ObservedSource(payload)
    actual = _video_sample_timestamps(_dataset(source), "oss://bucket/source.video")
    assert list(actual) == expected
    assert len(actual) == 60
    assert source.closed


@pytest.mark.parametrize("video", ["cfr", "vfr", "front"], indirect=True)
def test_ordinary_mp4_skips_media_payload(video):
    kind, payload = video
    source = _ObservedSource(payload)
    with patch("av.open", side_effect=AssertionError("Unexpected packet scan")):
        actual = _video_sample_timestamps(_dataset(source), "oss://bucket/source.mp4")
    assert len(actual) == 60
    offset = 0
    media = []
    while offset < len(payload):
        size, box = struct.unpack_from(">I4s", payload, offset)
        if box == b"mdat":
            media.append((offset + 8, offset + size))
        offset += size
    assert media
    assert all(end <= offset or begin >= offset + size
               for begin, end in media for offset, size in source.reads)
    assert sum(size for unused, size in source.reads) < len(payload) // 10


@pytest.mark.parametrize("video", ["fragmented", "matroska"], indirect=True)
def test_unsupported_containers_use_buffered_packet_scan(video):
    kind, payload = video
    import av
    source = _ObservedSource(payload)
    with patch("av.open", wraps=av.open) as opened:
        actual = _video_sample_timestamps(_dataset(source), "oss://bucket/source.video")
    assert list(actual) == _packet_timestamps(payload)
    opened.assert_called_once_with(source, buffer_size=1024 * 1024)
    assert source.closed


@pytest.mark.parametrize("video", ["front"], indirect=True)
def test_nonseekable_mp4_uses_packet_scan_from_start(video):
    class SequentialSource(io.RawIOBase):
        def __init__(self, payload):
            self.payload = io.BytesIO(payload)

        def readable(self):
            return True

        def read(self, size=-1):
            return self.payload.read(size)

    _, payload = video
    source = SequentialSource(payload)
    actual = _video_sample_timestamps(_dataset(source), "oss://bucket/source.mp4")
    assert list(actual) == _packet_timestamps(payload)
    assert source.closed


@pytest.mark.parametrize("video", ["cfr", "fragmented"], indirect=True)
def test_pyarrow_input_file(video, tmp_path):
    import pyarrow.fs as fs
    kind, payload = video
    path = tmp_path / "remote-input.video"
    path.write_bytes(payload)
    source = fs.LocalFileSystem().open_input_file(str(path))
    actual = _video_sample_timestamps(_dataset(source), "oss://bucket/source.video")
    assert list(actual) == _packet_timestamps(payload)
    assert source.closed


def test_source_closed_when_packet_scan_fails():
    av = pytest.importorskip("av")
    source = _ObservedSource(b"invalid video")
    with pytest.raises(av.error.InvalidDataError):
        _video_sample_timestamps(_dataset(source), "oss://bucket/source.mp4")
    assert source.closed


def test_dataset_timestamp_resolver_keeps_precedence():
    dataset = SimpleNamespace(video_sample_timestamps=lambda uri: [0.2, 0.0, 0.1])
    assert list(_video_sample_timestamps(dataset, "oss://bucket/source.mp4")) == [0.0, 0.1, 0.2]
