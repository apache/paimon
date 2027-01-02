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

"""Video clip selection, OSS signing and cleanup."""

import hashlib
import io
import struct
import threading
from datetime import timedelta
from fractions import Fraction
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import numpy as np
import pyarrow as pa
import pytest

from pypaimon.execution.python.rest.rest_token import RESTToken
from pypaimon.execution.python.rest.rest_token_file_io import RESTTokenFileIO
from pypaimon.common.options import Options
from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO, LocalMemoryCacheManager
from pypaimon.execution.python.filesystem.oss_blob_presigner import create_temporary_presigned_blob
from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO
from pypaimon.multimodal import (
    NoSuchKey, VideoClip, VideoClipError, VideoFrameDescriptor, connect,
)
from pypaimon.multimodal._video_clip_codecs import (
    _check_av1_sequence, _check_av1_start, _descriptor_body, _header_spans, check_samples,
)
from pypaimon.multimodal._video_clip_mp4 import HEADER_FLOOR, VideoCopyPlan, _box, build_plan
from pypaimon.multimodal.mp4 import _boxes, _timeline
from pypaimon.table.row.blob import BlobDescriptor
from pypaimon.execution.python.utils.file_type import FileType


def _clip_table(location, file_io):
    return SimpleNamespace(location=lambda: location, file_io=file_io)


def sample_mp4(*, vfr=False, audio=False, codec="libx264", b_frames=0, lookahead=False):
    av = pytest.importorskip("av")
    if codec not in av.codecs_available:
        pytest.skip("{} required for the test video".format(codec))
    buf = io.BytesIO()
    with av.open(buf, "w", format="mp4") as mux:
        if audio:
            if "aac" not in av.codecs_available:
                pytest.skip("AAC required for the audio track")
            # Put audio first to check that dimensions come from the video track.
            a = mux.add_stream("aac", rate=48000)
            a.layout = "mono"
        s = mux.add_stream(codec, rate=12)
        s.width = 320
        s.height = 180
        s.pix_fmt = "yuv420p"
        if codec == "mpeg4":
            s.options = {"g": "24", "bf": str(b_frames), "sc_threshold": "1000000000"}
        elif codec == "libaom-av1":
            if lookahead:
                s.options = {"g": "24", "cpu-used": "6", "lag-in-frames": "24"}
            else:
                s.options = {"g": "24", "cpu-used": "8", "usage": "realtime", "lag-in-frames": "0"}
        else:
            s.options = {"g": "24", "preset": "fast"}
        if audio:
            silence = av.AudioFrame.from_ndarray(np.zeros((1, 1024), dtype=np.float32), format="fltp", layout="mono")
            silence.sample_rate = 48000
            for packet in a.encode(silence) + a.encode():
                mux.mux(packet)
        for n in range(96):
            data = np.full((180, 320, 3), 250, dtype=np.uint8)
            if n < 48:
                data[65:115, 45:95] = [16, 26, 214]
            else:
                offset = 15 + 5 * (n - 48)
                data[65:115, offset:offset + 50] = [224, 15, 16]
            frame = av.VideoFrame.from_ndarray(data, format="rgb24")
            if vfr:
                frame.pts, frame.time_base = n + n // 2, Fraction(1, 12)
            for packet in s.encode(frame):
                mux.mux(packet)
        for packet in s.encode():
            mux.mux(packet)
    return buf.getvalue()


def frame_signatures(decoded):
    return [(hashlib.sha256(f.to_ndarray(format="rgb24")).digest(), f.pts * f.time_base) for f in decoded]


def frames(mp4):
    av = pytest.importorskip("av")
    with av.open(io.BytesIO(mp4)) as reader:
        return frame_signatures(reader.decode(video=0))


def descriptor(buf, first=48):
    return VideoFrameDescriptor("oss://test/data.video", 57, len(buf), first)


def clip_input(data, first=49, count=10):
    d = descriptor(data, first)
    streams = []

    class Source(io.BytesIO):
        def readinto(self, buffer):
            pos = self.tell()
            size = super().readinto(buffer)
            assert d.offset <= pos <= pos + size <= d.offset + d.length
            return size

    def open_stream(uri):
        assert uri == d.uri
        stream = Source(b"x" * d.offset + data + b"outside")
        streams.append(stream)
        return stream

    table = _clip_table("oss://test/", SimpleNamespace(new_input_stream=open_stream))
    return VideoClip(table, d, count), streams


@pytest.mark.parametrize("options", [
    {}, {"codec": "libx265"}, {"codec": "mpeg4"}, {"codec": "libaom-av1"},
    {"vfr": True}, {"audio": True}, {"b_frames": 3}, {"codec": "mpeg4", "b_frames": 2},
])
def test_iter_frames_uses_clip_relative_indices(options):
    data = sample_mp4(**options)
    expected = frames(data)
    # The interval crosses multiple GOPs and need not be independently copyable.
    clip, streams = clip_input(data, first=5, count=77)
    with clip:
        assert frame_signatures(clip.iter_frames()) == expected[5:82]
        order = [76, 0, 0, 7, 63, 62, 1]
        assert frame_signatures(clip.iter_frames(indices=iter(order))) == [expected[i + 5] for i in order]
        assert all(s.closed for s in streams)
        assert clip.last_plan is None


def test_iter_frames_close_and_invalid_indices():
    clip, streams = clip_input(sample_mp4())
    with clip:
        a, b = clip.iter_frames(), clip.iter_frames(indices=[2, 4])
        assert not list(clip.iter_frames(indices=[]))
        assert not streams
        next(a)
        next(b)
        a.close()
        assert streams[0].closed and not streams[1].closed
        for i, error in [(-1, IndexError), (10, IndexError), (False, TypeError), (1.5, TypeError)]:
            with pytest.raises(error):
                next(clip.iter_frames(indices=[i]))
            assert len(streams) == 2
    assert streams[1].closed
    assert list(b) == []
    with pytest.raises(ValueError, match="closed"):
        clip.iter_frames()


def test_iter_frames_rejects_corrupt_dependency():
    av = pytest.importorskip("av")
    data = bytearray(sample_mp4(codec="mpeg4"))
    with av.open(io.BytesIO(data)) as source:
        packet = next(p for i, p in enumerate(source.demux(video=0)) if i == 48)
    # Retain the VOP header but damage the reference picture before this clip.
    data[packet.pos + 14:packet.pos + packet.size] = bytes(packet.size - 14)
    clip, streams = clip_input(data, first=49, count=10)
    with clip, pytest.raises(OSError, match="Corrupt video frame"):
        next(clip.iter_frames())
    assert streams[0].closed


def test_video_store_frame_ranges_and_ranged_blobs(tmp_path, monkeypatch):
    conn = connect(options={"warehouse": str(tmp_path)})
    table = conn.create_table(
        "videos",
        schema=pa.schema([("id", pa.string()), ("content", pa.large_binary())]),
        options={"file.format": "parquet", "deletion-vectors.enabled": "true"})
    blobs = table.blobs(column="content", key_column="id")
    mp4 = sample_mp4()
    blobs.put_object("video_001", body=mp4)
    blobs.put_object("packed", body=mp4 + mp4)
    store = table.videos(column="content", key_column="id")

    # Only the second embedded MP4 belongs to this byte selection.
    selected = blobs.get_object(key="packed", range="bytes={}-".format(len(mp4)))
    with VideoClip.from_blob(table, selected) as clip:
        assert clip.first_frame.offset == selected.descriptor.offset + len(mp4)
        assert clip.first_frame.length == len(mp4)
        assert clip.plan().frames == 96
    expected = frames(mp4)
    with store.get_object(key="video_001") as video:
        assert video.plan().frames == 96
        assert frame_signatures(video.iter_frames()) == expected
    with store.get_object(key="video_001", range="frames=48-") as video:
        assert video.plan().frames == 48
        assert frame_signatures(video.iter_frames()) == expected[48:]
        assert frame_signatures(video.iter_frames(indices=[47])) == expected[-1:]
        with pytest.raises(IndexError):
            next(video.iter_frames(indices=[48]))

    live = []

    def presign(self, root, descriptor, validity, **options):
        assert validity == timedelta(minutes=30)
        assert root == video.table_root
        assert descriptor.uri == video.first_frame.uri
        assert options["content_type"] == "video/mp4"
        live.append("https://mock/video.mp4")
        return SimpleNamespace(url=live[0], close=live.clear)

    monkeypatch.setattr(type(table.raw_table.file_io), "create_temporary_presigned_blob", presign)
    with store.get_object(key="video_001", range="frames=48-71") as video:
        assert video.first_frame.frame_index == 48
        assert video.to_presigned_url(validity=timedelta(minutes=30)) == live[0]
        assert video.last_plan.frames == 24
    assert not live
    with pytest.raises(NoSuchKey):
        store.get_object(key="unknown")
    for invalid in ["bytes=0-12", "frames=40-10", "frames=0-1,4-5", "frames=-"]:
        with pytest.raises(ValueError):
            store.get_object(key="video_001", range=invalid)
    with store.get_object(key="video_001", range="frames=0-96") as invalid:
        with pytest.raises(VideoClipError, match="bad_frame_range"):
            invalid.plan()
        with pytest.raises(VideoClipError, match="bad_frame_range"):
            next(invalid.iter_frames())


def test_frame_rows_require_explicit_payload_selection(tmp_path):
    conn = connect(options={"warehouse": str(tmp_path)})
    table = conn.create_table(
        "frames", schema=pa.schema([("id", pa.int64()), ("video", pa.large_binary())]),
        options={"file.format": "parquet", "video-frame-field": "video", "blob-as-descriptor": "true"})
    path = tmp_path / "input.mp4"
    path.write_bytes(sample_mp4())
    table.add_video(str(path), [{"id": i} for i in range(96)])
    blobs = table.blobs(column="video", key_column="id")
    row = blobs.get_object(key=48)
    assert row.read() == blobs.get_object(key=48, range="bytes=0-").read() == path.read_bytes()
    with pytest.raises(VideoClipError, match="frame rows"):
        table.videos(column="video", key_column="id").get_object(key=48)
    for value in (row, row.descriptor, blobs.get_object(key=48, range="bytes=0-")):
        with pytest.raises(VideoClipError, match="frame rows"):
            VideoClip.from_blob(table, value)
        with pytest.raises(VideoClipError, match="frame rows"):
            VideoClip.from_blob(table, value, frame_count=1)
    with VideoClip.from_frames(table, [row]) as clip:
        assert clip.first_frame.frame_index == 48
        assert clip.plan().frames == 1
        assert frame_signatures(clip.iter_frames()) == frames(path.read_bytes())[48:49]
    with VideoClip.from_blob(table, row.descriptor.payload_descriptor) as clip:
        assert clip.plan().frames == 96


@pytest.mark.parametrize("error", ["variable_frame_rate", "multiple_tracks"])
def test_whole_payload_preserves_timing_and_tracks(error):
    data = sample_mp4(vfr=error == "variable_frame_rate", audio=error == "multiple_tracks")
    d = descriptor(data, first=0)
    for count in (None, 96):
        plan = build_plan(io.BytesIO(data), d, count)
        assert plan == VideoCopyPlan(b"", d.offset, len(data), 96, 320, 180)
    with pytest.raises(VideoClipError, match=error):
        build_plan(io.BytesIO(data), d, 24)
    with pytest.raises(VideoClipError, match="resize_needed"):
        build_plan(io.BytesIO(data), d, None, 640, 360)
    with pytest.raises(VideoClipError, match="bad_frame_range"):
        build_plan(io.BytesIO(data), d, 97)


@pytest.fixture(scope="module", params=["libx264", "libaom-av1", "mpeg4"])
def encoded_mp4(request):
    return sample_mp4(codec=request.param)


@pytest.mark.parametrize("first,count", [(0, 24), (24, 24), (48, 1), (48, 48), (72, 24), (0, 96)])
def test_exact_copy(encoded_mp4, first, count):
    check_exact_copy(encoded_mp4, first, count)


def check_exact_copy(data, first, count):
    source = b"x" * 57 + data + b"footer"
    d = descriptor(data, first)
    plan = build_plan(io.BytesIO(data), d, count)
    mp4 = plan.header + source[plan.offset:plan.offset + plan.length]
    if count == 96:
        assert mp4 == data and not plan.header
    else:
        assert len(plan.header) >= HEADER_FLOOR
        assert plan.offset >= 57 and plan.offset + plan.length <= 57 + len(data)
    original = frames(data)[first:first + count]
    assert frames(mp4) == [(pixel, t - original[0][1]) for pixel, t in original]


@pytest.mark.parametrize("codec", ["libaom-av1", "mpeg4"])
def test_partial_gop(codec):
    # Low-delay streams with no hidden frames can end between sync samples.
    check_exact_copy(sample_mp4(codec=codec), 48, 31)


def test_av1_lookahead_requires_safe_end():
    data = sample_mp4(codec="libaom-av1", lookahead=True)
    # The moving object in the third GOP produces hidden reference frames.
    # Playback alone would still show exactly the requested two frames.
    for first, count in [(48, 2), (24, 26)]:
        with pytest.raises(VideoClipError, match="unsafe_av1_end"):
            build_plan(io.BytesIO(data), descriptor(data, first), count)
    check_exact_copy(data, 48, 24)
    check_exact_copy(data, 48, 48)


@pytest.mark.parametrize("middle", [
    b"\x32\x01\x20\x32\x01\x30",  # hidden reference before a shown frame
    b"\x32\x01\x30\x32\x01\x20",  # another picture after the shown frame
    b"\x1a\x01\x80",  # show_existing_frame
])
def test_av1_partial_gop_checks_more_than_the_final_sample(middle):
    entry = bytes(4) + b"av01" + bytes(78) + _box(b"av1C", b"\x81\x00\x00\x00")
    key = b"\x0a\x03\x00\x00\x00\x32\x01\x10"
    inter = b"\x32\x01\x30"
    samples = [key, middle, inter, inter]
    sizes = np.array([len(sample) for sample in samples])
    offsets = np.cumsum(sizes) - sizes
    stream = io.BytesIO(b"".join(samples))
    with pytest.raises(VideoClipError, match="unsafe_av1_end"):
        check_samples(stream, entry, offsets, sizes, 0, np.array([0]), stop=3)
    # A false sync entry immediately after the cut must not bypass validation.
    with pytest.raises(VideoClipError, match="missing_av1_sequence"):
        check_samples(stream, entry, offsets, sizes, 0, np.array([0, 3]), stop=3)


def test_av1_repeated_sequence_headers():
    # Differences after the operating point prefix must not be overlooked.
    seq = b"\x0a\x30" + bytes(48)
    frame = b"\x32\x01\x10"
    sample = seq + seq + frame
    _check_av1_start(io.BytesIO(sample), 0, len(sample), sample[:64])
    conflict = seq + seq[:-1] + b"\x01" + frame
    with pytest.raises(VideoClipError, match="invalid_av1_sequence"):
        _check_av1_start(io.BytesIO(conflict), 0, len(conflict), conflict[:64])
    oversized = b"\x0a\x81\x20" + bytes(4097) + frame
    stream = io.BytesIO(oversized)
    with pytest.raises(VideoClipError, match="invalid_av1_sequence"):
        _check_av1_start(stream, 0, len(oversized), oversized[:64])
    assert stream.tell() == 0
    # The configuration record permits only one sequence header, at the start.
    for config in (seq + seq, b"\x2a\x01\x80" + seq):
        entry = bytes(4) + b"av01" + bytes(78) + _box(b"av1C", b"\x81\x00\x00\x00" + config)
        with pytest.raises(VideoClipError, match="invalid_av1_config"):
            check_samples(io.BytesIO(sample), entry, [0], [len(sample)], 0, np.array([0]))


def test_reject_non_sync_start(encoded_mp4):
    with pytest.raises(VideoClipError, match="not_keyframe"):
        build_plan(io.BytesIO(encoded_mp4), descriptor(encoded_mp4, 49), 10)


@pytest.mark.parametrize("prefix,code", [
    (b"\x32\x01\x10", "missing_av1_sequence"),
    (b"\x0a\x03\x00\x00\x00\x32\x01\x30", "not_av1_keyframe"),
    (b"\x0a\x03\x00\x00\x00\x32\x01\x00", "not_av1_keyframe"),
    (b"\x0a\x03\x00\x00\x00\x32\x01\x90", "not_av1_keyframe"),
    (b"\x0a\x01\x08\x32\x01\x10", "unsupported_av1_reduced_header"),
    (b"\x0a\x80", "invalid_av1_size"),
    (b"\x0a" + b"\x80" * 8, "invalid_av1_size"),
    (b"\x0a\x05\x00", "invalid_av1_size"),
    (b"\x0a\x03\x00\x00\x00\x36\x20\x01\x10", "unsupported_av1_layer"),
])
def test_bad_av1_start(prefix, code):
    with pytest.raises(VideoClipError, match=code):
        _check_av1_start(io.BytesIO(prefix + b"\x32\x01\x10"), 0, len(prefix))


def test_invalid_av1_config():
    data = bytearray(sample_mp4(codec="libaom-av1"))
    data[data.index(b"av1C") + 4] = 0
    with pytest.raises(VideoClipError, match="invalid_av1_config"):
        build_plan(io.BytesIO(data), descriptor(data), 24)


def test_skip_av1_metadata_without_reading_frame_payload():
    # Temporal delimiter, sequence header, metadata (128 bytes), unsized frame.
    sample = b"\x12\x00\x0a\x03\x00\x00\x00\x2a\x80\x01" + bytes(128) + b"\x30\x10" + bytes(4096)
    stream = io.BytesIO(sample)
    _check_av1_start(stream, 0, len(sample))
    assert stream.tell() < 180


@pytest.mark.parametrize("encoded", [b"\x03\x01A", b"\x03\x80\x80\x80\x01A"])
def test_es_descriptor_length(encoded):
    assert _descriptor_body(encoded + b"B", 3) == b"A"


@pytest.mark.parametrize("encoded", [
    b"\x04\x01A", b"\x03", b"\x03\x80", b"\x03\x02A", b"\x03\x80\x80\x80\x80\x00",
])
def test_invalid_es_descriptor(encoded):
    with pytest.raises(VideoClipError, match="invalid_esds"):
        _descriptor_body(encoded, 3)


def test_mp4v_start_and_configuration():
    data = sample_mp4(codec="mpeg4")
    desc = descriptor(data)
    plan = build_plan(io.BytesIO(data), desc, 24)
    start = plan.offset - desc.offset
    vop = data.index(b"\x00\x00\x01\xb6", start, start + 16)

    # A sync sample entry alone cannot prove the first VOP is independently decodable.
    for flag in (0x40, 0x80, 0xC0):
        damaged = bytearray(data)
        damaged[vop + 4] |= flag
        with pytest.raises(VideoClipError, match="not_mp4v_intra"):
            build_plan(io.BytesIO(damaged), desc, 24)

    damaged = bytearray(data)
    damaged[vop + 3] = 0xB2  # user data, not a VOP start
    with pytest.raises(VideoClipError, match="missing_mp4v_vop"):
        build_plan(io.BytesIO(damaged), desc, 24)

    # The mp4v sample entry is also used by codecs other than MPEG-4 Visual.
    es_start = data.index(b"esds") + 8
    es = _descriptor_body(memoryview(data)[es_start:], 3)
    decoder = _descriptor_body(es[3:], 4)
    damaged = bytearray(data)
    damaged[data.index(decoder, es_start)] = 0x21
    with pytest.raises(VideoClipError, match="unsupported_codec"):
        build_plan(io.BytesIO(damaged), desc, 24)

    damaged = bytearray(data)
    damaged[es_start] = 0
    with pytest.raises(VideoClipError, match="invalid_esds"):
        build_plan(io.BytesIO(damaged), desc, 24)
    # Complete payload copies need no codec-specific random access checks.
    assert not build_plan(io.BytesIO(damaged), descriptor(data, 0), None).header


def test_mp4v_first_vop_is_bounded_and_coded():
    data = sample_mp4(codec="mpeg4")
    pos = data.index(b"mp4v") - 4
    entry = data[pos:pos + int.from_bytes(data[pos:pos + 4], "big")]
    # An I-VOP can start directly, without a group header.
    vop = data.index(b"\x00\x00\x01\xb6")
    stream = io.BytesIO(data)
    check_samples(stream, entry, [vop], [len(data) - vop], 0, [])
    assert stream.tell() == vop + 32
    # The first prefix is truncated. Even though the second range starts
    # with the missing bits, checking the merged bytes as one VOP would be unsafe.
    with pytest.raises(VideoClipError, match="short_mp4v_header"):
        check_samples(stream, entry, [vop, vop + 4], [4, 32], 0, [])
    assert stream.tell() == vop + 36
    # At 12 FPS the increment is four bits. Clear the vop_coded flag.
    damaged = bytearray(data[vop:vop + 32])
    damaged[5] &= ~0x40
    with pytest.raises(VideoClipError, match="uncoded_mp4v_vop"):
        check_samples(io.BytesIO(damaged), entry, [0], [len(damaged)], 0, [])


def test_reject_reordered_mp4v():
    data = sample_mp4(codec="mpeg4", b_frames=1)
    # A one-sample selection avoids crossing a reordered boundary, so the
    # MPEG-4-specific check must still reject composition offsets.
    with pytest.raises(VideoClipError, match="unsupported_mp4v_reordering"):
        build_plan(io.BytesIO(data), descriptor(data, 0), 1)


def test_uncoded_mp4v_shifts_later_ordinals():
    av = pytest.importorskip("av")
    data = bytearray(sample_mp4(codec="mpeg4"))
    with av.open(io.BytesIO(data)) as source:
        packet = next(p for i, p in enumerate(source.demux(video=0)) if i == 49)
    vop = data.index(b"\x00\x00\x01\xb6", packet.pos, packet.pos + packet.size)
    assert data[vop + 4] >> 6 == 1  # P-VOP
    data[vop + 5] &= ~0x40  # vop_coded=0 at a 12 Hz time resolution
    for first, count in ((48, 24), (72, 12)):
        with pytest.raises(VideoClipError, match="uncoded_mp4v_vop"):
            build_plan(io.BytesIO(data), descriptor(data, first), count)
        clip, _ = clip_input(data, first, count)
        with clip, pytest.raises(ValueError, match="Decoded PTS"):
            list(clip.iter_frames())
    # A sparse read need not validate samples after the last requested frame.
    clip, _ = clip_input(data, 0, None)
    with clip:
        assert frame_signatures(clip.iter_frames(indices=[0])) == frames(data)[:1]
    # An unselected suffix does not affect existing display ordinals.
    assert build_plan(io.BytesIO(data), descriptor(data, 48), 1).frames == 1
    assert not build_plan(io.BytesIO(data), descriptor(data, 0), None).header


@pytest.mark.parametrize("idc", [0x103, 0x301])
def test_av1_operating_point_with_multiple_layers(idc):
    # The first frame has no OBU extension and is a shown base-layer key frame.
    seq = b"\x0a\x03\x00" + idc.to_bytes(2, "big")
    sample = seq + b"\x32\x01\x10"
    with pytest.raises(VideoClipError, match="unsupported_av1_layer"):
        _check_av1_start(io.BytesIO(sample), 0, len(sample))


def test_av1_later_sync_sample_with_scalability():
    av = pytest.importorskip("av")
    data = bytearray(sample_mp4(codec="libaom-av1"))
    with av.open(io.BytesIO(data)) as reader:
        sync = [p.pos for p in reader.demux(video=0) if p.is_keyframe]
    # Keep the first sequence single-layer. The next advertises temporal
    # layers 0 and 1 even though its first frame is in the base layer.
    prefix = b"\x0a\x03\x00\x01\x03\x32\x01\x10"
    data[sync[1]:sync[1] + len(prefix)] = prefix
    assert build_plan(io.BytesIO(data), descriptor(data, 0), 23).frames == 23
    # An end at the next sync point also relies on its independence.
    for count in (24, 48):
        with pytest.raises(VideoClipError, match="unsupported_av1_layer"):
            build_plan(io.BytesIO(data), descriptor(data, 0), count)


def test_av1_operating_point_after_timing_info():
    # equal_picture_interval=1, uvlc(2), decoder_model_info_present_flag=1
    prefix = "000001" + "0" * 64 + "10111" + "0" * 47 + "0"
    for count, idc in ((0, 0), (0, 0x101), (0, 0x103), (1, 0x101)):
        bits = prefix + format(count, "05b") + format(idc, "012b") + "0000"
        payload = int(bits, 2).to_bytes(len(bits) // 8, "big")
        if count or idc == 0x103:
            with pytest.raises(VideoClipError, match="unsupported_av1_layer"):
                _check_av1_sequence(payload)
        else:
            _check_av1_sequence(payload)


def test_av1_reject_composition_offsets():
    data = sample_mp4(codec="libaom-av1")
    # Swap presentation timestamps 1 and 2 without changing the frame count.
    step = int(_timeline(io.BytesIO(data), len(data))[1][0])
    entries = [(1, 0), (1, step), (1, -step), (93, 0)]
    ctts = _box(b"ctts", struct.pack(">II", 1 << 24, len(entries)),
                *(struct.pack(">Ii", n, shift) for n, shift in entries))

    def insert_ctts(boxes):
        result = []
        for tag, body in _boxes(boxes):
            if tag in (b"moov", b"trak", b"mdia", b"minf"):
                body = insert_ctts(body)
            if tag == b"stbl":
                body = bytes(body) + ctts
            result.append(_box(tag, body))
        return b"".join(result)

    changed = insert_ctts(data)
    with pytest.raises(VideoClipError, match="unsupported_av1_reordering"):
        build_plan(io.BytesIO(changed), descriptor(changed, 0), 24)
    assert not build_plan(io.BytesIO(changed), descriptor(changed, 0), None).header


def test_refuse_unsafe_copy():
    data = sample_mp4()
    with pytest.raises(VideoClipError, match="not_keyframe"):
        build_plan(io.BytesIO(data), descriptor(data, 51), 8)
    with pytest.raises(VideoClipError, match="resize_needed"):
        build_plan(io.BytesIO(data), descriptor(data), 48, 640, 360)
    with pytest.raises(VideoClipError, match="bad_frame_range"):
        build_plan(io.BytesIO(data), descriptor(data), 49)
    with pytest.raises(VideoClipError):
        build_plan(io.BytesIO(b"bad mp4"), descriptor(data), 48)
    with pytest.raises(VideoClipError, match="multiple_or_discontinuous"):
        VideoClip.from_frames(None, [descriptor(data), descriptor(data)])


@pytest.mark.parametrize("last,expected", [(0, 1), (9000, 71), (17970, 141)])
def test_dense_mp4v_prefixes(last, expected):
    sizes = np.full(last + 1, 64)
    offsets = 57 + np.arange(last + 1) * 64
    batches = list(_header_spans(range(len(sizes)), offsets, sizes, 32, 1 << 20, 8 << 20))
    assert sum(len(batch) for batch in batches) == expected
    assert sum(len(span[3]) for batch in batches for span in batch) == last + 1
    _, start, length, _ = batches[-1][-1]
    assert start + length == offsets[-1] + 32


def test_sparse_mp4v_prefixes_respect_read_limits():
    offsets = [0, 64, 144, 240, 500000]
    sizes = [64, 80, 96, 499760, 40]

    def spans(gap, block):
        batch, = _header_spans(range(len(sizes)), offsets, sizes, 32, gap, block)
        return [(start, size) for _, start, size, _ in batch]

    # Do not fetch the large gap even when it fits the general FileIO limits.
    assert spans(1 << 20, 8 << 20) == [(0, 272), (500000, 32)]
    assert spans(32, 512) == [(0, 96), (144, 32), (240, 32), (500000, 32)]
    assert spans(128, 160) == [(0, 96), (144, 128), (500000, 32)]


def test_mp4v_gap_budget_is_shared_across_batches():
    # Each 128-sample batch would fit the block on its own. The total
    # extra payload read must still fit one block for the entire prefix.
    sizes = np.tile([64, 96, 128, 256], 96)
    offsets = np.cumsum(sizes) - sizes
    block = 32 * 1024
    batches = list(_header_spans(range(len(sizes)), offsets, sizes, 32, 1 << 20, block))
    lengths = [span[2] for batch in batches for span in batch]
    assert len(batches) == 3
    assert 0 < sum(lengths) - 32 * len(sizes) <= block
    assert max(lengths) <= block


def test_equal_gaps_can_be_partially_merged():
    # Each batch can cover 122 of its 127 gaps. A threshold based on gap
    # size alone would discard all 127 because their costs are identical.
    sizes = np.full(256, 522)
    offsets = np.arange(len(sizes)) * 522
    batches = list(_header_spans(range(256), offsets, sizes, 32, 1 << 20, 120000))
    assert [len(batch) for batch in batches] == [6, 6]
    for batch in batches:
        assert sum(span[2] for span in batch) == 128 * 32 + 122 * 490
        assert sum(len(span[3]) for span in batch) == 128


@pytest.mark.parametrize("metadata,reads_per_span", [
    pytest.param(b"", 1, id="plain"),
    pytest.param(b"\x2a\x1a\x02" + bytes(24) + b"\x80", 1, id="mdcv"),
    pytest.param(b"\x2a\x80\x01\x04" + bytes(126) + b"\x80", 2, id="long-metadata"),
])
def test_av1_prefix_reads_respect_file_io_limits(metadata, reads_per_span):
    # A dense all-intra stream with one sequence header and one key frame per sample.
    entry = bytes(4) + b"av01" + bytes(78) + _box(b"av1C", b"\x81\x00\x00\x00")
    sequence = bytes.fromhex("0a0b000000043cfeccdaf90040")
    sample = sequence + metadata + b"\x32\x4f\x10" + bytes(78)
    sizes = np.full(240, len(sample))
    offsets = np.arange(len(sizes)) * len(sample)
    sync = np.arange(len(sizes))
    data = sample * len(sizes)
    caller = threading.get_ident()
    reads = []

    def read_at(pos, size):
        # A single lane must not submit calls to the thread pool.
        assert threading.get_ident() == caller
        reads.append((pos, size))
        return data[pos:pos + size]

    view = SimpleNamespace(video_read_at=read_at, video_coalesce_limits=lambda: (1024, 1 << 20, 1))
    check_samples(view, entry, offsets, sizes, 0, sync)
    # Only the final sample of each merged range can need a second read
    # when metadata pushes the frame header beyond the 64-byte prefix.
    assert len(reads) == 2 * reads_per_span
    assert all(pos + size <= next_pos for (pos, size), (next_pos, _) in zip(reads, reads[1:]))
    reads.clear()
    view.video_coalesce_limits = lambda: (0, 1 << 20, 1)
    check_samples(view, entry, offsets, sizes, 0, sync)
    assert len(reads) == len(sizes) * reads_per_span
    assert [pos for pos, _ in reads[::reads_per_span]] == list(offsets)


def test_av1_prefetch_stays_within_each_sample():
    # Truncate the key frame just before the show_frame bit. A later sample
    # in the same read starts with exactly the byte needed to complete it.
    entry = bytes(4) + b"av01" + bytes(78) + _box(b"av1C", b"\x81\x00\x00\x00")
    bad = b"\x0a\x03\x00\x00\x00\x32\x01"
    view = io.BytesIO(bad + b"\x10" + bytes(63))
    with pytest.raises(VideoClipError, match="invalid_av1_size"):
        check_samples(view, entry, [0, len(bad)], [len(bad), 64], 0, np.array([0, 1]))


@pytest.mark.parametrize("prefix_size", [60, 61, 62, 63, 64])
def test_av1_only_complete_missing_obu_fields(prefix_size):
    # A 60-byte HDR preamble followed by a frame with a two-byte LEB128 size.
    sequence = bytes.fromhex("0a0b000000043cfeccdaf90040")
    sample = sequence + b"\x2a\x2d\x04" + bytes(43) + b"\x80\x32\xea\x30\x14" + bytes(6249)
    reads = []

    def read_at(pos, size):
        reads.append((pos, size))
        return sample[pos:pos + size]

    _check_av1_start(SimpleNamespace(video_read_at=read_at), 0, len(sample), sample[:prefix_size])
    if prefix_size == 64:
        assert not reads
    elif prefix_size == 63:
        assert reads == [(63, 1)]
    else:
        assert len(reads) == 1 and reads[0][0] == prefix_size


def test_cached_clip_reads_each_cold_block_once():
    mp4 = sample_mp4(codec="mpeg4")
    d = descriptor(mp4)
    data = b"x" * d.offset + mp4 + b"footer"
    block_size = 1024
    blocks = []
    caller = threading.get_ident()

    class Positioned(io.BytesIO):
        def read_at(self, size, offset):
            # Serial cache fills avoid races on a cold block.
            assert threading.get_ident() == caller
            blocks.extend(range(offset // block_size, (offset + size - 1) // block_size + 1))
            return data[offset:offset + size]

    delegate = OssFileIO.__new__(OssFileIO)
    delegate.properties = Options({"file-io.read-coalesce.max-gap": "0 b"})
    delegate.new_input_stream = lambda uri: Positioned(data)
    delegate.get_file_size = lambda uri: len(data)
    cache = LocalMemoryCacheManager(2 * len(data), block_size)
    file_io = CachingFileIO(delegate, cache, {FileType.DATA})
    with VideoClip(_clip_table("oss://test/", file_io), d, 24) as clip:
        assert clip.plan() == build_plan(io.BytesIO(mp4), d, 24)
    assert len(blocks) == len(set(blocks)) > 2


def test_parallel_mp4v_prefix_reads():
    av = pytest.importorskip("av")
    mp4 = sample_mp4(codec="mpeg4")
    d = descriptor(mp4, 48)
    with av.open(io.BytesIO(mp4)) as reader:
        packets = [(d.offset + p.pos, min(32, p.size)) for p in reader.demux(video=0) if p.size]
    data = bytearray(b"x" * d.offset + mp4 + b"footer")
    reads = []
    readers = set()

    class Positioned(io.BytesIO):
        def read_at(self, size, offset):
            assert d.offset <= offset < offset + size <= d.offset + d.length
            readers.add(threading.get_ident())
            reads.append((offset, size))
            return bytes(data[offset:offset + size])

    file_io = OssFileIO.__new__(OssFileIO)
    file_io.properties = Options({})
    file_io.new_input_stream = lambda uri: Positioned(data)
    table = _clip_table("oss://test/", file_io)

    def prefix_reads():
        return sorted(r for r in reads if packets[0][0] <= r[0] < packets[-1][0])

    with VideoClip(table, d, 24) as clip:
        plan = clip.plan()
        assert plan.frames == 24
        end = packets[71][0] + packets[71][1]
        assert prefix_reads() == [(packets[0][0], end - packets[0][0])]
        # With zero gap only contiguous headers can share an OSS request.
        reads.clear()
        file_io.properties = Options({"file-io.read-coalesce.max-gap": "0 b"})
        assert clip.plan() == plan
        assert sum(n for _, n in prefix_reads()) == sum(n for _, n in packets[:72])
        assert readers - {threading.get_ident()}
        # A failure in a worker must reach the caller.
        data[packets[1][0] + 5] &= ~0x40
        with pytest.raises(VideoClipError, match="uncoded_mp4v_vop"):
            clip.plan()


def test_copy_only_needs_metadata():
    data = sample_mp4()
    logs = []

    class Traced(io.BytesIO):
        def read(self, n=-1):
            logs.append((self.tell(), n))
            return super().read(n)

    class IO:
        def new_input_stream(self, u):
            return Traced(b"x" * 57 + data + b"footer")

    d = descriptor(data)
    p = build_plan(io.BytesIO(data), d, 48)
    table = _clip_table("oss://test/", IO())
    with VideoClip.from_blob(table, d.payload_descriptor, start_frame=48, frame_count=48) as clip:
        assert clip.plan() == p
    with pytest.raises(ValueError, match="closed"):
        clip.plan()
    # The planner inspects only the NAL length and type from each leading NAL.
    assert all(n > 0 for pos, n in logs)
    assert sum(n for pos, n in logs if p.offset <= pos < p.offset + p.length) < 80


@pytest.mark.parametrize("endpoint,version_id", [
    ("https://oss-cn-hangzhou.aliyuncs.com", None),
    ("https://oss-cn-hangzhou-internal.aliyuncs.com", "version-1"),
    ("https://oss.example.com", "null"),
])
def test_signed_endpoint_and_cleanup(endpoint, version_id):
    pytest.importorskip("oss2")
    bucket = MagicMock(bucket_name="bucket", endpoint=endpoint)
    bucket.head_object.side_effect = [
        SimpleNamespace(content_length=1024, headers={"ETag": '"v1"'}),
        SimpleNamespace(content_length=500, content_type="video/mp4"),
    ]
    file_io = MagicMock()
    file_io._extract_oss_bucket.return_value = "bucket"
    file_io._sse_headers.return_value = {"x-oss-server-side-encryption": "AES256"}
    bucket.init_multipart_upload.return_value.upload_id = "upload-id"
    bucket.upload_part_copy.return_value.etag = "part-etag"
    bucket.complete_multipart_upload.return_value = SimpleNamespace(versionid=version_id)
    file_io._create_oss_bucket.return_value = bucket
    descriptor = BlobDescriptor("oss://bucket/table/video", 57, 500)
    bucket.sign_url.side_effect = lambda method, key, ttl, **kw: (
        endpoint.replace("https://", "https://bucket.") + "/" + key + "?signature=test")
    blob = create_temporary_presigned_blob(
        file_io, "oss://bucket/table", descriptor, timedelta(minutes=5),
        content_type="video/mp4", has_security_token=True)
    key = urlsplit(blob.url).path.lstrip("/")
    assert key.startswith("table/_tmp_bloburl_")
    assert urlsplit(blob.url).hostname == "bucket." + urlsplit(endpoint).hostname
    bucket.sign_url.assert_called_once_with("GET", key, 300, slash_safe=True)
    marker = bucket.init_multipart_upload.call_args[1]["headers"]["x-oss-meta-paimon-blob-upload-id"]
    assert marker and marker not in key
    bucket.init_multipart_upload.assert_called_once_with(key, headers={
        "Content-Type": "video/mp4", "x-oss-object-acl": "private",
        "x-oss-meta-paimon-blob-upload-id": marker,
        "x-oss-server-side-encryption": "AES256",
    })
    bucket.upload_part.assert_not_called()
    bucket.upload_part_copy.assert_called_once_with(
        "bucket", "table/video", (57, 556), key, "upload-id", 1,
        headers={"x-oss-copy-source-if-match": '"v1"'})
    assert bucket.complete_multipart_upload.call_args[1]["headers"] == {"x-oss-forbid-overwrite": "true"}
    bucket.delete_object.assert_not_called()
    blob.close()
    blob.close()
    if version_id is None:
        bucket.delete_object.assert_called_once_with(key)
    else:
        bucket.delete_object.assert_called_once_with(key, params={"versionId": version_id})


@pytest.fixture
def oss_clip(monkeypatch):
    pytest.importorskip("oss2")
    bucket = MagicMock(bucket_name="bucket")
    bucket.head_object.side_effect = [
        SimpleNamespace(content_length=1024, headers={"ETag": '"v1"'}),
        SimpleNamespace(content_length=500, content_type="video/mp4")]
    bucket.complete_multipart_upload.return_value = SimpleNamespace(versionid="created-version")
    file_io = OssFileIO.__new__(OssFileIO)
    file_io.properties = Options({})
    file_io._create_oss_bucket = MagicMock(return_value=bucket)
    table = _clip_table("oss://bucket/table", file_io)
    clip = VideoClip(table, VideoFrameDescriptor("oss://bucket/table/video", 57, 500, 0), 48)
    monkeypatch.setattr(clip, "plan", lambda **kw: VideoCopyPlan(b"", 57, 500, 48, 320, 180))
    bucket.endpoint = "https://oss-cn-hangzhou.aliyuncs.com"
    bucket.sign_url.side_effect = lambda method, key, *a, **kw: "https://bucket.oss-cn-hangzhou.aliyuncs.com/" + key
    return clip, bucket


@pytest.mark.parametrize("endpoint", [
    "oss-cn-hangzhou-internal.aliyuncs.com",
    "https://download.example.com",
])
def test_clip_endpoint_only_changes_the_signed_get(oss_clip, endpoint):
    import oss2

    clip, bucket = oss_clip
    bucket.auth = oss2.AuthV4("example", "example")
    bucket.region = "cn-hangzhou"
    with clip:
        url = urlsplit(clip.to_presigned_url(endpoint=endpoint))
        assert url.scheme == "https"
        assert url.hostname == "bucket." + endpoint.split("://")[-1]
        assert url.query
        bucket.sign_url.assert_not_called()
        bucket.upload_part_copy.assert_called_once()
        assert bucket.endpoint == "https://oss-cn-hangzhou.aliyuncs.com"
    bucket.delete_object.assert_called_once_with(
        url.path.lstrip("/"), params={"versionId": "created-version"})


def test_invalid_clip_endpoint_rejected_before_copy(oss_clip):
    clip, bucket = oss_clip
    with pytest.raises(ValueError, match="HTTPS endpoint"):
        clip.to_presigned_url(endpoint="http://download.example.com")
    bucket.init_multipart_upload.assert_not_called()


def test_cleanup_uses_uploaded_version_when_verification_fails(oss_clip):
    clip, bucket = oss_clip
    bucket.head_object.side_effect = [
        SimpleNamespace(content_length=1024, headers={"ETag": '"v1"'}), OSError("HEAD failed")]
    with pytest.raises(OSError, match="HEAD failed"):
        clip.to_presigned_url()
    key = bucket.complete_multipart_upload.call_args[0][0]
    bucket.delete_object.assert_called_once_with(key, params={"versionId": "created-version"})


@pytest.mark.parametrize("resolving", [False, True])
def test_cleanup_refreshes_expired_rest_credentials(oss_clip, monkeypatch, resolving):
    clip, original = oss_clip
    now = 1700000000
    old = RESTToken({}, (now + 2 * 3600) * 1000)
    new = RESTToken({}, (now + 4 * 3600) * 1000)
    rest = RESTTokenFileIO(None, clip.table_root)
    rest.token = old
    monkeypatch.setattr("pypaimon.execution.python.rest.rest_token_file_io.time.time", lambda: now)
    monkeypatch.setattr(rest, "_build_cache_key", lambda: "clip-test")
    monkeypatch.setattr(rest, "_get_cached_token", lambda key: new)
    refreshed = MagicMock()
    for token, delegate in [(old, clip.file_io), (new, refreshed)]:
        if resolving:
            resolver = ResolvingFileIO(Options({}))
            resolver._get_fileio = MagicMock(return_value=delegate)
            delegate = resolver
        monkeypatch.setitem(rest._FILE_IO_CACHE, (token, rest._get_file_io_scope()), delegate)
    clip.file_io = rest
    with clip:
        key = urlsplit(clip.to_presigned_url()).path.lstrip("/")
        now += 2 * 3600 + 1
    assert rest.token is new
    original.delete_object.assert_not_called()
    refreshed._create_oss_bucket.return_value.delete_object.assert_called_once_with(
        key, params={"versionId": "created-version"})


@pytest.mark.parametrize("outcome", ["committed", "unversioned", "conflict", "missing_marker", "head_error"])
def test_ambiguous_completion_only_deletes_our_upload(oss_clip, outcome):
    clip, bucket = oss_clip
    failure = TimeoutError("completion timed out")

    def complete(key, *args, **kwargs):
        headers = bucket.init_multipart_upload.call_args[1]["headers"].copy()
        if outcome == "head_error":
            bucket.head_object.side_effect = OSError("HEAD failed")
        else:
            marker = "x-oss-meta-paimon-blob-upload-id"
            if outcome == "conflict":
                headers[marker] = "other-writer"
            if outcome == "missing_marker":
                headers.pop(marker, None)
            version = None if outcome == "unversioned" else "published-version"
            bucket.head_object.side_effect = [SimpleNamespace(headers=headers, versionid=version)]
        raise failure

    bucket.complete_multipart_upload.side_effect = complete
    # The upload ID can already be gone when the completion response is lost.
    bucket.abort_multipart_upload.side_effect = OSError("NoSuchUpload")
    with pytest.raises(TimeoutError) as raised:
        clip.to_presigned_url()
    assert raised.value is failure
    key = bucket.complete_multipart_upload.call_args[0][0]
    bucket.abort_multipart_upload.assert_called_once()
    assert bucket.head_object.call_args[0][0] == key
    if outcome == "committed":
        bucket.delete_object.assert_called_once_with(key, params={"versionId": "published-version"})
    elif outcome == "unversioned":
        bucket.delete_object.assert_called_once_with(key)
    else:
        bucket.delete_object.assert_not_called()


def test_part_failure_does_not_probe_or_delete_destination(oss_clip):
    clip, bucket = oss_clip
    bucket.upload_part_copy.side_effect = TimeoutError("part failed")
    with pytest.raises(TimeoutError, match="part failed"):
        clip.to_presigned_url()
    bucket.abort_multipart_upload.assert_called_once()
    bucket.complete_multipart_upload.assert_not_called()
    bucket.head_object.assert_called_once_with("table/video")
    bucket.delete_object.assert_not_called()


def test_generic_signed_urls_and_cleanup(monkeypatch):
    live = []
    plan = VideoCopyPlan(b"header", 61, 40, 2, 320, 180)

    def presign(root, descriptor, validity, **options):
        assert validity == timedelta(minutes=15)
        assert root == "oss://test/table"
        assert descriptor.uri == "oss://test/table/f.video"
        assert (descriptor.offset, descriptor.length) == (61, 40)
        assert options == dict(header=b"header", content_type="video/mp4", staging_prefix=None, endpoint=None)
        url = "https://mock/{}.mp4".format(len(live))
        live.append(url)
        return SimpleNamespace(url=url, close=lambda: live.remove(url))

    raw = _clip_table("oss://test/table", SimpleNamespace(create_temporary_presigned_blob=presign))
    blob = BlobDescriptor("oss://test/table/f.video", 57, 500)
    with VideoClip.from_blob(raw, blob, start_frame=48, frame_count=2) as clip:
        assert clip.first_frame.frame_index == 48
        assert clip.frame_count == 2
        monkeypatch.setattr(clip, "plan", lambda **kw: plan)
        assert clip.to_presigned_url() == "https://mock/0.mp4"
        assert clip.last_plan is plan
        assert clip.to_presigned_url() == "https://mock/1.mp4"
        assert len(live) == 2
        with pytest.raises(ValueError, match="validity"):
            clip.to_presigned_url(timedelta(0))
    assert not live
    with pytest.raises(ValueError, match="table root"):
        VideoClip.from_blob(raw, BlobDescriptor("oss://test/outside/blob", 0, 5),
                            start_frame=0, frame_count=1)


def test_ordered_frame_descriptors_and_cleanup_on_error(monkeypatch):
    live = []

    def presign(root, descriptor, validity, **options):
        live.append("https://mock/video.mp4")
        return SimpleNamespace(url=live[0], close=live.clear)

    raw = _clip_table("oss://test/table", SimpleNamespace(create_temporary_presigned_blob=presign))
    rows = [VideoFrameDescriptor("oss://test/table/video", 57, 500, i).serialize() for i in (48, 49)]
    with pytest.raises(RuntimeError, match="consumer failed"):
        with VideoClip.from_frames(raw, rows) as clip:
            assert clip.first_frame.frame_index == 48
            assert clip.frame_count == 2
            monkeypatch.setattr(clip, "plan", lambda **kw: VideoCopyPlan(b"", 57, 500, 2, 320, 180))
            assert clip.to_presigned_url() == live[0]
            raise RuntimeError("consumer failed")
    assert not live


@pytest.mark.parametrize("offset,length", [(56, 1), (57, 501), (60, 0)])
def test_clip_copy_stays_inside_its_payload(monkeypatch, offset, length):
    file_io = MagicMock()
    table = _clip_table("oss://test/table", file_io)
    source = BlobDescriptor("oss://test/table/video", 57, 500)
    with VideoClip.from_blob(table, source) as clip:
        monkeypatch.setattr(clip, "plan", lambda **kw: VideoCopyPlan(b"", offset, length, 1, 320, 180))
        with pytest.raises(ValueError, match="outside the video payload"):
            clip.to_presigned_url()
        file_io.create_temporary_presigned_blob.assert_not_called()
