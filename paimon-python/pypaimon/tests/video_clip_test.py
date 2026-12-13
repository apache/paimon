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

"""Standalone and LeRobot clip copies exercise the same PyPaimon API."""

import hashlib
import io
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import numpy as np
import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
from pypaimon.filesystem import oss_video_presigner as oss_copy
from pypaimon.multimodal import VideoClip, VideoClipError, VideoFrameDescriptor, read_episode_urls
from pypaimon.multimodal._video_clip_mp4 import HEADER_FLOOR, VideoCopyPlan, build_plan
from pypaimon.schema.schema import Schema
from pypaimon.table.row.blob import BlobDescriptor


def sample_mp4():
    av = pytest.importorskip("av")
    if "libx264" not in av.codecs_available:
        pytest.skip("libx264 required for the test video")
    buf = io.BytesIO()
    with av.open(buf, "w", format="mp4") as mux:
        s = mux.add_stream("libx264", rate=12)
        s.width = 320
        s.height = 180
        s.pix_fmt = "yuv420p"
        s.options = {"g": "24", "preset": "fast"}
        for n in range(96):
            data = np.full((180, 320, 3), 250, dtype=np.uint8)
            if n < 48:
                data[65:115, 45:95] = [16, 26, 214]
            else:
                offset = 15 + 5 * (n - 48)
                data[65:115, offset:offset + 50] = [224, 15, 16]
            frame = av.VideoFrame.from_ndarray(data, format="rgb24")
            for packet in s.encode(frame):
                mux.mux(packet)
        for packet in s.encode():
            mux.mux(packet)
    return buf.getvalue()


def frames(mp4):
    av = pytest.importorskip("av")
    with av.open(io.BytesIO(mp4)) as reader:
        return [
            (hashlib.sha256(f.to_ndarray(format="rgb24")).digest(), f.pts * f.time_base)
            for f in reader.decode(video=0)
        ]


def descriptor(buf, first=48):
    return VideoFrameDescriptor("oss://test/data.video", 57, len(buf), first)


@pytest.mark.parametrize("first,count", [(0, 24), (24, 24), (48, 48), (72, 24), (0, 96)])
def test_exact_copy(first, count):
    data = sample_mp4()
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
    table = SimpleNamespace(file_io=IO(), table_path="oss://test/")
    with VideoClip.from_blob(table, d.payload_descriptor, start_frame=48, frame_count=48) as clip:
        assert clip.plan() == p
    with pytest.raises(ValueError, match="closed"):
        clip.plan()
    # The planner inspects only the NAL length and type from each leading NAL.
    assert all(n > 0 for pos, n in logs)
    assert sum(n for pos, n in logs if p.offset <= pos < p.offset + p.length) < 80


def test_oss_parts(monkeypatch):
    pytest.importorskip("oss2")
    data = sample_mp4()
    p = build_plan(io.BytesIO(data), descriptor(data), 48)
    payload = b"x" * 57 + data + b"footer"

    class Bucket:
        def __init__(self):
            self.aborted = False
            self.stored = []

        def init_multipart_upload(self, key, headers):
            assert (
                headers["Content-Type"] == "video/mp4" and headers["x-oss-object-acl"] == "private"
            )
            return SimpleNamespace(upload_id="u")

        def upload_part(self, key, upload_id, n, raw):
            assert n == 1 and upload_id == "u" and raw == p.header
            self.stored.append(raw)
            return SimpleNamespace(etag="header")

        def upload_part_copy(self, bucket, source, span, key, upload_id, n, headers):
            assert n == len(self.stored) + 1
            if headers["x-oss-copy-source-if-match"] != '"v1"':
                raise OSError("source changed")
            self.stored.append(payload[span[0]:span[1] + 1])
            return SimpleNamespace(etag=str(n))

        def complete_multipart_upload(self, key, upload_id, parts, headers):
            assert [p.part_number for p in parts] == list(range(1, len(self.stored) + 1))
            assert headers["x-oss-forbid-overwrite"] == "true"

        def abort_multipart_upload(self, key, upload_id):
            self.aborted = True

    monkeypatch.setattr(oss_copy, "PART_BYTES", 2048)
    b = Bucket()
    oss_copy._copy_parts(b, "temp.mp4", "bucket", "data.video", '"v1"', p, {})
    assert len(b.stored) > 2 and not b.aborted
    assert b"".join(b.stored) == p.header + payload[p.offset:p.offset + p.length]
    b = Bucket()
    with pytest.raises(OSError, match="source changed"):
        oss_copy._copy_parts(b, "temp.mp4", "bucket", "data.video", '"changed"', p, {})
    assert b.aborted


@pytest.mark.parametrize("internal", [False, True])
def test_signed_endpoint_and_cleanup(monkeypatch, internal):
    oss2 = pytest.importorskip("oss2")
    bucket = MagicMock(bucket_name="bucket", region="cn-hangzhou")
    bucket.head_object.side_effect = [
        SimpleNamespace(content_length=1024, headers={"ETag": '"v1"'}),
        SimpleNamespace(content_length=500, content_type="video/mp4"),
    ]
    file_io = MagicMock()
    file_io._extract_oss_bucket.return_value = "bucket"
    file_io._extract_oss_object_key.return_value = "table/video"
    file_io._create_oss_bucket.return_value = bucket
    table = SimpleNamespace(table_path="oss://bucket/table", file_io=file_io)
    d = VideoFrameDescriptor("oss://bucket/table/video", 57, 500, 0)
    clip = VideoClip(table, d, 48)
    plan = VideoCopyPlan(b"", 57, 500, 48, 320, 180)
    monkeypatch.setattr(clip, "plan", lambda **kwargs: plan)
    copy = MagicMock()
    monkeypatch.setattr(oss_copy, "_copy_parts", copy)
    suffix = "-internal" if internal else ""
    endpoint = "https://oss-cn-hangzhou{}.aliyuncs.com".format(suffix)
    signer = MagicMock(endpoint=endpoint, bucket_name="bucket")
    signer.sign_url.side_effect = lambda method, key, ttl, **kw: (
        endpoint.replace("https://", "https://bucket.") + "/" + key + "?signature=test")
    factory = MagicMock(return_value=signer)
    monkeypatch.setattr(oss2, "Bucket", factory)
    url, cleanup, _ = oss_copy.presign_video(
        file_io, clip, timedelta(minutes=5), staging_prefix=None, internal=internal,
        width=None, height=None, has_security_token=True)
    key = urlsplit(url).path.lstrip("/")
    assert key.startswith("table/_videourl_") and key.endswith(".mp4")
    assert factory.call_args[0][1] == endpoint
    signer.sign_url.assert_called_once_with("GET", key, 300, slash_safe=True)
    copy.assert_called_once_with(bucket, key, "bucket", "table/video", '"v1"', plan, file_io._sse_headers())
    bucket.delete_object.assert_not_called()
    cleanup()
    bucket.delete_object.assert_called_once_with(key)


def test_generic_signed_urls_and_cleanup():
    live = []

    def presign(clip, validity, **options):
        assert validity == timedelta(minutes=15)
        assert clip.first_frame.frame_index == 48
        assert clip.frame_count == 2
        url = "https://mock/{}.mp4".format(len(live))
        live.append(url)
        return url, lambda: live.remove(url), None

    raw = SimpleNamespace(table_path="oss://test/table", file_io=SimpleNamespace(_presign_video_clip=presign))
    blob = BlobDescriptor("oss://test/table/f.video", 57, 500)
    with VideoClip.from_blob(raw, blob, start_frame=48, frame_count=2) as clip:
        assert clip.to_presigned_url() == "https://mock/0.mp4"
        assert clip.to_presigned_url() == "https://mock/1.mp4"
        assert len(live) == 2
        with pytest.raises(ValueError, match="validity"):
            clip.to_presigned_url(timedelta(0))
    assert not live
    with pytest.raises(ValueError, match="table root"):
        VideoClip.from_blob(raw, BlobDescriptor("oss://test/outside/blob", 0, 5),
                            start_frame=0, frame_count=1)


def _write(catalog, name, rows):
    data = pa.Table.from_pylist(rows)
    catalog.create_table(name, Schema.from_pyarrow_schema(data.schema, options={"bucket": "-1"}), False)
    table = catalog.get_table(name)
    builder = table.new_batch_write_builder()
    w = builder.new_write()
    c = builder.new_commit()
    try:
        w.write_arrow(data)
        c.commit(w.prepare_commit())
    finally:
        w.close()
        c.close()
    return table


def test_episode_urls_order_selection_and_partial_cleanup(tmp_path, monkeypatch):
    catalog = CatalogFactory.create({"warehouse": tmp_path.as_uri()})
    catalog.create_database("demo", True)
    info = '{"features":{"front":{"dtype":"video"},"wrist":{"dtype":"video"}}}'
    _write(catalog, "demo.group_datasets", [
        {"name": "pair", "id": "ds", "info": info},
        {"name": "other", "id": "ds2", "info": info},
    ])
    _write(catalog, "demo.group_episodes", [
        {"dataset_id": "ds", "episode_index": 1, "length": 2},
        {"dataset_id": "ds", "episode_index": 2, "length": 3},
        {"dataset_id": "ds2", "episode_index": 1, "length": 12},
    ])
    base = tmp_path.as_uri() + "/demo.db/group_frames/"
    rows = []
    for i in [1, 0]:
        row = {"dataset_id": "ds", "frame_index": i, "episode_index": 1}
        for name in ["front", "wrist"]:
            row[name] = VideoFrameDescriptor(base + name, 57, 200, 48 + i).serialize()
        rows.append(row)
    rows.append(dict(rows[0], dataset_id="ds2"))
    rows.append(dict(rows[1], episode_index=2))
    frames_table = _write(catalog, "demo.group_frames", rows)
    cfg = {"catalog": catalog, "database": "demo", "group": "group", "dataset": "pair",
           "video_fields": ["wrist", "front"]}
    live = []
    fail = []

    def presign(self, clip, validity, **options):
        assert clip.first_frame.frame_index == 48
        assert clip.frame_count == 2
        name = clip.first_frame.uri.split("/")[-1]
        if name in fail:
            raise OSError("copy failed")
        live.append(name)
        return "https://mock/" + name, lambda: live.remove(name), None

    monkeypatch.setattr(type(frames_table.file_io), "_presign_video_clip", presign)
    with read_episode_urls(cfg, episode_index=1) as urls:
        assert list(urls) == live == ["wrist", "front"]
        assert urls["wrist"] == "https://mock/wrist"
    assert not live
    with pytest.raises(RuntimeError, match="consumer failed"):
        with read_episode_urls(cfg, episode_index=1):
            raise RuntimeError("consumer failed")
    assert not live
    fail.append("front")
    with pytest.raises(OSError, match="copy failed"):
        with read_episode_urls(cfg, 1):
            pytest.fail("partial views")
    assert not live
    with pytest.raises(VideoClipError, match="incomplete"):
        with read_episode_urls(cfg, 2):
            pytest.fail("partial episode")
    with pytest.raises(ValueError, match="video feature"):
        with read_episode_urls(dict(cfg, video_fields=["missing"]), 1):
            pytest.fail("unknown field")
