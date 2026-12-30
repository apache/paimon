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

"""Table-bound descriptor I/O must stay in Rust across batch and streaming reads."""

import io
import wave
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

import pypaimon.multimodal as pm
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.multimodal.blob_read import fetch_blob_bodies
from pypaimon.table.row.blob import BlobDescriptor, BlobDescriptorSerde, VideoFrameDescriptor


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(), reason="Requires the Rust backend")]


@pytest.fixture
def images(tmp_path):
    connection = pm.connect(options={"warehouse": str(tmp_path), "native.enabled": True})
    return connection.create_table(
        "images", schema=pa.schema([("key", pa.string()), ("payload", pa.large_binary())]),
        data=[{"key": "one", "payload": b"first"}, {"key": "two", "payload": b"second"}],
        options={"file.format": "parquet"})


@pytest.mark.parametrize("stream", [False, True])
def test_scan_fetches_blobs_through_native_table(images, stream):
    with patch.object(type(images.raw_table.file_io), "_read_blob_batch",
                      side_effect=AssertionError("Resolved the payload twice")), \
            patch.object(type(images.raw_table.file_io), "read_ranges_coalesced",
                         side_effect=AssertionError("Python range read")), \
            patch.object(BlobDescriptorSerde, "deserialize",
                         side_effect=AssertionError("Python descriptor decoding")):
        query = images.scan()
        batches = query.stream_blobs(parallelism=2) if stream else [query.read_blobs(parallelism=2)]
        rows = {key: body for data, bodies in batches
                for key, body in zip(data["key"].to_pylist(), bodies["payload"])}
    assert rows == {"one": b"first", "two": b"second"}


def test_scans_preserve_captured_plan(images):
    with patch("pypaimon.execution.native.read.split_adapter.from_native_split",
               side_effect=AssertionError("materialized Python splits")):
        assert images.scan().to_arrow().num_rows == 2
        assert images.scan().read_blobs()[1]["payload"] == [b"first", b"second"]


def test_torch_index_uses_captured_plan(images):
    pytest.importorskip("torch")
    with patch("pypaimon.execution.native.read.split_adapter.from_native_split",
               side_effect=AssertionError("materialized Python splits")):
        dataset = images.scan().to_torch(streaming=False)
        assert len(dataset) == 2
        assert dataset[1]["key"] == "two"


@pytest.mark.parametrize("batch_format", ["row", "pyarrow"])
def test_streaming_torch_keeps_plan_across_workers(images, batch_format):
    pytest.importorskip("torch")
    with patch("pypaimon.execution.native.read.split_adapter.from_native_split",
               side_effect=AssertionError("materialized Python splits")):
        builder = images.raw_table.new_read_builder().with_projection(["key"])
        dataset = builder.new_read().to_torch(builder.new_scan().plan(), streaming=True,
                                              batch_format=batch_format, sharding_rank=0, sharding_world_size=2)
        samples = list(dataset)
        if batch_format == "row":
            assert [row["key"] for row in samples] == ["one", "two"]
        else:
            assert pa.Table.from_batches(samples)["key"].to_pylist() == ["one", "two"]


def test_iterator_blob_refs_share_one_batch(images):
    table = images.raw_table.copy({"blob-as-descriptor": "true"})
    builder = table.new_read_builder().with_projection(["payload"])
    rows = builder.new_read().to_iterator(builder.new_scan().plan().splits())
    refs = [row.get_blob(0) for row in rows]
    source = table.file_io
    with patch.object(source, "_read_blob_batch", wraps=source._read_blob_batch) as batch, \
            patch.object(source, "_open_blob", side_effect=AssertionError("single BLOB open")):
        assert source.read_blobs_concurrent(refs, 2) == [b"first", b"second"]
    batch.assert_called_once()


def test_explicit_plan_changes_are_visible(images):
    builder = images.raw_table.new_read_builder()
    plan = builder.new_scan().plan()
    plan.splits().clear()
    assert builder.new_read().to_arrow(plan).num_rows == 0


def test_mixed_blob_positions_and_duplicate_descriptors(images, tmp_path):
    path = tmp_path / "data.bin"
    path.write_bytes(b"abcdef")
    left = BlobDescriptor(path.as_uri(), 1, 2).serialize()
    right = BlobDescriptor(path.as_uri(), 4, -1).serialize()
    cells = {"a": [right, None, b""], "b": [None, [], [left, None, b"raw"]],
             "c": [[("k", left), ("k", right)], None, []]}
    with patch.object(BlobDescriptorSerde, "deserialize", side_effect=AssertionError("Python decoding")):
        result = fetch_blob_bodies(images.raw_table.file_io, cells, ["a", "b", "c"], 2, ["c"], ["b"])
    assert result == {"a": [b"ef", None, b""], "b": [None, [], [b"bc", None, b"raw"]],
                      "c": [[("k", b"bc"), ("k", b"ef")], None, []]}


def test_arrow_batch_reads_visible_leaves_once(images, tmp_path):
    path = tmp_path / "payloads"
    path.write_bytes(b"012345")
    first = BlobDescriptor(path.as_uri(), 2, 2).serialize()
    last = VideoFrameDescriptor(path.as_uri(), 4, 2, 0).serialize()
    bad = first[:-1]
    arrays = pa.LargeListArray.from_arrays(
        [0, 1, 2, 5, 5], pa.array([bad, bad, first, None, b"inline"]), mask=pa.array([False, True, False, False]))
    maps = pa.array([[("x", bad)], [], [("k", last), ("k", first)], None], type=pa.map_(pa.string(), pa.binary()))
    batch = pa.table({"a": arrays, "b": maps, "c": [bad, None, b"", first]}).slice(1)
    source = images.raw_table.file_io
    with patch.object(source._blob_codec(), "blob_locations", side_effect=AssertionError("intermediate locations")), \
            patch.object(BlobDescriptorSerde, "is_descriptor", side_effect=AssertionError("row check")), \
            patch.object(BlobDescriptorSerde, "deserialize", side_effect=AssertionError("row decode")), \
            patch.object(source, "_read_blob_batch", wraps=source._read_blob_batch) as read:
        bodies = fetch_blob_bodies(source, batch, ["a", "b", "c"], 2, ["b"], ["a"])
    read.assert_called_once()
    assert bodies == {"a": [None, [b"23", None, b"inline"], []],
                      "b": [[], [("k", b"45"), ("k", b"23")], None],
                      "c": [None, b"", b"23"]}


@pytest.mark.parametrize("prefetch_bytes", [2, 32])
def test_affinity_reuses_locations_between_prefetch_and_reads(images, tmp_path, prefetch_bytes):
    from pypaimon.ray.ray_paimon import _append_blob_affinity_keys, _map_blob_affinity_block

    path = tmp_path / "frames"
    path.write_bytes(b"abcd")
    left = BlobDescriptor(path.as_uri(), 0, 2).serialize()
    right = BlobDescriptor(path.as_uri(), 2, 2).serialize()
    batch = pa.table({"a": pa.chunked_array([[left], [None, b""]]), "b": [right, left, b"raw"]})
    source = images.raw_table.file_io
    codec = source._blob_codec()
    with patch.object(BlobDescriptorSerde, "deserialize", side_effect=AssertionError("row decode")):
        keyed = _append_blob_affinity_keys(batch, ["a", "b"], "key", "offset", source._blob_codec)
        assert keyed["offset"].to_pylist() == [0, 0, -1]
        assert keyed["key"][0] == keyed["key"][1]
        with patch.object(codec, "blob_locations", wraps=codec.blob_locations) as decode:
            outputs = list(_map_blob_affinity_block(
                keyed, source, ["a", "b"], ["a", "b"], 2, lambda scalar, values: values, {},
                fn_batch_size=1, prefetch_bytes=prefetch_bytes, affinity_cols=["key", "offset"]))
            assert decode.call_count == 2
    assert outputs == [{"a": [b"ab"], "b": [b"cd"]}, {"a": [None], "b": [b"ab"]}, {"a": [b""], "b": [b"raw"]}]


def test_blob_column_order_and_duplicates(images):
    first = BlobDescriptor("memory:/first", 0, 1).serialize()
    second = BlobDescriptor("memory:/second", 0, 1).serialize()
    pairs = [[("k", first), ("k", second)], None]
    maps = pa.array(pairs, type=pa.map_(pa.string(), pa.binary()))
    cells = {"a": [first, None], "b": [[second, b"raw"], []], "c": pairs, "d": maps}
    expected = [[("k", b"A"), ("k", b"B")], None]
    with patch.object(images.raw_table.file_io, "_io") as handle:
        handle.read_blobs.return_value = [b"A", None, [b"B", b"raw"], [], [b"A", b"B"], None, *expected]
        values = fetch_blob_bodies(images.raw_table.file_io, cells, list(cells), 2, ["c", "d"], ["b"])
        handle.read_blobs.assert_called_once()
        arrays = handle.read_blobs.call_args.args[0]
        assert handle.read_blobs.call_args.kwargs == {"parallelism": 2}
        assert [array.to_pylist() for array in arrays] == [cells["a"], cells["b"], [[first, second], None], pairs]
        assert arrays[3] is maps
    assert values == {"a": [b"A", None], "b": [[b"B", b"raw"], []], "c": expected, "d": expected}


def test_blob_column_failure_is_not_retried(images):
    descriptor = BlobDescriptor("memory:/file", 0, 1).serialize()
    source = images.raw_table
    native = Mock()
    native.read_blobs.side_effect = OSError("failed batch")
    cells = {"x": [descriptor, None, descriptor]}
    with patch.object(source.file_io, "_io", native), patch.object(
            source.file_io, "read_ranges_coalesced", side_effect=AssertionError("Python retry")):
        with pytest.raises(OSError, match="failed batch"):
            fetch_blob_bodies(source.file_io, cells, ["x"], 3)
    native.read_blobs.assert_called_once()
    assert native.read_blobs.call_args.kwargs == {"parallelism": 3}
    column, = native.read_blobs.call_args.args[0]
    assert column.to_pylist() == cells["x"]


def test_standalone_file_io_reads_blobs_in_order(images, tmp_path):
    path = tmp_path / "ranges.bin"
    path.write_bytes(b"abcdef")
    descriptor = BlobDescriptor(path.as_uri(), 1, 3).serialize()
    file_io = images.raw_table.file_io
    with patch.object(file_io, "new_input_stream", side_effect=AssertionError("Python scheduling")):
        assert fetch_blob_bodies(file_io, {"a": [descriptor, None, descriptor]}, ["a"], 2) == {
            "a": [b"bcd", None, b"bcd"]}


def test_range_views_share_only_dense_spans(images, tmp_path):
    path = tmp_path / "ranges.bin"
    path.write_bytes(b"abcdef")
    io = images.raw_table.file_io
    ranges = [(path, 0, 2), None, (path, 2, 1), (path, 0, 2), (path, 4, -1), (path, 0, 0)]
    views = io.read_ranges_coalesced_views(iter(ranges), 2)
    assert views == [b"ab", None, b"c", b"ab", b"ef", b""]
    assert views[0].obj is views[2].obj is views[3].obj
    assert all(isinstance(v, memoryview) for v in views if v is not None)
    bodies = io.read_ranges_coalesced(ranges, 2)
    assert bodies == views
    assert all(isinstance(v, bytes) for v in bodies if v is not None)


def test_blob_object_range_uses_table_stream(images):
    obj = images.blobs(column="payload").get_object("one", range="bytes=1-3")
    with patch.object(obj.file_io, "new_input_stream", side_effect=AssertionError("Python stream")):
        with obj.open() as stream:
            assert stream.read(1) == b"i"
            assert stream.seek(0) == 0
            assert stream.read() == b"irs"
    assert stream.closed


def test_video_stream_and_indexed_ranges(images, tmp_path):
    from pypaimon.multimodal.video import VideoFrameCollator

    path = tmp_path / "frames.video"
    path.write_bytes(b"_payload_")
    frame = VideoFrameDescriptor(path.as_uri(), 1, 7, 3, 2, 3)

    def decode(stream, index, row):
        assert index == 3
        assert stream.video_moov_range == (2, 3)
        assert stream.read(None) == b"payload"
        return stream.video_read_ranges([(3, 2), (0, 1), (3, 2)])

    collator = VideoFrameCollator(images, video_column="video", decoder_factory=lambda s: s, decode_fn=decode)
    try:
        with patch.object(images.raw_table.file_io, "new_input_stream", side_effect=AssertionError), \
                patch.object(images.raw_table.file_io, "read_ranges_coalesced_views",
                             wraps=images.raw_table.file_io.read_ranges_coalesced_views) as ranges:
            assert collator({"video": frame.serialize()})["frame"] == [b"lo", b"p", b"lo"]
            ranges.assert_called_once()
    finally:
        collator.close()


def test_audio_headers_and_windows_use_table_ranges(images, tmp_path):
    data = io.BytesIO()
    with wave.open(data, "wb") as wav:
        wav.setparams((1, 2, 8000, 0, "NONE", ""))
        wav.writeframes(bytes([0, 0, 0, 32, 0, 64, 0, 96]))
    path = tmp_path / "audio.bin"
    path.write_bytes(b"prefix" + data.getvalue() + b"suffix")
    descriptor = BlobDescriptor(path.as_uri(), 6, len(data.getvalue()))
    table = images.raw_table
    reader = pm.AudioBlobReader(table, range_parallelism=2)
    with pytest.raises(NotImplementedError, match="native.enabled=false"):
        reader.info(pm.Blob.from_file(Mock(), descriptor.uri, descriptor.offset, descriptor.length))
    with patch.object(table.file_io, "new_input_stream", side_effect=AssertionError), \
            patch.object(table.file_io, "read_ranges_coalesced", wraps=table.file_io.read_ranges_coalesced) as ranges:
        assert reader.info(descriptor).frame_count == 4
        assert reader.read(descriptor, start_frame=2, frame_count=1)[0].item() == 0.5
        rows = reader.read_batch([descriptor, descriptor.serialize()], start_frame=[3, 1], frame_count=1)
        assert [samples.item() for samples, rate in rows] == [0.75, 0.25]
        ranges.assert_called_once_with([(descriptor.uri, 52, 2), (descriptor.uri, 56, 2)], 2)


@pytest.mark.parametrize("count,start", [(0, 0), (4, 13), (2, 2**40)])
def test_video_frame_batches_use_the_table_codec(images, count, start):
    from pypaimon.multimodal.table import _video_frame_descriptors

    source = images.raw_table.file_io
    payload = BlobDescriptor("file:///片段.mp4", 19, 1234)
    expected = [VideoFrameDescriptor(payload.uri, 19, 1234, i).serialize() for i in range(start, start + count)]
    with patch.object(VideoFrameDescriptor, "serialize", side_effect=AssertionError("per-frame Python encoding")):
        frames = _video_frame_descriptors(source, payload, count, start)
    assert frames.equals(pa.array(expected, type=pa.large_binary()))


def test_video_frame_index_overflow_does_not_wrap(images):
    from pypaimon.multimodal.table import _video_frame_descriptors

    with pytest.raises(pa.ArrowInvalid, match="overflow"):
        _video_frame_descriptors(images.raw_table.file_io, BlobDescriptor("file:///a.mp4", 0, 40), 2, 2**63 - 1)
