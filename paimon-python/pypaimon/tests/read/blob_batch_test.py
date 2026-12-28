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
from unittest.mock import MagicMock, Mock, patch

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
    with patch.object(type(images.raw_table.file_io), "read_ranges_coalesced",
                      side_effect=AssertionError("Python range read")), patch.object(
            BlobDescriptorSerde, "deserialize", side_effect=AssertionError("Python descriptor decoding")):
        query = images.scan()
        batches = query.stream_blobs(parallelism=2) if stream else [query.read_blobs(parallelism=2)]
        rows = {key: body for data, bodies in batches
                for key, body in zip(data["key"].to_pylist(), bodies["payload"])}
    assert rows == {"one": b"first", "two": b"second"}


def test_mixed_blob_positions_and_duplicate_descriptors(images, tmp_path):
    path = tmp_path / "data.bin"
    path.write_bytes(b"abcdef")
    left = BlobDescriptor(path.as_uri(), 1, 2).serialize()
    right = BlobDescriptor(path.as_uri(), 4, -1).serialize()
    cells = {"a": [right, None, b""], "b": [None, [], [left, None, b"raw"]],
             "c": [[("k", left), ("k", right)], None, []]}
    with patch.object(BlobDescriptorSerde, "deserialize", side_effect=AssertionError("Python decoding")):
        result = fetch_blob_bodies(images.raw_table, cells, ["a", "b", "c"], 2, ["c"], ["b"])
    assert result == {"a": [b"ef", None, b""], "b": [None, [], [b"bc", None, b"raw"]],
                      "c": [[("k", b"bc"), ("k", b"ef")], None, []]}


def test_stream_completion_order_is_independent_of_column_order(images):
    first = BlobDescriptor("memory:/first", 0, 1).serialize()
    second = BlobDescriptor("memory:/second", 0, 1).serialize()
    cells = {"a": [first, None], "b": [[second, b"raw"], []], "c": [[("k", first), ("k", second)], None]}
    reader = MagicMock()
    reader.__iter__.return_value = iter([([3, 1], [b"B", b"B"]), ([2, 0], [b"A", b"A"])])
    with patch.object(images.raw_table, "_native_table") as handle:
        handle.return_value.stream_blobs.return_value = reader
        values = fetch_blob_bodies(images.raw_table, cells, list(cells), 2, ["c"], ["b"])
        handle.return_value.stream_blobs.assert_called_once_with([first, second, first, second], parallelism=2)
    assert values == {"a": [b"A", None], "b": [[b"B", b"raw"], []], "c": [[("k", b"A"), ("k", b"B")], None]}
    reader.close.assert_called_once_with()


def test_blob_column_failure_is_not_retried(images):
    descriptor = BlobDescriptor("memory:/file", 0, 1).serialize()
    source = images.raw_table
    native = Mock()

    def fail_after_one_batch():
        yield [1], [b"second"]
        raise OSError("failed batch")

    reader = MagicMock()
    reader.__iter__.return_value = fail_after_one_batch()
    native.stream_blobs.return_value = reader
    cells = {"x": [descriptor, None, descriptor]}
    with patch.object(source, "_native_table", return_value=native), patch.object(
            source.file_io, "read_ranges_coalesced", side_effect=AssertionError("Python retry")):
        with pytest.raises(OSError, match="failed batch"):
            fetch_blob_bodies(source, cells, ["x"], 3)
    native.stream_blobs.assert_called_once_with([descriptor, descriptor], parallelism=3)
    reader.close.assert_called_once_with()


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
                patch.object(images.raw_table.file_io, "read_ranges_coalesced", side_effect=AssertionError):
            assert collator({"video": frame.serialize()})["frame"] == [b"lo", b"p", b"lo"]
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
            patch.object(table.file_io, "read_ranges_coalesced", side_effect=AssertionError), \
            patch.object(table, "_read_blob_ranges", wraps=table._read_blob_ranges) as ranges:
        assert reader.info(descriptor).frame_count == 4
        assert reader.read(descriptor, start_frame=2, frame_count=1)[0].item() == 0.5
        rows = reader.read_batch([descriptor, descriptor.serialize()], start_frame=[3, 1], frame_count=1)
        assert [samples.item() for samples, rate in rows] == [0.75, 0.25]
        ranges.assert_called_once_with([(descriptor.uri, 52, 2), (descriptor.uri, 56, 2)], 2)
