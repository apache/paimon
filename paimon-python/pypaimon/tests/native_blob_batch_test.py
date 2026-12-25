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

from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

import pypaimon.multimodal as pm
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.multimodal.blob_read import fetch_blob_bodies
from pypaimon.table.row.blob import BlobDescriptor, BlobDescriptorSerde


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
    from pypaimon.execution.native.read.blob_batch import read_descriptors
    with patch.object(type(images.raw_table.file_io), "read_ranges_coalesced",
                      side_effect=AssertionError("Python range read")), patch(
            "pypaimon.execution.native.read.blob_batch.read_descriptors", wraps=read_descriptors) as read:
        query = images.scan()
        batches = query.stream_blobs(parallelism=2) if stream else [query.read_blobs(parallelism=2)]
        rows = {key: body for data, bodies in batches
                for key, body in zip(data["key"].to_pylist(), bodies["payload"])}
    assert rows == {"one": b"first", "two": b"second"}
    assert read.called
    assert all(call[0][2:] == (2, stream) for call in read.call_args_list)


@pytest.mark.parametrize("stream", [False, True])
def test_mixed_blob_positions_and_duplicate_descriptors(images, tmp_path, stream):
    path = tmp_path / "data.bin"
    path.write_bytes(b"abcdef")
    left = BlobDescriptor(path.as_uri(), 1, 2).serialize()
    right = BlobDescriptor(path.as_uri(), 4, -1).serialize()
    cells = {"a": [right, None, b""], "b": [None, [], [left, None, b"raw"]],
             "c": [[("k", left), ("k", right)], None, []]}
    with patch.object(BlobDescriptorSerde, "deserialize", side_effect=AssertionError("Python decoding")):
        result = fetch_blob_bodies(images.raw_table, cells, ["a", "b", "c"], 2, ["c"], ["b"], stream=stream)
    assert result == {"a": [b"ef", None, b""], "b": [None, [], [b"bc", None, b"raw"]],
                      "c": [[("k", b"bc"), ("k", b"ef")], None, []]}


def test_blob_stream_failure_closes_reader_without_retry(images):
    descriptor = BlobDescriptor("memory:/file", 0, 1).serialize()
    source = images.raw_table
    native = Mock()

    def batches():
        yield [1], [b"y"]
        raise OSError("failed batch")

    reader = Mock()
    reader.__iter__ = lambda self: batches()
    native.stream_blobs.return_value = reader
    with patch.object(source, "_native_table", return_value=native), patch.object(
            source.file_io, "read_ranges_coalesced", side_effect=AssertionError("Python retry")):
        with pytest.raises(OSError, match="failed batch"):
            fetch_blob_bodies(source, {"x": [descriptor, None, descriptor]}, ["x"], 3, stream=True)
    native.stream_blobs.assert_called_once_with([descriptor, descriptor], parallelism=3)
    native.read_blobs.assert_not_called()
    reader.close.assert_called_once_with()


def test_blob_object_range_uses_table_stream(images):
    obj = images.blobs(column="payload").get_object("one", range="bytes=1-3")
    with patch.object(obj.file_io, "new_input_stream", side_effect=AssertionError("Python stream")):
        with obj.open() as stream:
            assert stream.read(1) == b"i"
            assert stream.seek(0) == 0
            assert stream.read() == b"irs"
    assert stream.closed
