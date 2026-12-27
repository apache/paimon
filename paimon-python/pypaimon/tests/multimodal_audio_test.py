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
import pickle
import struct
import wave
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pytest

import pypaimon.multimodal as pmm
from pypaimon.table.table_factory import is_rust_table


class _CountingStream(io.RawIOBase):
    def __init__(self, stream, reads):
        self.stream = stream
        self.reads = reads

    def read(self, size=-1):
        pos = self.stream.tell()
        data = self.stream.read(size)
        self.reads.append((pos, len(data)))
        return data

    def readinto(self, buf):
        data = self.read(len(buf))
        buf[:len(data)] = data
        return len(data)

    def seek(self, offset, whence=0):
        return self.stream.seek(offset, whence)

    def tell(self):
        return self.stream.tell()

    def close(self):
        self.stream.close()
        super().close()


class _CountingIO:
    def __init__(self, file_io):
        self.file_io_impl = file_io
        self.reads = []

    def new_input_stream(self, uri):
        return _CountingStream(self.file_io_impl.new_input_stream(uri), self.reads)


def _counting_reader(counter, root, **kwargs):
    table = SimpleNamespace(file_io=counter, table_path=str(root))
    return pmm.AudioBlobReader(table, **kwargs)


def _table(path, field_option="blob-field", *, native=None):
    options = {"warehouse": str(path)}
    if native is not None:
        options["native.enabled"] = native
    conn = pmm.connect(options=options)
    return conn.create_table(
        "recordings", schema=pa.schema([("id", pa.int64()), ("audio", pa.large_binary())]),
        options={field_option: "audio", "blob-as-descriptor": "true", "bucket": "-1",
                 "row-tracking.enabled": "true", "data-evolution.enabled": "true", "file.format": "parquet"})


def _wav(samples, rate=16000):
    buf = io.BytesIO()
    with wave.open(buf, "wb") as writer:
        writer.setparams((1, 2, rate, 0, "NONE", ""))
        writer.writeframes(samples.astype("<i2").tobytes())
    return buf.getvalue()


def _blob(tmp_path, data):
    path = tmp_path / "audio"
    path.write_bytes(b"prefix" + data + b"suffix")
    return pmm.BlobDescriptor(str(path), 6, len(data))


def test_audio_windows(tmp_path):
    table = _table(tmp_path)
    samples = np.arange(16, dtype=np.int16)
    wav = _wav(samples)
    extra = b"JUNK\x03\0\0\0abc\0LIST\x04\0\0\0INFO"
    wav = wav[:4] + struct.pack("<I", len(wav) - 8 + len(extra)) + wav[8:36] + extra + wav[36:]
    desc = _blob(tmp_path, wav)
    reader = table.audio_reader()
    full, rate = reader.read(desc)
    np.testing.assert_array_equal(full[:, 0], samples / 32768)
    actual, rate = reader.read(desc.serialize(), offset=1.5 / 16000, duration=3.5 / 16000)
    assert rate == 16000 and actual.dtype == np.float32
    np.testing.assert_array_equal(actual, samples[2:6, None] / 32768)
    with pytest.raises(ValueError, match="frames or seconds"):
        reader.read(desc, offset=1, frame_count=3)
    with pytest.raises(ValueError, match="pad_mode"):
        reader.read(desc, pad_mode="other")
    with pytest.raises(ValueError, match="length"):
        reader.read(desc, frame_count=-1)
    with pytest.raises(TypeError):
        reader.read(wav)
    with pytest.raises(TypeError):
        reader.read(None)
    with pytest.raises(TypeError):
        reader.read(desc, 1, 2)
    with pytest.raises(TypeError):
        reader.read_batch([desc], 1, 2)
    with pytest.raises(ValueError, match="frames or seconds"):
        reader.read_batch([desc], duration=1, start_frame=[0])


@pytest.mark.parametrize("start,valid,pad", [(-2, 2, 2), (14, 2, 0), (-6, 0, 0), (17, 0, 0)])
def test_audio_bounds(tmp_path, start, valid, pad):
    samples = np.arange(1, 17, dtype=np.int16)
    desc = _blob(tmp_path, _wav(samples))
    counter = _CountingIO(_table(tmp_path).raw_table.file_io)
    reader = _counting_reader(counter, tmp_path)
    args = dict(start_frame=start, frame_count=4)
    with pytest.raises(ValueError, match="bounds"):
        reader.read(desc, **args)
    for mode in ("truncate", "zero"):
        counter.reads.clear()
        actual, rate = reader.read(desc, pad_mode=mode, **args)
        assert rate == 16000
        left = max(start, 0)
        expected = samples[left:left + valid] / 32768
        if mode == "zero":
            expected = np.pad(expected, (pad, 4 - pad - valid))
        np.testing.assert_array_equal(actual[:, 0], expected)
        assert counter.reads == ([(desc.offset + 44 + left * 2, 2 * valid)] if valid else [])


def test_audio_blob_table(tmp_path):
    table = _table(tmp_path)
    samples = np.arange(180 * 16000, dtype=np.int16)
    table.add([{"id": 1, "audio": _wav(samples)}, {"id": 2, "audio": _wav(-samples)}])
    rows = {row["id"]: row["audio"] for row in table.scan().to_list()}
    desc = pmm.BlobDescriptor.deserialize(rows[1])
    assert desc.uri.endswith(".blob") and desc.length == 5760044
    file_io = table.raw_table.file_io
    blobs = [rows[1], rows[2]]
    with pytest.raises(TypeError, match="requires a table"):
        pmm.AudioBlobReader(file_io)
    for source in (table, table.raw_table):
        batch_reader = pmm.AudioBlobReader(source)
        batch_reader.read_batch(blobs, start_frame=1, frame_count=2)
        with patch.object(file_io, "read_ranges_coalesced", wraps=file_io.read_ranges_coalesced) as read_ranges:
            results = batch_reader.read_batch(blobs, start_frame=1, frame_count=2)
            if is_rust_table(table.raw_table):
                read_ranges.assert_not_called()
            else:
                read_ranges.assert_called_once()
        for (data, _), sign in zip(results, (1, -1)):
            np.testing.assert_array_equal(data[:, 0], sign * samples[1:3] / 32768)
    counter = _CountingIO(table.raw_table.file_io)
    reader = _counting_reader(counter, tmp_path)
    info = reader.info(desc)
    assert info == pmm.AudioInfo(16000, 1, len(samples))
    assert info.duration == 180
    assert reader.info(rows[1]) == info
    assert counter.reads == [(desc.offset, 44)]
    reader.read(desc, frame_count=1)
    assert counter.reads == [(desc.offset, 44), (desc.offset + 44, 2)]
    counter.reads.clear()
    actual, _ = reader.read(rows[1], offset=15, duration=3)
    np.testing.assert_array_equal(actual[:, 0], samples[240000:288000] / 32768)
    assert counter.reads == [(desc.offset + 44 + 480000, 96000)]

    ref = pmm.Blob.from_file(counter, desc.uri, desc.offset, desc.length)
    blobs = [rows[1], None, rows[2], desc, ref]
    reader.read(rows[2], frame_count=1)
    counter.reads.clear()
    results = reader.read_batch(blobs, start_frame=[4, 0, 1, 2, 8], frame_count=[4, 0, 2, 4, 2])
    assert [size for _, size in counter.reads] == [16, 4]
    assert results[1] is None
    for i, expected in [(0, samples[4:8]), (2, -samples[1:3]), (3, samples[2:6]), (4, samples[8:10])]:
        data, rate = results[i]
        assert rate == 16000 and data.flags.writeable
        np.testing.assert_array_equal(data[:, 0], expected / 32768)
    results[0][0][:] = 0
    assert results[3][0][2, 0] == 4 / 32768
    restored = pickle.loads(pickle.dumps(reader))
    np.testing.assert_array_equal(restored.read(rows[1], offset=15, duration=3)[0], actual)


@pytest.mark.parametrize("subtype", ["PCM_16", "PCM_24", "PCM_32", "FLOAT"])
def test_stereo(tmp_path, subtype):
    sf = pytest.importorskip("soundfile")
    buf = io.BytesIO()
    samples = np.random.default_rng(12).uniform(-1, 1, (1000, 2))
    sf.write(buf, samples, 44100, format="WAV", subtype=subtype)
    desc = _blob(tmp_path, buf.getvalue())
    reader = pmm.AudioBlobReader(_table(tmp_path))
    assert reader.info(desc) == pmm.AudioInfo(44100, 2, 1000)
    actual, rate = reader.read(desc, start_frame=3)
    assert rate == 44100
    expected, _ = sf.read(io.BytesIO(buf.getvalue()), dtype="float32")
    np.testing.assert_array_equal(actual, expected[3:])


def test_flac_blob_table(tmp_path):
    sf = pytest.importorskip("soundfile")
    samples = np.random.default_rng(123).integers(-32768, 32768, 180 * 16000, dtype=np.int16)
    buf = io.BytesIO()
    sf.write(buf, samples, 16000, format="FLAC", subtype="PCM_16")
    table = _table(tmp_path)
    table.add([{"id": 1, "audio": buf.getvalue()}])
    blob = table.scan().to_list()[0]["audio"]
    counter = _CountingIO(table.raw_table.file_io)
    reader = _counting_reader(counter, tmp_path)
    actual, _ = reader.read(blob, offset=90, duration=3)
    expected, _ = sf.read(io.BytesIO(buf.getvalue()), dtype="float32")
    np.testing.assert_array_equal(actual[:, 0], expected[90 * 16000:93 * 16000])
    assert sum(size for _, size in counter.reads) < len(buf.getvalue()) // 5


def test_pcm_without_soundfile(tmp_path, monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "soundfile", None)
    table = _table(tmp_path)
    wav = _wav(np.ones(16, dtype=np.int16))
    desc = _blob(tmp_path, wav)
    reader = pmm.AudioBlobReader(table, header_cache_size=0)
    assert reader.read(desc)[0].shape == (16, 1)
    with pytest.raises(ValueError, match="bounds"):
        reader.read(pmm.BlobDescriptor(desc.uri, desc.offset, len(wav) - 1))
    with pytest.raises(ImportError, match=r"pip install pypaimon\[audio\]"):
        reader.read(_blob(tmp_path, b"fLaC" + bytes(40)))


def test_header_lru(tmp_path):
    table = _table(tmp_path)
    table.add([{"id": i, "audio": _wav(np.arange(i, dtype=np.int16))} for i in (10, 20)])
    first, second = [r["audio"] for r in table.scan().to_list()]
    counter = _CountingIO(table.raw_table.file_io)
    reader = _counting_reader(counter, tmp_path, header_cache_size=1)
    for blob, sizes in [(first, [44, 2]), (first, [2]), (second, [44, 2]), (first, [44, 2])]:
        counter.reads.clear()
        reader.read(blob, frame_count=1)
        assert [size for _, size in counter.reads] == sizes


def test_audio_batch_cached_ranges(tmp_path, monkeypatch):
    file_io = _table(tmp_path).raw_table.file_io
    counter = _CountingIO(file_io)
    calls = []

    def read_ranges(ranges, parallelism):
        calls.append((ranges, parallelism))
        return file_io.read_ranges_coalesced(ranges, parallelism)

    monkeypatch.setattr(counter, "read_ranges_coalesced", read_ranges, raising=False)
    reader = _counting_reader(counter, tmp_path, range_parallelism=2)
    data = np.arange(16, dtype=np.int16)
    clips = []
    for i in range(3):
        path = tmp_path / str(i)
        path.mkdir()
        clips.append(_blob(path, _wav(data + i * 100)))
    a, b, cold = clips
    arrow = pa.table({"audio": [a.serialize(), None]})
    reader.read(arrow["audio"][0], frame_count=1)
    reader.read(bytearray(b.serialize()), frame_count=1)
    counter.reads.clear()

    results = reader.read_batch(
        [memoryview(b.serialize()), cold, arrow["audio"][0], arrow["audio"][1], a],
        start_frame=[14, 0, 4, 0, 2], frame_count=[4, 1, 3, None, 4], pad_mode="zero")
    assert calls == [([(b.uri, b.offset + 44 + 28, 4), (a.uri, a.offset + 44 + 4, 10)], 2)]
    assert counter.reads == [(cold.offset, 44), (cold.offset + 44, 2)]
    assert results[3] is None
    for i, values in [(0, [114, 115, 0, 0]), (1, [200]), (2, [4, 5, 6]), (4, [2, 3, 4, 5])]:
        samples, rate = results[i]
        assert rate == 16000
        np.testing.assert_array_equal(samples[:, 0], np.array(values) / 32768)

    calls.clear()
    results = reader.read_batch([a, a], start_frame=(10, 1), frame_count=2)
    assert calls == [([(a.uri, a.offset + 46, 4), (a.uri, a.offset + 64, 4)], 2)]
    for (samples, _), start in zip(results, (10, 1)):
        np.testing.assert_array_equal(samples[:, 0], data[start:start + 2] / 32768)


@pytest.mark.parametrize("cache_size", [0, 2])
def test_audio_storage_identity(tmp_path, cache_size):
    class Reader:
        def __init__(self, sample, rate):
            self.wav = _wav(np.array([sample]), rate)

        def new_input_stream(self, uri):
            return io.BytesIO(self.wav)

    desc = pmm.BlobDescriptor("same.wav", 0, -1)
    a = pmm.Blob.from_descriptor(Reader(100, 16000), desc)
    b = pmm.Blob.from_descriptor(Reader(200, 8000), desc)
    reader = pmm.AudioBlobReader(_table(tmp_path, native=False), header_cache_size=cache_size)
    reader.read(a)
    results = reader.read_batch([a, b])
    for (samples, rate), expected, hz in zip(results, [100, 200], [16000, 8000]):
        assert rate == hz and samples[0, 0] == expected / 32768
    assert reader.read(b)[1] == 8000


def test_audio_hdfs():
    from pypaimon.filesystem.hdfs_native_file_io import _HdfsReaderAdapter

    wav = _wav(np.arange(4))

    class HdfsIO:
        def new_input_stream(self, uri):
            return _HdfsReaderAdapter(io.BytesIO(wav))

    desc = pmm.BlobDescriptor("hdfs://cluster/audio", 0, len(wav))
    table = SimpleNamespace(file_io=HdfsIO(), table_path="hdfs://cluster/")
    samples, rate = pmm.AudioBlobReader(table).read(desc, start_frame=2)
    assert rate == 16000
    np.testing.assert_array_equal(samples[:, 0], np.array([2, 3]) / 32768)


def test_audio_http_descriptor(tmp_path):
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread

    wav = _wav(np.arange(4))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"prefix" + wav)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            uri = f"http://127.0.0.1:{server.server_port}/clip.wav"
            desc = pmm.BlobDescriptor(uri, 6, len(wav))
            table = _table(tmp_path, "blob-descriptor-field")
            table.add([{"id": 1, "audio": desc.serialize()}])
            reader = table.audio_reader()
            for blob in (desc, table.scan().to_list()[0]["audio"]):
                samples, rate = reader.read(blob)
                assert rate == 16000
                np.testing.assert_array_equal(samples[:, 0], np.arange(4) / 32768)
        finally:
            server.shutdown()
            worker.join()


def test_audio_external_s3_descriptor(tmp_path):
    from pypaimon.common.file_io import FileIO

    wav = _wav(np.arange(8))
    desc = pmm.BlobDescriptor("s3://recordings/clip.wav", 0, len(wav))
    table = _table(tmp_path, "blob-descriptor-field", native=False)
    table.add([{"id": 1, "audio": desc.serialize()}])
    serialized = table.scan().to_list()[0]["audio"]

    with patch.object(FileIO, "get") as get:
        get.return_value.new_input_stream.side_effect = lambda uri: io.BytesIO(wav)
        for source in (table, table.raw_table):
            reader = pmm.AudioBlobReader(source)
            for blob in (serialized, desc):
                samples, rate = reader.read(blob, start_frame=2, frame_count=3)
                assert rate == 16000
                np.testing.assert_array_equal(samples[:, 0], np.arange(2, 5) / 32768)
        get.return_value.new_input_stream.assert_called_with(desc.uri)


def test_audio_local_descriptor_from_s3_table(tmp_path):
    from pypaimon.common.uri_reader import UriReaderFactory

    local = tmp_path / "clip.wav"
    local.write_bytes(_wav(np.arange(4) + 100))

    class S3IO:
        uri_reader_factory = UriReaderFactory({})

        def new_input_stream(self, uri):
            return io.BytesIO(_wav(np.arange(4)))

    table = SimpleNamespace(file_io=S3IO(), table_path="s3://recordings")
    reader = pmm.AudioBlobReader(table)
    blobs = [pmm.BlobDescriptor(uri, 0, -1) for uri in (local.as_uri(), "s3://recordings/clip.wav")]
    for _ in range(2):
        results = reader.read_batch(blobs, start_frame=2, frame_count=1)
        assert [samples[0, 0] * 32768 for samples, _ in results] == [102, 2]


@pytest.mark.parametrize("fmt", ["WAV", "FLAC"])
def test_audio_unknown_length(tmp_path, fmt):
    samples = np.arange(70000, dtype=np.int16)
    if fmt == "WAV":
        data = bytearray(_wav(samples))
        # Non-seekable WAV writers cannot backfill RIFF and data sizes.
        data[4:8] = data[40:44] = b"\xff" * 4
    else:
        sf = pytest.importorskip("soundfile")
        buf = io.BytesIO()
        sf.write(buf, samples, 16000, format="FLAC", subtype="PCM_16")
        data = bytearray(buf.getvalue())
        # Zero the 36-bit total sample count in FLAC STREAMINFO.
        data[21] &= 0xf0
        data[22:26] = bytes(4)

    desc = _blob(tmp_path, data)
    reader = pmm.AudioBlobReader(_table(tmp_path))
    info = reader.info(desc)
    if fmt == "FLAC":
        assert info.frame_count is None and info.duration is None
    else:
        assert info.frame_count == len(samples)
    actual, rate = reader.read(desc)
    assert rate == 16000
    np.testing.assert_array_equal(actual[:, 0], samples / 32768)
    window, tail, padded = reader.read_batch(
        [desc] * 3, start_frame=[65534, 69998, 69999], frame_count=[4, None, 3], pad_mode="zero")
    np.testing.assert_array_equal(window[0][:, 0], samples[65534:65538] / 32768)
    np.testing.assert_array_equal(tail[0][:, 0], samples[-2:] / 32768)
    np.testing.assert_array_equal(padded[0][:, 0], [samples[-1] / 32768, 0, 0])
    with pytest.raises(ValueError, match="bounds"):
        reader.read(desc, start_frame=69999, frame_count=3)


def test_streaming_pcm24_padding(tmp_path):
    samples = [-8388608, -1, 0, 1, 8388607]
    pcm = b"".join(value.to_bytes(3, "little", signed=True) for value in samples)
    fmt = struct.pack("<HHIIHH", 1, 1, 16000, 48000, 3, 24)
    header = b"RIFF\xff\xff\xff\xffWAVEfmt " + struct.pack("<I", len(fmt)) + fmt + b"data\xff\xff\xff\xff"
    desc = _blob(tmp_path, header + pcm + b"\x00")
    reader = pmm.AudioBlobReader(_table(tmp_path), header_cache_size=0)
    actual, rate = reader.read(desc)
    assert rate == 16000
    np.testing.assert_array_equal(actual[:, 0], np.array(samples) / 2**23)
    tail, _ = reader.read(desc, start_frame=4)
    np.testing.assert_array_equal(tail, actual[-1:])

    for truncated in (pcm[:-1], pcm + b"\x01"):
        with pytest.raises(ValueError, match="sample layout"):
            reader.read(_blob(tmp_path, header + truncated))


@pytest.mark.parametrize("positional", [False, True])
def test_pcm_short_reads(positional):
    from pypaimon.multimodal.audio import _read_pcm

    class ShortStream(io.BytesIO):
        def read(self, size):
            return super().read(min(3, size))

    stream = ShortStream(b"prefix12345678")
    if positional:
        stream.read_at = lambda size, pos: stream.getvalue()[pos:pos + min(3, size)]
    assert _read_pcm(stream, 6, 8) == b"12345678"
    with pytest.raises(ValueError, match="Incomplete WAV window"):
        _read_pcm(stream, 6, 9)


def test_audio_batch_seconds(tmp_path):
    reader = _table(tmp_path).audio_reader()
    samples = np.arange(24, dtype=np.int16)
    blob = _blob(tmp_path, _wav(samples, rate=1))
    results = reader.read_batch([blob] * 3, offset=[0, 10, 20], duration=3)
    for (actual, rate), start in zip(results, (0, 10, 20)):
        assert rate == 1
        np.testing.assert_array_equal(actual[:, 0], samples[start:start + 3] / 32768)
    assert reader.read_batch([]) == []
    with pytest.raises(ValueError, match="offset"):
        reader.read_batch([blob], offset=[1, 2])
    with pytest.raises(TypeError):
        reader.info(None)


def test_audio_request_validation(tmp_path):
    reader = _table(tmp_path).audio_reader()
    for args in ({"pad_mode": "other"}, {"duration": -1}, {"frame_count": -1}):
        with pytest.raises(ValueError):
            reader.read_batch([None], **args)
    for args in ({"start_frame": 0.0}, {"frame_count": 1.5}):
        with pytest.raises(TypeError):
            reader.read_batch([None], **args)


def test_unsupported_wav_stops_at_fmt():
    from pypaimon.multimodal.audio import _wav_header

    wav = bytearray(_wav(np.arange(4)))
    struct.pack_into("<H", wav, 20, 6)  # A-law
    stream = io.BytesIO(wav)
    assert _wav_header(stream, len(wav)) is None
    assert stream.tell() == 36
