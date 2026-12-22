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

import numpy as np
import pyarrow as pa
import pytest

import pypaimon.multimodal as pmm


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


def _table(path):
    conn = pmm.connect(options={"warehouse": str(path)})
    return conn.create_table(
        "recordings", schema=pa.schema([("id", pa.int64()), ("audio", pa.large_binary())]),
        options={"blob-field": "audio", "blob-as-descriptor": "true", "bucket": "-1",
                 "row-tracking.enabled": "true", "data-evolution.enabled": "true", "file.format": "parquet"})


def _wav(samples):
    buf = io.BytesIO()
    with wave.open(buf, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", ""))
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
    assert pmm.probe_audio(table, desc) == pmm.AudioInfo("WAV", "PCM_16", 16000, 1, 16)
    actual, rate = pmm.read_audio_window(table, desc.serialize(), start_s=1.5 / 16000, duration_s=3.5 / 16000)
    assert rate == 16000 and actual.dtype == np.float32
    np.testing.assert_array_equal(actual, samples[2:6, None] / 32768)
    reader = pmm.AudioBlobReader(table)
    with pytest.raises(ValueError, match="samples or seconds"):
        reader.read_window(desc, start_s=1, sample_count=3)
    with pytest.raises(ValueError, match="pad_mode"):
        reader.read_window(desc, pad_mode="other")
    with pytest.raises(ValueError, match="length"):
        reader.read_window(desc, sample_count=-1)
    with pytest.raises(TypeError):
        reader.probe(wav)
    assert reader.read_window(None) is None


@pytest.mark.parametrize("start,valid,pad", [(-2, 2, 2), (14, 2, 0), (-6, 0, 0), (17, 0, 0)])
def test_audio_bounds(tmp_path, start, valid, pad):
    samples = np.arange(1, 17, dtype=np.int16)
    desc = _blob(tmp_path, _wav(samples))
    counter = _CountingIO(_table(tmp_path).raw_table.file_io)
    reader = pmm.AudioBlobReader(counter)
    args = dict(start_sample=start, sample_count=4, return_valid_samples=True)
    with pytest.raises(ValueError, match="bounds"):
        reader.read_window(desc, **args)
    for mode in ("truncate", "zero"):
        counter.reads.clear()
        actual, _, n = reader.read_window(desc, pad_mode=mode, **args)
        assert n == valid
        left = max(start, 0)
        expected = samples[left:left + n] / 32768
        if mode == "zero":
            expected = np.pad(expected, (pad, 4 - pad - n))
        np.testing.assert_array_equal(actual[:, 0], expected)
        assert counter.reads == ([(desc.offset + 44 + left * 2, 2 * n)] if n else [])


def test_audio_blob_table(tmp_path):
    table = _table(tmp_path)
    samples = np.arange(180 * 16000, dtype=np.int16)
    table.add([{"id": 1, "audio": _wav(samples)}, {"id": 2, "audio": _wav(-samples)}])
    rows = {row["id"]: row["audio"] for row in table.scan().to_list()}
    desc = pmm.BlobDescriptor.deserialize(rows[1])
    assert desc.uri.endswith(".blob") and desc.length == 5760044
    counter = _CountingIO(table.raw_table.file_io)
    reader = pmm.AudioBlobReader(counter)
    assert reader.probe(desc).num_samples == len(samples)
    assert counter.reads == [(desc.offset, 44)]
    counter.reads.clear()
    actual, _ = reader.read_window(rows[1], start_s=15, duration_s=3)
    np.testing.assert_array_equal(actual[:, 0], samples[240000:288000] / 32768)
    assert counter.reads == [(desc.offset + 44 + 480000, 96000)]

    ref = pmm.Blob.from_file(counter, desc.uri, desc.offset, desc.length)
    requests = [pmm.AudioWindowRequest(rows[1], 4, 4), pmm.AudioWindowRequest(None),
                pmm.AudioWindowRequest(rows[2], 1, 2), pmm.AudioWindowRequest(desc, 2, 4),
                pmm.AudioWindowRequest(ref, 8, 2)]
    reader.probe(rows[2])
    counter.reads.clear()
    results = reader.read_windows(requests, return_valid_samples=True)
    assert [size for _, size in counter.reads] == [16, 4]
    assert results[1] is None
    for i, expected in [(0, samples[4:8]), (2, -samples[1:3]), (3, samples[2:6]), (4, samples[8:10])]:
        data, rate, n = results[i]
        assert rate == 16000 and n == len(expected) and data.flags.writeable
        np.testing.assert_array_equal(data[:, 0], expected / 32768)
    results[0][0][:] = 0
    assert results[3][0][2, 0] == 4 / 32768
    restored = pickle.loads(pickle.dumps(reader))
    assert restored.probe(rows[1]) == reader.probe(rows[1])
    assert pmm.read_audio_windows(table, requests[:2])[1] is None


@pytest.mark.parametrize("subtype", ["PCM_16", "PCM_24", "PCM_32", "FLOAT"])
def test_stereo(tmp_path, subtype):
    sf = pytest.importorskip("soundfile")
    buf = io.BytesIO()
    samples = np.random.default_rng(12).uniform(-1, 1, (1000, 2))
    sf.write(buf, samples, 44100, format="WAV", subtype=subtype)
    desc = _blob(tmp_path, buf.getvalue())
    reader = pmm.AudioBlobReader(_table(tmp_path))
    assert reader.probe(desc) == pmm.AudioInfo("WAV", subtype, 44100, 2, 1000)
    actual, _ = reader.read_window(desc, start_sample=3)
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
    reader = pmm.AudioBlobReader(counter)
    assert reader.probe(blob).format == "FLAC"
    counter.reads.clear()
    actual, _ = reader.read_window(blob, start_s=90, duration_s=3)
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
    assert reader.read_window(desc)[0].shape == (16, 1)
    with pytest.raises(ValueError, match="bounds"):
        reader.probe(pmm.BlobDescriptor(desc.uri, desc.offset, len(wav) - 1))
    with pytest.raises(ImportError, match=r"pip install pypaimon\[audio\]"):
        reader.probe(_blob(tmp_path, b"fLaC" + bytes(40)))


def test_header_lru(tmp_path):
    table = _table(tmp_path)
    table.add([{"id": i, "audio": _wav(np.arange(i, dtype=np.int16))} for i in (10, 20)])
    first, second = [r["audio"] for r in table.scan().to_list()]
    counter = _CountingIO(table.raw_table.file_io)
    reader = pmm.AudioBlobReader(counter, header_cache_size=1)
    first_info = reader.probe(first)
    counter.reads.clear()
    assert reader.probe(first) == first_info
    assert not counter.reads
    assert reader.probe(second) != first_info
    counter.reads.clear()
    assert reader.probe(first) == first_info
    assert counter.reads
