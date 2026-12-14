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
import zlib
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.delta_varint_compressor import DeltaVarintCompressor
from pypaimon.common.options import Options
from pypaimon.common.uri_reader import UriReader
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.read.reader.audio_format_reader import AudioFileMeta
from pypaimon.execution.python.read.reader.format_blob_reader import FormatBlobReader
from pypaimon.execution.python.write.audio_format_writer import AudioFormatWriter
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.read.audio import decode_audio_frames
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched, source_col
from pypaimon.table.row.blob import AudioFrameDescriptor, Blob, BlobDescriptor, VideoFrameDescriptor
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.row_kind import RowKind

ROOT = Path(__file__).resolve().parents[3]
FIELD = DataField(0, 'audio', AtomicType('BLOB'))


def fixture_bytes(path):
    return bytes.fromhex(''.join(line for line in path.read_text().splitlines() if not line.startswith('#')))


def frame(file_io, path, start, count=1, stream=0, offset=0, length=None):
    uri = path.as_uri()
    descriptor = AudioFrameDescriptor(uri, offset, path.stat().st_size if length is None else length,
                                      start, count, stream)
    return Blob.from_descriptor(UriReader.from_file(file_io), descriptor)


def write_pack(file_io, target, values):
    writer = AudioFormatWriter(file_io.new_output_stream(target.as_uri()), file_path=target.as_uri())
    for value in values:
        writer.add_element(GenericRow([value], [FIELD], RowKind.INSERT))
    writer.close()
    writer.close()


def test_descriptor_matches_java_fixture():
    expected = AudioFrameDescriptor('s3://bucket/声音.flac', 7, 99, 96000, 48000, 1)
    fixture = ROOT / 'paimon-common/src/test/resources/org/apache/paimon/data/audio-frame-descriptor-v1.hex'
    raw = fixture_bytes(fixture)
    assert expected.serialize() == raw
    assert BlobDescriptor.deserialize(raw) == expected
    assert BlobDescriptor.parse_if_serialized(raw) == expected
    for malformed in (raw[:-1], raw + b'x', b''):
        with pytest.raises(ValueError):
            AudioFrameDescriptor.deserialize(malformed)


@pytest.mark.parametrize('offset,length,start,count,stream', [
    (-1, 1, 0, 1, 0), (0, 0, 0, 1, 0), (0, 1, -1, 1, 0),
    (0, 1, 0, 0, 0), (0, 1, 0, 1, -1), (0, 1, (1 << 63) - 1, 1, 0),
    ((1 << 63) - 1, 1, 0, 1, 0),
])
def test_descriptor_rejects_invalid_ranges(offset, length, start, count, stream):
    with pytest.raises(ValueError):
        AudioFrameDescriptor('x', offset, length, start, count, stream)


def test_pack_matches_java_fixture_and_selection(tmp_path):
    file_io = LocalFileIO(str(tmp_path), Options({}))
    a, b, target = tmp_path / 'a.wav', tmp_path / 'b.flac', tmp_path / 'data.audio'
    a.write_bytes(b'abc')
    b.write_bytes(b'WXYZ')
    values = [frame(file_io, a, 2), frame(file_io, a, 3), None, Blob.PLACE_HOLDER,
              frame(file_io, b, 480, 960, 1), frame(file_io, b, 960, 960, 1), frame(file_io, a, 100, 4)]
    write_pack(file_io, target, values)
    fixture = ROOT / 'paimon-format/src/test/resources/org/apache/paimon/format/blob/audio-v1.hex'
    assert target.read_bytes() == fixture_bytes(fixture)
    with target.open('rb') as stream:
        meta = AudioFileMeta(stream, target.stat().st_size)
        assert meta.row_count == 7 and len(meta.lengths) == 2 and len(meta.ends) == 5
        assert meta.frame(2, target.as_uri()) is None
        assert meta.frame(3, target.as_uri()) is Blob.PLACE_HOLDER
    reader = FormatBlobReader(file_io, target.as_uri(), ['audio'], [FIELD], None, False,
                              row_indices=[1, 5, 6])
    try:
        rows = reader.read_arrow_batch().to_pylist()
        restored = [AudioFrameDescriptor.deserialize(row['audio']) for row in rows]
        assert [d.start_sample for d in restored] == [3, 960, 100]
        assert [d.sample_count for d in restored] == [1, 960, 4]
        assert [d.stream_index for d in restored] == [0, 1, 0]
    finally:
        reader.close()
    raw = bytearray(target.read_bytes())
    raw[7] ^= 1
    with pytest.raises(IOError, match='checksum'):
        AudioFileMeta(io.BytesIO(raw), len(raw))


@pytest.mark.parametrize('step,stream_id,flags', [(4, 0, 0), (2, 0, 1), (4, 1, 2), (8, 1, 3)])
def test_regular_windows_use_one_run(tmp_path, step, stream_id, flags):
    file_io = LocalFileIO(str(tmp_path), Options({}))
    source, target = tmp_path / 'source.wav', tmp_path / 'windows.audio'
    source.write_bytes(b'abc')
    write_pack(file_io, target, [frame(file_io, source, i * step, 4, stream_id) for i in range(5)])
    raw = target.read_bytes()
    assert struct.unpack_from('<I', raw, 3)[0] == flags
    meta = AudioFileMeta(io.BytesIO(raw), len(raw))
    assert meta.ends == [5]
    assert meta.frame(4, target.as_uri()).start_sample == 4 * step
    assert meta.frame(4, target.as_uri()).stream_index == stream_id


def test_large_metadata_and_irregular_windows(tmp_path):
    file_io = LocalFileIO(str(tmp_path), Options({}))
    source, target = tmp_path / 'source.wav', tmp_path / 'windows.audio'
    source.write_bytes(b'abc')
    starts = [10, 12, 14, 1, 1, 7, 11] + [0] * 2000
    write_pack(file_io, target, [frame(file_io, source, i, 4) for i in starts])
    raw = target.read_bytes()
    assert len(raw) > 8192
    meta = AudioFileMeta(io.BytesIO(raw), len(raw))
    assert [meta.frame(i, target.as_uri()).start_sample for i in range(len(starts))] == starts


@pytest.mark.parametrize('metadata', [
    bytes([4]) + bytes(8), bytes(4) + b'\x80', bytes(10), bytes([1]) + bytes(8),
    bytes(4) + b'\x80\x00' + bytes(4),
])
def test_invalid_metadata_with_valid_checksum(metadata):
    raw = metadata + struct.pack('<IIIB', len(metadata), zlib.crc32(metadata), 0x4F494455, 1)
    with pytest.raises(IOError):
        AudioFileMeta(io.BytesIO(raw), len(raw))


@pytest.mark.parametrize('footer_offset,value', [(0, -1), (0, 65 * 1024 * 1024), (8, 0)])
def test_corrupt_footer_rejected(tmp_path, footer_offset, value):
    file_io = LocalFileIO(str(tmp_path), Options({}))
    target = tmp_path / 'empty.audio'
    write_pack(file_io, target, [])
    raw = bytearray(target.read_bytes())
    struct.pack_into('<i', raw, len(raw) - 13 + footer_offset, value)
    with pytest.raises(IOError):
        AudioFileMeta(io.BytesIO(raw), len(raw))


@pytest.mark.parametrize('index', [b'\x80', b'\x02\x80', b'\x80' * 10, b'\xff' * 9 + b'\x02'])
def test_malformed_indexes_are_rejected_even_with_valid_checksum(tmp_path, index):
    indexes = [DeltaVarintCompressor.compress([1])] + [index] * 4
    metadata = bytes(4) + b''.join(bytes([len(item)]) + item for item in indexes)
    raw = b'x' + metadata + struct.pack('<IIIB', len(metadata), zlib.crc32(metadata), 0x4F494455, 1)
    target = tmp_path / 'invalid.audio'
    target.write_bytes(raw)
    file_io = LocalFileIO(str(tmp_path), Options({}))
    with pytest.raises(IOError, match='invalid index encoding'):
        FormatBlobReader(file_io, target.as_uri(), ['audio'], [FIELD], None, False)


def test_truncated_source_cannot_commit_a_valid_pack(tmp_path):
    file_io = LocalFileIO(str(tmp_path), Options({}))
    source = tmp_path / 'short.wav'
    source.write_bytes(b'x')
    with pytest.raises((IOError, EOFError)):
        write_pack(file_io, tmp_path / 'short.audio', [frame(file_io, source, 0, length=10)])


@pytest.mark.parametrize('encoding,subtype', [('WAV', 'FLOAT'), ('FLAC', 'PCM_16')])
def test_real_audio_ranges_and_one_decode_for_adjacent_samples(tmp_path, encoding, subtype):
    sf = pytest.importorskip('soundfile')
    samples = np.column_stack((np.linspace(-0.5, 0.5, 4800), np.linspace(0.5, -0.5, 4800))).astype('float32')
    encoded = io.BytesIO()
    sf.write(encoded, samples, 48000, format=encoding, subtype=subtype)
    payload = encoded.getvalue()
    source = tmp_path / 'shared.blob'
    source.write_bytes(b'head' + payload + b'tail')
    file_io = LocalFileIO(str(tmp_path), Options({}))
    values = [frame(file_io, source, start, offset=4, length=len(payload)) for start in range(100, 120)]
    baseline, rate = sf.read(io.BytesIO(payload), dtype='float32', always_2d=True)
    calls = []
    original = sf.SoundFile

    class TrackedDecoder(original):
        def read(self, frames=-1, **kwargs):
            calls.append(frames)
            return super().read(frames, **kwargs)

    with patch.object(sf, 'SoundFile', TrackedDecoder):
        decoded = decode_audio_frames(values + [None])
    assert calls == [20]
    assert decoded[-1] is None
    for i, (waveform, sample_rate) in enumerate(decoded[:-1]):
        np.testing.assert_array_equal(waveform, baseline[100 + i:101 + i])
        assert waveform.shape == (1, 2) and sample_rate == rate
    value = frame(file_io, source, 960, 960, offset=4, length=len(payload)).to_descriptor().serialize()
    out = decode_audio_frames([value], file_io=file_io)
    np.testing.assert_array_equal(out[0][0], baseline[960:1920])
    with pytest.raises(ValueError, match='exceeds'):
        decode_audio_frames([frame(file_io, source, 4799, 2, offset=4, length=len(payload))])
    with pytest.raises(NotImplementedError, match='stream zero'):
        decode_audio_frames([frame(file_io, source, 0, stream=1, offset=4, length=len(payload))])


def test_source_identity_is_preserved_in_pack_and_decode(tmp_path):
    sf = pytest.importorskip('soundfile')
    payloads = []
    for value in (0.25, -0.5):
        out = io.BytesIO()
        sf.write(out, np.full((32, 1), value, dtype='float32'), 48000, format='WAV', subtype='FLOAT')
        payloads.append(out.getvalue())

    class Reader(UriReader):
        def __init__(self, payload):
            self.payload = payload

        def new_input_stream(self, uri):
            return io.BytesIO(self.payload)

    values = [Blob.from_descriptor(Reader(payload), AudioFrameDescriptor('same', 0, len(payload), 0))
              for payload in payloads]
    assert [wave[0, 0] for wave, rate in decode_audio_frames(values)] == [0.25, -0.5]
    file_io = LocalFileIO(str(tmp_path), Options({}))
    target = tmp_path / 'identity.audio'
    write_pack(file_io, target, values)
    with target.open('rb') as stream:
        assert len(AudioFileMeta(stream, target.stat().st_size).lengths) == 2


@pytest.mark.parametrize('audio_frames, video_frames', [(16, 0), (16, 4), (4, 16)])
def test_audio_table_round_trip_projection_filter_and_native_fallback(tmp_path, audio_frames, video_frames):
    sf = pytest.importorskip('soundfile')
    samples = np.arange(32, dtype='float32').reshape(16, 2) / 64
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('db', False)
    fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'audio', AtomicType('BLOB'))]
    options = {'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
               'audio-frame-field': 'audio', 'target-file-row-num': '1', 'blob.target-file-size': '1 b',
               'write.native.enabled': 'true', 'read.native.enabled': 'true', 'scan.native-plan.enabled': 'true'}
    if video_frames:
        fields.append(DataField(2, 'video', AtomicType('BLOB')))
        options['video-frame-field'] = 'video'
    catalog.create_table('db.t', Schema(fields=fields, options=options), False)
    table = catalog.get_table('db.t')
    builder = table.new_batch_write_builder()
    write, commit = builder.new_write(), builder.new_commit()
    try:
        for i in range(16):
            if i % audio_frames == 0:
                source = tmp_path / f'audio-{i // audio_frames}.wav'
                sf.write(str(source), samples[i:i + audio_frames], 48000, subtype='FLOAT')
            values = [i, frame(table.file_io, source, i % audio_frames)]
            if video_frames:
                path = tmp_path / f'video-{i // video_frames}.mp4'
                if i % video_frames == 0:
                    path.write_bytes(b'video')
                video = VideoFrameDescriptor(path.as_uri(), 0, 5, i % video_frames)
                values.append(Blob.from_descriptor(UriReader.from_file(table.file_io), video))
            write.write_row(GenericRow(values, table.fields))
        commit.commit(write.prepare_commit())
    finally:
        write.close()
        commit.close()
    scan = table.new_read_builder()
    scan.with_projection(['id', 'audio'])
    scan.with_filter(scan.new_predicate_builder().greater_than('id', 10))
    rows = sorted(scan.new_read().to_arrow(scan.new_scan().plan().splits()).to_pylist(), key=lambda row: row['id'])
    assert [row['id'] for row in rows] == list(range(11, 16))
    decoded = decode_audio_frames([row['audio'] for row in rows], file_io=table.file_io)
    for row, (waveform, rate) in zip(rows, decoded):
        np.testing.assert_array_equal(waveform, samples[row['id']:row['id'] + 1])
        assert rate == 48000
    packs = list((tmp_path / 'warehouse').rglob('*.audio'))
    assert len(packs) == 16 // audio_frames
    for pack in packs:
        with pack.open('rb') as stream:
            meta = AudioFileMeta(stream, pack.stat().st_size)
            assert meta.row_count == audio_frames and len(meta.lengths) == 1
    if video_frames:
        assert len(list((tmp_path / 'warehouse').rglob('*.video'))) == 16 // video_frames


@pytest.mark.parametrize('overrides', [
    {'data-evolution.enabled': 'false'}, {'audio-frame-field': 'id'},
    {'video-frame-field': 'audio'}, {'blob-descriptor-field': 'audio'},
    {'blob-view-field': 'audio'},
])
def test_audio_schema_rejects_unsupported_storage(tmp_path, overrides):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('db', False)
    fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'audio', AtomicType('BLOB'))]
    options = {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true', 'audio-frame-field': 'audio'}
    options.update(overrides)
    with pytest.raises(ValueError):
        catalog.create_table('db.t', Schema(fields=fields, options=options), False)


def test_audio_storage_option_is_immutable(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('db', False)
    fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'audio', AtomicType('BLOB'))]
    options = {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true', 'audio-frame-field': 'audio'}
    catalog.create_table('db.t', Schema(fields=fields, options=options), False)
    table = catalog.get_table('db.t')
    for value in ('', None, 'id'):
        with pytest.raises(ValueError, match='immutable'):
            table.copy({'audio-frame-field': value})


def audio_table(catalog, options=None):
    catalog.create_database('db', True)
    fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'audio', AtomicType('BLOB'))]
    configured = {'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                  'audio-frame-field': 'audio', 'write.native.enabled': 'true',
                  'read.native.enabled': 'true', 'scan.native-plan.enabled': 'true',
                  'commit.native.enabled': 'true'}
    configured.update(options or {})
    catalog.create_table('db.audio', Schema(fields=fields, options=configured), False)
    return catalog.get_table('db.audio')


def append_samples(table, source, stream=False):
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        for i in range(2):
            writer.write_row(GenericRow([i, frame(table.file_io, source, i)], table.fields))
        messages = writer.prepare_commit(1) if stream else writer.prepare_commit()
        commit.commit(messages, 1) if stream else commit.commit(messages)
    finally:
        writer.close()
        commit.close()


def read_samples(table):
    builder = table.new_read_builder().with_projection(['id', 'audio', '_ROW_ID'])
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by('id')


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
@pytest.mark.parametrize('stream', [False, True])
def test_rest_audio_commit_preserves_row_id_alignment(tmp_path, native_rest_catalog, stream):
    source = tmp_path / 'source.wav'
    source.write_bytes(b'encoded audio')
    table = audio_table(native_rest_catalog)
    append_samples(table, source, stream)
    table = native_rest_catalog.get_table('db.audio')
    assert table.snapshot_manager().get_latest_snapshot().next_row_id == 2
    rows = read_samples(table)
    assert rows['id'].to_pylist() == [0, 1]
    assert rows['_ROW_ID'].to_pylist() == [0, 1]
    frames = [AudioFrameDescriptor.deserialize(value) for value in rows['audio'].to_pylist()]
    assert [value.start_sample for value in frames] == [0, 1]
    assert all(value.uri.endswith('.audio') for value in frames)


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native', [False, pytest.param(True, marks=pytest.mark.skipif(
    not native_runtime_available(), reason='pypaimon-rust not installed'))])
@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('incremental', [False, True])
def test_audio_updates_keep_sample_descriptors_and_own_payloads(tmp_path, native, stream, incremental):
    sf = pytest.importorskip('soundfile')
    source = tmp_path / 'source.wav'
    samples = np.arange(16, dtype='float32').reshape(8, 2) / 16
    sf.write(str(source), samples, 48000, subtype='FLOAT')
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    table = audio_table(catalog, {'commit.native.enabled': 'false',
                                  'write.native.enabled': str(native).lower()})
    append_samples(table, source)
    rows = read_samples(table)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['audio'])
    changed = pa.table({'_ROW_ID': rows['_ROW_ID'].slice(0, 1),
                        'audio': pa.array([frame(table.file_io, source, 4, 2).to_descriptor().serialize()],
                                          type=pa.large_binary())})
    if incremental:
        updater = update.new_update_by_row_id(2) if stream else update.new_update_by_row_id()
        updater.update_columns(changed, ['audio'])
        messages = updater.commit_messages
    else:
        messages = (update.update_by_arrow_with_row_id(changed, 2) if stream
                    else update.update_by_arrow_with_row_id(changed))
    commit = builder.new_commit()
    try:
        commit.commit(messages, 2) if stream else commit.commit(messages)
    finally:
        commit.close()
    source.unlink()
    rows = read_samples(table)
    assert rows['id'].to_pylist() == [0, 1]
    assert rows['_ROW_ID'].to_pylist() == [0, 1]
    descriptors = [AudioFrameDescriptor.deserialize(value) for value in rows['audio'].to_pylist()]
    assert [value.start_sample for value in descriptors] == [4, 1]
    assert [value.sample_count for value in descriptors] == [2, 1]
    assert all(value.uri.endswith('.audio') for value in descriptors)
    decoded = decode_audio_frames(rows['audio'], file_io=table.file_io)
    for (waveform, sample_rate), expected in zip(decoded, [samples[4:6], samples[1:2]]):
        np.testing.assert_array_equal(waveform, expected)
        assert sample_rate == 48000


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
@pytest.mark.parametrize('operation', ['upsert', 'merge'])
def test_audio_insert_branches_copy_payload_outside_updated_columns(tmp_path, operation):
    source = tmp_path / 'source.wav'
    source.write_bytes(b'encoded audio')
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    table = audio_table(catalog)
    append_samples(table, source)
    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['id'])
    data = pa.table({'id': pa.array([0, 2], type=pa.int32()),
                     'audio': pa.array([frame(table.file_io, source, 4).to_descriptor().serialize()] * 2,
                                       type=pa.large_binary())})
    if operation == 'upsert':
        messages = update.upsert_by_arrow_with_key(data, ['id'])
    else:
        messages = update.merge_into(
            data, on=['id'], when_matched=[WhenMatched.update({'id': source_col('id')})],
            when_not_matched=[WhenNotMatched('*')])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    source.unlink()
    rows = read_samples(table)
    assert rows['id'].to_pylist() == [0, 1, 2]
    descriptors = [AudioFrameDescriptor.deserialize(value) for value in rows['audio'].to_pylist()]
    assert [value.start_sample for value in descriptors] == [0, 1, 4]
    for descriptor in descriptors:
        assert descriptor.uri.endswith('.audio')
        with Blob.from_descriptor(UriReader.from_file(table.file_io), descriptor).new_input_stream() as payload:
            assert payload.read() == b'encoded audio'


@pytest.mark.execution_defaults
def test_decoded_table_rows_own_overlapping_and_duplicate_waveforms(tmp_path):
    sf = pytest.importorskip('soundfile')
    source = tmp_path / 'source.wav'
    samples = np.arange(16, dtype='float32').reshape(8, 2) / 16
    sf.write(str(source), samples, 48000, subtype='FLOAT')
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    table = audio_table(catalog)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        for i, start in enumerate([0, 2, 0]):
            writer.write_row(GenericRow([i, frame(table.file_io, source, start, 4)], table.fields))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    source.unlink()
    calls = []
    original = sf.SoundFile

    class TrackedDecoder(original):
        def read(self, frames=-1, **kwargs):
            calls.append(frames)
            return super().read(frames, **kwargs)

    with patch.object(sf, 'SoundFile', TrackedDecoder):
        decoded = decode_audio_frames(read_samples(table)['audio'], file_io=table.file_io)
    assert calls == [6]
    decoded[0][0][2, 0] = -99
    np.testing.assert_array_equal(decoded[1][0], samples[2:6])
    np.testing.assert_array_equal(decoded[2][0], samples[:4])
