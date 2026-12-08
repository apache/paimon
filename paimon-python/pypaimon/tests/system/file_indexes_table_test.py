# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import io
import struct
from contextlib import contextmanager

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.schema_change import SchemaChange


# Java FileIndexFormat.createWriter wrote bitmap (3 bytes), bloom-filter (2 bytes),
# an empty bitmap (null payload), and a custom index with a non-null, zero-byte payload.
V1 = bytes.fromhex(
    '00054e4ed01a35ae 00000001 00000075 00000002'
    ' 00026964 00000002 00066269746d6170 00000075 00000003'
    ' 000c626c6f6f6d2d66696c746572 00000078 00000002'
    ' 0009e58897eda0bdedb982 00000002 00066269746d6170 ffffffff 00000000'
    ' 0006637573746f6d 0000007a 00000000 00000000 0102030405')
V2 = bytes.fromhex(
    '00054e4ed01a35ae 00000002 0102030405 00000002'
    ' 00026964 00000002 00066269746d6170 000000000000000c 0000000000000003'
    ' 000c626c6f6f6d2d66696c746572 000000000000000f 0000000000000002'
    ' 0009e58897eda0bdedb982 00000002 00066269746d6170 ffffffffffffffff 0000000000000000'
    ' 0006637573746f6d 0000000000000011 0000000000000000 00000081 5041464944583032')


@pytest.fixture
def catalog(tmp_path):
    catalog = CatalogFactory.create({'warehouse': (tmp_path / 'warehouse space').as_uri()})
    _create_table(catalog)
    return catalog


def _create_table(catalog):
    catalog.create_database('db', False)
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('列🙂', pa.int32()), ('pt', pa.string())]),
        partition_keys=['pt'], options={'write.native.enabled': 'false', 'commit.native.enabled': 'false',
                                        'read.native.enabled': 'true'})
    catalog.create_table('db.t', schema, False)


@contextmanager
def _commit_file(catalog, overwrite=False):
    builder = catalog.get_table('db.t').new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': pa.array([1, 2], pa.int32()), '列🙂': pa.array([3, 4], pa.int32()),
                                     'pt': ['a/b', 'a/b']}))
        messages = writer.prepare_commit()
        yield messages[0].new_files[0]
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()


def _read(catalog):
    builder = catalog.get_table('db.t$file_indexes').new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits())


@pytest.mark.parametrize('container', [V1, V2], ids=['v1', 'v2'])
@pytest.mark.parametrize('storage', ['EMBEDDED', 'FILE'])
def test_file_indexes(catalog, tmp_path, container, storage):
    with _commit_file(catalog) as file:
        if storage == 'EMBEDDED':
            file.embedded_index = container
            # Java prefers the embedded bytes even when extra files are recorded.
            file.extra_files = ['unused.index']
        else:
            file.extra_files = ['unrelated.bin', 'data-1.index']
            bucket = tmp_path / 'warehouse space' / 'db.db' / 't' / 'pt=a%2Fb' / 'bucket-0'
            (bucket / 'data-1.index').write_bytes(container)

    warehouse = (tmp_path / 'warehouse space').as_uri().replace('file:///', 'file:/', 1)
    logical_bucket = warehouse + '/db.db/t/pt=a%2Fb/bucket-0/'
    data_path = logical_bucket + file.file_name
    index_path = logical_bucket + 'data-1.index' if storage == 'FILE' else None
    result = _read(catalog)
    assert result.column_names == [
        'partition', 'bucket', 'file_path', 'file_size_in_bytes', 'record_count', 'schema_id',
        'column_name', 'index_type', 'storage_type', 'index_file_path', 'index_size_in_bytes',
        'index_container_size_in_bytes', 'is_empty']
    expected = [
        ('{a/b}', 0, data_path, file.file_size, 2, 0, column, kind, storage, index_path, size, len(container), empty)
        for column, kind, size, empty in [
            ('id', 'bitmap', 3, False), ('id', 'bloom-filter', 2, False),
            ('列🙂', 'bitmap', 0, True), ('列🙂', 'custom', 0, False)]]
    assert sorted(zip(*result.to_pydict().values())) == sorted(expected)


def test_indexes_follow_the_selected_snapshot(catalog):
    system_table = catalog.get_table('db.t$file_indexes')
    assert system_table.primary_keys() == ['file_path', 'column_name', 'index_type']
    empty = _read(catalog)
    assert empty.num_rows == 0
    assert [field.name for field in empty.schema if field.nullable] == ['partition', 'index_file_path']
    assert empty.schema.types == [
        pa.string(), pa.int32(), pa.string(), pa.int64(), pa.int64(), pa.int64(),
        pa.string(), pa.string(), pa.string(), pa.string(), pa.int64(), pa.int64(), pa.bool_()]
    with _commit_file(catalog) as file:
        file.embedded_index = V1
    with _commit_file(catalog, overwrite=True) as file:
        file.extra_files = ['unrelated.bin']
    assert _read(catalog).equals(empty)

    catalog.alter_table('db.t', [SchemaChange.set_option('scan.snapshot-id', '1')], False)
    retained = _read(catalog)
    assert retained.num_rows == 4
    assert retained.schema == empty.schema
    catalog.alter_table('db.t', [SchemaChange.set_option('scan.snapshot-id', '42')], False)
    with pytest.raises(ValueError, match='42'):
        _read(catalog)


def test_index_alongside_external_data_file(catalog, tmp_path):
    external = tmp_path / 'external' / 'pt=a%2Fb'
    external.mkdir(parents=True)
    (external / 'original-1.index').write_bytes(V2)
    with _commit_file(catalog) as file:
        file.external_path = external.as_posix() + '/' + file.file_name
        file.extra_files = ['original-1.index']
    result = _read(catalog).to_pydict()
    assert result['file_path'] == [file.external_path] * 4
    assert result['index_file_path'] == [(external / 'original-1.index').as_posix()] * 4


def test_external_index_at_root(catalog, tmp_path, monkeypatch):
    # A relative lookup would open the decoy next to the process instead of reporting the missing root file.
    index_name = 'pypaimon-test-root.index'
    monkeypatch.chdir(tmp_path)
    (tmp_path / index_name).write_bytes(V2)
    with _commit_file(catalog) as file:
        file.external_path = '/' + file.file_name
        file.extra_files = [index_name]
    with pytest.raises(OSError, match='/' + index_name):
        _read(catalog)


def test_rest_catalog_with_native_read_enabled(native_rest_catalog):
    _create_table(native_rest_catalog)
    with _commit_file(native_rest_catalog) as file:
        file.embedded_index = V2
    builder = native_rest_catalog.get_table('db.t$file_indexes').new_read_builder()
    predicate = builder.new_predicate_builder().equal('index_type', 'bloom-filter')
    builder.with_filter(predicate).with_projection(['column_name', 'index_size_in_bytes'])
    result = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert result.to_pydict() == {'column_name': ['id'], 'index_size_in_bytes': [2]}


@pytest.mark.parametrize('embedded,extras,location', [
    (b'', [], r'data-.*\.parquet'),
    (None, ['missing.index'], 'missing.index'),
    (None, ['a.index', 'b.index'], r'a.index.*b.index'),
])
def test_invalid_index_reports_location(catalog, embedded, extras, location):
    with _commit_file(catalog) as file:
        file.embedded_index = embedded
        file.extra_files = extras
    with pytest.raises((ValueError, OSError), match=location):
        _read(catalog)


class _MetadataStream:
    """A seekable file whose payload cannot be read or allocated in the test."""

    def __init__(self, prefix, payload_size, suffix):
        self.prefix = prefix
        self.suffix = suffix
        self.suffix_start = len(prefix) + payload_size
        self.size = self.suffix_start + len(suffix)
        self.position = 0

    def seek(self, position):
        self.position = position

    def read(self, size):
        start = self.position
        self.position += size
        assert size >= 0
        if self.position <= len(self.prefix):
            return self.prefix[start:self.position]
        assert start >= self.suffix_start, 'read entered index payload'
        return self.suffix[start - self.suffix_start:self.position - self.suffix_start]


def test_only_metadata_ranges_are_read():
    from pypaimon.index.file_index_format import read_file_index_metadata

    for stream in (_MetadataStream(V1[:-5], 5, b''), _MetadataStream(V2[:12], 5, V2[17:])):
        assert len(read_file_index_metadata(stream, stream.size)) == 4

    # V2 places the second index beyond 4 GiB and uses 64-bit sizes as well as offsets.
    large = (1 << 32) + 7
    footer = (struct.pack('>i', 1) + b'\x00\x02id' + struct.pack('>i', 2) +
              b'\x00\x01a' + struct.pack('>qq', 12, large) +
              b'\x00\x01b' + struct.pack('>qq', 12 + large, 3))
    stream = _MetadataStream(V2[:12], large + 3, footer + struct.pack('>i', len(footer)) + b'PAFIDX02')
    assert read_file_index_metadata(stream, stream.size) == [('id', 'a', large, False), ('id', 'b', 3, False)]


@pytest.mark.parametrize('container', [
    b'badmagic' + V1[8:], V1[:8] + struct.pack('>i', 3), V1[:15],
    V1[:12] + struct.pack('>i', len(V1) + 1) + V1[16:],
    V2[:-1], V2[:-12] + struct.pack('>i', -1) + V2[-8:],
], ids=['magic', 'version', 'truncated-header', 'header-length', 'tail-magic', 'footer-length'])
def test_corrupt_directory_is_an_error(container):
    from pypaimon.index.file_index_format import read_file_index_metadata

    with pytest.raises(ValueError):
        read_file_index_metadata(io.BytesIO(container), len(container))


def test_duplicate_index_for_same_column():
    from pypaimon.index.file_index_format import read_file_index_metadata

    duplicate = V2.replace(b'custom', b'bitmap')
    with pytest.raises(ValueError, match='Duplicate.*bitmap.*列🙂'):
        read_file_index_metadata(io.BytesIO(duplicate), len(duplicate))
