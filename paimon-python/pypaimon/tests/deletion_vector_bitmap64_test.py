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

"""Deletion vectors written by Java, in both the 32-bit and the 64-bit format."""

import struct
import zlib

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.deletionvectors.bitmap64_deletion_vector import Bitmap64DeletionVector
from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.execution.python.read.search.primary_key_vector_scan import _live_positions
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.utils.range import Range

try:
    from pyroaring import BitMap, BitMap64
except ImportError:
    BitMap = BitMap64 = None

requires_bitmap64 = pytest.mark.skipif(BitMap64 is None, reason='pyroaring>=1.0.0 is required for 64-bit bitmaps')

# An index file written by Java DeletionFileWriter with BitmapDeletionVector {1, 4} for 'f32' and
# Bitmap64DeletionVector {1, 4} for 'f64', an empty Bitmap64DeletionVector for 'empty64' and a
# Bitmap64DeletionVector with the positions of _BIG_POSITIONS for 'big64'.
_JAVA_INDEX_FILE = bytes.fromhex(
    '01000000185e43f2d03a30000001000000000001001000000001000400956ccf1400000024d1d33964010000000000'
    '0000000000003a300000010000000000010010000000010004002775016e0000000cd1d339640000000000000000bf'
    '18480c00000115d1d339641100000000000000000000003a3000000300000000000100ff7f00000080000020000000'
    '240000002600000000000500ffff0000010000003a30000001000000000001001000000000000700020000003a3000'
    '0000000000030000003b3000000100006300010064006300040000003a30000000000000050000003a300000000000'
    '00060000003a30000000000000070000003a30000000000000080000003a30000000000000090000003a3000000000'
    '00000a0000003a300000000000000b0000003a300000000000000c0000003a300000000000000d0000003a30000000'
    '0000000e0000003a300000000000000f0000003a30000000000000100000003a300000010000000000000010000000'
    '000041dd459b')

# (offset, length, cardinality) of each deletion vector, as written to the index manifest by Java.
_JAVA_DV_RANGES = {'f32': (1, 24, 2), 'f64': (33, 44, 2), 'empty64': (77, 20, 0), 'big64': (97, 285, 107)}

_BIG_POSITIONS = sorted(
    [0, 5, 2 ** 31 - 1, 2 ** 31, 2 ** 32, 2 ** 32 + 7, 2 ** 36]
    + list(range(3 * 2 ** 32 + 100, 3 * 2 ** 32 + 200)))


def _read(tmp_path, data, offset, length):
    path = tmp_path / 'index'
    path.write_bytes(data)
    return DeletionVector.read(LocalFileIO(str(path)), DeletionFile(str(path), offset, length))


def _read_java(tmp_path, name, data=_JAVA_INDEX_FILE):
    offset, length, _ = _JAVA_DV_RANGES[name]
    return _read(tmp_path, data, offset, length)


def _flip(data, index):
    return data[:index] + bytes([data[index] ^ 0x01]) + data[index + 1:]


def _bitmap64_entry(bitmap_data):
    data = struct.pack('<I', Bitmap64DeletionVector.MAGIC_NUMBER) + bitmap_data
    return struct.pack('>i', len(data)) + data + struct.pack('>I', zlib.crc32(data) & 0xffffffff)


def test_read_java_32_bit_deletion_vector(tmp_path):
    dv = _read_java(tmp_path, 'f32')
    assert isinstance(dv, BitmapDeletionVector)
    assert list(dv.bit_map()) == [1, 4]


def test_merge_preserves_inclusive_32_bit_positions(tmp_path):
    dv = _read_java(tmp_path, 'f32')
    other = BitmapDeletionVector()
    other.delete(4)
    other.delete(5)
    dv.merge(other)
    assert dv.bit_map().range_cardinality(1, 5) == 3
    assert list(other.bit_map()) == [4, 5]
    restored = BitmapDeletionVector.deserialize_from_bytes(dv.serialize()[8:-4])
    assert list(restored.bit_map()) == [1, 4, 5]


@requires_bitmap64
@pytest.mark.parametrize('name, positions', [
    ('f64', [1, 4]),
    ('empty64', []),
    ('big64', _BIG_POSITIONS),
])
def test_read_java_64_bit_deletion_vector(tmp_path, name, positions):
    dv = _read_java(tmp_path, name)
    assert isinstance(dv, Bitmap64DeletionVector)
    assert list(dv.bit_map()) == positions
    assert dv.get_cardinality() == _JAVA_DV_RANGES[name][2]
    assert dv.is_empty() == (not positions)
    for position in positions[:10]:
        assert dv.is_deleted(position)
    assert not dv.is_deleted(2)
    assert not dv.is_deleted(2 ** 32 + 1)


@requires_bitmap64
def test_64_bit_range_cardinality_and_merge(tmp_path):
    big = _read_java(tmp_path, 'big64')
    assert big.bit_map().range_cardinality(0, 2 ** 31) == 4
    assert big.bit_map().range_cardinality(2 ** 32, 3 * 2 ** 32 + 149) == 52
    big.merge(_read_java(tmp_path, 'f32'))
    assert list(big.bit_map())[:4] == [0, 1, 4, 5]
    assert big.get_cardinality() == 109


@pytest.mark.parametrize('name', ['f32', pytest.param('f64', marks=requires_bitmap64)])
def test_live_positions_with_both_formats(tmp_path, name):
    live = _live_positions(_read_java(tmp_path, name), [Range(0, 2), Range(4, 6)])
    assert list(live) == [0, 2, 5, 6]


@pytest.mark.parametrize('name, index', [
    ('f32', 27),  # bitmap data, read as {1, 5} without the checksum
    ('f32', 1 + 4 + 24),  # checksum
    pytest.param('f64', 50, marks=requires_bitmap64),
    pytest.param('big64', 380, marks=requires_bitmap64),
])
def test_corrupted_deletion_vector_fails_checksum(tmp_path, name, index):
    with pytest.raises(RuntimeError, match='Invalid deletion vector checksum'):
        _read_java(tmp_path, name, _flip(_JAVA_INDEX_FILE, index))


@pytest.mark.parametrize('name', ['f32', pytest.param('f64', marks=requires_bitmap64)])
def test_wrong_length_or_truncated_file_fails(tmp_path, name):
    offset, length, _ = _JAVA_DV_RANGES[name]
    with pytest.raises(RuntimeError, match='Size not match'):
        _read(tmp_path, _JAVA_INDEX_FILE, offset, length + 1)
    with pytest.raises(RuntimeError, match='Unexpected end of deletion vector file'):
        _read(tmp_path, _JAVA_INDEX_FILE[:offset + length - 1], offset, length)


def test_unknown_magic_number_fails(tmp_path):
    with pytest.raises(RuntimeError, match='Invalid magic number'):
        _read_java(tmp_path, 'f32', _flip(_JAVA_INDEX_FILE, 5))


@requires_bitmap64
@pytest.mark.parametrize('key', [2 ** 31 - 1, 2 ** 31])
def test_64_bit_key_rejected_by_java_fails(tmp_path, key):
    # Java only accepts keys up to Integer.MAX_VALUE - 1.
    entry = _bitmap64_entry(struct.pack('<qI', 1, key) + BitMap([1]).serialize())
    with pytest.raises(RuntimeError, match='key is too large'):
        _read(tmp_path, entry, 0, len(entry))


@requires_bitmap64
def test_64_bit_unsorted_keys_fail(tmp_path):
    bitmaps = [struct.pack('<I', key) + BitMap([1]).serialize() for key in (1, 0)]
    entry = _bitmap64_entry(struct.pack('<q', 2) + b''.join(bitmaps))
    with pytest.raises(ValueError):
        _read(tmp_path, entry, 0, len(entry))


@requires_bitmap64
def test_delete_rejects_bucket_with_64_bit_deletion_vector(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse'), 'native.enabled': False})
    catalog.create_database('db', True)
    schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())]), options={
        'bucket': '-1', 'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'deletion-vectors.enabled': 'true'})
    catalog.create_table('db.t', schema, False)
    table = catalog.get_table('db.t')
    builder = table.new_batch_write_builder()
    write = builder.new_write()
    write.write_arrow(pa.table({'id': [1, 2, 3]}))
    builder.new_commit().commit(write.prepare_commit())
    write.close()
    file_name = table.new_read_builder().new_scan().plan().splits()[0].files[0].file_name

    existing = ([], {file_name: Bitmap64DeletionVector()})
    deleter = PythonTableDeleteByRowId(table)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(PythonTableDeleteByRowId, '_read_existing_deletion_vectors', lambda *args: existing)
        with pytest.raises(NotImplementedError, match='64-bit deletion vectors'):
            deleter.delete([0])
