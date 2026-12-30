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

"""Bounded range reads for bitmap dictionary scans."""

import datetime
import os
import tempfile
import unittest
from unittest.mock import patch

from pypaimon.execution.python.globalindex.bitmap.bitmap_index_reader import BitmapIndexReader
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BitmapIndexWriter
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.schema.data_types import AtomicType


# Java BitmapGlobalIndexWriter, uncompressed INT keys, 32-byte dictionary blocks.
# The first block contains [-2, -1, 0, 1] and the second [2, 255, 256, 257].
_KEYS = [-2, -1, 0, 1, 1, 2, 255, 256, 257, None]
_JAVA_BITMAP = bytes.fromhex(
    '0100000000000000000000003a30000001000000000000001000000000000100000000000000000000003a3000000100'
    '0000000000001000000001000100000000000000000000003a3000000100000000000000100000000200010000000000'
    '0000000000003a300000010000000000010010000000030004000100000000000000000000003a300000010000000000'
    '00001000000005000404feffffff001e04ffffffff1e1e04000000003c1e04010000005a200049067b0c010000000000'
    '0000000000003a30000001000000000000001000000006000100000000000000000000003a3000000100000000000000'
    '1000000007000100000000000000000000003a30000001000000000000001000000008000404020000007a1e04ff0000'
    '00ba011e0400010000d8011e0401010000f6011e001a2225af0100000000000000000000003a30000001000000000000'
    '001000000009000100000000000000000000003b30000001000008000100000008000204feffffff98011d0402000000'
    '940220000e570d6e00000000000001390000001e00000000000001570000001b00000000000001720000001100000008'
    '0000000142474958')

# Java BitmapGlobalIndexWriter, TIMESTAMP(9), 32-byte blocks, no compression.
# Nanoseconds after the epoch: [1000, 1001] in block 0, [1024, 2000] in block 1.
_JAVA_TIMESTAMP_BITMAP = bytes.fromhex(
    '0100000000000000000000003a30000001000000000000001000000000000100000000000000000000003a3000000100'
    '0000000000001000000001000100000000000000000000003a3000000100000000000000100000000200020a00000000'
    '00000000e807001e0a0000000000000000e9071e1e005ee02ee30100000000000000000000003a300000010000000000'
    '0000100000000300020a000000000000000080083c1e0a0000000000000000d00f7a1e0018b257a50000000000000000'
    '0100000000000000000000003b3000000100000300010000000300020a0000000000000000e8075a1b0a000000000000'
    '0000800898011b002b4c858700000000000000b80000000800000000000000c00000001b00000000000000db0000001c'
    '000000040000000142474958')


class BitmapPointLookupTest(unittest.TestCase):

    def test_java_value_order(self):
        with tempfile.TemporaryDirectory() as directory:
            with open(os.path.join(directory, 'java.index'), 'wb') as stream:
                stream.write(_JAVA_BITMAP)
            self._check_lookups(directory, 'java.index', create_serializer(AtomicType('INT')))

    def test_java_timestamp_block_heads_in_the_same_microsecond(self):
        with tempfile.TemporaryDirectory() as directory:
            with open(os.path.join(directory, 'time.index'), 'wb') as stream:
                stream.write(_JAVA_TIMESTAMP_BITMAP)
            reader = BitmapIndexReader(
                create_serializer(AtomicType('TIMESTAMP(9)')), LocalFileIO(), directory,
                GlobalIndexIOMeta('time.index', len(_JAVA_TIMESTAMP_BITMAP), b''))
            try:
                a = datetime.datetime(1970, 1, 1, microsecond=1)
                b = datetime.datetime(1970, 1, 1, microsecond=2)
                self.assertEqual(2, len(reader._get_dictionary_blocks()))
                self.assertEqual([0], reader.visit_equal(a).results().to_list())
                self.assertEqual([0, 3], reader.visit_in([a, b]).results().to_list())
                self.assertEqual([1, 2, 3], reader.visit_not_equal(a).results().to_list())
                self.assertEqual([1, 2], reader.visit_not_in([a, b]).results().to_list())
            finally:
                reader.close()

    def test_python_byte_order(self):
        for kind in ('INT', 'BIGINT'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                serializer = create_serializer(AtomicType(kind))
                writer = BitmapIndexWriter(LocalFileIO(), directory, serializer, dictionary_block_size=32)
                for row, key in enumerate(_KEYS):
                    writer.write(key, row)
                self._check_lookups(directory, writer.finish()[0].file_name, serializer)

    def _check_lookups(self, directory, name, serializer):
        size = os.path.getsize(os.path.join(directory, name))
        reader = BitmapIndexReader(serializer, LocalFileIO(), directory, GlobalIndexIOMeta(name, size, b''))
        try:
            self.assertGreater(len(reader._get_dictionary_blocks()), 1)
            for key in _KEYS + [3, -3, 258]:
                expected = [i for i, k in enumerate(_KEYS) if k is not None and k == key]
                self.assertEqual(expected, reader.visit_equal(key).results().to_list(), key)
            self.assertEqual([3, 4, 7], reader.visit_in([256, 1, None, 1, 3]).results().to_list())
            self.assertEqual([0, 1, 2, 5, 6, 8], reader.visit_not_in([256, 1]).results().to_list())
            self.assertEqual([0, 1, 2, 5, 6, 7, 8], reader.visit_not_equal(1).results().to_list())
            self.assertEqual([3, 4], reader.visit_between(1, 1).results().to_list())
        finally:
            reader.close()


class BitmapIndexReaderTest(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        serializer = create_serializer(AtomicType('INT'))
        file_io = LocalFileIO()
        writer = BitmapIndexWriter(file_io, directory.name, serializer)
        for row_id in range(5000):
            writer.write(row_id % 80, row_id)
        writer.write(None, 5000)
        entry = writer.finish()[0]
        size = os.path.getsize(os.path.join(directory.name, entry.file_name))
        self.reader = BitmapIndexReader(
            serializer, file_io, directory.name, GlobalIndexIOMeta(entry.file_name, size, entry.meta))
        self.addCleanup(self.reader.close)
        # Populate only dictionary metadata before counting bitmap reads.
        self.reader.visit_less_than(0)

    def test_equal_reads_only_the_selected_bitmap(self):
        with patch.object(self.reader, '_read_from', wraps=self.reader._read_from) as read:
            self.assertEqual(list(range(4, 5000, 80)), self.reader.visit_equal(4).results().to_list())
            self.assertEqual(1, read.call_count)
            self.assertEqual([], self.reader.visit_equal(80).results().to_list())
            self.assertEqual(1, read.call_count)

    def test_read_adjacent_bitmaps_once(self):
        for query, expected in [
            (lambda: self.reader.visit_between(2, 5), [i for i in range(5000) if 2 <= i % 80 <= 5]),
            (lambda: self.reader.visit_greater_or_equal(0), list(range(5000))),
            (lambda: self.reader.visit_less_than(5), [i for i in range(5000) if i % 80 < 5]),
        ]:
            with self.subTest(rows=len(expected)), patch.object(
                    self.reader, '_read_from', wraps=self.reader._read_from) as read:
                self.assertEqual(expected, query().results().to_list())
                self.assertEqual(1, read.call_count)

    def test_skip_gaps_and_limit_read_size(self):
        with patch.object(self.reader, '_read_from', wraps=self.reader._read_from) as read:
            rows = self.reader._scan_dictionary(lambda key: key in (0, 1, 4, 5))
            self.assertEqual([i for i in range(5000) if i % 80 in (0, 1, 4, 5)], rows.to_list())
            self.assertEqual(2, read.call_count)
            limit = read.call_args_list[0][0][1]
            read.reset_mock()
            with patch.object(self.reader, '_MAX_BITMAP_READ_BYTES', limit):
                rows = self.reader.visit_greater_or_equal(0).results()
                self.assertEqual(list(range(5000)), rows.to_list())
                self.assertGreater(read.call_count, 1)
                self.assertTrue(all(call[0][1] <= limit for call in read.call_args_list))

    def test_oversized_bitmaps_remain_individual_reads(self):
        with patch.object(self.reader, '_MAX_BITMAP_READ_BYTES', 1), patch.object(
                self.reader, '_read_from', wraps=self.reader._read_from) as read:
            rows = self.reader.visit_less_than(5).results()
            self.assertEqual([i for i in range(5000) if i % 80 < 5], rows.to_list())
            self.assertEqual(5, read.call_count)

    def test_short_read_fails_before_deserializing_postings(self):
        with patch.object(self.reader, '_read_from', return_value=b''):
            with self.assertRaisesRegex(EOFError, 'Truncated bitmap'):
                self.reader.visit_less_than(5)
