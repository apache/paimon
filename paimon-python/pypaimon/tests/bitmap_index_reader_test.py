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

import os
import tempfile
import unittest
from unittest.mock import patch

from pypaimon.execution.python.globalindex.bitmap import bitmap_index_reader
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_reader import BitmapIndexReader
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BitmapIndexWriter
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.schema.data_types import AtomicType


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

    def test_stop_decoding_after_matching_all_integer_keys(self):
        self.reader._dictionary_block_cache.clear()
        serializer = self.reader._key_serializer
        with patch.object(bitmap_index_reader, '_DictionaryEntry',
                          wraps=bitmap_index_reader._DictionaryEntry) as entries, patch.object(
                serializer, 'deserialize', wraps=serializer.deserialize) as decode:
            rows = self.reader.visit_between(0, 4).results()
            self.assertEqual([i for i in range(5000) if i % 80 <= 4], rows.to_list())
            self.assertEqual(5, decode.call_count)
            self.assertEqual(5, entries.call_count)

        # A partial traversal must not make subsequent lookups miss other keys.
        with patch.object(self.reader, '_read_compressible_block', side_effect=AssertionError('reread')):
            self.assertEqual(list(range(79, 5000, 80)), self.reader.visit_equal(79).results().to_list())
            self.assertEqual(list(range(5000)), self.reader.visit_between(-1, 80).results().to_list())

    def test_integer_keys_across_blocks_and_byte_order_boundaries(self):
        with tempfile.TemporaryDirectory() as root:
            serializer = create_serializer(AtomicType('BIGINT'))
            file_io = LocalFileIO()
            writer = BitmapIndexWriter(file_io, root, serializer, dictionary_block_size=1)
            keys = [None, 256, -1, 1, 255, -2, 0, 256, 258]
            for row_id, key in enumerate(keys):
                writer.write(key, row_id)
            entry = writer.finish()[0]
            size = os.path.getsize(os.path.join(root, entry.file_name))
            reader = BitmapIndexReader(
                serializer, file_io, root, GlobalIndexIOMeta(entry.file_name, size, entry.meta))
            try:
                self.assertGreater(len(reader._get_dictionary_blocks()), 1)
                with patch.object(reader, '_read_compressible_block',
                                  wraps=reader._read_compressible_block) as read:
                    self.assertEqual([6], reader.visit_between(0, 0).results().to_list())
                    self.assertEqual(1, read.call_count)
                for low, high in [(-1, 1), (255, 256), (256, 258), (257, 257), (-2**63, 2**63 - 1)]:
                    expected = [i for i, key in enumerate(keys) if key is not None and low <= key <= high]
                    self.assertEqual(expected, reader.visit_between(low, high).results().to_list())
            finally:
                reader.close()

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
