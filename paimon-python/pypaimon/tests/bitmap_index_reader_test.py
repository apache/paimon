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
from contextlib import closing
from datetime import datetime
from unittest.mock import patch

from pypaimon.data.timestamp import Timestamp
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_reader import BitmapIndexReader
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BitmapIndexWriter
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.schema.data_types import AtomicType


def test_legacy_byte_ordered_dictionary(tmp_path):
    serializer = create_serializer(AtomicType('INT'))
    file_io = LocalFileIO()

    def byte_order(a, b):
        left, right = serializer.serialize(a), serializer.serialize(b)
        return (left > right) - (left < right)

    # Reproduce the original Python layout, including blocks whose first
    # keys are not in numeric order. Read with the standard INT comparator.
    for block_size in (1, 16384):
        with patch.object(serializer, 'create_comparator', return_value=byte_order):
            writer = BitmapIndexWriter(file_io, str(tmp_path), serializer, dictionary_block_size=block_size)
            for row_id, key in enumerate([256, 1, 2, 256]):
                writer.write(key, row_id)
            entry = writer.finish()[0]
        meta = GlobalIndexIOMeta(entry.file_name, (tmp_path / entry.file_name).stat().st_size, entry.meta)
        with closing(BitmapIndexReader(serializer, file_io, str(tmp_path), meta)) as reader:
            assert reader.visit_equal(256).results().to_list() == [0, 3]
            assert reader.visit_equal(1).results().to_list() == [1]
            assert reader.visit_in([2, 256, 257]).results().to_list() == [0, 2, 3]
            assert reader.visit_less_than(2).results().to_list() == [1]


def test_timestamp_dictionary_preserves_nanoseconds_across_blocks(tmp_path):
    serializer = create_serializer(AtomicType('TIMESTAMP(9)'))
    file_io = LocalFileIO()
    writer = BitmapIndexWriter(file_io, str(tmp_path), serializer, dictionary_block_size=1)
    for row_id, key in enumerate([Timestamp(255), Timestamp(255, 1), Timestamp(256), Timestamp(257), Timestamp(258)]):
        writer.write(key, row_id)
    entry = writer.finish()[0]
    meta = GlobalIndexIOMeta(entry.file_name, (tmp_path / entry.file_name).stat().st_size, entry.meta)
    with closing(BitmapIndexReader(serializer, file_io, str(tmp_path), meta)) as reader:
        exact = datetime(1970, 1, 1, microsecond=255000)
        assert reader.visit_equal(exact).results().to_list() == [0]
        assert reader.visit_equal(Timestamp(255, 1)).results().to_list() == [1]
        assert reader.visit_less_or_equal(exact).results().to_list() == [0]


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
