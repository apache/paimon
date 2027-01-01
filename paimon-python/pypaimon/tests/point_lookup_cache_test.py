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


import multiprocessing
import os
import pickle
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa

from pypaimon.execution.python.read.reader import format_pyarrow_reader
from pypaimon.execution.python.read.reader.format_pyarrow_reader import FormatPyArrowReader
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.table.special_fields import SpecialFields
from pypaimon.tests.data_evolution_test_helpers import BatchModeMixin, DataEvolutionTestBase


class PointLookupCacheTest(BatchModeMixin, DataEvolutionTestBase, unittest.TestCase):
    catalog_options = {'native.enabled': False}

    def _table(self):
        schema = pa.schema([('sample_id', pa.int64()), ('payload', pa.large_binary())])
        view = self._create_table(pa_schema=schema, options={
            'global-index.enabled': 'false', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
            'bucket': '-1',
        })
        self._write_arrow(view, pa.table({'sample_id': [11, 22, None, 44], 'payload': [b'a', b'b', b'c', b'd']},
                                         schema=schema))
        return view

    def test_reuse_integer_groups_but_scan_every_predicate(self):
        table = self._table().copy({'scan.snapshot-id': '1'})
        builder = table.new_read_builder().with_projection(['sample_id', 'payload'])
        splits = builder.new_scan().plan().splits()
        loads = []
        original = FormatPyArrowReader._read_parquet_row_group_batches

        def track(reader, group, columns):
            loads.append(tuple(columns))
            return original(reader, group, columns)

        def scan(keys):
            locator = table.new_read_builder().with_projection(['sample_id', '_ROW_ID'])
            predicates = locator.new_predicate_builder()
            locator.with_filter(predicates.equal('sample_id', keys[0]) if len(keys) == 1
                                else predicates.is_in('sample_id', keys))
            return locator.new_read().to_arrow(splits, parallelism=1).to_pylist()

        self.assertEqual([{'sample_id': 11, '_ROW_ID': 0}], scan([11]))
        self.assertFalse(hasattr(table, '_lookup_row_groups'))
        with patch('pypaimon.execution.python.filesystem.oss_file_io.OssFileIO', type(table.file_io)), \
                patch.object(FormatPyArrowReader, '_read_parquet_row_group_batches', track):
            self.assertEqual([{'sample_id': 44, '_ROW_ID': 3}], scan([44]))
            with patch.object(format_pyarrow_reader, '_open_pyarrow_input_file',
                              side_effect=AssertionError('reopened a cached file')):
                self.assertEqual([], scan([55]))
                self.assertEqual([{'sample_id': 11, '_ROW_ID': 0}, {'sample_id': 22, '_ROW_ID': 1}],
                                 scan([22, 11]))
            self.assertEqual([('sample_id',)], loads)
            cache = table._lookup_row_groups
            self.assertGreater(cache._cache.estimated_size, 0)
            self.assertEqual(8 * 1024 * 1024, cache._cache.max_size)
            self.assertEqual(0, pickle.loads(pickle.dumps(cache))._cache.estimated_size)

            # Eviction and oversized groups must both fall back to file reads.
            cache._cache.resize(1)
            self.assertEqual([{'sample_id': 11, '_ROW_ID': 0}], scan([11]))
            self.assertEqual([{'sample_id': 44, '_ROW_ID': 3}], scan([44]))
            self.assertEqual([('sample_id',)] * 3, loads)

    @staticmethod
    def _reader(table):
        predicate = table.new_read_builder().new_predicate_builder().is_in('sample_id', [22])
        file = SimpleNamespace(external_path=None, row_count=500)
        split = SimpleNamespace(files=[file], data_deletion_files=None, is_streaming=False, snapshot_id=1)
        return SimpleNamespace(table=table, predicate_for_reader=predicate, row_ranges=None,
                               read_fields=[table.fields[0], SpecialFields.ROW_ID], limit=None,
                               split=split, _post_merge_filter=None)

    def test_unselected_or_unsafe_scans_keep_original_path(self):
        plain = self._table()
        table = plain.copy({'scan.snapshot-id': '1'})
        reader = self._reader(table)
        split = reader.split
        file = split.files[0]
        with patch('pypaimon.execution.python.filesystem.oss_file_io.OssFileIO', type(table.file_io)):
            self.assertIsNotNone(PythonTableRead._lookup_cache(reader))
            for obj, key, value in [(reader, 'table', plain), (reader, 'read_fields', [table.fields[0]]),
                                    (reader, 'read_fields', [table.fields[1], SpecialFields.ROW_ID]),
                                    (reader, 'predicate_for_reader', None), (reader, 'limit', 1),
                                    (reader, '_post_merge_filter', object()), (split, 'snapshot_id', 2),
                                    (reader, 'row_ranges', [(1, 2)]), (split, 'is_streaming', True),
                                    (split, 'data_deletion_files', [object()]),
                                    (table.catalog_environment, 'rest_table_response', '{}'),
                                    (file, 'external_path', 'oss://other/table'), (file, 'row_count', 40000)]:
                with patch.object(obj, key, value):
                    self.assertIsNone(PythonTableRead._lookup_cache(reader), key)

    @unittest.skipUnless('fork' in multiprocessing.get_all_start_methods(), 'requires fork')
    def test_fork_does_not_reuse_a_locked_parent_cache(self):
        table = self._table().copy({'scan.snapshot-id': '1'})
        reader = self._reader(table)

        def check_child():
            child = PythonTableRead._lookup_cache(reader)
            self.assertEqual(os.getpid(), child.pid)
            self.assertIsNone(child.get_all(['parent']))

        with patch('pypaimon.execution.python.filesystem.oss_file_io.OssFileIO', type(table.file_io)):
            cache = PythonTableRead._lookup_cache(reader)
            cache._cache.put('parent', [1], 1)
            process = multiprocessing.get_context('fork').Process(target=check_child)
            with cache._cache._lock:
                process.start()
                try:
                    process.join(10)
                    self.assertEqual(0, process.exitcode)
                finally:
                    if process.is_alive():
                        process.terminate()
                        process.join(5)
            self.assertEqual([[1]], cache.get_all(['parent']))
