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

import unittest
from contextlib import closing
from dataclasses import replace
from unittest.mock import patch

import pyarrow as pa

from pypaimon.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.manifest.manifest_list_manager import ManifestListManager
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests.data_evolution_test_helpers import BatchModeMixin, DataEvolutionTestBase


class RowRangesTableTest(BatchModeMixin, DataEvolutionTestBase, unittest.TestCase):

    pa_schema = pa.schema([('id', pa.int64()), ('v', pa.int64())])

    def test_empty_table_schema(self):
        table = self._create_table()
        ranges = self.catalog.get_table(table.identifier.get_full_name() + '$row_ranges')
        self.assertEqual(['partition', 'start_row_id'], ranges.primary_keys())
        result = self._read_all(ranges)
        self.assertEqual(0, result.num_rows)
        self.assertEqual([
            'partition', 'start_row_id', 'end_row_id', 'file_count', 'file_size_in_bytes', 'snapshot_id'
        ], result.column_names)
        self.assertEqual([pa.string()] + [pa.int64()] * 5, result.schema.types)
        self.assertFalse(any(field.nullable for field in result.schema))

    def test_requires_data_evolution(self):
        for options in ({}, {'row-tracking.enabled': 'true'}):
            with self.subTest(options=options):
                table = self._create_table(options=options)
                with self.assertRaisesRegex(ValueError, "System table 'row_ranges' requires a Data Evolution table"):
                    self.catalog.get_table(table.identifier.get_full_name() + '$row_ranges')

    def test_partial_update_and_snapshot_selection(self):
        table = self._create_table()
        name = table.identifier.get_full_name()
        self._write_arrow(table, pa.table({'id': [1, 2], 'v': [10, 20]}))
        self._write_arrow(table, pa.table({'id': [3, 4], 'v': [30, 40]}))
        ranges = self.catalog.get_table(name + '$row_ranges')
        builder = ranges.new_read_builder()
        splits = builder.new_scan().plan().splits()

        write = table.new_batch_write_builder()
        update = write.new_update().with_update_type(['v'])
        with closing(write.new_commit()) as commit:
            commit.commit(update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0, 1], 'v': [11, 22]})))

        planned = builder.new_read().to_arrow(splits)
        self.assertEqual([0, 2], planned['start_row_id'].to_pylist())
        self.assertEqual([1, 1], planned['file_count'].to_pylist())
        self.assertEqual([2, 2], planned['snapshot_id'].to_pylist())

        files = self._read_all(self.catalog.get_table(name + '$files')).to_pylist()
        first_size = sum(f['file_size_in_bytes'] for f in files if f['first_row_id'] == 0)
        second_size = sum(f['file_size_in_bytes'] for f in files if f['first_row_id'] == 2)
        # The system table must remain readable with only the metadata available.
        bucket = table.table_path + '/bucket-0'
        self.assertTrue(table.file_io.rename(bucket, bucket + '.hidden'))
        latest = self._read_all(ranges)
        self.assertEqual([
            ('{}', 0, 1, 2, first_size, 3),
            ('{}', 2, 3, 1, second_size, 3),
        ], list(zip(*latest.to_pydict().values())))

        self.catalog.alter_table(name, [SchemaChange.set_option('scan.snapshot-id', '2')])
        self.assertTrue(self._read_all(self.catalog.get_table(name + '$row_ranges')).equals(planned))
        self.catalog.alter_table(name, [SchemaChange.set_option('scan.snapshot-id', '42')])
        with self.assertRaisesRegex(ValueError, '42'):
            self._read_all(self.catalog.get_table(name + '$row_ranges'))

    def test_overwrite_removes_old_ranges(self):
        table = self._create_table()
        self._write_arrow(table, pa.table({'id': [1, 2], 'v': [10, 20]}))
        with closing(table.new_batch_write_builder().overwrite().new_commit()) as commit:
            commit.commit([])
        ranges = self.catalog.get_table(table.identifier.get_full_name() + '$row_ranges')
        self.assertEqual(0, self._read_all(ranges).num_rows)

    def test_overlapping_ranges_are_merged_within_each_partition(self):
        table = self._create_table(partition_keys=['id'])
        self._write_arrow(table, pa.table({'id': [1, 1, 2, 2], 'v': [10, 20, 30, 40]}))
        ranges = self.catalog.get_table(table.identifier.get_full_name() + '$row_ranges')
        snapshot = table.snapshot_manager().get_latest_snapshot()
        manifests = ManifestListManager(table).read_all(snapshot)
        entries = ManifestFileManager(table).read_entries_parallel(manifests)
        first, second = sorted(entries, key=lambda entry: entry.partition.values)

        # A file covering [1, 2] connects [0, 1] and [2, 3] only in partition 1.
        def entry_for(entry, start, size):
            file = replace(entry.file, file_name=f'{start}.parquet', first_row_id=start, file_size=size)
            return replace(entry, file=file)

        entries = [
            entry_for(first, 2, 20), entry_for(second, 1, 40), entry_for(first, 0, 10),
            entry_for(first, 1, 30), entry_for(second, 3, 50),
        ]
        with patch.object(ManifestFileManager, 'read_entries_parallel', return_value=entries):
            result = self._read_all(ranges)
            self.assertEqual([
                ('{1}', 0, 3, 3, 60, 1),
                ('{2}', 1, 2, 1, 40, 1),
                ('{2}', 3, 4, 1, 50, 1),
            ], sorted(zip(*result.to_pydict().values())))

            builder = ranges.new_read_builder()
            predicate = builder.new_predicate_builder().equal('partition', '{2}')
            builder.with_filter(predicate).with_projection(['end_row_id', 'file_count']).with_limit(1)
            splits = builder.new_scan().plan().splits()
            self.assertEqual([{'end_row_id': 2, 'file_count': 1}], list(builder.new_read().to_iterator(splits)))

        with patch.object(ManifestFileManager, 'read_entries_parallel', return_value=[entry_for(first, None, 10)]):
            with self.assertRaisesRegex(ValueError, 'First row id'):
                self._read_all(ranges)
