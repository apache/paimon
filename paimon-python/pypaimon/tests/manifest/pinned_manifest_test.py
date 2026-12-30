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


import pickle
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa

from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
from pypaimon.tests.data_evolution_test_helpers import BatchModeMixin, DataEvolutionTestBase


class PinnedManifestTest(BatchModeMixin, DataEvolutionTestBase, unittest.TestCase):
    catalog_options = {'native.enabled': False}

    def setUp(self):
        super().setUp()
        source = self._create_table()
        self._write_arrow(source, pa.table({
            'id': [1, 2, 3], 'name': ['a', 'b', 'a'],
            'age': [10, 20, 30], 'city': ['x', 'y', 'z'],
        }, schema=self.pa_schema))
        self.snapshot = source.latest_snapshot()
        path = 'oss://test/table'
        self.io = object.__new__(OssFileIO)
        self.io.new_input_stream = Mock(
            side_effect=lambda key: source.file_io.new_input_stream(key.replace(path, source.table_path)))
        self.table = type(source)(self.io, source.identifier, path, source.table_schema, source.catalog_environment)
        self.view = self.table.copy_with_snapshot(self.snapshot)

    def test_pinned_plans_reuse_bytes_but_not_filtered_entries(self):
        for value in (1, 10, 2):
            copy = self.view.copy({'read.batch-size': '32'})
            read = copy.new_read_builder()
            read.with_filter(read.new_predicate_builder().equal('id', value))
            self.assertEqual(value < 10, bool(read.new_scan().plan().splits()))
        paths = [call.args[0] for call in self.io.new_input_stream.call_args_list]
        self.assertEqual(3, len(set(paths)))
        self.assertEqual(len(set(paths)), len(paths))

    def test_new_selector_permission_and_process_do_not_reuse_cached_bytes(self):
        self.view.manifest_list_reader().read_all(self.snapshot)
        with patch.object(self.io, 'new_input_stream', side_effect=PermissionError('denied')):
            for table in (self.table, self.view.copy_with_snapshot(self.snapshot),
                          self.view.copy({'query-auth.enabled': 'true'}),
                          self.view.copy_without_time_travel({'branch': 'dev'}),
                          self.view.copy_without_time_travel({'scan.snapshot-id': str(self.snapshot.id)})):
                with self.assertRaises(PermissionError):
                    table.manifest_list_reader().read_all(self.snapshot)
            with patch('os.getpid', return_value=-1), self.assertRaises(PermissionError):
                self.view.manifest_list_reader().read_all(self.snapshot)

    def test_replacing_io_or_changing_expected_size_forces_a_new_read(self):
        self.view.manifest_list_reader().read_all(self.snapshot)
        with patch.object(self.io, 'new_input_stream', side_effect=PermissionError('denied')):
            with self.assertRaises(PermissionError):
                self.view.manifest_list_reader().read(
                    self.snapshot.delta_manifest_list, self.snapshot.delta_manifest_list_size + 1)
        replacement = object.__new__(OssFileIO)
        replacement.new_input_stream = Mock(side_effect=PermissionError('denied'))
        self.view.file_io = replacement
        with self.assertRaises(PermissionError):
            self.view.manifest_list_reader().read_all(self.snapshot)

    def test_pickle_does_not_carry_cached_bytes(self):
        from pypaimon.execution.python.manifest.manifest_input import PinnedManifestCache

        cache = PinnedManifestCache(None)
        cache.put_block('file', 0, b'cached')
        restored = pickle.loads(pickle.dumps(cache))
        self.assertIsNone(restored.get_block('file', 0))

    def test_eviction_respects_budget_across_files(self):
        budget = max(self.snapshot.base_manifest_list_size, self.snapshot.delta_manifest_list_size)
        with patch('pypaimon.execution.python.manifest.manifest_input._MAX_BYTES', budget):
            view = self.table.copy_with_snapshot(self.snapshot)
            view.manifest_list_reader().read_all(self.snapshot)
            view.manifest_list_reader().read_all(self.snapshot)
        self.assertEqual(4, self.io.new_input_stream.call_count)

    def test_over_budget_inputs_are_not_cached(self):
        with patch('pypaimon.execution.python.manifest.manifest_input._MAX_BYTES', 1):
            view = self.table.copy_with_snapshot(self.snapshot)
            view.manifest_list_reader().read_all(self.snapshot)
            view.manifest_list_reader().read_all(self.snapshot)
        self.assertEqual(4, self.io.new_input_stream.call_count)
