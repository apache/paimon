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
from unittest.mock import Mock

from pypaimon.table.metadata_reader import TableMetadataReader


class IndexEntriesTest(unittest.TestCase):

    def test_scan_resolves_unspecified_snapshot(self):
        table = Mock(spec=['latest_snapshot'])
        table.latest_snapshot.return_value = None

        self.assertEqual([], TableMetadataReader(table).index_entries())
        table.latest_snapshot.assert_called_once_with()

    def test_explicit_empty_snapshot_does_not_read_head(self):
        table = Mock(spec=['latest_snapshot'])
        self.assertEqual([], TableMetadataReader(table).index_entries(None))
        table.latest_snapshot.assert_not_called()

    def test_filter_uses_only_the_supplied_snapshot(self):
        table = Mock()
        snapshot = object()
        read = table.index_manifest_file_reader.return_value.read_snapshot
        read.return_value = [1, 2, 3]
        self.assertEqual([1, 3], TableMetadataReader(table).index_entries(snapshot, lambda entry: entry % 2))
        table.latest_snapshot.assert_not_called()
        read.assert_called_once_with(snapshot)


if __name__ == '__main__':
    unittest.main()
