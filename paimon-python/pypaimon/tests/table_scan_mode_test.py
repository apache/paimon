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
import warnings
from unittest.mock import Mock

from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.read.table_scan import TableScan


def _scan(options):
    scan = TableScan.__new__(TableScan)
    scan.table = Mock()
    scan.table.options = CoreOptions.from_dict(options)
    return scan


class TableScanModeTest(unittest.TestCase):

    def test_from_timestamp_requires_timestamp_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_TIMESTAMP.value,
        })

        with self.assertRaisesRegex(
                ValueError,
                "neither scan.timestamp-millis nor scan.timestamp is set"):
            scan._validate_scan_mode()

    def test_latest_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.LATEST.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            scan._validate_scan_mode()

    def test_latest_delta_accepts_no_companion_options(self):
        values = {CoreOptions.SCAN_MODE.key(): StartupMode.LATEST_DELTA.value}

        self.assertEqual(CoreOptions.from_dict(values).startup_mode(),
                         StartupMode.LATEST_DELTA)
        _scan(values)._validate_scan_mode()

    def test_latest_delta_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.LATEST_DELTA.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            scan._validate_scan_mode()

    def test_latest_delta_rejects_data_evolution(self):
        # A partial-column update commits an APPEND snapshot whose delta has
        # no anchor file, so columns from earlier snapshots would read NULL.
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.LATEST_DELTA.value,
            CoreOptions.DATA_EVOLUTION_ENABLED.key(): "true",
        })

        with self.assertRaisesRegex(ValueError, "Data Evolution"):
            scan._validate_scan_mode()

    def test_default_with_timestamp_millis_resolves_to_from_timestamp(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.DEFAULT.value,
            CoreOptions.SCAN_TIMESTAMP_MILLIS.key(): "123",
        })

        self.assertEqual(options.startup_mode(), StartupMode.FROM_TIMESTAMP)
        _scan(options.options.to_map())._validate_scan_mode()

    def test_default_with_snapshot_id_resolves_to_from_snapshot(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.DEFAULT.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        self.assertEqual(options.startup_mode(), StartupMode.FROM_SNAPSHOT)
        _scan(options.options.to_map())._validate_scan_mode()

    def test_incremental_selector_startup_mode(self):
        for key in ('incremental-between', 'incremental-between-timestamp', 'incremental-to-auto-tag'):
            with self.subTest(key=key):
                scan = _scan({key: '1,2'})
                self.assertEqual(scan.table.options.startup_mode(), StartupMode.INCREMENTAL)
                scan._validate_scan_mode()

    def test_incremental_selector_requires_exactly_one_range(self):
        for ranges in ({}, {'incremental-between': '1,2', 'incremental-between-timestamp': '100,200'},
                       {'incremental-between': '1,2', 'incremental-to-auto-tag': 'tag2'}):
            with self.subTest(ranges=ranges):
                scan = _scan(dict(ranges, **{'scan.mode': 'incremental'}))
                with self.assertRaisesRegex(ValueError, 'must set only one key'):
                    scan._validate_scan_mode()

    def test_incremental_selector_conflicts_with_time_travel(self):
        for key in ('incremental-between', 'incremental-to-auto-tag'):
            for scan_options in ({'scan.snapshot-id': '1'}, {'scan.mode': 'latest-full'}):
                with self.subTest(key=key, scan_options=scan_options):
                    with self.assertRaisesRegex(ValueError, key):
                        _scan(dict(scan_options, **{key: '1,2'}))._validate_scan_mode()

    def test_incremental_between_format(self):
        for value in ('', '1', '1,', ',', '1,2,3'):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, 'The incremental-between must specific'):
                    CoreOptions.from_dict({'incremental-between': value}).incremental_between()
        self.assertEqual(CoreOptions.from_dict({'incremental-between': '1,2,'}).incremental_between(), ('1', '2'))

    def test_unsupported_scan_modes_raise_value_error(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.COMPACTED_FULL.value,
        })

        with self.assertRaisesRegex(ValueError, "not yet supported"):
            scan._validate_scan_mode()

    def test_from_file_creation_time_requires_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
        })

        with self.assertRaisesRegex(
                ValueError, "scan.file-creation-time-millis is not set"):
            scan._validate_scan_mode()

    def test_from_file_creation_time_accepts_option(self):
        values = {
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123",
        }

        self.assertEqual(CoreOptions.from_dict(values).startup_mode(),
                         StartupMode.FROM_FILE_CREATION_TIME)
        _scan(values)._validate_scan_mode()

    def test_from_file_creation_time_option_selects_mode_by_default(self):
        values = {CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123"}

        self.assertEqual(CoreOptions.from_dict(values).startup_mode(),
                         StartupMode.FROM_FILE_CREATION_TIME)
        _scan(values)._validate_scan_mode()

    def test_from_file_creation_time_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123",
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            scan._validate_scan_mode()

    def test_from_creation_timestamp_requires_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_CREATION_TIMESTAMP.value,
        })

        with self.assertRaisesRegex(
                ValueError, "scan.creation-time-millis is not set"):
            scan._validate_scan_mode()

    def test_from_creation_timestamp_accepts_option(self):
        values = {
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_CREATION_TIMESTAMP.value,
            CoreOptions.SCAN_CREATION_TIME_MILLIS.key(): "123",
        }

        self.assertEqual(CoreOptions.from_dict(values).startup_mode(),
                         StartupMode.FROM_CREATION_TIMESTAMP)
        _scan(values)._validate_scan_mode()

    def test_creation_time_modes_reject_data_evolution(self):
        for mode, option in (
                (StartupMode.FROM_FILE_CREATION_TIME,
                 CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS),
                (StartupMode.FROM_CREATION_TIMESTAMP,
                 CoreOptions.SCAN_CREATION_TIME_MILLIS)):
            with self.subTest(mode=mode):
                scan = _scan({
                    CoreOptions.SCAN_MODE.key(): mode.value,
                    option.key(): "123",
                    CoreOptions.DATA_EVOLUTION_ENABLED.key(): "true",
                })

                with self.assertRaisesRegex(ValueError, "Data Evolution"):
                    scan._validate_scan_mode()

    def test_creation_timestamp_skips_expired_boundary_snapshot(self):
        from pypaimon.execution.python.read.table_scan import (
            _resolve_creation_timestamp_snapshot)

        snapshots = {1: Mock(id=1), 3: Mock(id=3), 4: Mock(id=4)}
        manager = Mock()
        manager.earlier_than_time_mills.return_value = 1
        manager.get_snapshot_by_id.side_effect = snapshots.get
        manager.get_latest_snapshot.return_value = snapshots[4]
        table = Mock()
        table.snapshot_manager.return_value = manager

        self.assertIs(
            _resolve_creation_timestamp_snapshot(table, 123),
            snapshots[3],
        )

        manager.earlier_than_time_mills.return_value = 4
        self.assertIsNone(_resolve_creation_timestamp_snapshot(table, 123))

    def test_creation_time_modes_are_mutually_exclusive(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_CREATION_TIMESTAMP.value,
            CoreOptions.SCAN_CREATION_TIME_MILLIS.key(): "123",
            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "456",
        })

        with self.assertRaisesRegex(ValueError, "scan.file-creation-time-millis"):
            scan._validate_scan_mode()

    def test_full_mode_maps_to_latest_full_with_deprecation_warning(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.FULL.value,
        })

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.assertEqual(options.startup_mode(), StartupMode.LATEST_FULL)

        self.assertEqual(len(caught), 1)
        self.assertTrue(issubclass(caught[0].category, DeprecationWarning))


if __name__ == '__main__':
    unittest.main()
