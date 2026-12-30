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

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.execution.python.read.scan_config import _validate_scan_mode


def _scan(options):
    table = Mock()
    table.options = CoreOptions.from_dict(options)
    return table


class TableScanModeTest(unittest.TestCase):

    def test_from_timestamp_requires_timestamp_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_TIMESTAMP.value,
        })

        with self.assertRaisesRegex(
                ValueError,
                "neither scan.timestamp-millis nor scan.timestamp is set"):
            _validate_scan_mode(scan)

    def test_latest_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.LATEST.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            _validate_scan_mode(scan)

    def test_latest_delta_accepts_no_companion_options(self):
        values = {CoreOptions.SCAN_MODE.key(): StartupMode.LATEST_DELTA.value}

        self.assertEqual(py_options.startup_mode(CoreOptions.from_dict(values)),
                         StartupMode.LATEST_DELTA)
        _validate_scan_mode(_scan(values))

    def test_latest_delta_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.LATEST_DELTA.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            _validate_scan_mode(scan)

    def test_latest_delta_rejects_incremental_options(self):
        for key in ('incremental-between-scan-mode', 'incremental-between-tag-to-snapshot'):
            with self.subTest(option=key), self.assertRaisesRegex(ValueError, key):
                _validate_scan_mode(_scan({'scan.mode': 'latest-delta', key: 'true'}))

    def test_default_with_timestamp_millis_resolves_to_from_timestamp(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.DEFAULT.value,
            CoreOptions.SCAN_TIMESTAMP_MILLIS.key(): "123",
        })

        self.assertEqual(py_options.startup_mode(options), StartupMode.FROM_TIMESTAMP)
        _validate_scan_mode(_scan(options.options.to_map()))

    def test_default_with_snapshot_id_resolves_to_from_snapshot(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.DEFAULT.value,
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        self.assertEqual(py_options.startup_mode(options), StartupMode.FROM_SNAPSHOT)
        _validate_scan_mode(_scan(options.options.to_map()))

    def test_incremental_selector_startup_mode(self):
        for key in ('incremental-between', 'incremental-between-timestamp', 'incremental-to-auto-tag'):
            with self.subTest(key=key):
                scan = _scan({key: '1,2'})
                self.assertEqual(py_options.startup_mode(scan.options), StartupMode.INCREMENTAL)
                _validate_scan_mode(scan)

    def test_incremental_selector_requires_exactly_one_range(self):
        for ranges in ({}, {'incremental-between': '1,2', 'incremental-between-timestamp': '100,200'},
                       {'incremental-between': '1,2', 'incremental-to-auto-tag': 'tag2'}):
            with self.subTest(ranges=ranges):
                scan = _scan(dict(ranges, **{'scan.mode': 'incremental'}))
                with self.assertRaisesRegex(ValueError, 'must set only one key'):
                    _validate_scan_mode(scan)

    def test_incremental_selector_conflicts_with_time_travel(self):
        for key in ('incremental-between', 'incremental-to-auto-tag'):
            for scan_options in ({'scan.snapshot-id': '1'}, {'scan.mode': 'latest-full'}):
                with self.subTest(key=key, scan_options=scan_options):
                    with self.assertRaisesRegex(ValueError, key):
                        _validate_scan_mode(_scan(dict(scan_options, **{key: '1,2'})))

    def test_incremental_between_format(self):
        for value in ('', '1', '1,', ',', '1,2,3'):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, 'The incremental-between must specific'):
                    py_options.incremental_between(CoreOptions.from_dict({'incremental-between': value}))
        options = CoreOptions.from_dict({'incremental-between': '1,2,'})
        self.assertEqual(py_options.incremental_between(options), ('1', '2'))

    def test_unsupported_scan_modes_raise_value_error(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.COMPACTED_FULL.value,
        })

        with self.assertRaisesRegex(ValueError, "not yet supported"):
            _validate_scan_mode(scan)

    def test_from_file_creation_time_requires_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
        })

        with self.assertRaisesRegex(
                ValueError, "scan.file-creation-time-millis is not set"):
            _validate_scan_mode(scan)

    def test_from_file_creation_time_accepts_option(self):
        values = {
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123",
        }

        self.assertEqual(py_options.startup_mode(CoreOptions.from_dict(values)),
                         StartupMode.FROM_FILE_CREATION_TIME)
        _validate_scan_mode(_scan(values))

    def test_from_file_creation_time_option_selects_mode_by_default(self):
        values = {CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123"}

        self.assertEqual(py_options.startup_mode(CoreOptions.from_dict(values)),
                         StartupMode.FROM_FILE_CREATION_TIME)
        _validate_scan_mode(_scan(values))

    def test_from_file_creation_time_conflicts_with_snapshot_id(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): "123",
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "1",
        })

        with self.assertRaisesRegex(ValueError, "scan.snapshot-id"):
            _validate_scan_mode(scan)

    def test_from_creation_timestamp_requires_option(self):
        scan = _scan({
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_CREATION_TIMESTAMP.value,
        })

        with self.assertRaisesRegex(
                ValueError, "scan.creation-time-millis is not set"):
            _validate_scan_mode(scan)

    def test_from_creation_timestamp_accepts_option(self):
        values = {
            CoreOptions.SCAN_MODE.key(): StartupMode.FROM_CREATION_TIMESTAMP.value,
            CoreOptions.SCAN_CREATION_TIME_MILLIS.key(): "123",
        }

        self.assertEqual(py_options.startup_mode(CoreOptions.from_dict(values)),
                         StartupMode.FROM_CREATION_TIMESTAMP)
        _validate_scan_mode(_scan(values))

    def test_creation_time_modes_allow_data_evolution(self):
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

                _validate_scan_mode(scan)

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
            _validate_scan_mode(scan)

    def test_full_mode_maps_to_latest_full_with_deprecation_warning(self):
        options = CoreOptions.from_dict({
            CoreOptions.SCAN_MODE.key(): StartupMode.FULL.value,
        })

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.assertEqual(py_options.startup_mode(options), StartupMode.LATEST_FULL)

        self.assertEqual(len(caught), 1)
        self.assertTrue(issubclass(caught[0].category, DeprecationWarning))


if __name__ == '__main__':
    unittest.main()
