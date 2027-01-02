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

"""
Tests for SnapshotManager batch lookahead functionality.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO, LocalMemoryCacheManager
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.snapshot_manager import SnapshotManager


def _create_mock_snapshot(snapshot_id: int, commit_kind: str = "APPEND"):
    """Helper to create a mock snapshot."""
    from pypaimon.snapshot.snapshot import Snapshot
    snapshot = Mock(spec=Snapshot)
    snapshot.id = snapshot_id
    snapshot.commit_kind = commit_kind
    snapshot.time_millis = 1000000 + snapshot_id
    return snapshot


def _create_mock_snapshot_with_time(snapshot_id: int, time_millis: int):
    snapshot = _create_mock_snapshot(snapshot_id)
    snapshot.time_millis = time_millis
    return snapshot


def _create_mock_snapshot_with_watermark(snapshot_id: int, watermark):
    snapshot = _create_mock_snapshot(snapshot_id)
    snapshot.watermark = watermark
    return snapshot


def _build_manager(file_io):
    from pypaimon.execution.python.snapshot_manager import SnapshotManager
    return SnapshotManager(file_io, "/tmp/test_table")


class SnapshotManagerTest(unittest.TestCase):
    """Tests for SnapshotManager batch lookahead methods."""

    def test_rest_snapshot_response_can_be_empty(self):
        from pypaimon.execution.python.rest.api_response import GetTableSnapshotResponse
        from pypaimon.common.json_util import JSON
        for payload in ('{}', '{"snapshot": null}'):
            self.assertIsNone(JSON.from_json(payload, GetTableSnapshotResponse).get_snapshot())

    def test_only_unsupported_rest_snapshot_loader_falls_back(self):
        from pypaimon.execution.python.rest.rest_exception import NotImplementedException, RESTException
        from pypaimon.execution.python.snapshot.snapshot_loader import SnapshotLoader
        from pypaimon.execution.python.snapshot_manager import SnapshotManager
        catalog_loader = Mock()
        catalog_loader.load.return_value.load_snapshot.side_effect = NotImplementedError('unsupported')
        manager = SnapshotManager(Mock(), '/table', snapshot_loader=SnapshotLoader(catalog_loader, Mock()))
        snapshot = _create_mock_snapshot(2)
        manager._get_latest_snapshot_from_filesystem = Mock(return_value=snapshot)
        self.assertIs(manager.get_latest_snapshot(), snapshot)
        manager._get_latest_snapshot_from_filesystem.assert_called_once()
        manager._get_latest_snapshot_from_filesystem.reset_mock()
        for error in (RESTException('unavailable'), NotImplementedException('unavailable')):
            catalog_loader.load.return_value.load_snapshot.side_effect = error
            with self.assertRaisesRegex(RuntimeError, 'unavailable'):
                manager.get_latest_snapshot()
            manager._get_latest_snapshot_from_filesystem.assert_not_called()

    def test_find_next_scannable_returns_first_matching(self):
        """find_next_scannable should return the first snapshot that passes should_scan."""
        file_io = Mock()
        file_io.exists_batch.return_value = {
            "/tmp/test_table/snapshot/snapshot-5": True,
            "/tmp/test_table/snapshot/snapshot-6": True,
            "/tmp/test_table/snapshot/snapshot-7": True,
        }

        snapshots = {
            5: _create_mock_snapshot(5, "COMPACT"),
            6: _create_mock_snapshot(6, "COMPACT"),
            7: _create_mock_snapshot(7, "APPEND"),
        }

        manager = _build_manager(file_io)
        manager.get_snapshot_by_id = lambda sid: snapshots.get(sid)

        def should_scan(snapshot):
            return snapshot.commit_kind == "APPEND"

        result, next_id, skipped_count = manager.find_next_scannable(5, should_scan, lookahead_size=5)

        self.assertEqual(result.id, 7)
        self.assertEqual(next_id, 8)
        self.assertEqual(skipped_count, 2)

    def test_find_next_scannable_returns_none_when_no_snapshot_exists(self):
        """find_next_scannable should return None when no snapshot exists at start_id."""
        file_io = Mock()
        file_io.exists_batch.return_value = {}

        manager = _build_manager(file_io)

        def should_scan(snapshot):
            return True

        result, next_id, skipped_count = manager.find_next_scannable(5, should_scan, lookahead_size=5)

        self.assertIsNone(result)
        self.assertEqual(next_id, 5)
        self.assertEqual(skipped_count, 0)

    def test_find_next_scannable_continues_when_all_skipped(self):
        """When all lookahead snapshots are skipped, next_id should be start+lookahead."""
        file_io = Mock()
        file_io.exists_batch.return_value = {
            "/tmp/test_table/snapshot/snapshot-5": True,
            "/tmp/test_table/snapshot/snapshot-6": True,
            "/tmp/test_table/snapshot/snapshot-7": True,
        }

        snapshots = {
            5: _create_mock_snapshot(5, "COMPACT"),
            6: _create_mock_snapshot(6, "COMPACT"),
            7: _create_mock_snapshot(7, "COMPACT"),
        }

        manager = _build_manager(file_io)
        manager.get_snapshot_by_id = lambda sid: snapshots.get(sid)

        def should_scan(snapshot):
            return snapshot.commit_kind == "APPEND"

        result, next_id, skipped_count = manager.find_next_scannable(5, should_scan, lookahead_size=3)

        self.assertIsNone(result)
        self.assertEqual(next_id, 8)
        self.assertEqual(skipped_count, 3)

    def test_earlier_or_equal_time_mills_skips_missing_earliest_snapshot(self):
        """earlier_or_equal_time_mills should retry if earliest snapshot disappeared."""
        file_io = Mock()
        file_io.exists.return_value = True
        file_io.read_file_utf8.return_value = "1"

        snapshots = {
            2: _create_mock_snapshot_with_time(2, 2000),
            3: _create_mock_snapshot_with_time(3, 3000),
        }

        manager = _build_manager(file_io)
        manager.get_latest_snapshot = lambda: snapshots[3]
        manager.get_snapshot_by_id = lambda sid: snapshots.get(sid)

        result = manager.earlier_or_equal_time_mills(2500)

        self.assertEqual(result.id, 2)

    def test_try_get_earliest_snapshot_retries_beyond_one_hundred_missing_snapshots(self):
        file_io = Mock()
        file_io.exists.return_value = True
        file_io.read_file_utf8.return_value = "1"

        snapshot = _create_mock_snapshot_with_time(105, 105000)

        manager = _build_manager(file_io)
        manager.get_snapshot_by_id = lambda sid: snapshot if sid == 105 else None

        result = manager.try_get_earliest_snapshot()

        self.assertEqual(result.id, 105)

    def test_try_get_earliest_snapshot_throws_when_retry_exhausted(self):
        file_io = Mock()
        file_io.exists.return_value = True
        file_io.read_file_utf8.return_value = "1"

        manager = _build_manager(file_io)
        manager.get_snapshot_by_id = lambda sid: None

        with self.assertRaisesRegex(RuntimeError, "Cannot find earliest snapshot"):
            manager.try_get_earliest_snapshot()


class SnapshotManagerEarlierThanTest(unittest.TestCase):
    """Java TimeTravelUtil.earlierThanTimeMills semantics for batch reads."""

    def _manager(self, snapshots):
        file_io = Mock()
        file_io.exists.return_value = True
        file_io.read_file_utf8.return_value = "1"
        manager = _build_manager(file_io)
        latest_id = max(snapshots)
        manager.get_latest_snapshot = lambda: snapshots[latest_id]
        manager.get_snapshot_by_id = lambda sid: snapshots.get(sid)
        return manager

    def test_returns_latest_snapshot_strictly_before_timestamp(self):
        manager = self._manager({
            2: _create_mock_snapshot_with_time(2, 2000),
            3: _create_mock_snapshot_with_time(3, 3000),
        })

        self.assertEqual(manager.earlier_than_time_mills(2500), 2)
        self.assertEqual(manager.earlier_than_time_mills(3000), 2)
        self.assertEqual(manager.earlier_than_time_mills(4000), 3)

    def test_equal_earliest_timestamp_starts_at_that_snapshot(self):
        manager = self._manager({
            2: _create_mock_snapshot_with_time(2, 2000),
            3: _create_mock_snapshot_with_time(3, 3000),
        })

        # id + 1 must point back at the earliest snapshot itself.
        self.assertEqual(manager.earlier_than_time_mills(2000), 1)

    def test_returns_none_when_every_snapshot_is_newer(self):
        manager = self._manager({
            2: _create_mock_snapshot_with_time(2, 2000),
            3: _create_mock_snapshot_with_time(3, 3000),
        })

        self.assertIsNone(manager.earlier_than_time_mills(1999))
        self.assertIsNone(manager.earlier_than_time_mills(0))


class SnapshotManagerWatermarkTest(unittest.TestCase):
    """Java SnapshotManager.laterOrEqualWatermark semantics."""

    def _manager(self, snapshots):
        manager = _build_manager(Mock())
        manager.list_snapshot_ids = Mock(return_value=sorted(snapshots))
        manager.get_snapshot_by_id = lambda snapshot_id: snapshots.get(snapshot_id)
        manager.get_latest_snapshot = lambda: snapshots[max(snapshots)]
        manager.try_get_earliest_snapshot = lambda *args: snapshots[min(snapshots)]
        return manager

    def test_missing_watermarks_inherit_nearest_earlier_value(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, 10),
            2: _create_mock_snapshot_with_watermark(2, 20),
            3: _create_mock_snapshot_with_watermark(3, None),
            4: _create_mock_snapshot_with_watermark(4, None),
            5: _create_mock_snapshot_with_watermark(5, None),
        })

        self.assertEqual(manager.later_or_equal_watermark(15).id, 2)
        self.assertEqual(manager.later_or_equal_watermark(20).id, 2)
        self.assertEqual(manager.later_or_equal_watermark(10).id, 1)
        self.assertIsNone(manager.later_or_equal_watermark(25))

    def test_no_snapshot_returns_none(self):
        manager = _build_manager(Mock())
        manager.get_latest_snapshot = lambda: None

        self.assertIsNone(manager.later_or_equal_watermark(0))

    def test_catalog_latest_snapshot_bounds_the_search(self):
        snap1 = _create_mock_snapshot_with_watermark(1, 10)
        snap2 = _create_mock_snapshot_with_watermark(2, 20)
        manager = self._manager({1: snap1, 2: snap2})
        # The loader has published only snapshot 1; snapshot 2 is already
        # visible in storage but must not be selected.
        manager.get_latest_snapshot = lambda: snap1
        manager.try_get_earliest_snapshot = lambda *args: snap1

        self.assertIsNone(manager.later_or_equal_watermark(15))
        self.assertEqual(manager.later_or_equal_watermark(5).id, 1)
        manager.list_snapshot_ids.assert_not_called()

    def test_min_value_is_a_missing_watermark(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, -(1 << 63)),
            2: _create_mock_snapshot_with_watermark(2, 20),
            3: _create_mock_snapshot_with_watermark(3, None),
        })

        self.assertEqual(manager.later_or_equal_watermark(15).id, 2)
        self.assertIsNone(manager.later_or_equal_watermark(25))

    def test_repeated_watermarks_return_the_earliest(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, 10),
            2: _create_mock_snapshot_with_watermark(2, 20),
            3: _create_mock_snapshot_with_watermark(3, 20),
            4: _create_mock_snapshot_with_watermark(4, None),
        })

        self.assertEqual(manager.later_or_equal_watermark(20).id, 2)

    def test_snapshot_id_gaps_are_skipped(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, 10),
            4: _create_mock_snapshot_with_watermark(4, 20),
            8: _create_mock_snapshot_with_watermark(8, None),
        })

        # The contiguous fast path hits the missing IDs 2/3 and must fall
        # back to the retained ID list.
        self.assertEqual(manager.later_or_equal_watermark(15).id, 4)
        self.assertEqual(manager.later_or_equal_watermark(0).id, 1)
        self.assertIsNone(manager.later_or_equal_watermark(25))
        manager.list_snapshot_ids.assert_called()

    def test_gap_fallback_respects_the_earliest_bound(self):
        snap1 = _create_mock_snapshot_with_watermark(1, 10)
        snap3 = _create_mock_snapshot_with_watermark(3, None)
        snap5 = _create_mock_snapshot_with_watermark(5, 20)
        manager = self._manager({1: snap1, 3: snap3, 5: snap5})
        # EARLIEST points at snapshot 3; snapshot 1 is a stale file below it.
        # The fast path hits the missing ID 4 and must not fall back to 1.
        manager.try_get_earliest_snapshot = lambda *args: snap3
        manager.get_latest_snapshot = lambda: snap5

        self.assertEqual(manager.later_or_equal_watermark(10).id, 5)
        self.assertIsNone(manager.later_or_equal_watermark(25))
        manager.list_snapshot_ids.assert_called()

    def test_leading_missing_watermarks_are_skipped(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, None),
            2: _create_mock_snapshot_with_watermark(2, None),
            3: _create_mock_snapshot_with_watermark(3, 30),
        })

        self.assertEqual(manager.later_or_equal_watermark(15).id, 3)
        self.assertIsNone(manager.later_or_equal_watermark(40))

    def test_all_missing_watermarks_return_none(self):
        manager = self._manager({
            1: _create_mock_snapshot_with_watermark(1, None),
            2: _create_mock_snapshot_with_watermark(2, None),
        })

        self.assertIsNone(manager.later_or_equal_watermark(0))


def _file_info(path):
    info = Mock()
    info.path = path
    return info


class SnapshotManagerFilesystemHintTest(unittest.TestCase):
    """Tests for _get_latest_snapshot_from_filesystem hint reconciliation."""

    SNAP_DIR = "/tmp/test_table/snapshot"
    LATEST = "/tmp/test_table/snapshot/LATEST"

    def _snap(self, n):
        return "{}/snapshot-{}".format(self.SNAP_DIR, n)

    def test_ignores_stale_latest_hint(self):
        # LATEST still points to snapshot 1 but snapshot 2 was committed (a
        # lagging _commit_latest_hint); the newer snapshot must win.
        present = {self.SNAP_DIR, self.LATEST, self._snap(1), self._snap(2)}
        file_io = Mock()
        file_io.exists.side_effect = lambda p: p in present
        file_io.read_file_utf8.side_effect = (
            lambda p: "1" if p == self.LATEST else "content-" + p.rsplit("-", 1)[-1])
        file_io.list_status.return_value = [
            _file_info(self._snap(1)), _file_info(self._snap(2))]
        manager = _build_manager(file_io)
        with patch(
                'pypaimon.execution.python.snapshot_manager.JSON.from_json',
                side_effect=lambda content, cls: content):
            result = manager._get_latest_snapshot_from_filesystem()
        self.assertEqual(result, "content-2")

    def test_fails_closed_when_hint_unreadable_and_listing_empty(self):
        # LATEST exists (the table is non-empty) but cannot be read, and the
        # listing came back empty (e.g. a swallowed PermissionError). Returning
        # None here would let the immutable-option guard fail open.
        present = {self.SNAP_DIR, self.LATEST}
        file_io = Mock()
        file_io.exists.side_effect = lambda p: p in present

        def _read(p):
            if p == self.LATEST:
                raise IOError("permission denied")
            raise AssertionError("unexpected read of " + p)

        file_io.read_file_utf8.side_effect = _read
        file_io.list_status.return_value = []
        manager = _build_manager(file_io)
        with self.assertRaises(RuntimeError):
            manager._get_latest_snapshot_from_filesystem()

    def test_returns_none_when_table_genuinely_empty(self):
        # No LATEST and no snapshot files: a real empty table, not an error.
        present = {self.SNAP_DIR}
        file_io = Mock()
        file_io.exists.side_effect = lambda p: p in present
        file_io.read_file_utf8.side_effect = FileNotFoundError(self.LATEST)
        file_io.list_status.return_value = []
        manager = _build_manager(file_io)
        self.assertIsNone(manager._get_latest_snapshot_from_filesystem())

    def test_missing_directory_does_not_require_legacy_oss_listing(self):
        from pypaimon.execution.python.filesystem.pyarrow_file_io import LegacyOssDirectoryListingError

        file_io = Mock()
        file_io.read_file_utf8.side_effect = FileNotFoundError(self.LATEST)
        file_io.exists.return_value = False
        file_io.list_status.side_effect = LegacyOssDirectoryListingError('listing unsupported')
        manager = _build_manager(file_io)
        self.assertIsNone(manager.get_latest_snapshot())
        file_io.exists.assert_called_once_with(self.SNAP_DIR)
        file_io.list_status.assert_not_called()

    def test_missing_hint_directory_probe_errors_propagate(self):
        for error in (PermissionError('directory access denied'), TimeoutError('directory timeout')):
            with self.subTest(error=type(error).__name__):
                file_io = Mock()
                file_io.read_file_utf8.side_effect = FileNotFoundError(self.LATEST)
                file_io.exists.side_effect = error
                file_io.list_status.return_value = []
                manager = _build_manager(file_io)
                with self.assertRaises(type(error)):
                    manager.get_latest_snapshot()
                file_io.list_status.assert_not_called()


class SnapshotManagerLatestReadTest(unittest.TestCase):
    """Latest resolution must observe commits and expiration even with cached bytes."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.file_io = LocalFileIO()
        self.manager = SnapshotManager(self.file_io, str(self.root))
        self.hint = Path(self.manager.latest_file)

    def _write_snapshot(self, snapshot_id):
        path = Path(self.manager.get_snapshot_path(snapshot_id))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({
            'version': 3, 'id': snapshot_id, 'schemaId': 0,
            'baseManifestList': 'manifest-list-base-{}'.format(snapshot_id),
            'deltaManifestList': 'manifest-list-delta-{}'.format(snapshot_id),
            'totalRecordCount': snapshot_id * 10, 'deltaRecordCount': 10,
            'commitUser': 'latest-read-test', 'commitIdentifier': snapshot_id,
            'commitKind': 'APPEND', 'timeMillis': snapshot_id * 1000,
        }), encoding='utf-8')
        return path

    def test_direct_oss_snapshot_reads_without_preflight(self):
        from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO

        io = object.__new__(OssFileIO)
        manager = SnapshotManager(io, 'oss://bucket/table')
        io.exists = Mock()
        io.read_file_utf8 = Mock(return_value=self._write_snapshot(1).read_text())
        self.assertEqual(1, manager.get_snapshot_by_id(1).id)
        io.read_file_utf8.assert_called_once_with(manager.get_snapshot_path(1))

        cached = CachingFileIO(io, LocalMemoryCacheManager(1024 * 1024))
        io.exists.return_value = False
        self.assertIsNone(SnapshotManager(cached, 'oss://bucket/table').get_snapshot_by_id(1))
        io.exists.assert_called_once_with(manager.get_snapshot_path(1))
        io.exists.reset_mock()

        io.read_file_utf8.side_effect = FileNotFoundError()
        self.assertIsNone(manager.get_snapshot_by_id(1))
        io.read_file_utf8.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            manager.get_snapshot_by_id(1)
        io.exists.assert_not_called()

        # Some providers report a missing object as an untyped I/O error.
        io.read_file_utf8.side_effect = OSError('read failed')
        io.exists.side_effect = [False, True]
        self.assertIsNone(manager.get_snapshot_by_id(1))
        with self.assertRaisesRegex(OSError, 'read failed'):
            manager.get_snapshot_by_id(1)

    def test_valid_hint_reads_without_directory_or_hint_preflight(self):
        self._write_snapshot(1)
        self.hint.write_text('1', encoding='utf-8')
        with patch.object(self.file_io, 'exists', wraps=self.file_io.exists) as exists:
            with patch.object(self.file_io, 'list_status', wraps=self.file_io.list_status) as listing:
                snapshot = self.manager.get_latest_snapshot()
        self.assertEqual(1, snapshot.id)
        self.assertEqual(10, snapshot.total_record_count)
        self.assertEqual('manifest-list-base-1', snapshot.base_manifest_list)
        listing.assert_not_called()
        self.assertEqual([self.manager.get_snapshot_path(1), self.manager.get_snapshot_path(2)],
                         [call[0][0] for call in exists.call_args_list])

    def test_same_manager_observes_commits_with_stale_hint(self):
        self._write_snapshot(1)
        self.hint.write_text('1', encoding='utf-8')
        self.assertEqual(1, self.manager.get_latest_snapshot().id)
        self._write_snapshot(2)
        self._write_snapshot(3)
        self.assertEqual(3, self.manager.get_latest_snapshot().id)

    def test_cached_snapshot_bytes_do_not_resurrect_expired_snapshot(self):
        expired = self._write_snapshot(1)
        self.hint.write_text('1', encoding='utf-8')
        cache = CachingFileIO(self.file_io, LocalMemoryCacheManager(1024 * 1024))
        manager = SnapshotManager(cache, str(self.root))
        self.assertEqual(1, manager.get_latest_snapshot().id)
        cached_content = cache.read_file_utf8(str(expired))
        # Delete outside the wrapper, as another process running snapshot GC would.
        expired.unlink()
        self.assertEqual(cached_content, cache.read_file_utf8(str(expired)))
        with self.assertRaisesRegex(RuntimeError, 'none could be resolved'):
            manager.get_latest_snapshot()
        self._write_snapshot(3)
        self.assertEqual(3, manager.get_latest_snapshot().id)

    def test_missing_empty_and_corrupt_hints_reconcile_real_files(self):
        self._write_snapshot(2)
        for content in (None, '', 'not-an-id'):
            with self.subTest(content=content):
                if content is None:
                    if self.hint.exists():
                        self.hint.unlink()
                else:
                    self.hint.write_text(content, encoding='utf-8')
                self.assertEqual(2, self.manager.get_latest_snapshot().id)

    def test_empty_table_and_corrupt_hint_are_distinct(self):
        self.assertIsNone(self.manager.get_latest_snapshot())
        # Some FileIO implementations raise instead of returning an empty listing.
        with patch.object(self.file_io, 'list_status', side_effect=FileNotFoundError('directory removed')):
            self.assertIsNone(self.manager.get_latest_snapshot())
        self.hint.parent.mkdir()
        self.assertIsNone(self.manager.get_latest_snapshot())
        self.hint.write_text('not-an-id', encoding='utf-8')
        with self.assertRaisesRegex(RuntimeError, 'none could be resolved'):
            self.manager.get_latest_snapshot()
        with patch.object(self.file_io, 'list_status', side_effect=FileNotFoundError('directory removed')):
            with self.assertRaisesRegex(RuntimeError, 'none could be resolved'):
                self.manager.get_latest_snapshot()

    def test_unreadable_hint_never_turns_an_unresolved_table_into_empty(self):
        self._write_snapshot(1)
        self.hint.write_text('1', encoding='utf-8')
        real_read = self.file_io.read_file_utf8

        def read(path):
            if path == str(self.hint):
                raise PermissionError('hint access denied')
            return real_read(path)

        with patch.object(self.file_io, 'read_file_utf8', side_effect=read):
            # Existing behavior permits recovery using a readable listed snapshot.
            self.assertEqual(1, self.manager.get_latest_snapshot().id)
            with patch.object(self.file_io, 'list_status', return_value=[]):
                with self.assertRaisesRegex(RuntimeError, 'hint access denied'):
                    self.manager.get_latest_snapshot()

    def test_snapshot_probe_and_listing_errors_propagate(self):
        self._write_snapshot(1)
        self.hint.write_text('1', encoding='utf-8')
        real_exists = self.file_io.exists
        for snapshot_id in (1, 2):
            with self.subTest(snapshot_id=snapshot_id):
                denied = self.manager.get_snapshot_path(snapshot_id)

                def exists(path):
                    if path == denied:
                        raise PermissionError('snapshot access denied')
                    return real_exists(path)

                with patch.object(self.file_io, 'exists', side_effect=exists):
                    with self.assertRaisesRegex(PermissionError, 'snapshot access denied'):
                        self.manager.get_latest_snapshot()
        self.hint.unlink()
        with patch.object(self.file_io, 'list_status', side_effect=TimeoutError('listing timeout')):
            with self.assertRaisesRegex(TimeoutError, 'listing timeout'):
                self.manager.get_latest_snapshot()


if __name__ == '__main__':
    unittest.main()
