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

"""Python file scanner construction for the public TableScan."""

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import ChangelogProducer, StartupMode
from pypaimon.execution.python.common.table_options import IncrementalBetweenScanMode
from contextlib import contextmanager
from functools import partial
from threading import local

from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.execution.python.read.auth_support import (
    authorization_columns, authorize, prune_scanner_by_auth, table_query_auth, wrap_plan_with_auth)

from pypaimon.read.file_scanner import FileScanner as PublicFileScanner
from pypaimon.read.scan_request import ScanRequest, capture_row_ranges
from pypaimon.read.push_down_utils import predicate_field_names
from pypaimon.execution.python.read.scan_config import resolve_incremental_snapshot_range
from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
from pypaimon.utils.range import Range


def _resolve_creation_timestamp_snapshot(table, creation_time_millis):
    """Resolve the first retained snapshot committed at or after the timestamp.

    Mirrors Java ``AbstractDataTableScan.createCreationTimestampStartingScanner``
    for batch reads. ``None`` means every retained snapshot is older, so the
    caller falls back to the latest snapshot with a file creation-time filter.
    """
    from pypaimon.execution.python.snapshot.time_travel_util import resolve_creation_timestamp_snapshot
    return resolve_creation_timestamp_snapshot(
        table.snapshot_manager(), creation_time_millis)


class PythonTableScan:
    """Plan with Python's file scanner and the public scan configuration."""

    def __init__(self, scan):
        self._scan = scan
        self._query_auth_fn = table_query_auth(scan.table)
        self._file_scanner_cache = None
        self._configuration = None

    def _scan_request(self):
        scan = self._scan
        scanner = scan._file_scanner
        if scanner is None or isinstance(scanner, PublicFileScanner):
            return scan._scan_request()
        # Only Python supports a user-supplied scanner.
        row_ranges = getattr(scanner, '_row_ranges', None)
        chunk_shuffle = getattr(scanner, 'chunk_shuffle', None)
        return ScanRequest(
            read_predicate=scan.predicate,
            read_limit=scan.limit,
            partition_filter=scan.partition_predicate,
            read_type=tuple(scan._read_type) if scan._read_type is not None else None,
            is_primary_key_table=scan.table.is_primary_key_table,
            data_evolution=scanner.data_evolution,
            idx_of_this_subtask=scanner.idx_of_this_subtask,
            number_of_para_subtasks=scanner.number_of_para_subtasks,
            start_pos_of_this_subtask=scanner.start_pos_of_this_subtask,
            end_pos_of_this_subtask=scanner.end_pos_of_this_subtask,
            chunk_shuffle=tuple(chunk_shuffle) if chunk_shuffle is not None else None,
            global_index_result=scanner._global_index_result,
            row_ranges=capture_row_ranges(row_ranges),
        )

    def _authorize(self, all_columns=False):
        scan = self._scan
        if self._query_auth_fn is None:
            return None
        request = self._scan_request()
        return authorize(scan.table, self._query_auth_fn, None if all_columns else scan._read_type,
                         request.read_predicate, request.partition_filter)

    def _create_file_scanner(self, request) -> FileScanner:
        scan = self._scan
        options = scan.table.options.options
        snapshot_manager = scan.table.snapshot_manager()
        manifest_list_manager = ManifestListManager(scan.table)

        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil, SCAN_KEYS
        startup_mode = py_options.startup_mode(scan.table.options)
        has_time_travel = any(options.contains_key(key) for key in SCAN_KEYS)
        scanner = partial(FileScanner, scan.table, predicate=request.read_predicate,
                          limit=request.read_limit, partition_predicate=request.partition_filter)

        if startup_mode == StartupMode.LATEST_DELTA:
            # Java's IncrementalDeltaStartingScanner does not search backwards
            # for an APPEND snapshot: a latest COMPACT or OVERWRITE commit is
            # an empty delta.
            latest_snapshot = TimeTravelUtil.resolve_snapshot(scan.table)
            if latest_snapshot is None or latest_snapshot.commit_kind != "APPEND":
                return scanner(lambda: ([], latest_snapshot))

            def latest_delta_manifests():
                return manifest_list_manager.read_delta(latest_snapshot), latest_snapshot

            return scanner(latest_delta_manifests, is_streaming=True)

        if startup_mode == StartupMode.INCREMENTAL:
            snapshot_range = resolve_incremental_snapshot_range(scan.table)
            if snapshot_range is None:
                return scanner(lambda: ([], None))
            start_id, end_id = snapshot_range
            mode = scan.table.options.get(py_options.INCREMENTAL_BETWEEN_SCAN_MODE)
            if mode == IncrementalBetweenScanMode.DIFF:
                raise NotImplementedError("incremental-between-scan-mode 'diff' is not supported in pypaimon.")
            changelog = (mode == IncrementalBetweenScanMode.CHANGELOG
                         or (mode == IncrementalBetweenScanMode.AUTO
                             and scan.table.options.get(CoreOptions.CHANGELOG_PRODUCER) != ChangelogProducer.NONE))

            def incremental_manifest():
                snapshots_in_range = []
                end_snapshot = snapshot_manager.get_snapshot_by_id(end_id) if end_id >= 1 else None
                for snapshot_id in range(start_id + 1, end_id + 1):
                    snapshot = snapshot_manager.get_snapshot_by_id(snapshot_id)
                    end_snapshot = snapshot
                    if (snapshot.commit_kind != "OVERWRITE" and snapshot.changelog_manifest_list
                            if changelog else snapshot.commit_kind == "APPEND"):
                        snapshots_in_range.append(snapshot)

                manifests = []

                for snapshot in snapshots_in_range:
                    manifest_files = (manifest_list_manager.read_changelog(snapshot) if changelog else
                                      manifest_list_manager.read_delta(snapshot))
                    manifests.extend(manifest_files)
                return manifests, end_snapshot

            return scanner(incremental_manifest, is_streaming=True)

        skip_level0 = py_options.batch_scan_skip_level0(scan.table.options)
        if startup_mode in (StartupMode.FROM_FILE_CREATION_TIME,
                            StartupMode.FROM_CREATION_TIMESTAMP):
            starting_snapshot = None
            if startup_mode == StartupMode.FROM_FILE_CREATION_TIME:
                creation_time_millis = scan.table.options.get(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS)
            else:
                creation_time_millis = scan.table.options.get(CoreOptions.SCAN_CREATION_TIME_MILLIS)
                starting_snapshot = _resolve_creation_timestamp_snapshot(
                    scan.table, creation_time_millis)

            if starting_snapshot is not None:
                def starting_snapshot_manifests():
                    return manifest_list_manager.read_all(starting_snapshot), starting_snapshot

                return scanner(starting_snapshot_manifests, skip_level0=skip_level0)

            def latest_manifests_with_creation_filter():
                snapshot = TimeTravelUtil.resolve_snapshot(scan.table)
                return manifest_list_manager.read_all(snapshot), snapshot

            return scanner(latest_manifests_with_creation_filter,
                           skip_level0=skip_level0, file_creation_time_millis=creation_time_millis)

        if has_time_travel:
            def time_travel_manifest_scanner():
                snapshot = TimeTravelUtil.resolve_snapshot(scan.table)
                if snapshot is None and not scan.table.is_snapshot_pinned():
                    raise ValueError(
                        "Could not resolve time travel snapshot from scan options."
                    )
                return manifest_list_manager.read_all(snapshot), snapshot

            return scanner(time_travel_manifest_scanner, skip_level0=skip_level0)

        def all_manifests():
            snapshot = TimeTravelUtil.resolve_snapshot(scan.table)
            return manifest_list_manager.read_all(snapshot), snapshot

        return scanner(all_manifests, skip_level0=skip_level0)

    def file_scanner_call(self, scanner, method):
        """Delegate an explicit public base method without invoking its hook again."""
        hook = getattr(_file_scanner_calls, 'hook', None)
        if hook is not None and hook[0] is scanner and hook[1] == method:
            for configuration, delegate in reversed(getattr(_file_scanner_calls, 'delegates', ())):
                if configuration is scanner:
                    return delegate(method)
        # Calling a different public operation is a new authorization boundary:
        # a projected-row grant must never authorize an explicit raw-file request.
        if method == 'plan_files':
            return self._scan_files(scanner, base=True)
        return self._run_file_scan(method, self._authorize(), base=True)

    def _file_scanner(self):
        """Return the private Python scanner without entering public dispatch."""
        scan = self._scan
        public_scanner = getattr(scan, '_file_scanner', None)
        if public_scanner is not None and not isinstance(public_scanner, PublicFileScanner):
            return public_scanner
        request = self._scan_request()
        scanner = self._file_scanner_cache
        # Mutable public range/configuration containers can change without a
        # facade setter. Refresh this backend's scanner from the captured values
        # while retaining Python selection and applying authorization afterward.
        if scanner is None or self._configuration != request:
            scanner = self._create_file_scanner(request)
            self._apply_file_scanner_request(scanner, request)
            self._file_scanner_cache = scanner
            self._configuration = request
        return scanner

    @staticmethod
    def _apply_file_scanner_request(scanner, request):
        scanner.idx_of_this_subtask = scanner.number_of_para_subtasks = None
        scanner.start_pos_of_this_subtask = scanner.end_pos_of_this_subtask = None
        scanner._global_index_result = scanner._row_ranges = scanner.chunk_shuffle = None
        if request.idx_of_this_subtask is not None:
            scanner.with_shard(request.idx_of_this_subtask, request.number_of_para_subtasks)
        if request.start_pos_of_this_subtask is not None:
            scanner.with_slice(request.start_pos_of_this_subtask, request.end_pos_of_this_subtask)
        if request.global_index_result is not None:
            scanner.with_global_index_result(request.global_index_result)
        if isinstance(request.row_ranges, pa.Int64Array):
            scanner.with_row_ranges(request.row_ranges)
        elif request.row_ranges is not None:
            scanner.with_row_ranges([Range(start, end) for start, end in request.row_ranges])
        if request.chunk_shuffle is not None:
            scanner.with_chunk_shuffle(*request.chunk_shuffle)
        if request.skip_level0 is not None:
            scanner.skip_level0 = request.skip_level0
        if request.only_read_real_buckets is not None:
            scanner.only_read_real_buckets = request.only_read_real_buckets

    def _run_file_scan(self, method, auth_result, *, base=False, all_files=False):
        scan = self._scan
        scanner = self._file_scanner()
        configuration = scan._file_scanner
        public = isinstance(configuration, PublicFileScanner)
        unrestricted = all_files or method == 'plan_files'

        def auth_scope(request):
            if self._query_auth_fn is None or unrestricted:
                return None
            columns = authorization_columns(scan.table, request.read_type,
                                            request.read_predicate, request.partition_filter)
            return (tuple(columns) if columns is not None else None,
                    frozenset(predicate_field_names(request.partition_filter))
                    if request.partition_filter is not None else None)

        authorized_scope = auth_scope(self._configuration) if public else None

        def delegate(method):
            # Only a public hook calling its base method can have changed the
            # active request. Ordinary scans use the configuration captured above.
            nonlocal auth_result, authorized_scope
            request = self._scan_request()
            scope = auth_scope(request)
            if scope != authorized_scope:
                auth_result = self._authorize()
                authorized_scope = scope
            if self._configuration != request:
                # Nested hooks share the scanner already executing scan()/stats;
                # replacing it would lose its snapshot and active counters.
                scanner._user_predicate = request.read_predicate
                scanner._partition_predicate = request.partition_filter
                scanner._explicit_partition_filter = request.partition_filter is not None
                scanner._set_predicate(request.read_predicate)
                scanner.limit = request.read_limit
                self._apply_file_scanner_request(scanner, request)
                self._configuration = request
            return run(method, base=True)

        def run(method, base):
            if self._query_auth_fn is not None:
                prune_scanner_by_auth(scan.table, scanner, auth_result)
            skip_level0 = scanner.skip_level0 if all_files else None
            try:
                if all_files:
                    scanner.skip_level0 = False
                with file_scanner_execution(scanner, configuration, delegate):
                    result = (getattr(FileScanner, method)(scanner) if base else getattr(scanner, method)())
                if configuration is not None and method == 'plan_files':
                    configuration._scanned_snapshot = scanner._scanned_snapshot
                    configuration._scanned_snapshot_id = scanner._scanned_snapshot_id
                return result
            finally:
                if all_files:
                    scanner.skip_level0 = skip_level0

        result = run(method, base)
        if method == 'scan':
            return wrap_plan_with_auth(auth_result, result)
        if method == 'scan_with_stats':
            plan, stats = result
            return wrap_plan_with_auth(auth_result, plan), stats
        return result

    def plan(self):
        return self._run_file_scan('scan', self._authorize())

    def plan_for_bucket_join(self, bucket_count):
        entries = self._scan.file_scanner.plan_files()
        stale = {entry.total_buckets for entry in entries if entry.total_buckets != bucket_count}
        if stale:
            raise ValueError(f"Bucket join requires bucket count {bucket_count}, but found "
                             f"{sorted(stale)} (rescale in progress)")
        return self.plan()

    def file_group_ranges(self):
        from pypaimon.execution.python.utils.range_helper import RangeHelper
        files = [entry.file for entry in self.scan_files(self._scan.file_scanner)]
        groups = RangeHelper(lambda file: file.non_null_row_id_range()).merge_overlapping_ranges(files)
        return sorted((Range(min(file.non_null_row_id_range().from_ for file in group),
                             max(file.non_null_row_id_range().to for file in group))
                       for group in groups), key=lambda item: item.from_)

    def plan_all(self):
        if self._authorize(all_columns=True) is not None:
            raise TableNoPermissionException(self._scan.table.identifier)
        return self._run_file_scan('scan', None, all_files=True)

    def scan_with_stats(self):
        return self._run_file_scan('scan_with_stats', self._authorize())

    def explain(self):
        from pypaimon.execution.python.read.explain import explain
        return explain(self)

    def list_partition_entries(self):
        from pypaimon.execution.python.manifest.partition_listing import partition_entries
        return partition_entries(self._scan.table, self.scan_files(self._scan.file_scanner))

    def scan_files(self, scanner):
        return self._scan_files(scanner, base=False)

    def _scan_files(self, scanner, *, base):
        if self._authorize(all_columns=True) is not None:
            raise TableNoPermissionException(self._scan.table.identifier)
        entries = self._run_file_scan('plan_files', None, base=base)
        source = self._file_scanner()
        scanner._scanned_snapshot = source._scanned_snapshot
        scanner._scanned_snapshot_id = source._scanned_snapshot_id
        return entries


_file_scanner_calls = local()


@contextmanager
def file_scanner_execution(scanner, configuration, delegate):
    """Bind public hooks only for the duration of this authorized call."""
    if not isinstance(configuration, PublicFileScanner):
        yield
        return
    previous = getattr(_file_scanner_calls, 'delegates', ())
    _file_scanner_calls.delegates = previous + ((configuration, delegate),)
    overrides = {}
    try:
        for name in PublicFileScanner._EXECUTION_HOOKS:
            if (name in vars(configuration)
                    or getattr(type(configuration), name) is not getattr(PublicFileScanner, name)):
                overrides[name] = vars(scanner).get(name)
                setattr(scanner, name, _file_scanner_hook(configuration, name))
        yield
    finally:
        for name, prior in overrides.items():
            if prior is None:
                vars(scanner).pop(name, None)
            else:
                setattr(scanner, name, prior)
        _file_scanner_calls.delegates = previous


def _file_scanner_hook(configuration, name):
    hook = getattr(configuration, name)

    def call():
        with file_scanner_hook(configuration, name):
            return hook()
    return call


@contextmanager
def file_scanner_hook(configuration, method):
    previous = getattr(_file_scanner_calls, 'hook', None)
    _file_scanner_calls.hook = (configuration, method)
    try:
        yield
    finally:
        _file_scanner_calls.hook = previous
