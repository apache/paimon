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

from copy import copy
from dataclasses import replace
from functools import partial

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.execution.python.common.table_options import ChangelogProducer
from pypaimon.execution.python.common.table_options import IncrementalBetweenScanMode
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.execution.python.read.auth_support import (
    authorize, prune_scanner_by_auth, wrap_plan_with_auth)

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

    def __init__(self, scan, query_auth_fn=None):
        self._scan = scan
        self._query_auth_fn = query_auth_fn
        self._file_scanner_cache = None

    def __getstate__(self):
        # Cached scanners close over local manifest loaders. Rebuild from the request.
        return dict(vars(self), _file_scanner_cache=None)

    def _request(self):
        request = self._scan._request
        # Bind textual partition specs before authorizing and planning the same request.
        if isinstance(request.partition_filter, dict):
            from pypaimon.execution.python.partition_spec import partition_spec_filter
            return replace(request, partition_filter=partition_spec_filter(self._scan.table, request.partition_filter))
        return request

    def _authorize(self, all_columns=False, *, request=None):
        scan = self._scan
        if request is None:
            request = self._request()
        return authorize(scan.table, self._query_auth_fn, None if all_columns else request.read_type,
                         request.read_predicate, request.partition_filter)

    def _create_file_scanner(self, request) -> FileScanner:
        scan = self._scan
        options = scan.table.options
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
                             and scan.table.options.get(py_options.CHANGELOG_PRODUCER) != ChangelogProducer.NONE))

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
                creation_time_millis = scan.table.options.get(py_options.SCAN_FILE_CREATION_TIME_MILLIS)
            else:
                creation_time_millis = scan.table.options.get(py_options.SCAN_CREATION_TIME_MILLIS)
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

    def _file_scanner(self, request=None):
        """Private reader for this plan or for writer metadata restoration."""
        if request is None:
            request = self._request()
        scanner = self._file_scanner_cache
        if scanner is None or scanner._request != request:
            scanner = self._create_file_scanner(request)
            scanner.bind_request(request)
            self._file_scanner_cache = scanner
        return scanner

    def _prepare(self, *, unrestricted=False):
        request = self._request()
        auth = self._authorize(all_columns=unrestricted, request=request)
        if unrestricted and auth is not None:
            raise TableNoPermissionException(self._scan.table.identifier)
        scanner = self._file_scanner(request)
        if self._query_auth_fn is not None:
            prune_scanner_by_auth(self._scan.table, scanner, auth)
        return scanner, auth

    def plan(self, *, all_files=False):
        if all_files:
            return self._metadata_scanner(include_level0=True).scan()
        scanner, auth = self._prepare()
        return wrap_plan_with_auth(auth, scanner.scan())

    def scan_with_stats(self):
        scanner, auth = self._prepare()
        plan, stats = scanner.scan_with_stats()
        return wrap_plan_with_auth(auth, plan), stats

    def _metadata_scanner(self, *, include_level0):
        scanner, _ = self._prepare(unrestricted=True)
        if include_level0 and scanner.skip_level0:
            # Writers and catalog listings must leave batch visibility unchanged.
            scanner = copy(scanner)
            scanner.skip_level0 = False
        return scanner

    def plan_files(self, *, include_level0=False):
        return self._metadata_scanner(include_level0=include_level0).plan_files()

    def group_by_bucket(self):
        bucket_count = self._scan.table.options.get(CoreOptions.BUCKET)
        entries = self.plan_files()
        stale = {entry.total_buckets for entry in entries if entry.total_buckets != bucket_count}
        if stale:
            raise ValueError(f"Bucket join requires bucket count {bucket_count}, but found "
                             f"{sorted(stale)} (rescale in progress)")
        plan = self.plan()
        buckets = {}
        for split in plan.splits():
            buckets.setdefault(split.bucket, []).append(split)
        return {bucket: plan._with_splits(splits) for bucket, splits in buckets.items()}

    def group_by_range(self, other, key, other_key, count, maximum):
        from pypaimon.execution.python.read.range_distribution import group_by_range
        left, right = self.ranged_splits(key), other.ranged_splits(other_key)
        return group_by_range(left, right, min(maximum, count or max(len(left), len(right))))

    def ranged_splits(self, column):
        from pypaimon.execution.python.read.split_min_max import split_min_max
        return split_min_max(self._scan.table, self.plan(), column)

    def file_group_ranges(self):
        from pypaimon.execution.python.utils.range_helper import RangeHelper
        files = [entry.file for entry in self.plan_files()]
        groups = RangeHelper(lambda file: file.non_null_row_id_range()).merge_overlapping_ranges(files)
        return sorted((Range(min(file.non_null_row_id_range().from_ for file in group),
                             max(file.non_null_row_id_range().to for file in group))
                       for group in groups), key=lambda item: item.from_)

    def explain(self):
        from pypaimon.execution.python.read.explain import explain
        return explain(self)

    def list_partition_entries(self, *, include_level0=False):
        from pypaimon.execution.python.manifest.partition_listing import partition_entries
        return partition_entries(self._scan.table, self.plan_files(include_level0=include_level0))
