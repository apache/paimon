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

"""Python batch scan authorization and manifest planning."""

from copy import copy
from dataclasses import dataclass, fields
from typing import Any, Optional, Tuple, TYPE_CHECKING, Union

import pyarrow as pa
from functools import partial

from pypaimon.common import cached_property
from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import DataField
from pypaimon.table import source
from pypaimon.table.source.plan import ScanPlan
from pypaimon.utils.range import row_id_bounds
from pypaimon.utils.sharding import validate_shard, validate_slice
from pypaimon.execution.python.read.scan_request import ScanRequest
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


def _resolve_creation_timestamp_snapshot(table, creation_time_millis):
    """Resolve the first retained snapshot committed at or after the timestamp.

    Mirrors Java ``AbstractDataTableScan.createCreationTimestampStartingScanner``
    for batch reads. ``None`` means every retained snapshot is older, so the
    caller falls back to the latest snapshot with a file creation-time filter.
    """
    from pypaimon.execution.python.snapshot.time_travel_util import resolve_creation_timestamp_snapshot
    return resolve_creation_timestamp_snapshot(
        table.snapshot_manager(), creation_time_millis)


if TYPE_CHECKING:
    from pypaimon.table.table import Table


@dataclass(eq=False, repr=False)
class PythonTableScan(source.TableScan):
    """Validate PyPaimon selectors before changing a batch scan."""

    table: "Table"
    read_predicate: Optional[Union[Predicate, dict]] = None
    read_limit: Optional[int] = None
    partition_filter: Optional[Union[Predicate, dict]] = None
    read_type: Optional[Tuple[DataField, ...]] = None
    update_read: bool = False
    shard: Optional[Tuple[int, int]] = None
    row_slice: Optional[Tuple[int, int]] = None
    chunk_shuffle: Optional[Tuple[int, int]] = None
    global_index_result: Any = None
    row_ranges: Optional[Union[Tuple[Tuple[int, int], ...], pa.Int64Array, pa.ChunkedArray]] = None

    def __getstate__(self):
        return {f.name: getattr(self, f.name) for f in fields(self)}

    def _configure(self, **options):
        if (options.get("chunk_shuffle", self.chunk_shuffle) is not None and
                any(options.get(key, getattr(self, key)) is not None
                    for key in ("row_slice", "row_ranges", "global_index_result"))):
            raise ValueError("chunk_shuffle cannot combine with row ranges, global index results or with_slice")
        vars(self).update(options)
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks):
        validate_shard(idx_of_this_subtask, number_of_para_subtasks)
        if self.row_slice is not None:
            raise ValueError("with_shard and with_slice cannot be used simultaneously")
        return self._configure(shard=(idx_of_this_subtask, number_of_para_subtasks))

    def with_slice(self, start_pos, end_pos):
        validate_slice(start_pos, end_pos)
        if self.table.is_primary_key_table:
            raise NotImplementedError("Primary key tables do not support with_slice(); use with_shard instead")
        if self.shard is not None:
            raise ValueError("with_slice and with_shard cannot be used simultaneously")
        return self._configure(row_slice=(start_pos, end_pos))

    def with_global_index_result(self, result):
        if self.row_ranges is not None:
            raise ValueError("with_global_index_result and with_row_ranges are mutually exclusive")
        return self._configure(global_index_result=result)

    def with_row_ranges(self, row_ranges):
        """Capture inclusive ranges or an Arrow int64 array of individual row IDs."""
        if not self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            raise ValueError("Row ranges are only supported for data evolution tables")
        if row_ranges is None:
            raise ValueError("row_ranges cannot be None")
        if self.global_index_result is not None:
            raise ValueError("with_row_ranges and with_global_index_result are mutually exclusive")
        if isinstance(row_ranges, (pa.Array, pa.ChunkedArray)):
            if row_ranges.type != pa.int64():
                raise TypeError("Expected int64 row IDs")
            if row_ranges.null_count:
                raise ValueError("Row IDs cannot contain nulls")
        else:
            row_ranges = tuple(map(row_id_bounds, row_ranges))
        return self._configure(row_ranges=row_ranges)

    def with_chunk_shuffle(self, seed: int, chunk_size: int):
        if not isinstance(seed, int) or isinstance(seed, bool):
            raise ValueError("chunk_shuffle seed must be an int")
        if not isinstance(chunk_size, int) or not 0 < chunk_size < 2 ** 63:
            raise ValueError("chunk_shuffle chunk_size must be a positive int within int64")
        return self._configure(chunk_shuffle=(seed, chunk_size))

    _file_scanner_cache = None

    @cached_property
    def _query_auth_fn(self):
        from pypaimon.execution.python.read.auth_support import table_query_auth
        return table_query_auth(self.table)

    def _request(self):
        options = {field.name: getattr(self, field.name) for field in fields(ScanRequest)}
        if isinstance(self.partition_filter, dict):
            from pypaimon.execution.python.partition_spec import partition_spec_filter
            options['partition_filter'] = partition_spec_filter(self.table, self.partition_filter)
        return ScanRequest(**options)

    def _authorize(self, all_columns=False, *, request=None):
        if request is None:
            request = self._request()
        return authorize(self.table, self._query_auth_fn, None if all_columns else request.read_type,
                         request.read_predicate, request.partition_filter)

    def _create_file_scanner(self, request) -> FileScanner:
        options = self.table.options
        snapshot_manager = self.table.snapshot_manager()
        manifest_list_manager = ManifestListManager(self.table)

        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil, SCAN_KEYS
        startup_mode = py_options.startup_mode(self.table.options)
        has_time_travel = any(options.contains_key(key) for key in SCAN_KEYS)
        scanner = partial(FileScanner, self.table, predicate=request.read_predicate,
                          limit=request.read_limit, partition_predicate=request.partition_filter)

        if startup_mode == StartupMode.LATEST_DELTA:
            # Java's IncrementalDeltaStartingScanner does not search backwards
            # for an APPEND snapshot: a latest COMPACT or OVERWRITE commit is
            # an empty delta.
            latest_snapshot = TimeTravelUtil.resolve_snapshot(self.table)
            if latest_snapshot is None or latest_snapshot.commit_kind != "APPEND":
                return scanner(lambda: ([], latest_snapshot))

            def latest_delta_manifests():
                return manifest_list_manager.read_delta(latest_snapshot), latest_snapshot

            return scanner(latest_delta_manifests, is_streaming=True)

        if startup_mode == StartupMode.INCREMENTAL:
            snapshot_range = resolve_incremental_snapshot_range(self.table)
            if snapshot_range is None:
                return scanner(lambda: ([], None))
            start_id, end_id = snapshot_range
            mode = self.table.options.get(py_options.INCREMENTAL_BETWEEN_SCAN_MODE)
            if mode == IncrementalBetweenScanMode.DIFF:
                raise NotImplementedError("incremental-between-scan-mode 'diff' is not supported in pypaimon.")
            changelog = (mode == IncrementalBetweenScanMode.CHANGELOG
                         or (mode == IncrementalBetweenScanMode.AUTO
                             and self.table.options.get(py_options.CHANGELOG_PRODUCER) != ChangelogProducer.NONE))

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

        skip_level0 = py_options.batch_scan_skip_level0(self.table.options)
        if startup_mode in (StartupMode.FROM_FILE_CREATION_TIME,
                            StartupMode.FROM_CREATION_TIMESTAMP):
            starting_snapshot = None
            if startup_mode == StartupMode.FROM_FILE_CREATION_TIME:
                creation_time_millis = self.table.options.get(py_options.SCAN_FILE_CREATION_TIME_MILLIS)
            else:
                creation_time_millis = self.table.options.get(py_options.SCAN_CREATION_TIME_MILLIS)
                starting_snapshot = _resolve_creation_timestamp_snapshot(
                    self.table, creation_time_millis)

            if starting_snapshot is not None:
                def starting_snapshot_manifests():
                    return manifest_list_manager.read_all(starting_snapshot), starting_snapshot

                return scanner(starting_snapshot_manifests, skip_level0=skip_level0)

            def latest_manifests_with_creation_filter():
                snapshot = TimeTravelUtil.resolve_snapshot(self.table)
                return manifest_list_manager.read_all(snapshot), snapshot

            return scanner(latest_manifests_with_creation_filter,
                           skip_level0=skip_level0, file_creation_time_millis=creation_time_millis)

        if has_time_travel:
            def time_travel_manifest_scanner():
                snapshot = TimeTravelUtil.resolve_snapshot(self.table)
                if snapshot is None and not self.table.is_snapshot_pinned():
                    raise ValueError(
                        "Could not resolve time travel snapshot from scan options."
                    )
                return manifest_list_manager.read_all(snapshot), snapshot

            return scanner(time_travel_manifest_scanner, skip_level0=skip_level0)

        def all_manifests():
            snapshot = TimeTravelUtil.resolve_snapshot(self.table)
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
            raise TableNoPermissionException(self.table.identifier)
        scanner = self._file_scanner(request)
        if self._query_auth_fn is not None:
            prune_scanner_by_auth(self.table, scanner, auth)
        return scanner, auth

    def plan(self, *, all_files: bool = False) -> ScanPlan:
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
        bucket_count = self.table.options.get(CoreOptions.BUCKET)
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
        return split_min_max(self.table, self.plan(), column)

    def explain(self):
        from pypaimon.execution.python.read.explain import explain
        return explain(self)
