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

"""Native batch and streaming planning behind the public scan facade."""

from dataclasses import replace
from functools import partial

from pypaimon.execution.native import runtime
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.read.scan_stats import ScanStats


def _scan_builder(table, request, *, limit=None, projection=None):
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(table), request.read_predicate, limit, projection)
    selection = request.partition_filter
    if selection is None:
        return builder
    if isinstance(selection, dict):
        return builder.with_partition_spec(selection)
    return builder.with_partition_filter(native_builder._predicate_to_native(selection))


def _new_scan(builder, request, *, batch_files=False):
    scan = builder.new_scan()
    # Raw SDK file enumeration includes all levels and buckets unless we
    # request batch visibility. Query planning already uses batch defaults.
    if batch_files or request.skip_level0 is not None or request.only_read_real_buckets is not None:
        return scan.with_file_filters(request.skip_level0, request.only_read_real_buckets)
    return scan


def _native_scan(table, request):
    """Apply the captured request directly to the Rust builder and scan."""
    projection = None
    if request.read_type is not None and request.chunk_shuffle is None:
        projection = [field.name for field in request.read_type]
    builder = _scan_builder(table, request, limit=request.read_limit, projection=projection)
    if request.row_ranges is not None:
        builder = builder.with_row_ranges(request.row_ranges)
    scan = _new_scan(builder, request)
    global_index_result = request.global_index_result
    if global_index_result is not None:
        from pypaimon.execution.native.read.native_search_plan import to_native_index_result
        scan = scan.with_global_index_result(to_native_index_result(table, global_index_result))
    if request.chunk_shuffle is not None:
        seed, chunk_size = request.chunk_shuffle
        try:
            scan = scan.with_chunk_shuffle(str(seed), chunk_size)
        except NotImplementedError as error:
            # Keep the public argument error while Core checks the scan configuration.
            raise ValueError(str(error)) from error
    if request.idx_of_this_subtask is not None:
        shard = (request.idx_of_this_subtask, request.number_of_para_subtasks)
        if request.is_primary_key_table or request.chunk_shuffle is not None:
            scan = scan.with_shard(*shard)
        else:
            scan = scan.with_row_position_shard(*shard)
    elif request.start_pos_of_this_subtask is not None:
        scan = scan.with_row_position_slice(request.start_pos_of_this_subtask, request.end_pos_of_this_subtask)
    return scan


def native_plan(table, request: ScanRequest = ScanRequest(), *, all_files=False) -> Plan:
    scan = _native_scan(table, request)
    rust_plan = scan.plan_all() if all_files else scan.plan()
    return _from_native_plan(table, rust_plan)


def plan_for_merge(builder):
    """Use the mutation scan for the distributed MERGE inputs."""
    scan = builder.new_scan()
    native = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(builder.table), scan.predicate, scan.limit, None,
        read_type=builder.read_type())
    return _from_native_plan(builder.table, native.new_scan()._plan_for_merge())


def native_stream_scan(table, predicate=None, read_type=None, bucket_filter=None, consumer_id=None):
    """Create Rust's stateful StreamTableScan with the canonical reader type."""
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(table), predicate, None, None, read_type=read_type)
    scan = builder.new_stream_scan()
    if bucket_filter is not None:
        scan.with_bucket_filter(bucket_filter)
    if consumer_id is not None:
        scan.with_consumer_id(consumer_id)
    return scan


class _NativeSplits:
    """Keep the captured SDK plan until the public, mutable splits are requested."""

    def __init__(self, table, native):
        self.table = table
        self.native = native

    def captured_plan(self, snapshot_id):
        return self.native if self.native.snapshot_id() == snapshot_id else None

    def explain_splits(self):
        # All native splits have file metadata, including format and object
        # splits whose public reader types expose only a path or location.
        from pypaimon.execution.native.read.split_adapter import from_native_split
        return (from_native_split(self.table, split) for split in self.native.splits())

    def __call__(self):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.read.split_adapter import from_native_split
        table = self.table
        splits = self.native.splits()
        if table.table_type is TableType.FORMAT_TABLE:
            from pypaimon.execution.native.file_table import format_split
            return [format_split(table, split) for split in splits]
        if table.table_type is TableType.OBJECT_TABLE:
            from pypaimon.table.object.object_split import ObjectSplit
            return [ObjectSplit(table.file_io, table.location(), split) for split in splits]
        return [from_native_split(table, split) for split in splits]


class NativeScanStats(ScanStats):
    def _for_splits(self, plan):
        # Preserve the original pruning work, replacing only the output counters.
        splits = plan._captured_plan()
        if splits is not None:
            selected = splits.stats()
            files, data_bytes = selected.final_files, selected.planned_data_file_bytes
        else:
            splits = plan.splits()
            files = data_bytes = 0
            for split in splits:
                for file in split.files:
                    files += 1
                    data_bytes += max(0, file.file_size)
        counters = dict(self.planning_counters, final_splits=len(splits), splits_after_limit=len(splits),
                        final_files=files, planned_data_file_bytes=min(data_bytes, 2 ** 64 - 1))
        return replace(self, planning_counters=counters)


def _scan_stats(stats) -> NativeScanStats:
    counters = stats.to_dict()
    return NativeScanStats(
        manifest_files_total=counters['manifest_files_before_partition_pruning'],
        manifest_files_after_partition=counters['manifest_files_after_partition_pruning'],
        entries_total=counters['manifest_entries_read'],
        entries_potential_total=None, entries_after_partition=None,
        entries_after_bucket=None, entries_after_stats=None,
        planning_counters=counters, native_planned=True)


def _from_native_plan(table, rust_plan) -> Plan:
    return Plan(_NativeSplits(table, rust_plan), snapshot_id=rust_plan.snapshot_id(),
                _scan_stats=partial(_scan_stats, rust_plan.stats()))


class NativeTableScan:
    """Adapt the public scan configuration to Core planning."""

    def __init__(self, scan):
        self._scan = scan

    def _has_scanner_hooks(self):
        from pypaimon.read.file_scanner import FileScanner
        scanner = vars(self._scan).get('_file_scanner')
        return scanner is not None and (
            type(scanner) is not FileScanner or not FileScanner._EXECUTION_HOOKS.isdisjoint(vars(scanner)))

    def _scan_request(self):
        if self._has_scanner_hooks():
            runtime.unsupported_native('custom Python scanner hooks')
        return self._scan._scan_request()

    def plan(self):
        # Core requests and captures query authorization with its own plan.
        return self._plan()

    def plan_all(self):
        return self._plan(all_files=True)

    def plan_for_bucket_join(self, bucket_count):
        table = self._scan.table
        buckets = _native_scan(table, self._scan_request())._plan_for_bucket_join(bucket_count)
        return {bucket: _from_native_plan(table, plan) for bucket, plan in buckets.items()}

    def plan_for_range_join(self, column):
        table = self._scan.table
        plan, bounds = _native_scan(table, self._scan_request()).plan_with_bounds(column)
        splits = _from_native_plan(table, plan).splits()
        return [(split, *(pair or (None, None))) for split, pair in zip(splits, bounds)]

    def file_group_ranges(self):
        from pypaimon.utils.range import Range
        return [Range(start, end) for start, end in self._file_scan().file_group_ranges()]

    def _file_scan(self, *, batch_files=False):
        # File and partition metadata share the same selectors, before projection and LIMIT.
        request = self._scan_request()
        return _new_scan(_scan_builder(self._scan.table, request), request, batch_files=batch_files)

    def list_partition_entries(self):
        return self._file_scan().list_partition_entries()

    def plan_files(self):
        """Plan complete file metadata before query result transformations."""
        try:
            plan = self._file_scan(batch_files=True).plan_files()
            from pypaimon.execution.native.read.file_scan import from_native_file_plan
            return from_native_file_plan(self._scan.table, plan)
        except Exception as error:
            runtime.propagate_fork_safety_error(error)
            raise

    def file_scanner_call(self, scanner, method):
        if method == 'plan_files':
            return self.scan_files(scanner)
        return self.plan() if method == 'scan' else self.scan_with_stats()

    def scan_files(self, scanner):
        entries, snapshot_id = self.plan_files()
        scanner._scanned_snapshot = None
        scanner._scanned_snapshot_id = snapshot_id
        return entries

    def scan_with_stats(self):
        # Core records counters in the same planning pass.
        plan = self.plan()
        return plan, plan.stats()

    def explain(self):
        plan, stats = self.scan_with_stats()
        summary = plan._captured_plan().summary().to_dict()
        summary.update(native_planned=True, planning_counters=stats.planning_counters)
        return plan, summary

    def _plan(self, all_files=False) -> Plan:
        try:
            return native_plan(self._scan.table, self._scan_request(), all_files=all_files)
        except Exception as e:
            runtime.propagate_fork_safety_error(e)
            raise
