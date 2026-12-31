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

from pypaimon.execution.native import runtime
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.scan_request import ScanRequest
from pypaimon.diagnostics.scan_stats import ScanStats


def _scan_builder(table, request, *, limit=None, projection=None):
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(table, update_read=request.update_read),
        request.read_predicate, limit, projection)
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


def native_plan(table, request: ScanRequest = ScanRequest(), *, all_files=False):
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
    return scan.plan_all() if all_files else scan.plan()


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

    def group_by_bucket(self):
        return self.plan().group_by_bucket()

    def group_by_range(self, other, key, other_key, count, maximum):
        from pypaimon_rust import Plan
        left, right = self.plan(), other.plan()
        if not left or not right:
            return []
        return Plan.group_by_range([(left, key), (right, other_key)],
                                   min(maximum, count or max(len(left), len(right))))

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
        return plan, ScanStats.from_native(plan.stats())

    def explain(self):
        plan = self.plan()
        summary = plan.summary().to_dict()
        summary.update(native_planned=True, planning_counters=plan.stats().to_dict())
        return plan, summary

    def _plan(self, all_files=False):
        try:
            return native_plan(self._scan.table, self._scan_request(), all_files=all_files)
        except Exception as e:
            runtime.propagate_fork_safety_error(e)
            raise


class FrameReader:
    """Plan only the requested keys. Authorization can also restrict the initial projection."""

    def __init__(self, table, snapshot, columns):
        self.snapshot_id = snapshot.id
        if table.options.query_auth_enabled:
            self._plan(table.new_read_builder().with_projection(columns))

    def _plan(self, builder):
        from pypaimon.multimodal.lerobot.reader import _FRAME_AUTH_ERROR
        plan = builder.new_scan().plan()
        if plan.has_query_auth_rules():
            raise ValueError(_FRAME_AUTH_ERROR)
        if plan.snapshot_id() != self.snapshot_id:
            raise ValueError("LeRobot frame snapshot changed after planning.")
        return plan

    def read(self, builder, predicate, require_index):
        from pypaimon.multimodal.lerobot.reader import _MISSING_FRAME_INDEX
        builder = builder.with_filter(predicate)
        plan = self._plan(builder)
        if require_index and not plan.used_global_index():
            raise RuntimeError(_MISSING_FRAME_INDEX)
        return builder.new_read().to_arrow(plan)

    def close(self):
        pass
