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

from pypaimon.common.native_support import unsupported_native
from pypaimon.execution.native import runtime
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest


def _with_partition_filter(builder, selection):
    if isinstance(selection, dict):
        return builder.with_partition_spec(selection)
    return builder.with_partition_filter(native_builder._predicate_to_native(selection))


def native_plan(table, request: ScanRequest = ScanRequest(), *, all_files=False, row_ids=None) -> Plan:
    """Apply the captured request directly to the Rust builder and scan."""
    projection = None
    if request.read_type is not None and request.chunk_shuffle is None:
        projection = [field.name for field in request.read_type]
    builder = native_builder._configure_native_read_builder(
        native_builder._native_read_builder(table), request.read_predicate, request.read_limit, projection)
    if request.partition_filter is not None:
        builder = _with_partition_filter(builder, request.partition_key_predicate)
    if request.row_ranges is not None:
        builder = builder.with_row_ranges(request.row_ranges)
    if row_ids is not None:
        builder = builder.with_row_ids(row_ids)
    scan = builder.new_scan()
    if request.file_filters is not None:
        scan = scan.with_file_filters(*request.file_filters)
    global_index_result = request.global_index_result
    if global_index_result is not None and not table.options.query_auth_enabled:
        from pypaimon.execution.native.read.native_search_plan import to_native_index_result
        scan = scan.with_global_index_result(to_native_index_result(global_index_result))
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


def _from_native_plan(table, rust_plan) -> Plan:
    return Plan(_NativeSplits(table, rust_plan), snapshot_id=rust_plan.snapshot_id(),
                _native_stats=rust_plan.stats())


def captured_plan(plan):
    # Once the list escapes, its current contents are authoritative.
    splits = plan._splits if isinstance(plan, Plan) else None
    if isinstance(splits, _NativeSplits) and splits.native.snapshot_id() == plan.snapshot_id:
        return splits.native
    return None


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
            unsupported_native('custom Python scanner hooks')
        return self._scan._scan_request()

    def plan(self):
        # Core requests and captures query authorization with its own plan.
        return self._plan()

    def plan_all(self):
        return self._plan(all_files=True)

    def _file_scan(self, filters=None):
        # File and partition metadata share the same selectors, before projection and LIMIT.
        request = self._scan_request()
        builder = native_builder._configure_native_read_builder(
            native_builder._native_read_builder(self._scan.table),
            request.predicate, None, None)
        if request.partition_filter is not None:
            builder = _with_partition_filter(builder, request.partition_key_predicate)
        scan = builder.new_scan()
        filters = filters or request.file_filters
        return scan.with_file_filters(*filters) if filters is not None else scan

    def list_partition_entries(self):
        return self._file_scan().list_partition_entries()

    def plan_files(self, skip_level0, only_read_real_buckets):
        """Plan complete file metadata before query result transformations."""
        try:
            plan = self._file_scan((skip_level0, only_read_real_buckets)).plan_files()
            from pypaimon.execution.native.read.file_scan import from_native_file_plan
            return from_native_file_plan(self._scan.table, plan)
        except Exception as error:
            runtime._raise_if_native_fork_safety_error(error)
            raise

    def file_scanner_call(self, scanner, method):
        if method == 'plan_files':
            return self.scan_files(scanner)
        return self.plan() if method == 'scan' else self.scan_with_stats()

    def scan_files(self, scanner):
        entries, snapshot_id = self.plan_files(scanner.skip_level0, scanner.only_read_real_buckets)
        scanner._scanned_snapshot = None
        scanner._scanned_snapshot_id = snapshot_id
        return entries

    def scan_with_stats(self):
        # Core records counters in the same planning pass.
        plan = self.plan()
        return plan, plan.stats()

    def _request(self) -> ScanRequest:
        request = self._scan_request()
        if not self._native_global_index_result_supported(request):
            unsupported_native('this scan configuration')
        return request

    @staticmethod
    def _native_global_index_result_supported(request: ScanRequest) -> bool:
        result = request.global_index_result
        if result is None:
            return True
        if request.is_primary_key_table:
            from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult
            return isinstance(result, GlobalIndexSplitResult)
        if not request.data_evolution:
            return False
        from pypaimon.globalindex.global_index_result import GlobalIndexResult
        from pypaimon_rust import GlobalIndexResult as RustResult
        return isinstance(result, (GlobalIndexResult, RustResult))

    def _plan(self, all_files=False) -> Plan:
        try:
            return native_plan(self._scan.table, self._request(), all_files=all_files)
        except ValueError as error:
            # Keep the public validation message without the Rust DataInvalid wrapper.
            message = str(error)
            prefix, suffix = 'Paimon data invalid for ', ': None'
            if message.startswith(prefix) and message.endswith(suffix):
                raise ValueError(message[len(prefix):-len(suffix)]) from error
            raise
        except Exception as e:
            runtime._raise_if_native_fork_safety_error(e)
            raise
