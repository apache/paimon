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

from pypaimon.common.identifier import UNKNOWN_DATABASE
from pypaimon.common.native_support import require_native, unsupported_native
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.native import runtime
from pypaimon.execution.native import table as native_table
from pypaimon.execution.native.read import builder as native_builder
from pypaimon.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.read import split_serializer


def _with_partition_filter(builder, selection):
    if isinstance(selection, dict):
        return builder.with_partition_spec(selection)
    return builder.with_partition_filter(native_builder._predicate_to_native(selection))


def native_plan(table, request: ScanRequest = ScanRequest(), *, all_files=False) -> Plan:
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
    scan = builder.new_scan()
    if request.file_filters is not None:
        scan = scan.with_file_filters(*request.file_filters)
    global_index_result = request.global_index_result
    if global_index_result is not None and not table.options.query_auth_enabled:
        # A PK result already selected a snapshot and physical files. Java's
        # PrimaryKeyBatchScan returns those selections before ordinary planning.
        from pypaimon_rust.datafusion import GlobalIndexResult, Split as NativeSplit
        from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
        from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult
        from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult
        if isinstance(global_index_result, GlobalIndexSplitResult):
            # Searches and scans share the same core GlobalIndexResult.
            result = (getattr(global_index_result, '_native_result', None)
                      if type(global_index_result) is PrimaryKeyScoredResult else None)
            # Java's PK result uses snapshot 0 for an uncommitted table,
            # whereas the core search uses None. Keep the Python result's ID.
            if result is not None and result.snapshot_id() is None:
                result = None
            if result is None:
                result = GlobalIndexResult.from_splits(
                    global_index_result.snapshot_id,
                    [NativeSplit.deserialize(split_serializer.serialize_split_v1(split))
                     for split in global_index_result.splits])
        elif isinstance(global_index_result, GlobalIndexResult):
            result = global_index_result
        elif getattr(global_index_result, '_native_result', None) is not None:
            result = global_index_result._native_result
        elif isinstance(global_index_result, ScoredGlobalIndexResult):
            score = global_index_result.score_getter()
            scores = {row_id: score(row_id) for row_id in global_index_result.results()}
            if None in scores.values():
                raise ValueError("Missing score for a selected row")
            result = GlobalIndexResult.from_scored_row_ids(scores)
        else:
            result = GlobalIndexResult.from_row_ranges([
                (range_.from_, range_.to) for range_ in global_index_result.results().to_range_list()])
        scan = scan.with_global_index_result(result)
    if request.chunk_shuffle is not None:
        seed, chunk_size = request.chunk_shuffle
        scan = scan.with_chunk_shuffle(str(seed), chunk_size)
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


def _from_native_plan(table, rust_plan) -> Plan:
    """Keep one split/metadata bridge for batch and streaming planning."""
    from pypaimon_rust import TableType
    rust_splits = rust_plan.splits()
    if table.table_type is TableType.FORMAT_TABLE:
        from pypaimon.execution.native.file_table import format_split
        return Plan([format_split(table, split) for split in rust_splits], _native_stats=rust_plan.stats())
    if table.table_type is TableType.OBJECT_TABLE:
        from pypaimon.table.object.object_split import ObjectSplit
        return Plan([ObjectSplit(table.file_io, table.location(), split) for split in rust_splits],
                    _native_stats=rust_plan.stats())
    from pypaimon.execution.native.read.split_adapter import from_native_split
    splits = [from_native_split(table, split) for split in rust_splits]
    snapshot_id = rust_plan.snapshot_id()
    return Plan(splits, snapshot_id=snapshot_id, _native_stats=rust_plan.stats())


class NativeTableScan:
    """Adapt the public scan configuration to Core planning."""

    _is_native = True

    def __init__(self, scan):
        self._scan = scan

    def plan(self, *, base=False):
        # Core requests and captures query authorization with its own plan.
        return require_native(self._plan(), 'scan planning')

    def plan_all(self):
        return require_native(self._plan(all_files=True), 'whole-table planning')

    def plan_files(self, skip_level0, only_read_real_buckets):
        """Plan complete file metadata before query result transformations."""
        # plan_files() skips the query-result transformations, but it must
        # still honor scan selectors that change which files are visible.
        try:
            request = self._scan._scan_request()
            builder = native_builder._configure_native_read_builder(
                native_builder._native_read_builder(self._scan.table),
                request.predicate, None, None)
            if request.partition_filter is not None:
                builder = _with_partition_filter(builder, request.partition_key_predicate)
            plan = builder.new_scan().with_file_filters(
                skip_level0, only_read_real_buckets).plan_files()
            from pypaimon.execution.native.read.file_scan import from_native_file_plan
            return from_native_file_plan(self._scan.table, plan)
        except Exception as error:
            runtime._raise_if_native_fork_safety_error(error)
            raise

    def scan_files(self, scanner, *, base=False):
        entries, snapshot_id = require_native(
            self.plan_files(scanner.skip_level0, scanner.only_read_real_buckets), 'file planning')
        scanner._scanned_snapshot = None
        scanner._scanned_snapshot_id = snapshot_id
        return entries

    def scan_with_stats(self, *, base=False):
        # Core records counters in the same planning pass.
        plan = self.plan()
        return plan, plan.stats()

    def _native_plan_supported(self) -> bool:
        """Check whether Rust can represent this scan and its authorization context."""
        table = self._scan.table
        loader = table.catalog_environment.catalog_loader
        if loader is None:
            if native_table._resolved_schema_file_io_options(table) is None:
                return False
        else:
            metastore = native_table._catalog_metastore(loader)
            if metastore is None or loader.context().options is None:
                return False
            if metastore == 'rest' and table.identifier.get_database_name() in ('', None, UNKNOWN_DATABASE):
                return False
        # Rust rejects schemas whose primary keys are all partition keys.
        if getattr(table, 'is_primary_key_table', False) \
                and not table.trimmed_primary_keys:
            return False
        options = table.options.options
        return not options.contains(CoreOptions.INCREMENTAL_TO_AUTO_TAG)

    def _request(self) -> ScanRequest:
        request = self._scan._scan_request()
        if request.chunk_shuffle is not None:
            request.validate_chunk_shuffle_compat()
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
