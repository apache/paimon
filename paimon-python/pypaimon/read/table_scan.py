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

from dataclasses import replace
from typing import Optional, Tuple, TYPE_CHECKING

from pypaimon.common.native_support import unsupported_native
from pypaimon.common.predicate import Predicate
from pypaimon.read.auth_support import (
    authorize, latest_auth_fields, table_query_auth, validate_auth_rules)
from pypaimon.read.plan import Plan
from pypaimon.read.scan_config import (
    _validate_scan_mode, _parse_incremental_timestamp_window, validate_scan_options)
from pypaimon.read.scan_request import ScanRequest
from pypaimon.read.scan_stats import ScanStats
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


class TableScan(source.TableScan):
    """Public scan facade selecting the configured execution backend."""

    def __init__(
        self,
        table,
        predicate: Optional[Predicate],
        limit: Optional[int],
        partition_predicate: Optional[Predicate] = None,
    ):
        self.table: "Table" = table
        self.predicate = predicate
        self.limit = limit
        self.partition_predicate = partition_predicate
        self._read_type = None
        if table.options.native_plan_enabled():
            from pypaimon.execution.native.read.plan import NativeTableScan
            self._planner_type = NativeTableScan
            self._query_auth_fn = None
        else:
            self._planner_type = None
            self._query_auth_fn = table_query_auth(table)
        self._file_scanner = None
        self._execution = None
        validate_scan_options(self.table)
        self._scan_configuration = ScanRequest.for_table(
            table, predicate, limit, partition_predicate)

    @property
    def file_scanner(self):
        """Return file-level configuration using the selected execution backend."""
        if self._file_scanner is None:
            self._file_scanner = self._create_file_scanner()
        return self._file_scanner

    @file_scanner.setter
    def file_scanner(self, scanner):
        self._file_scanner = scanner
        self._execution = None

    def _scan_request(self) -> ScanRequest:
        """Capture current public scanner configuration for one preparation."""
        scanner = self._file_scanner
        if scanner is None:
            return replace(
                self._scan_configuration,
                read_predicate=self.predicate,
                read_limit=self.limit,
                partition_filter=self.partition_predicate,
                read_type=tuple(self._read_type) if self._read_type is not None else None,
            )
        from pypaimon.read.file_scanner import FileScanner
        neutral = isinstance(scanner, FileScanner)
        row_ranges = getattr(scanner, '_row_ranges', None)
        chunk_shuffle = getattr(scanner, 'chunk_shuffle', None)
        return ScanRequest(
            is_primary_key_table=self.table.is_primary_key_table,
            partition_keys=tuple(self.table.partition_keys or ()),
            predicate=scanner.predicate,
            user_predicate=scanner._user_predicate,
            partition_key_predicate=scanner.partition_key_predicate,
            explicit_partition_filter=scanner._explicit_partition_filter,
            auth_has_non_partition_filter=scanner.auth_has_non_partition_filter,
            limit=scanner.limit,
            data_evolution=scanner.data_evolution,
            deletion_vectors_enabled=getattr(scanner, 'deletion_vectors_enabled', False),
            idx_of_this_subtask=scanner.idx_of_this_subtask,
            number_of_para_subtasks=scanner.number_of_para_subtasks,
            start_pos_of_this_subtask=scanner.start_pos_of_this_subtask,
            end_pos_of_this_subtask=scanner.end_pos_of_this_subtask,
            chunk_shuffle=tuple(chunk_shuffle) if chunk_shuffle is not None else None,
            global_index_result=scanner._global_index_result,
            row_ranges=(tuple((range_.from_, range_.to) for range_ in row_ranges)
                        if row_ranges is not None else None),
            read_predicate=scanner._user_predicate if neutral else self.predicate,
            read_limit=scanner.limit if neutral else self.limit,
            partition_filter=((scanner.partition_key_predicate if scanner._explicit_partition_filter else None)
                              if neutral else self.partition_predicate),
            read_type=tuple(self._read_type) if self._read_type is not None else None,
            file_filters=((scanner.skip_level0, scanner.only_read_real_buckets)
                          if neutral and scanner._policy_overrides else None),
        )

    def _has_scanner_hooks(self):
        from pypaimon.read.file_scanner import FileScanner
        scanner = self._file_scanner
        return scanner is not None and (
            type(scanner) is not FileScanner or bool(FileScanner._EXECUTION_HOOKS & vars(scanner).keys()))

    def _planner(self):
        if self._planner_type is None:
            if self._execution is None:
                from pypaimon.execution.python.read.table_scan import PythonTableScan
                self._execution = PythonTableScan(self)
            return self._execution
        if self._has_scanner_hooks():
            unsupported_native('custom Python scanner hooks')
        execution = self._execution or self._planner_type(self)
        if not execution._is_native or not execution._native_plan_supported():
            unsupported_native('this scan configuration')
        self._execution = execution
        return execution

    def plan(self, *, _file_scanner_base=False) -> Plan:
        return self._planner().plan(base=_file_scanner_base)

    def plan_all(self) -> Plan:
        """Plan splits including L0 and all matching data-evolution column files.

        Existing filters and limits still apply. Query authorization must be
        unrestricted, as required by writer restore, overwrite and indexing.
        """
        return self._planner().plan_all()

    def _authorize(self, all_columns=False):
        request = self._scan_request()
        return authorize(self.table, self._query_auth_fn, None if all_columns else self._read_type,
                         request.read_predicate, request.partition_filter)

    def scan_with_stats(self, *, _file_scanner_base=False) -> Tuple[Plan, Optional[ScanStats]]:
        """Run :meth:`plan` while recording manifest / pruning counters.

        Only used by :meth:`ReadBuilder.explain`; the regular read path
        keeps going through :meth:`plan`. Native scans always collect lightweight
        counters in the same core planning pass, without opening data files.
        """
        return self._planner().scan_with_stats(base=_file_scanner_base)

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks) -> 'TableScan':
        if self._file_scanner is None:
            self._execution = None
            self._scan_configuration = self._scan_configuration.with_shard(idx_of_this_subtask, number_of_para_subtasks)
        else:
            self._file_scanner.with_shard(idx_of_this_subtask, number_of_para_subtasks)
        return self

    def with_slice(self, start_pos, end_pos) -> 'TableScan':
        if self._file_scanner is None:
            self._execution = None
            self._scan_configuration = self._scan_configuration.with_slice(start_pos, end_pos)
        else:
            self._file_scanner.with_slice(start_pos, end_pos)
        return self

    def with_global_index_result(self, result) -> 'TableScan':
        if self._file_scanner is None:
            self._execution = None
            self._scan_configuration = self._scan_configuration.with_global_index_result(result)
        else:
            self._file_scanner.with_global_index_result(result)
        return self

    def with_row_ranges(self, row_ranges) -> 'TableScan':
        if self._file_scanner is None:
            self._execution = None
            self._scan_configuration = self._scan_configuration.with_row_ranges(row_ranges)
        else:
            self._file_scanner.with_row_ranges(row_ranges)
        return self

    def with_chunk_shuffle(self, seed: int, chunk_size: int) -> 'TableScan':
        if self._file_scanner is None:
            self._execution = None
            self._scan_configuration = self._scan_configuration.with_chunk_shuffle(seed, chunk_size)
        else:
            self._file_scanner.with_chunk_shuffle(seed, chunk_size)
        return self

    def _validate_scan_mode(self):
        _validate_scan_mode(self.table)

    def _create_file_scanner(self) -> "FileScanner":
        from pypaimon.read.file_scanner import FileScanner
        return FileScanner(self)


__all__ = [
    "TableScan", "authorize", "latest_auth_fields", "validate_auth_rules",
    "_validate_scan_mode", "_parse_incremental_timestamp_window",
]
