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

from pypaimon.common.predicate import Predicate
from pypaimon.read.auth_support import (
    authorize, latest_auth_fields, validate_auth_rules)
from pypaimon.read.plan import Plan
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
        self._file_scanner = None
        self._execution = None
        self._scan_configuration = ScanRequest.for_table(
            table, predicate, limit, partition_predicate)
        self._planner_type = table._read_builder_type.configure_scan(self)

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
        if self._file_scanner is None:
            request = self._scan_configuration
            return replace(request, read_predicate=self.predicate, read_limit=self.limit,
                           partition_filter=self.partition_predicate, read_type=self._read_type_tuple())
        from pypaimon.read.file_scanner import FileScanner
        if not isinstance(self._file_scanner, FileScanner):
            return ScanRequest.from_custom_scanner(self, self._file_scanner)
        request = self._file_scanner._request()
        return replace(request, read_predicate=request.user_predicate, read_limit=request.limit,
                       partition_filter=request.partition_key_predicate if request.explicit_partition_filter else None,
                       read_type=self._read_type_tuple())

    def _read_type_tuple(self):
        return tuple(self._read_type) if self._read_type is not None else None

    def _planner(self):
        if self._execution is None:
            self._execution = self._planner_type(self)
        return self._execution

    def plan(self) -> Plan:
        return self._planner().plan()

    def list_partition_entries(self):
        return self._planner().list_partition_entries()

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

    def scan_with_stats(self) -> Tuple[Plan, Optional[ScanStats]]:
        """Run :meth:`plan` while recording manifest / pruning counters.

        Only used by :meth:`ReadBuilder.explain`; the regular read path
        keeps going through :meth:`plan`. Native scans always collect lightweight
        counters in the same core planning pass, without opening data files.
        """
        return self._planner().scan_with_stats()

    def _configure(self, request):
        self._execution = None
        self._scan_configuration = request
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks) -> 'TableScan':
        return self._configure(self._scan_configuration.with_shard(idx_of_this_subtask, number_of_para_subtasks))

    def with_slice(self, start_pos, end_pos) -> 'TableScan':
        return self._configure(self._scan_configuration.with_slice(start_pos, end_pos))

    def with_global_index_result(self, result) -> 'TableScan':
        return self._configure(self._scan_configuration.with_global_index_result(result))

    def with_row_ranges(self, row_ranges) -> 'TableScan':
        request = self._scan_configuration.with_row_ranges(row_ranges)
        if self._file_scanner is not None:
            self._file_scanner._set_row_ranges(request.row_ranges)
        return self._configure(request)

    def with_chunk_shuffle(self, seed: int, chunk_size: int) -> 'TableScan':
        return self._configure(self._scan_configuration.with_chunk_shuffle(seed, chunk_size))

    def _create_file_scanner(self) -> "FileScanner":
        from pypaimon.read.file_scanner import FileScanner
        return FileScanner(self)


__all__ = [
    "TableScan", "authorize", "latest_auth_fields", "validate_auth_rules",
]
