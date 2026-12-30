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

from copy import copy
from dataclasses import replace
from typing import Optional, Tuple, TYPE_CHECKING

from pypaimon.common.predicate import Predicate
from pypaimon.read.plan import Plan
from pypaimon.read.file_scanner import FileScanner
from pypaimon.read.scan_request import ScanRequest, capture_row_ranges, scan_option
from pypaimon.read.scan_stats import ScanStats
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


class TableScan(source.TableScan):
    """Public scan facade selecting the configured execution backend."""

    predicate = scan_option('read_predicate')
    limit = scan_option('read_limit')
    partition_predicate = scan_option('partition_filter')

    def __init__(
        self,
        table,
        predicate: Optional[Predicate],
        limit: Optional[int],
        partition_predicate: Optional[Predicate] = None,
    ):
        self.table: "Table" = table
        self._read_type = None
        self._file_scanner = None
        self._scan_configuration = ScanRequest(
            read_predicate=predicate, read_limit=limit, partition_filter=partition_predicate,
            is_primary_key_table=table.is_primary_key_table,
            data_evolution=table.options.data_evolution_enabled())
        self._execution = table._read_builder_type.create_scan(self)

    def __copy__(self):
        scan = type(self).__new__(type(self))
        scan.__dict__ = vars(self).copy()
        if isinstance(self._file_scanner, FileScanner):
            scan._scan_configuration = self._capture_configuration()
            if self._file_scanner._scan is self:
                scan._file_scanner = copy(self._file_scanner)
                scan._file_scanner._scan = scan
                scan._file_scanner._set_row_ranges(scan._scan_configuration.row_ranges)
            else:
                scan._file_scanner = None
        scan._execution = scan.table._read_builder_type.create_scan(scan)
        return scan

    @property
    def file_scanner(self):
        """Return file-level configuration using the selected execution backend."""
        if self._file_scanner is None:
            self._file_scanner = self._create_file_scanner()
        return self._file_scanner

    @file_scanner.setter
    def file_scanner(self, scanner):
        self._file_scanner = scanner

    def _capture_configuration(self) -> ScanRequest:
        scanner = self._file_scanner
        local = self._scan_configuration
        if not isinstance(scanner, FileScanner):
            return local
        # The receiving scan owns the table constraints and projection.
        request = scanner._scan_configuration
        selector = request.partition_filter
        return replace(request, is_primary_key_table=local.is_primary_key_table,
                       data_evolution=local.data_evolution, row_ranges=capture_row_ranges(scanner._row_ranges),
                       partition_filter=dict(selector) if isinstance(selector, dict) else selector)

    def _scan_request(self) -> ScanRequest:
        request = self._capture_configuration()
        return replace(request, read_type=tuple(self._read_type)) if self._read_type is not None else request

    def plan(self) -> Plan:
        return self._execution.plan()

    def list_partition_entries(self):
        return self._execution.list_partition_entries()

    def file_group_ranges(self):
        """List overlapping row-ID ranges before projection, row selection and LIMIT."""
        return self._execution.file_group_ranges()

    def plan_all(self) -> Plan:
        """Plan splits including L0 and all matching data-evolution column files.

        Existing filters and limits still apply. Query authorization must be
        unrestricted, as required by writer restore, overwrite and indexing.
        """
        return self._execution.plan_all()

    def scan_with_stats(self) -> Tuple[Plan, Optional[ScanStats]]:
        """Run :meth:`plan` while recording manifest / pruning counters.

        Only used by :meth:`ReadBuilder.explain`; the regular read path
        keeps going through :meth:`plan`. Native scans always collect lightweight
        counters in the same core planning pass, without opening data files.
        """
        return self._execution.scan_with_stats()

    def _configure(self, update=replace, *args, **options):
        scanner = self._file_scanner
        # Validate against the borrowed settings before taking an independent copy.
        borrowed = isinstance(scanner, FileScanner) and scanner._scan is not self
        current = self._capture_configuration() if borrowed else self._scan_configuration
        self._scan_configuration = update(current, *args, **options)
        if borrowed:
            # Recreate the view lazily. Its execution hooks belong to the original scan.
            self._file_scanner = None
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks) -> 'TableScan':
        return self._configure(ScanRequest.with_shard, idx_of_this_subtask, number_of_para_subtasks)

    def with_slice(self, start_pos, end_pos) -> 'TableScan':
        return self._configure(ScanRequest.with_slice, start_pos, end_pos)

    def with_global_index_result(self, result) -> 'TableScan':
        return self._configure(ScanRequest.with_global_index_result, result)

    def with_row_ranges(self, row_ranges) -> 'TableScan':
        """Select inclusive Range objects or an Arrow int64 array of individual row IDs."""
        self._configure(ScanRequest.with_row_ranges, row_ranges)
        if self._file_scanner is not None:
            self._file_scanner._set_row_ranges(self._scan_configuration.row_ranges)
        return self

    def with_chunk_shuffle(self, seed: int, chunk_size: int) -> 'TableScan':
        return self._configure(ScanRequest.with_chunk_shuffle, seed, chunk_size)

    def _create_file_scanner(self) -> FileScanner:
        return FileScanner(self)
