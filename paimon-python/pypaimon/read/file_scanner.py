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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""File-level configuration for the public table scanner."""

from dataclasses import replace

from pypaimon.read.push_down_utils import predicate_for_physical_fields, trim_and_transform_predicate
from pypaimon.read.scan_request import capture_row_ranges
from pypaimon.utils.range import Range


def _option(name):
    """Expose a scanner option without copying the scan configuration."""
    def get(scanner):
        return getattr(scanner._scan._scan_configuration, name)

    def set_value(scanner, value):
        scanner._update(**{name: value})

    return property(get, set_value)


class FileScanner:
    """A file-level view of the TableScan request."""

    _EXECUTION_HOOKS = frozenset(('scan', 'scan_with_stats', 'plan_files'))
    _user_predicate = _option('user_predicate')
    _partition_predicate = _option('partition_filter')
    auth_has_non_partition_filter = _option('auth_has_non_partition_filter')
    limit = _option('limit')
    skip_level0 = _option('skip_level0')
    only_read_real_buckets = _option('only_read_real_buckets')
    data_evolution = _option('data_evolution')
    idx_of_this_subtask = _option('idx_of_this_subtask')
    number_of_para_subtasks = _option('number_of_para_subtasks')
    start_pos_of_this_subtask = _option('start_pos_of_this_subtask')
    end_pos_of_this_subtask = _option('end_pos_of_this_subtask')
    chunk_shuffle = _option('chunk_shuffle')
    _global_index_result = _option('global_index_result')

    def __init__(self, scan):
        self._scan = scan
        self._set_row_ranges(scan._scan_configuration.row_ranges)
        self.table = scan.table
        self.deletion_vectors_enabled = self.table.options.deletion_vectors_enabled()
        self.auth_partition_predicate = None
        self.scan_stats = None
        self._scanned_snapshot = None
        self._scanned_snapshot_id = None

    def _update(self, **changes):
        self._scan._configure(replace(self._scan._scan_configuration, **changes))

    @property
    def predicate(self):
        return self._scan._scan_configuration.predicate

    @predicate.setter
    def predicate(self, value):
        self._update(predicate=value, user_predicate=value)

    @property
    def _explicit_partition_filter(self):
        return self._partition_predicate is not None

    @property
    def partition_key_predicate(self):
        # Only callers inspecting the scanner need partition-row indices.
        selector = self._partition_predicate
        if isinstance(selector, dict):
            return selector
        if selector is None:
            selector = predicate_for_physical_fields(self.predicate, self.table.fields)
        return trim_and_transform_predicate(selector, self.table.partition_keys)

    @partition_key_predicate.setter
    def partition_key_predicate(self, value):
        self._partition_predicate = value

    def _set_row_ranges(self, ranges):
        self._row_ranges = [Range(start, end) for start, end in ranges] if isinstance(ranges, tuple) else ranges

    def _request(self):
        request = self._scan._scan_configuration
        # The list and its Range objects remain mutable until planning.
        return replace(request, row_ranges=capture_row_ranges(self._row_ranges),
                       read_predicate=request.user_predicate, read_limit=request.limit,
                       read_type=self._scan._read_type_tuple())

    def scan(self):
        return self._scan._planner().file_scanner_call(self, 'scan')

    def scan_with_stats(self):
        plan, self.scan_stats = self._scan._planner().file_scanner_call(self, 'scan_with_stats')
        return plan, self.scan_stats

    def plan_files(self):
        return self._scan._planner().file_scanner_call(self, 'plan_files')

    def with_all_buckets(self):
        self.only_read_real_buckets = False
        return self

    def with_shard(self, idx_of_this_subtask, number_of_para_subtasks):
        self._scan.with_shard(idx_of_this_subtask, number_of_para_subtasks)
        return self

    def with_slice(self, start_pos, end_pos):
        self._scan.with_slice(start_pos, end_pos)
        return self

    def with_global_index_result(self, result):
        self._scan.with_global_index_result(result)
        return self

    def with_row_ranges(self, row_ranges):
        self._scan.with_row_ranges(row_ranges)
        return self

    def with_chunk_shuffle(self, seed, chunk_size):
        self._scan.with_chunk_shuffle(seed, chunk_size)
        return self

    def _set_predicate(self, predicate):
        self.predicate = predicate


def plan_files(scanner):
    """Plan raw file metadata only with unrestricted whole-table permission."""
    return scanner._scan._planner().scan_files(scanner)
