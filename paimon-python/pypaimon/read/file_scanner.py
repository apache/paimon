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
from functools import cached_property

from pypaimon.common.options.core_options import StartupMode
from pypaimon.read.scan_request import scan_partition_predicate
from pypaimon.table.bucket_mode import BucketMode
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
    _explicit_partition_filter = _option('explicit_partition_filter')
    auth_has_non_partition_filter = _option('auth_has_non_partition_filter')
    limit = _option('limit')
    data_evolution = _option('data_evolution')
    deletion_vectors_enabled = _option('deletion_vectors_enabled')
    idx_of_this_subtask = _option('idx_of_this_subtask')
    number_of_para_subtasks = _option('number_of_para_subtasks')
    start_pos_of_this_subtask = _option('start_pos_of_this_subtask')
    end_pos_of_this_subtask = _option('end_pos_of_this_subtask')
    chunk_shuffle = _option('chunk_shuffle')
    _global_index_result = _option('global_index_result')

    def __init__(self, scan):
        self._scan = scan
        self.table = scan.table
        self._partition_predicate = scan.partition_predicate
        self.is_streaming = self.table.options.startup_mode() in (StartupMode.INCREMENTAL, StartupMode.LATEST_DELTA)
        self._default_filters = (False if self.is_streaming else self.table.options.batch_scan_skip_level0(),
                                 self.table.options.bucket() == BucketMode.POSTPONE_BUCKET.value)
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
        changes = dict(predicate=value, user_predicate=value)
        if not self._explicit_partition_filter:
            changes['partition_key_predicate'] = scan_partition_predicate(self.table, value, self._partition_predicate)
        self._update(**changes)

    @property
    def partition_key_predicate(self):
        return self._scan._scan_configuration.partition_key_predicate

    @partition_key_predicate.setter
    def partition_key_predicate(self, value):
        if value is None:
            self._partition_predicate = None
            self._update(explicit_partition_filter=False,
                         partition_key_predicate=scan_partition_predicate(self.table, self.predicate, None))
        else:
            self._update(explicit_partition_filter=True, partition_key_predicate=value)

    @cached_property
    def _row_ranges(self):
        ranges = self._scan._scan_configuration.row_ranges
        return None if ranges is None else [Range(start, end) for start, end in ranges]

    def _request(self):
        request = self._scan._scan_configuration
        # An exposed list or one of its Range objects may have been mutated.
        if '_row_ranges' not in vars(self):
            return request
        ranges = self._row_ranges
        return replace(request, row_ranges=None if ranges is None else tuple((r.from_, r.to) for r in ranges))

    @property
    def skip_level0(self):
        return (self._scan._scan_configuration.file_filters or self._default_filters)[0]

    @skip_level0.setter
    def skip_level0(self, value):
        self._update(file_filters=(value, self.only_read_real_buckets))

    @property
    def only_read_real_buckets(self):
        return (self._scan._scan_configuration.file_filters or self._default_filters)[1]

    @only_read_real_buckets.setter
    def only_read_real_buckets(self, value):
        self._update(file_filters=(self.skip_level0, value))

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
