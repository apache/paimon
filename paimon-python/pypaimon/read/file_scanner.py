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

from pypaimon.common.predicate_utils import bind_key_predicate, partition_selector, predicate_for_physical_fields
from pypaimon.read.scan_request import ScanOptions, scan_option


class FileScanner(ScanOptions):
    """A file-level view of the TableScan request."""

    _EXECUTION_HOOKS = frozenset(('scan', 'scan_with_stats', 'plan_files'))
    skip_level0 = scan_option('skip_level0')
    only_read_real_buckets = scan_option('only_read_real_buckets')

    def __init__(self, scan):
        self._scan = scan

    @property
    def table(self):
        return self._scan.table

    @property
    def _active_request(self):
        return self._scan._scan_configuration

    def _configure(self, **options):
        self._scan._configure(**options)
        return self

    @property
    def partition_key_predicate(self):
        # Only callers inspecting the scanner need partition-row indices.
        selector = self._active_request.partition_filter
        if isinstance(selector, dict):
            return selector
        if selector is None:
            selector = predicate_for_physical_fields(self.predicate, self.table.fields)
        return bind_key_predicate(selector, self.table.partition_keys)

    @partition_key_predicate.setter
    def partition_key_predicate(self, value):
        self._configure(partition_filter=partition_selector(self.table, value))

    def scan(self):
        return self._scan._execution.file_scanner_call(self, 'scan')

    def scan_with_stats(self):
        return self._scan._execution.file_scanner_call(self, 'scan_with_stats')

    def plan_files(self):
        return self._scan._execution.file_scanner_call(self, 'plan_files')

    def with_all_buckets(self):
        self.only_read_real_buckets = False
        return self


def plan_files(scanner):
    """Plan raw file metadata only with unrestricted whole-table permission."""
    return scanner._scan._execution.plan_files()
