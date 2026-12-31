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

from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass
class ScanStats:
    """Statistics from a single planning pass. Unavailable measurements are None."""

    manifest_files_total: int = 0
    manifest_files_after_partition: int = 0

    # ``entries_potential_total`` is the row count we would have processed if no
    # filtering occurred — derived from manifest-file metadata before the
    # manifest-level partition skip. ``entries_total`` is what actually reached
    # ``_filter_manifest_entry``; the gap between the two captures
    # manifest-level pruning.
    entries_potential_total: Optional[int] = 0
    entries_total: int = 0
    entries_after_partition: Optional[int] = 0
    entries_after_bucket: Optional[int] = 0
    entries_after_stats: Optional[int] = 0

    native_planned: bool = False
    # Native counters describe actual planning work; skipped metadata is not decoded
    # to reconstruct the Python scanner's before/after funnel.
    planning_counters: Optional[Dict[str, Any]] = None

    # Native scans report counts only. PythonScanStats owns the mutable identity sets.
    partition_keys_before = partition_keys_after = buckets_seen = buckets_after_pruning = None

    @classmethod
    def from_native(cls, stats):
        counters = stats.to_dict()
        return cls(
            manifest_files_total=counters['manifest_files_before_partition_pruning'],
            manifest_files_after_partition=counters['manifest_files_after_partition_pruning'],
            entries_total=counters['manifest_entries_read'],
            entries_potential_total=None, entries_after_partition=None,
            entries_after_bucket=None, entries_after_stats=None,
            planning_counters=counters, native_planned=True)
