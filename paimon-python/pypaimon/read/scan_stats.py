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
from dataclasses import dataclass, replace
from typing import Any, Dict, Optional, Set, Tuple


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

    # Identity sets are Python-scanner bookkeeping. Native returns counters
    # without transporting partition values back across the language boundary.
    partition_keys_before: Optional[Set[Tuple]] = None
    partition_keys_after: Optional[Set[Tuple]] = None

    buckets_seen: Optional[Set[Tuple[Tuple, int]]] = None
    buckets_after_pruning: Optional[Set[Tuple[Tuple, int]]] = None
    native_planned: bool = False
    # Native counters describe actual planning work; skipped metadata is not decoded
    # to reconstruct the Python scanner's before/after funnel.
    planning_counters: Optional[Dict[str, Any]] = None

    def _snapshot(self):
        return replace(self, planning_counters=copy(self.planning_counters))

    def _for_splits(self, plan):
        """The Python scanner reports the work performed by the original scan."""
        return self
