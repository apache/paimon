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

from dataclasses import dataclass, field, replace
from typing import Any, Callable, List, Optional, Union

from pypaimon.read.split import Split
from pypaimon.read.scan_stats import ScanStats


def resolve_read_input(splits):
    """Keep captured plans lazy and pass explicit splits through unchanged."""
    return splits._read_input() if isinstance(splits, Plan) else splits


@dataclass(eq=False)
class Plan:
    """A scan result whose public splits may be materialized on first access."""
    _splits: Union[List[Split], Callable[[], List[Split]]]
    snapshot_id: Optional[int] = field(default=None)
    _scan_stats: Optional[ScanStats] = field(default=None, repr=False, compare=False)
    _native_stats: Any = field(default=None, repr=False, compare=False)
    _splits_replaced: bool = field(default=False, repr=False, compare=False)

    def __eq__(self, other):
        if type(self) is not type(other):
            return NotImplemented
        return self.snapshot_id == other.snapshot_id and self.splits() == other.splits()

    def _captured_plan(self):
        """The public list takes precedence once the caller can mutate it."""
        if callable(self._splits):
            capture = getattr(self._splits, "captured_plan", None)
            if capture is not None:
                return capture(self.snapshot_id)

    def _read_input(self):
        captured = self._captured_plan()
        return captured if captured is not None else self.splits()

    def _explain_splits(self):
        if self._captured_plan() is not None:
            return self._splits.explain_splits()
        return self.splits()

    def _policy_splits(self, table):
        """Inspect materialized policies and keep unrestricted captured scans lazy."""
        if self._captured_plan() is not None and not table.options.query_auth_enabled:
            return ()
        return self.splits()

    def _row_id_input(self, table):
        # A captured plan is usable until the mutable list escapes. Restricted
        # reads need the per-split grants to validate the requested index keys.
        if callable(self._splits) and not table.options.query_auth_enabled:
            return self
        return self.splits()

    def splits(self) -> List[Split]:
        if callable(self._splits):
            self._splits = self._splits()
        return self._splits

    def stats(self) -> Optional[ScanStats]:
        """Planning counters, converted from Native only when requested."""
        self._materialize_scan_stats()
        if self._splits_replaced:
            self._update_split_counters()
            self._splits_replaced = False
        return self._scan_stats

    def _materialize_scan_stats(self):
        if self._native_stats is not None:
            self._scan_stats = ScanStats.from_native(self._native_stats)
            self._native_stats = None

    def _update_split_counters(self):
        # Keep the actual planning work while describing the returned splits.
        if self._scan_stats is None or self._scan_stats.planning_counters is None:
            return
        splits = self._captured_plan()
        if splits is not None:
            # Core refreshes the output counters when selecting row IDs.
            stats = splits.stats()
            files, data_bytes = stats.final_files, stats.planned_data_file_bytes
        else:
            files, data_bytes = 0, 0
            splits = self.splits()
            for split in splits:
                for file in split.files:
                    files += 1
                    data_bytes += max(0, file.file_size)
        counters = self._scan_stats.planning_counters
        counters.update(final_splits=len(splits), splits_after_limit=len(splits),
                        final_files=files, planned_data_file_bytes=min(data_bytes, 2 ** 64 - 1))

    def _with_splits(self, splits):
        stats = self._scan_stats
        if stats is not None:
            counters = stats.planning_counters
            stats = replace(stats, planning_counters=None if counters is None else dict(counters))
        return replace(self, _splits=splits if callable(splits) else list(splits),
                       _scan_stats=stats, _splits_replaced=True)

    def __getstate__(self):
        # Serialize process-local counters. Counting the selected files can wait
        # until stats() is called, including when a worker restores the splits.
        self._materialize_scan_stats()
        return vars(self).copy()
