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
from typing import List, Optional

from pypaimon.read.scan_stats import ScanStats
from pypaimon.read.split import Split


@dataclass
class Plan:
    """The mutable split list produced by Python scans."""
    _splits: List[Split]
    snapshot_id: Optional[int] = None
    _scan_stats: Optional[ScanStats] = field(default=None, repr=False, compare=False)

    def splits(self) -> List[Split]:
        return self._splits

    def stats(self) -> Optional[ScanStats]:
        return self._scan_stats

    def _with_splits(self, splits):
        stats = replace(self._scan_stats) if self._scan_stats is not None else None
        return Plan(list(splits), self.snapshot_id, stats)
