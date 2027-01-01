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

"""Read inputs shared by Python and Native execution."""

import sys
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, List, Optional, Union

if TYPE_CHECKING:
    from pypaimon.diagnostics.scan_stats import ScanStats
    from pypaimon.table.source.split import Split
    from pypaimon_rust import Plan as NativePlan


@dataclass
class SplitPlan:
    """Materialized split list shared by system tables and Python scans."""
    _splits: List['Split']
    snapshot_id: Optional[int] = None
    _scan_stats: Optional['ScanStats'] = field(default=None, repr=False, compare=False)

    def splits(self):
        return self._splits

    def stats(self):
        return self._scan_stats


ScanPlan = Union[SplitPlan, 'NativePlan']


def is_native_plan(plan):
    return isinstance(plan, getattr(sys.modules.get('pypaimon_rust'), 'Plan', ()))


def plan_snapshot_id(plan: ScanPlan):
    return plan.snapshot_id() if is_native_plan(plan) else plan.snapshot_id


def plan_splits(splits):
    """Materialize a plan only when a consumer explicitly requests its splits."""
    return splits.splits() if hasattr(splits, 'splits') else splits


def resolve_read_input(splits):
    """Keep SDK plans intact and unwrap Python plans into their split list."""
    return splits if is_native_plan(splits) else plan_splits(splits)


def row_id_input(splits, table):
    # Restricted reads inspect per-split grants before indexing row IDs.
    if is_native_plan(splits) and table.options.query_auth_enabled:
        return splits.splits()
    return resolve_read_input(splits)


def policy_splits(plan, table):
    """Inspect split policies only when authorization may restrict a native plan."""
    if is_native_plan(plan) and not table.options.query_auth_enabled:
        return ()
    return plan.splits()
