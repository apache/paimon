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


"""Serializable routing metadata for a captured row-ID mutation plan.

The selected backend gives Ray workers complete groups from the original snapshot.
"""

from dataclasses import dataclass, field

from pypaimon.execution.common.row_id import capture_row_id_plan, create_row_id_plan_execution

__all__ = ['CapturedRowIdPlan', 'capture_row_id_plan', 'create_row_id_plan_execution']


@dataclass(frozen=True)
class CapturedRowIdPlan:
    table: object
    _execution: object = field(repr=False)

    @property
    def plan(self):
        return self._execution.plan

    def __len__(self):
        return len(self._execution)

    @property
    def bucket_count(self):
        return self._execution.bucket_count

    @property
    def groups(self):
        return self._execution.groups

    @property
    def snapshot_id(self):
        snapshot_id = self._execution.snapshot_id
        return snapshot_id if snapshot_id is not None else -1

    @property
    def first_row_ids(self):
        return self._execution.first_row_ids

    def route(self, row_ids):
        """Return each input row's captured logical file-group owner."""
        return self._execution.route(row_ids)

    def route_by_bucket(self, row_ids):
        """Keep each captured partition/bucket under one deletion writer."""
        return self._execution.route_by_bucket(row_ids)

    def select(self, row_ids):
        """Select absolute row IDs while retaining complete captured groups."""
        return self._execution.select(row_ids)

    def iter_groups(self):
        """Yield self-contained worker plans without exposing the driver's mutable splits."""
        for index in range(len(self)):
            yield self.for_group(index)

    def for_first_row_id(self, first_row_id):
        """Select the complete file group for a routing key returned by route()."""
        return CapturedRowIdPlan(self.table, self._execution.for_first_row_id(first_row_id))

    def for_group(self, group):
        """Select by position, accepting a legacy (start, end, split) tuple as well."""
        if isinstance(group, tuple):
            return self.for_split(group[2])
        return CapturedRowIdPlan(self.table, self._execution.for_group(group))

    def for_split(self, split):
        """Keep one complete logical group and its captured snapshot metadata."""
        return CapturedRowIdPlan(self.table, self._execution.for_split(split))

    def _worker_plan(self, index, count):
        """Transfer complete groups directly to the selected shard writer."""
        return self._execution.worker_plan(index, count)

    def group_plan(self, start, end):
        """Return complete groups in [start, end) for a single worker."""
        if not 0 <= start <= end <= len(self):
            raise IndexError('Row-ID group range out of bounds')
        return self._execution.group_plan(start, end)
