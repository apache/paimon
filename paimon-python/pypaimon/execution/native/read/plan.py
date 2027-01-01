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

"""Native batch scans and frame lookups backed by the Rust SDK."""


def restore_scan(builder, ranges, result, shuffle, shard, row_slice):
    """Recreate a worker-local SDK scan with the captured selectors."""
    if ranges is not None:
        builder._with_row_ids(ranges)
    scan = builder.new_scan()
    if result is not None:
        scan.with_global_index_result(result)
    if shuffle is not None:
        from decimal import Decimal
        scan.with_chunk_shuffle(int(Decimal(shuffle[0])), shuffle[1])
    if shard is not None:
        scan.with_shard(*shard[:2], balanced=shard[2])
    if row_slice is not None:
        scan.with_row_position_slice(*row_slice)
    return scan


class FrameReader:
    """Plan only the requested keys. Authorization can also restrict the initial projection."""

    def __init__(self, table, snapshot, columns):
        self.snapshot_id = snapshot.id
        if table.options.query_auth_enabled:
            self._plan(table.new_read_builder().with_projection(columns))

    def _plan(self, builder):
        from pypaimon.multimodal.lerobot.reader import _FRAME_AUTH_ERROR
        plan = builder.new_scan().plan()
        if plan.has_query_auth_rules():
            raise ValueError(_FRAME_AUTH_ERROR)
        if plan.snapshot_id() != self.snapshot_id:
            raise ValueError("LeRobot frame snapshot changed after planning.")
        return plan

    def read(self, builder, predicate, require_index):
        from pypaimon.multimodal.lerobot.reader import _MISSING_FRAME_INDEX
        builder = builder.with_filter(predicate)
        plan = self._plan(builder)
        if require_index and not plan.used_global_index():
            raise RuntimeError(_MISSING_FRAME_INDEX)
        return builder.new_read().to_arrow(plan)

    def close(self):
        pass
