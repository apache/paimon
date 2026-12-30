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


"""Row-ID routing for the selected table execution."""


def capture_row_id_plan(table, plan=None):
    """Reuse a matching scan or capture complete file groups in the selected backend."""
    if plan is not None:
        from pypaimon.table.source.plan import plan_snapshot_id
        snapshot = table.resolve_snapshot()
        if (snapshot.id if snapshot is not None else None) != plan_snapshot_id(plan):
            raise ValueError('Row-ID plan does not belong to the captured snapshot')
    return table._write.create_row_id_plan(table, plan)
