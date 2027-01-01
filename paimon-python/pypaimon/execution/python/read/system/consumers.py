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

import pyarrow


def build_rows(table, predicate) -> pyarrow.Table:
    # consumers() maps consumer_id -> next_snapshot; sort by id so the
    # output is deterministic. Build with explicit column types so an
    # empty table still carries the declared (string, int64) schema
    # rather than pyarrow's null-type inference.
    consumers = table.consumer_manager().consumers()
    consumer_ids = sorted(consumers.keys())
    next_snapshot_ids = [consumers[cid] for cid in consumer_ids]
    return pyarrow.table({
        "consumer_id": pyarrow.array(consumer_ids, type=pyarrow.string()),
        "next_snapshot_id": pyarrow.array(
            next_snapshot_ids, type=pyarrow.int64()),
    })
