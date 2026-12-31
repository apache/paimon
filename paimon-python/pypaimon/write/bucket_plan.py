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

from typing import Dict, Tuple, Union

import pyarrow as pa


class PostponeBucketPlan:
    """Resolved bucket counts by partition."""

    def __init__(self, num_buckets: Union[Dict[Tuple, int], pa.RecordBatch, 'PostponeBucketPlan']):
        if isinstance(num_buckets, PostponeBucketPlan):
            num_buckets = num_buckets._num_buckets
        if isinstance(num_buckets, pa.RecordBatch):
            # Partition names can collide with total_buckets. Read by position.
            columns = (column.to_pylist() for column in num_buckets.columns)
            self._num_buckets = {row[:-1]: row[-1] for row in zip(*columns)}
        else:
            self._num_buckets = dict(num_buckets)

    def __len__(self):
        return len(self._num_buckets)

    def to_arrow(self, table) -> pa.RecordBatch:
        """Encode resolved per-partition bucket counts as Arrow transport."""
        from pypaimon.execution.common.bucket_plan import bucket_plan_batch
        return bucket_plan_batch(table, self._num_buckets)

    def contains(self, partition: Tuple) -> bool:
        return tuple(partition) in self._num_buckets

    def num_buckets(self, partition: Tuple) -> int:
        partition = tuple(partition)
        if partition not in self._num_buckets:
            raise ValueError("Missing bucket plan for partition {}".format(partition))
        return self._num_buckets[partition]

    def as_dict(self) -> Dict[Tuple, int]:
        return dict(self._num_buckets)
