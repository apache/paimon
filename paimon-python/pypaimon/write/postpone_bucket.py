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
    """Per-partition bucket counts for a postponed fixed-bucket batch write."""

    def __init__(self, num_buckets: Union[Dict[Tuple, int], pa.RecordBatch, 'PostponeBucketPlan']):
        if isinstance(num_buckets, PostponeBucketPlan):
            num_buckets = num_buckets._num_buckets
        if isinstance(num_buckets, pa.RecordBatch):
            # A partition column may also be named total_buckets.
            columns = (column.to_pylist() for column in num_buckets.columns)
            num_buckets = {row[:-1]: row[-1] for row in zip(*columns)}
        self._num_buckets = dict(num_buckets)
        if any(isinstance(count, bool) or not isinstance(count, int) or not 0 < count <= 2147483647
               for count in self._num_buckets.values()):
            raise ValueError('Bucket plan total_buckets must be a positive 32-bit integer')

    def __len__(self):
        return len(self._num_buckets)

    def contains(self, partition: Tuple) -> bool:
        return tuple(partition) in self._num_buckets

    def num_buckets(self, partition: Tuple) -> int:
        if not self.contains(partition):
            raise ValueError("Missing bucket plan for partition {}".format(partition))
        return self._num_buckets[tuple(partition)]

    def as_dict(self, table=None) -> Dict[Tuple, int]:
        if table is not None and any(len(key) != len(table.partition_keys) for key in self._num_buckets):
            raise ValueError('Bucket plan partition arity does not match the table schema')
        return dict(self._num_buckets)

    def to_arrow(self, table) -> pa.RecordBatch:
        from pypaimon.execution.common.write import bucket_plan_batch
        return bucket_plan_batch(table, self.as_dict(table))
