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

from typing import Optional

from pypaimon.table.bucket_mode import BucketMode
from pypaimon.write.table_write import BatchTableWrite
from pypaimon.write.write_builder import BatchWriteBuilder


class PostponeFixedBucketWriteBuilder(BatchWriteBuilder):
    """Write builder for fixed-bucket batches on a postpone table."""

    _fixed_bucket = True

    def __init__(self, table):
        if BucketMode.from_table(table) != BucketMode.POSTPONE_MODE:
            raise ValueError(
                "Postpone fixed-bucket write requires a postpone-bucket table"
            )
        super().__init__(table)
        self._bucket_plan = None

    def with_bucket_plan(self, bucket_plan):
        """Use a precomputed partition bucket plan."""
        self._context = None
        self._bucket_plan = bucket_plan
        return self

    def new_write(self):
        return PostponeFixedBucketBatchTableWrite(
            self.table, self.commit_user, self.static_partition, self._bucket_plan,
            _context=self.table._write.write_context(self))


class PostponeFixedBucketBatchTableWrite(BatchTableWrite):
    """Batch writer which plans postpone rows before routing new partitions."""

    _fixed_bucket = True

    def __init__(self, table, commit_user, static_partition: Optional[dict] = None, bucket_plan=None, *,
                 _context=None):
        self._bucket_plan = bucket_plan
        super().__init__(table, commit_user, static_partition, _context=_context)

    def _distributed_write_options(self, *, overwrite=False):
        return self.table._write.distributed_write_options(self, overwrite)
