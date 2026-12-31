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

from enum import Enum, auto
from typing import TYPE_CHECKING
from pypaimon.common.options.core_options import CoreOptions

if TYPE_CHECKING:
    from pypaimon.table.table import Table


class BucketMode(Enum):
    def __str__(self):
        return self.value

    HASH_FIXED = auto()
    HASH_DYNAMIC = auto()
    CROSS_PARTITION = auto()
    BUCKET_UNAWARE = auto()
    POSTPONE_MODE = auto()

    POSTPONE_BUCKET = -2

    @classmethod
    def from_table(cls, table: "Table") -> "BucketMode":
        count = table.options.get(CoreOptions.BUCKET)
        if not table.is_primary_key_table:
            return cls.BUCKET_UNAWARE if count == -1 else cls.HASH_FIXED
        if count == cls.POSTPONE_BUCKET.value:
            return cls.POSTPONE_MODE
        if count == -1:
            return cls.CROSS_PARTITION if table.schema().cross_partition_update() else cls.HASH_DYNAMIC
        return cls.HASH_FIXED
