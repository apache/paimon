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

from typing import List, Optional

from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import DataField
from pypaimon.table.source import ReadBuilder


class ObjectReadBuilder(ReadBuilder):
    """Read builder for ObjectTable.

    Supports projection (column selection) and limit (row count).
    """

    def __init__(self, table):
        from pypaimon.table.object.object_table import ObjectTable
        self.table: ObjectTable = table
        self._predicate: Optional[Predicate] = None
        self._projection: Optional[List[str]] = None
        self._limit: Optional[int] = None

    def with_filter(self, predicate: Predicate) -> "ObjectReadBuilder":
        from pypaimon.read.push_down_utils import predicate_supports_arrow_filter
        if not predicate_supports_arrow_filter(predicate):
            raise NotImplementedError("Object table filter cannot be evaluated by Arrow.")
        self._predicate = predicate
        return self

    def with_projection(self, projection: List[str]) -> "ObjectReadBuilder":
        self._projection = projection
        return self

    def with_limit(self, limit: int) -> "ObjectReadBuilder":
        self._limit = limit
        return self

    def read_type(self) -> List[DataField]:
        if not self._projection:
            return list(self.table.fields)
        fields = {field.name: field for field in self.table.fields}
        return [fields[name] for name in self._projection if name in fields]

    def new_scan(self):
        from pypaimon.table.object.object_table_scan import ObjectTableScan
        return ObjectTableScan(self.table)

    def new_read(self):
        from pypaimon.table.object.object_table_read import ObjectTableRead
        return ObjectTableRead(
            table=self.table,
            predicate=self._predicate,
            projection=self._projection,
            limit=self._limit,
        )
