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

"""The ``$schemas`` system table — every committed table schema."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(1, "fields", AtomicType("STRING", nullable=False)),
    DataField(2, "partition_keys", AtomicType("STRING", nullable=False)),
    DataField(3, "primary_keys", AtomicType("STRING", nullable=False)),
    DataField(4, "options", AtomicType("STRING", nullable=False)),
    DataField(5, "comment", AtomicType("STRING", nullable=True)),
    DataField(6, "update_time", AtomicType("TIMESTAMP(3)", nullable=False)),
])


class SchemasTable(SystemTable):
    """The ``$schemas`` system table."""

    def system_table_name(self) -> str:
        return "schemas"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["schema_id"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.schemas import build_schemas

        return build_schemas(self.base_table)
