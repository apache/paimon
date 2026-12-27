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

"""The ``$table_indexes`` system table."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import (ArrayType, AtomicType, DataField,
                                        RowType)
from pypaimon.table.system.system_table import SystemTable


_DV_RANGE_ROW_TYPE = RowType(False, [
    DataField(0, "f0", AtomicType("STRING", nullable=False)),
    DataField(1, "f1", AtomicType("INT", nullable=False)),
    DataField(2, "f2", AtomicType("INT", nullable=False)),
    DataField(3, "_CARDINALITY", AtomicType("BIGINT", nullable=True)),
])


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "index_type", AtomicType("STRING", nullable=False)),
    DataField(3, "file_name", AtomicType("STRING", nullable=False)),
    DataField(4, "file_size", AtomicType("BIGINT", nullable=False)),
    DataField(5, "row_count", AtomicType("BIGINT", nullable=False)),
    DataField(
        6,
        "dv_ranges",
        ArrayType(nullable=True,
                  element_type=_DV_RANGE_ROW_TYPE)),
    DataField(7, "row_range_start", AtomicType("BIGINT", nullable=True)),
    DataField(8, "row_range_end", AtomicType("BIGINT", nullable=True)),
    DataField(9, "index_field_id", AtomicType("INT", nullable=True)),
    DataField(10, "index_field_name", AtomicType("STRING", nullable=True)),
])


class TableIndexesTable(SystemTable):
    """The ``$table_indexes`` system table."""

    def system_table_name(self) -> str:
        return "table_indexes"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["file_name"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.table_indexes import build_table_indexes

        return build_table_indexes(self.base_table)
