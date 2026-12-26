# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""The ``$file_indexes`` system table."""

from copy import copy
from typing import List, Optional

import pyarrow

from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(4, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(5, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(6, "column_name", AtomicType("STRING", nullable=False)),
    DataField(7, "index_type", AtomicType("STRING", nullable=False)),
    DataField(8, "storage_type", AtomicType("STRING", nullable=False)),
    DataField(9, "index_file_path", AtomicType("STRING", nullable=True)),
    DataField(10, "index_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(11, "index_container_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(12, "is_empty", AtomicType("BOOLEAN", nullable=False)),
])


class FileIndexesTable(SystemTable):
    """One row per column index of a live data file in the selected snapshot."""

    _file_filter: Optional[Predicate] = None

    def system_table_name(self) -> str:
        return "file_indexes"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["file_path", "column_name", "index_type"]

    def _with_scan_filter(self, predicate: Predicate) -> "FileIndexesTable":
        from pypaimon.execution.python.read.system.file_indexes import _file_predicate

        file_filter = _file_predicate(predicate)
        if file_filter is None:
            return self
        table = copy(self)
        table._file_filter = file_filter
        return table

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.file_indexes import build_file_indexes

        return build_file_indexes(self.base_table, self._file_filter)
