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

"""The ``$row_ranges`` system table."""

from typing import List

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=False)),
    DataField(1, "start_row_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "end_row_id", AtomicType("BIGINT", nullable=False)),
    DataField(3, "file_count", AtomicType("BIGINT", nullable=False)),
    DataField(4, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(5, "snapshot_id", AtomicType("BIGINT", nullable=False)),
])


class RowRangesTable(SystemTable):
    """The smallest independently rewritable row ID ranges in a Data Evolution snapshot."""

    def __init__(self, base_table):
        if not base_table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            raise ValueError("System table 'row_ranges' requires a Data Evolution table.")
        super().__init__(base_table)

    def system_table_name(self) -> str:
        return "row_ranges"

    _schema = TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["partition", "start_row_id"]

    def _new_scan(self):
        from pypaimon.table.system.system_table_scan import SystemTableScan
        return SystemTableScan(self.base_table)
