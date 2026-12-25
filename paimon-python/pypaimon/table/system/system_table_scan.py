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

"""Single-split planning for system tables."""

from typing import List, Optional, TYPE_CHECKING

import pyarrow

from pypaimon.common.predicate import Predicate
from pypaimon.table.source import TableScan
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.read.plan import Plan
from pypaimon.read.split import Split
from pypaimon.table.row.generic_row import GenericRow

if TYPE_CHECKING:  # pragma: no cover - type-only import
    from pypaimon.table.system.system_table import SystemTable


class SystemSplit(Split):
    """One system-table read task. Only the Python scan materializes rows."""

    def __init__(self, arrow_table: Optional[pyarrow.Table] = None):
        self._arrow_table = arrow_table

    @property
    def row_count(self) -> int:
        # Java SingletonSplit reports one task before the metadata is read.
        return 1 if self._arrow_table is None else self._arrow_table.num_rows

    @property
    def files(self) -> List[DataFileMeta]:
        return []

    @property
    def partition(self) -> Optional[GenericRow]:
        return None

    @property
    def bucket(self) -> int:
        return -1

    def arrow_table(self) -> Optional[pyarrow.Table]:
        return self._arrow_table


class SystemTableScan(TableScan):
    def __init__(self, system_table: "SystemTable", predicate: Optional[Predicate] = None):
        self.system_table = system_table
        self.predicate = predicate

    def plan(self) -> Plan:
        table = self.system_table
        options = getattr(getattr(table, 'base_table', None), 'options', None)
        if options is not None and options.native_enabled():
            return Plan(_splits=[SystemSplit()])
        if isinstance(self.predicate, Predicate):
            table = table._with_scan_filter(self.predicate)
        return Plan(_splits=[SystemSplit(table._build_arrow_table())])
