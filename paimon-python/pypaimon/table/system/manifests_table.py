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

"""The ``$manifests`` system table — manifest list for the latest snapshot."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "file_name", AtomicType("STRING", nullable=False)),
    DataField(1, "file_size", AtomicType("BIGINT", nullable=False)),
    DataField(2, "num_added_files", AtomicType("BIGINT", nullable=False)),
    DataField(3, "num_deleted_files", AtomicType("BIGINT", nullable=False)),
    DataField(4, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(5, "min_partition_stats", AtomicType("STRING", nullable=True)),
    DataField(6, "max_partition_stats", AtomicType("STRING", nullable=True)),
    DataField(7, "min_row_id", AtomicType("BIGINT", nullable=True)),
    DataField(8, "max_row_id", AtomicType("BIGINT", nullable=True)),
])


class ManifestsTable(SystemTable):
    """The ``$manifests`` system table for the latest snapshot."""

    def system_table_name(self) -> str:
        return "manifests"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["file_name"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.manifests import build_manifests

        return build_manifests(self.base_table)
