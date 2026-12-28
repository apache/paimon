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

"""The ``$partitions`` system table — aggregated partition stats."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(2, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(3, "file_count", AtomicType("BIGINT", nullable=False)),
    DataField(4, "last_update_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(5, "created_at", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(6, "created_by", AtomicType("STRING", nullable=True)),
    DataField(7, "updated_by", AtomicType("STRING", nullable=True)),
    DataField(8, "options", AtomicType("STRING", nullable=True)),
    DataField(9, "total_buckets", AtomicType("INT", nullable=False)),
    DataField(10, "done", AtomicType("BOOLEAN", nullable=False)),
    DataField(11, "deleted_record_count", AtomicType("BIGINT", nullable=True)),
])


class PartitionsTable(SystemTable):
    """The ``$partitions`` system table.

    The filesystem flow aggregates from manifest entries; catalog-owned
    columns (``created_at``, ``created_by``, ``updated_by``, ``options``,
    ``done``) are filled with placeholders because the filesystem
    catalog does not track them.
    """

    def system_table_name(self) -> str:
        return "partitions"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["partition"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.partitions import build_partitions

        return build_partitions(self.base_table)
