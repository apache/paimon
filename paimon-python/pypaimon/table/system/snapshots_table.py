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

"""The ``$snapshots`` system table — every committed snapshot's metadata."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "snapshot_id", AtomicType("BIGINT", nullable=False)),
    DataField(1, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "commit_user", AtomicType("STRING", nullable=False)),
    DataField(3, "commit_identifier", AtomicType("BIGINT", nullable=False)),
    DataField(4, "commit_kind", AtomicType("STRING", nullable=False)),
    DataField(5, "commit_time", AtomicType("TIMESTAMP(3)", nullable=False)),
    DataField(6, "base_manifest_list", AtomicType("STRING", nullable=False)),
    DataField(7, "delta_manifest_list", AtomicType("STRING", nullable=False)),
    DataField(8, "changelog_manifest_list", AtomicType("STRING", nullable=True)),
    DataField(9, "total_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(10, "delta_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(11, "changelog_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(12, "watermark", AtomicType("BIGINT", nullable=True)),
    DataField(13, "next_row_id", AtomicType("BIGINT", nullable=True)),
    # Keep the field ID aligned with Java; ID 14 is reserved for operation.
    DataField(15, "writer_version", AtomicType("STRING", nullable=True)),
])


class SnapshotsTable(SystemTable):
    """The ``$snapshots`` system table."""

    def system_table_name(self) -> str:
        return "snapshots"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["snapshot_id"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.snapshots import build_snapshots

        return build_snapshots(self.base_table)
