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

"""The ``$tags`` system table — every tag plus its snapshot metadata."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "tag_name", AtomicType("STRING", nullable=False)),
    DataField(1, "snapshot_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(3, "commit_time", AtomicType("TIMESTAMP(3)", nullable=False)),
    DataField(4, "record_count", AtomicType("BIGINT", nullable=True)),
    DataField(5, "create_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(6, "time_retained", AtomicType("STRING", nullable=True)),
])


class TagsTable(SystemTable):
    """The ``$tags`` system table."""

    def system_table_name(self) -> str:
        return "tags"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["tag_name"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.tags import build_tags

        return build_tags(self.base_table)
