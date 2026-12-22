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

from collections import defaultdict
from typing import List

import pyarrow

from pypaimon.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.manifest.manifest_list_manager import ManifestListManager
from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser, RowType
from pypaimon.table.system.files_table import _render_partition
from pypaimon.table.system.system_table import SystemTable, metadata_snapshot
from pypaimon.utils.range_helper import RangeHelper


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
        if not base_table.options.data_evolution_enabled():
            raise ValueError("System table 'row_ranges' requires a Data Evolution table.")
        super().__init__(base_table)

    def system_table_name(self) -> str:
        return "row_ranges"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def primary_keys(self) -> List[str]:
        return ["partition", "start_row_id"]

    def _build_arrow_table(self) -> pyarrow.Table:
        schema = PyarrowFieldParser.from_paimon_schema(TABLE_TYPE.fields)
        snapshot = metadata_snapshot(self.base_table)
        if snapshot is None:
            return schema.empty_table()

        manifests = ManifestListManager(self.base_table).read_all(snapshot)
        entries = ManifestFileManager(self.base_table).read_entries_parallel(manifests, drop_stats=True)
        files_by_partition = defaultdict(list)
        for entry in entries:
            files_by_partition[entry.partition].append(entry.file)

        columns = {name: [] for name in schema.names}
        helper = RangeHelper(lambda f: f.non_null_row_id_range())
        for partition, files in files_by_partition.items():
            partition_string = _render_partition(partition)
            for group in helper.merge_overlapping_ranges(files):
                columns["partition"].append(partition_string)
                columns["start_row_id"].append(min(f.first_row_id for f in group))
                columns["end_row_id"].append(max(f.non_null_row_id_range().to for f in group))
                columns["file_count"].append(len(group))
                columns["file_size_in_bytes"].append(sum(f.file_size for f in group))
                columns["snapshot_id"].append(snapshot.id)
        return pyarrow.Table.from_pydict(columns, schema=schema)
