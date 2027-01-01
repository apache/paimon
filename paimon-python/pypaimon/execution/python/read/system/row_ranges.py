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

from collections import defaultdict

import pyarrow

from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.read.system.files import _render_partition
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.python.read.system.definitions import ROW_RANGES
from pypaimon.execution.python.utils.range_helper import RangeHelper


def build_rows(table, predicate) -> pyarrow.Table:
    snapshot = table.resolve_snapshot()
    entries = ManifestFileManager(table).read_snapshot(snapshot)
    return build_row_ranges(entries, snapshot.id)


def build_row_ranges(entries, snapshot_id):
    schema = PyarrowFieldParser.from_paimon_schema(ROW_RANGES.fields)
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
            columns["snapshot_id"].append(snapshot_id)
    return pyarrow.Table.from_pydict(columns, schema=schema)
