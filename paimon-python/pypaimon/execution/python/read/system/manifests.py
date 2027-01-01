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

import pyarrow

from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.python.read.system.definitions import MANIFESTS
from pypaimon.utils.row_to_string import cast_row_to_string


def manifest_row(meta):
    return {
        'file_name': meta.file_name,
        'file_size': meta.file_size,
        'num_added_files': meta.num_added_files,
        'num_deleted_files': meta.num_deleted_files,
        'schema_id': meta.schema_id,
        'min_partition_stats': cast_row_to_string(meta.partition_stats.min_values),
        'max_partition_stats': cast_row_to_string(meta.partition_stats.max_values),
        'min_row_id': meta.min_row_id,
        'max_row_id': meta.max_row_id,
    }


def build_rows(table, predicate) -> pyarrow.Table:
    schema = PyarrowFieldParser.from_paimon_schema(MANIFESTS.fields)
    columns = {name: [] for name in schema.names}
    for meta in ManifestListManager(table).read_all(table.resolve_snapshot()):
        for name, value in manifest_row(meta).items():
            columns[name].append(value)
    return pyarrow.Table.from_pydict(columns, schema=schema)
