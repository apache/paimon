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

"""Materialize table metadata through the Rust core system reader."""

import pyarrow

from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.native.read.builder import _with_snapshot
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.table.table_factory import is_rust_table

_NATIVE_TABLES = frozenset((
    'snapshots', 'schemas', 'options', 'manifests', 'files', 'buckets',
    'tags', 'branches', 'file_key_ranges', 'file_indexes', 'table_indexes', 'consumers', 'partitions',
))


def try_read_native_system_table(system_table):
    base = system_table.base_table
    name = system_table.system_table_name()
    if name not in _NATIVE_TABLES or not is_rust_table(base) or not native_runtime_available():
        return None
    # Capture the result in the in-memory SystemSplit without transporting FileIO.
    batch = _with_snapshot(base, _native_table(base).new_system_read(name)).read()
    table = pyarrow.Table.from_batches([batch])
    schema = PyarrowFieldParser.from_paimon_schema(system_table.row_type().fields)
    if (table.column_names != schema.names
            and all(col in table.column_names for col in schema.names)):
        table = table.select(schema.names)
    return table.cast(schema)
