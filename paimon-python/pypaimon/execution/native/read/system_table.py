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

"""Read system tables with Rust's projection, filter and limit pushdown."""

import pyarrow

from pypaimon.execution.native.read.builder import _predicate_to_native, _with_snapshot
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.native.schema import arrow_schema, data_fields
from pypaimon.schema.data_types import RowType
from pypaimon.table.system.system_table import SystemTable


class RustSystemTable(SystemTable):
    """System tables with a schema supplied entirely by Core."""

    def __init__(self, base_table, name):
        self._name = name
        super().__init__(base_table)

    def system_table_name(self):
        return self._name

    def _with_base(self, base):
        return RustSystemTable(base, self._name)


def system_table_type(table):
    # A declared schema is available before a query grant is issued. The read
    # itself always goes through SystemRead with the table's authorization.
    if table._schema is not None and table.base_table.options.query_auth_enabled:
        return table._schema
    reader = _native_table(table.base_table).new_system_read(table.system_table_name())
    return RowType(False, data_fields(reader.read_type()))


def read_system_table(read, splits):
    if not splits:
        return arrow_schema(read.read_type).empty_table()
    table = read.system_table
    base = read._base_table(splits[0])
    reader = _with_snapshot(base, _native_table(base).new_system_read(table.system_table_name()))
    if read.predicate is not None:
        reader.with_filter(_predicate_to_native(read.predicate))
    reader.with_projection([field.name for field in read.read_type])
    if read.limit is not None:
        reader.with_limit(read.limit)
    return pyarrow.Table.from_batches([reader.read()])
