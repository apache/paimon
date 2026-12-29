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

from pypaimon.common.predicate import _unwrap_encoded_scalar
from pypaimon.execution.native.read.builder import _predicate_to_native, _with_snapshot
from pypaimon.execution.native.table import _native_table
from pypaimon.schema.data_types import DataField, DataTypeParser, PyarrowFieldParser, RowType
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
    return RowType(False, [
        DataField(field.id(), field.name(), DataTypeParser.parse_data_type(field.data_type()),
                  field.description(), field.default_value())
        for field in reader.read_type()
    ])


def read_system_table(read, split):
    table = read.system_table
    base = read._base_table(split)
    reader = _with_snapshot(base, _native_table(base).new_system_read(table.system_table_name()))
    if read.predicate is not None:
        schema = PyarrowFieldParser.from_paimon_schema(table.row_type().fields)
        reader.with_filter(_predicate(read.predicate, schema))
    output = PyarrowFieldParser.from_paimon_schema(read.read_type)
    reader.with_projection(output.names)
    if read.limit is not None:
        reader.with_limit(read.limit)
    result = pyarrow.Table.from_batches([reader.read()])
    return result if result.schema.equals(output, check_metadata=True) else result.cast(output)


def _predicate(predicate, schema):
    """Normalize Arrow scalar literals and flatten associative predicates before binding."""
    method = predicate.method
    if method in ('and', 'or'):
        children, pending = [], [predicate]
        while pending:
            child = pending.pop()
            if child.method == method:
                pending.extend(reversed(child.literals))
            else:
                children.append(_predicate(child, schema))
        return {'method': method, 'children': children}
    result = _predicate_to_native(predicate)
    if not result.get('literals'):
        return result
    if method == 'notIn' and None in result['literals']:
        return {'method': 'alwaysFalse'}
    field = schema.field(predicate.field)
    literals = []
    for item in result['literals']:
        item = _unwrap_encoded_scalar(item)
        value = item.as_py() if isinstance(item, pyarrow.Scalar) else item
        if value is None and method == 'notIn':
            return {'method': 'alwaysFalse'}
        if pyarrow.types.is_timestamp(field.type):
            if isinstance(value, str):
                value = pyarrow.scalar(value).cast(field.type).as_py()
            if getattr(value, 'tzinfo', None) is not None and field.type.tz is None:
                if method in ('in', 'notIn'):
                    continue
                return {'method': 'alwaysFalse'}
        literals.append(value)
    result['literals'] = literals
    return result
