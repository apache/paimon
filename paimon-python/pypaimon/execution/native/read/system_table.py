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
from pypaimon.schema.data_types import PyarrowFieldParser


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
    return pyarrow.Table.from_batches([reader.read()]).cast(output)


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
