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

from pypaimon.common.predicate import _unwrap_encoded_scalar
from pypaimon.execution.native.read.builder import _predicate_to_native


def _reader(table):
    base = table.base_table
    return _with_snapshot(base, _native_table(base).new_system_read(table.system_table_name()))


def capture(table):
    # A split can be read multiple times with different projections or filters.
    return pyarrow.Table.from_batches([_reader(table).read()])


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


def read_captured(read, splits):
    schema = PyarrowFieldParser.from_paimon_schema(read.read_type)
    batches = [batch for split in splits for batch in split.arrow_table().to_batches()]
    if not batches:
        return read._empty_table()
    from pypaimon_rust import SystemRead
    predicate = None if read.predicate is None else _predicate(read.predicate, batches[0].schema)
    output = []
    remaining = read.limit
    for batch in batches:
        result = SystemRead.read_batch(batch, schema.names, predicate, remaining)
        output.append(result)
        if remaining is not None:
            remaining -= result.num_rows
            if remaining == 0:
                break
    return pyarrow.Table.from_batches(output).cast(schema)
