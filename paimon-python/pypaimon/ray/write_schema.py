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

"""Restore table types after Ray infers a schema for Python or tensor inputs."""

import logging

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.schema.arrow_schema import arrow_schemas_compatible
from pypaimon.utils.arrow_utils import cast_arrow

logger = logging.getLogger(__name__)


def _is_list_like(data_type):
    return (pa.types.is_list(data_type) or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type))


def _is_convertible(source, target) -> bool:
    """Whether the types can hold the same value, leaving lossy values to the cast."""
    types = pa.types
    if source == target or types.is_null(source):
        return True
    if _is_list_like(source) and _is_list_like(target):
        return _is_convertible(source.value_type, target.value_type)
    if types.is_struct(source) and types.is_struct(target):
        return ([field.name for field in source] == [field.name for field in target]
                and all(_is_convertible(s.type, t.type) for s, t in zip(source, target)))
    if types.is_timestamp(source):
        if types.is_timestamp(target):
            return (source.tz is None) == (target.tz is None)
        return source.tz is None and types.is_date32(target)
    return any(all(any(check(t) for check in family) for t in (source, target)) for family in (
        (types.is_integer, types.is_floating),
        (types.is_decimal,),
        (types.is_time,),
        (types.is_string, types.is_large_string),
        (types.is_binary, types.is_large_binary),
    ))


def _is_exact(source, result) -> bool:
    """Detect the rounding that Arrow's safe cast allows, e.g. DOUBLE to FLOAT."""
    if source.type == result.type or pa.types.is_null(source.type):
        return True
    if _is_list_like(source.type):
        return _is_exact(pc.list_flatten(source), pc.list_flatten(result))
    if pa.types.is_struct(source.type):
        return all(_is_exact(pc.struct_field(source, [i]), pc.struct_field(result, [i]))
                   for i in range(source.type.num_fields))
    if not (pa.types.is_floating(source.type) or pa.types.is_date32(result.type)):
        return True
    same = pc.equal(cast_arrow(result, source.type), source)
    if pa.types.is_floating(source.type):
        same = pc.or_(same, pc.is_nan(source))
    return pc.all(same).as_py() is not False


def _tensor_to_list(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """Expose the list storage of Ray's one-dimensional tensor columns."""
    data_type = column.type
    if not isinstance(data_type, pa.BaseExtensionType):
        return column
    # Variable-shaped tensor types report the rank as ndim, fixed-shape ones as shape.
    if getattr(data_type, 'ndim', None) != 1 and len(getattr(data_type, 'shape', ())) != 1:
        return column
    storage = pa.chunked_array([chunk.storage for chunk in column.chunks], type=data_type.storage_type)
    return pc.struct_field(storage, 'data') if pa.types.is_struct(storage.type) else storage


def _cast_to_table_schema(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Restore the table's column types, which Ray re-infers from Python and NumPy values.

    Only exact conversions apply. Any other column stays as it is, so that the
    writer's schema check still rejects it.
    """
    for i, field in enumerate(table.schema):
        if field.name not in target_schema.names:
            continue
        target = target_schema.field(field.name).with_nullable(field.nullable)
        if arrow_schemas_compatible(pa.schema([field]), pa.schema([target]), check_nested_nullability=False):
            continue
        source = _tensor_to_list(table.column(i))
        if not _is_convertible(source.type, target.type):
            continue
        try:
            result = cast_arrow(source, target.type)
            exact = _is_exact(source, result)
        except pa.ArrowException as error:
            exact, reason = False, error
        else:
            reason = "values would be rounded"
        if exact:
            table = table.set_column(i, field.with_type(target.type), result)
        else:
            logger.warning("Column '%s' cannot be converted exactly from %s to %s: %s",
                           field.name, field.type, target.type, reason)
    return table
