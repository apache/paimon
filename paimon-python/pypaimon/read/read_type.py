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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Canonical reader types and the separate, flat result projection.

Reader types preserve table field IDs and nested ROW structure. Temporary MAP
ROW metadata is identical to Java MapSelectedKeysMetadataUtils. Output aliases
and order never change the reader type.
"""

from copy import copy
from typing import NamedTuple

import pyarrow as pa

from pypaimon.data.map_shared_shredding import map_selected_keys_field
from pypaimon.schema.data_types import DataField, MapType, RowType


def table_read_fields(table):
    """Columns available to projections and filters, including tracked row IDs."""
    from pypaimon.table.special_fields import SpecialFields
    fields = table.fields
    return SpecialFields.row_type_with_row_tracking(fields) if table.options.row_tracking_enabled() else fields


class OutputProjection(NamedTuple):
    columns: list
    named: bool = False

    def nested_name_paths(self):
        if any(len(path) > 1 for _, path in self.columns):
            return [path for _, path in self.columns]
        return None


def with_row_id(read):
    """Read the physical row ID last, independently of the user's visible columns."""
    from pypaimon.read.table_read import TableRead
    from pypaimon.table.special_fields import SpecialFields

    fields = list(read.read_type)
    names = [field.name for field in fields]
    row_id = SpecialFields.ROW_ID
    if row_id.name not in names:
        fields.append(row_id)
    columns = ([(name, [name]) for name in names] if read.output_projection is None
               else list(read.output_projection.columns))
    # Keep the physical ID separate even if a projection aliases another field to _ROW_ID.
    hidden = row_id.name
    aliases = {name for name, _ in columns}
    while hidden in aliases:
        hidden = '_' + hidden
    columns.append((hidden, [row_id.name]))
    return TableRead(read.table, read.predicate, fields, include_row_kind=read.include_row_kind,
                     output_projection=OutputProjection(columns, named=True))


def project_read_type(fields, paths):
    """Compile source paths once, with whole-column requests taking precedence."""
    by_name = {field.name: field for field in fields}
    children_by_name = {}
    for path in paths:
        children_by_name.setdefault(path[0], []).append(path[1:])

    result = []
    for name, tails in children_by_name.items():
        field = by_name[name]
        if any(not tail for tail in tails):
            result.append(field)
        elif isinstance(field.type, RowType):
            children = project_read_type(field.type.fields, tails)
            result.append(DataField(field.id, field.name,
                                    RowType(field.type.nullable, children),
                                    field.description, field.default_value))
        elif isinstance(field.type, MapType) and all(len(tail) == 1 for tail in tails):
            keys = list(dict.fromkeys(tail[0] for tail in tails))
            try:
                result.append(map_selected_keys_field(field, keys))
            except ValueError:
                # The Java metadata cannot encode every literal key. A whole
                # MAP read still supplies the result projection's lookup.
                result.append(field)
        else:
            raise ValueError("Invalid reader path for %r" % field.name)
    return result


def _schema_path(schema, path):
    field = schema.field(path[0])
    nullable = field.nullable
    for name in path[1:]:
        if pa.types.is_struct(field.type):
            child = field.type[name]
            nullable = nullable or child.nullable
            field = child
        elif pa.types.is_map(field.type):
            field = pa.field(name, field.type.item_type, nullable=True)
            nullable = True
        else:
            raise ValueError("Cannot project path %r through %s" % (path, field.type))
    return field.with_nullable(nullable)


def output_schema(schema, projection):
    if projection is None:
        return schema
    return pa.schema([_schema_path(schema, path).with_name(alias)
                      for alias, path in projection.columns], metadata=schema.metadata)


def output_fields(read_type, projection):
    if projection is None:
        return read_type
    result = []
    for alias, path in projection.columns:
        fields = read_type
        nullable = False
        field = None
        for name in path:
            field = next(field for field in fields if field.name == name)
            nullable = nullable or field.type.nullable
            if isinstance(field.type, RowType):
                fields = field.type.fields
            elif isinstance(field.type, MapType):
                fields = [DataField(field.id, path[-1], field.type.value)]
                nullable = True
        data_type = copy(field.type)
        data_type.nullable = nullable
        result.append(DataField(field.id, alias, data_type, field.description, field.default_value))
    return result
