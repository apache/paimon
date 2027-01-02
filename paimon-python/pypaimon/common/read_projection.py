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
from typing import Iterable, List, NamedTuple, Set

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.data.map_shared_shredding import map_selected_keys_field
from pypaimon.schema.data_types import DataField, MapType, RowType, VectorType, field_data_type, is_blob_type

ROW_KIND_COLUMN = "_row_kind"


def _add_row_kind_to_schema(schema: pa.Schema, column_name=ROW_KIND_COLUMN) -> pa.Schema:
    """Prepend the row-kind transport column, normally named _row_kind."""
    row_kind_field = pa.field(column_name, pa.string())
    return pa.schema([row_kind_field] + list(schema))


def table_arrow_schema(table, fields=None, *, runtime=False):
    """Resolve fields on the selected backend without opening a reader or planning a scan."""
    from pypaimon.table.source import ReadBuilder
    if fields is None and not runtime and hasattr(type(table), '_arrow_schema'):
        return table._arrow_schema()
    builder = getattr(table, '_read', ReadBuilder)
    return builder.schema_for_fields(table.fields if fields is None else fields, runtime=runtime)


def table_read_fields(table):
    """Columns available to projections and filters, including tracked row IDs."""
    from pypaimon.table.special_fields import SpecialFields
    fields = table.fields
    if table.options.get(CoreOptions.ROW_TRACKING_ENABLED):
        return SpecialFields.row_type_with_row_tracking(fields)
    return fields


class OutputProjection(NamedTuple):
    columns: list
    named: bool = False

    def nested_name_paths(self):
        if any(len(path) > 1 for _, path in self.columns):
            return [path for _, path in self.columns]
        return None

    def predicate_paths(self):
        # Named aliases only describe results. List projections also name predicate leaves.
        return None if self.named else self.nested_name_paths()


def bind_read_type(table, fields, projection):
    """Keep physical names for planning and express explicit field renames as output aliases."""
    if fields is None:
        return None, projection
    fields = tuple(fields)
    if not fields:
        return fields, projection
    declared = {f.id: f for f in table.fields}
    sources = {}
    columns = []
    for field in fields:
        physical = declared.get(field.id, field)
        name = physical.name
        source = field
        if name != field.name:
            # A rename alone can reuse the original field, including an immutable SDK field.
            if field.to_dict() == dict(physical.to_dict(), name=field.name):
                source = physical
            else:
                source = DataField(field.id, name, field_data_type(field), field.description, field.default_value)
        if sources.setdefault(field.id, source) != source:
            raise ValueError("Conflicting read types for field %r" % name)
        columns.append((field.name, [name]))
    sources = tuple(sources.values())
    if sources == fields:
        return sources, projection
    if projection is None:
        return sources, OutputProjection(columns, named=True)
    # Resolve only the root by field ID. Nested names and MAP keys are literal.
    roots = {}
    for alias, (name,) in columns:
        if roots.setdefault(alias, name) != name:
            roots[alias] = None
    bound = []
    for alias, (root, *tail) in projection.columns:
        name = roots.get(root, root)
        if name is None:
            raise ValueError("Ambiguous source field %r in output projection" % root)
        bound.append((alias, [name, *tail]))
    return sources, projection._replace(columns=bound)


def project_columns(fields, columns):
    """Bind ordered aliases to source fields while keeping the physical reader type nested."""
    return project_read_type(fields, [path for _, path in columns]), OutputProjection(columns)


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
            continue
        data_type = field_data_type(field)
        if isinstance(data_type, RowType):
            children = project_read_type(data_type.fields, tails)
            result.append(DataField(field.id, field.name,
                                    RowType(data_type.nullable, children),
                                    field.description, field.default_value))
        elif isinstance(data_type, MapType) and all(len(tail) == 1 for tail in tails):
            keys = list(dict.fromkeys(tail[0] for tail in tails))
            try:
                result.append(map_selected_keys_field(field, keys, data_type.value))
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
    if projection is None or projection.columns == [(f.name, [f.name]) for f in read_type]:
        return read_type
    result = []
    for alias, path in projection.columns:
        fields = read_type
        nullable = False
        for name in path:
            field = next(field for field in fields if field.name == name)
            data_type = field_data_type(field)
            nullable = nullable or data_type.nullable
            if isinstance(data_type, RowType):
                fields = data_type.fields
            elif isinstance(data_type, MapType):
                fields = [DataField(field.id, path[-1], data_type.value)]
                nullable = True
        data_type = copy(data_type)
        data_type.nullable = nullable
        result.append(DataField(field.id, alias, data_type, field.description, field.default_value))
    return result


def blob_field_indices(fields: List[DataField]) -> Set[int]:
    return {i for i, field in enumerate(fields) if is_blob_type(field_data_type(field))}


def descriptor_field_indices(
        fields: List[DataField], descriptor_field_names: Iterable[str]) -> Set[int]:
    names = set(descriptor_field_names)
    if not names:
        return set()
    return {i for i, f in enumerate(fields) if f.name in names}


def descriptor_field_names_for_table(table) -> Set[str]:
    names = set(CoreOptions.blob_descriptor_fields(table.options))
    # Video readers return lazy frame references even in payload mode. Keep
    # their frame/index locators through row filters and result projection.
    names |= CoreOptions.video_frame_fields(table.options)
    if table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR):
        names |= CoreOptions.blob_view_fields(table.options)
    return names


def blob_output_indices(table, fields):
    """Classify row values by source ID, including aliases and repeated columns."""
    options = table.options
    views = CoreOptions.blob_view_fields(options)
    # Only video frames remain descriptors after payload materialization.
    descriptors = (descriptor_field_names_for_table(table) if options.get(CoreOptions.BLOB_AS_DESCRIPTOR)
                   else CoreOptions.video_frame_fields(options))
    if not views and not descriptors:
        return set(), set()

    def positions(names):
        ids = {field.id for field in table.fields if field.name in names}
        return {i for i, field in enumerate(fields) if field.id in ids}

    return positions(descriptors), positions(views)


def descriptor_field_indices_for_table(table, fields: List[DataField]) -> Set[int]:
    return descriptor_field_indices(
        fields, descriptor_field_names_for_table(table))


def vector_field_indices(fields: List[DataField]) -> Set[int]:
    return {i for i, f in enumerate(fields) if isinstance(field_data_type(f), VectorType)}
