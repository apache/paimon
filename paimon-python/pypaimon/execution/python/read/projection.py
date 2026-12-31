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

"""Bind predicate inputs and project the flat Python file reader output."""

from typing import List

import pyarrow
import pyarrow.compute as pc

from pypaimon.common.predicate import Predicate
from pypaimon.common.read_projection import ROW_KIND_COLUMN
from pypaimon.common.predicate_utils import predicate_field_names
from pypaimon.data.map_shared_shredding import is_map_selected_keys_field
from pypaimon.common.read_projection import OutputProjection, output_schema, table_read_fields
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.schema.data_types import DataField, MapType, RowType
from pypaimon.schema.variant_read_type import VARIANT_METADATA_PREFIX
from pypaimon.utils.projection import MapKey, Projection
from pypaimon.execution.python.utils.arrow_utils import zero_column_batch


def has_variant_extractions(fields):
    """Python file readers cannot evaluate typed VARIANT paths in a projected ROW."""
    for field in fields:
        if isinstance(field.type, RowType):
            children = field.type.fields
            if children and all((child.description or '').startswith(VARIANT_METADATA_PREFIX) for child in children):
                return True
            if has_variant_extractions(children):
                return True
    return False


def configure(read):
    read._table_fields = table_read_fields(read.table)
    read_type = read.read_type
    output_projection = read.output_projection
    physical_names = {field.name for field in read._table_fields}
    adapter = (read_type, [[field.name] for field in read_type])
    if output_projection is not None:
        plain_adapter = reader_adapter(read_type, read._table_fields)
        # A pruned ROW or selected MAP can still need a flat adapter.
        # Elide only when the reader already supplies the complete output.
        if (not output_projection.named
                and output_projection.columns == [(field.name, [field.name]) for field in read_type]
                and plain_adapter == adapter):
            read.output_projection = None
        else:
            adapter = _reader_adapter(read, plain_adapter, physical_names)
    read._adapter_read_type, read._adapter_paths = adapter
    read.predicate = _bind_predicate_to_adapter(read.predicate, *adapter, physical_names)
    # Split readers may need predicate-only columns that are absent from
    # the requested output. Read the widened schema internally, then use
    # ``_output_column_names`` to project batches back to ``read_type``.
    read._predicate_extra_fields = _predicate_fields_outside_read_type(read, physical_names)
    read._scan_read_type = read._adapter_read_type + read._predicate_extra_fields
    read._output_column_names = [f.name for f in read._adapter_read_type]


def nested_name_paths(read):
    if read.output_projection is None:
        return None
    paths = read._adapter_paths
    return paths if any(len(path) > 1 for path in paths) else None


def _adapter_source(source, requested):
    if isinstance(source.type, RowType) and isinstance(requested.type, RowType):
        requested_by_id = {field.id: field for field in requested.type.fields}
        children = [_adapter_source(child, requested_by_id[child.id])
                    if child.id in requested_by_id else child for child in source.type.fields]
        return DataField(source.id, source.name, RowType(source.type.nullable, children),
                         source.description, source.default_value)
    if isinstance(requested.type, RowType) and not isinstance(source.type, MapType):
        return requested
    return source


def reader_adapter(read_type, table_fields, projection=None):
    """Derive flat Python-format adapter fields from the canonical read type.

    Python split readers consume flat leaf requests. A result projection also
    supplies their local extraction view, including leaves under a whole ROW.
    Native and Ray still receive the complete canonical reader type.
    """
    paths = []
    source_fields = list(table_fields)
    table_by_id = {field.id: field for field in table_fields}
    positions_by_id = {field.id: i for i, field in enumerate(table_fields)}

    def visit(target, source, path):
        if is_map_selected_keys_field(target):
            for child in target.type.fields:
                paths.append(path + [child.name])
            return
        if (isinstance(target.type, RowType) and isinstance(source.type, RowType)
                and target.type != source.type):
            by_id = {field.id: field for field in source.type.fields}
            for child in target.type.fields:
                visit(child, by_id.get(child.id, child), path + [child.name])
        else:
            paths.append(path)

    for field in read_type:
        source = table_by_id.get(field.id, field)
        adapted = _adapter_source(source, field)
        if field.id in positions_by_id:
            source_fields[positions_by_id[field.id]] = adapted
        else:
            source_fields.append(adapted)
        visit(field, source, [field.name])
    if projection is not None and not projection.named:
        paths = [path for _, path in projection.columns]
        if all(len(path) == 1 for path in paths):
            paths = [[name] for name in dict.fromkeys(path[0] for path in paths)]
    # Resolve aliases against the complete table, including unprojected
    # physical columns which can be referenced by a predicate.
    indexes = []
    for path in paths:
        fields = source_fields
        steps = []
        for index, name in enumerate(path):
            position = next(i for i, field in enumerate(fields) if field.name == name)
            field = fields[position]
            steps.append(position)
            if index + 1 < len(path):
                if isinstance(field.type, MapType):
                    steps.append(MapKey(path[index + 1]))
                    break
                fields = field.type.fields
        indexes.append(steps)
    flat_fields = Projection.of(indexes).project(source_fields)
    return flat_fields, paths


def _reader_adapter(read, adapter, physical_names):
    if (read.predicate is None or read.output_projection is None
            or read.output_projection.named):
        return adapter
    # Derive the flat working view for exact Python filtering, retaining
    # requested whole columns and the additional top-level filter inputs.
    columns = list(read.output_projection.columns)
    paths = [path for _, path in columns]
    has_physical_path = False
    # Predicates carrying physical paths were built against a flat view.
    # Keep that layout stable when a projection change rebinds their
    # aliases, including names which collide with top-level columns.
    pending = [read.predicate]
    while pending:
        predicate = pending.pop()
        if predicate.method in ('and', 'or'):
            pending.extend(predicate.literals or [])
        else:
            path = predicate.field_path or ([predicate.field] if predicate.field in physical_names else None)
            if path:
                has_physical_path = True
                if len(path) == 1 and path[0] in physical_names and path not in paths:
                    # Keep existing top-level filter-only columns in the
                    # flat working view. Projection assigns their aliases
                    # together with the user outputs, preventing collisions.
                    columns.append((path[0], path))
                    paths.append(path)
    projected = reader_adapter(read.read_type, read._table_fields, OutputProjection(columns))
    extra_names = {field.name for field in projected[0]} - {field.name for field in adapter[0]}
    if has_physical_path:
        return projected
    return projected if predicate_field_names(read.predicate) & extra_names else adapter


def _bind_predicate_to_adapter(predicate, fields, paths, physical_names):
    if predicate is None:
        return None
    if predicate.method in ('and', 'or'):
        return predicate.new_literals([
            _bind_predicate_to_adapter(child, fields, paths, physical_names)
            for child in predicate.literals or []])
    path = predicate.field_path or ([predicate.field] if predicate.field in physical_names else None)
    if not path:
        return predicate
    matches = [(index, field) for index, (field, candidate_path) in enumerate(zip(fields, paths))
               if candidate_path == path]
    if matches:
        index, field = matches[0]
        bound_path = predicate.field_path or (path if field.name != predicate.field else None)
        return Predicate(predicate.method, index, field.name, predicate.literals, bound_path)
    if len(path) == 1 and path[0] not in {field.name for field in fields}:
        # Existing top-level filter-only columns are appended separately.
        return Predicate(predicate.method, predicate.index, path[0], predicate.literals, predicate.field_path)
    raise ValueError("Predicate field %r with path %r is not in the reader projection"
                     % (predicate.field, path))


def needs_output_projection(read) -> bool:
    return bool(read._predicate_extra_fields or read.output_projection)


def output_extract_name_paths(read) -> List[List[str]]:
    return [[f.name] for f in read._adapter_read_type]


def with_predicate_extra_fields(read, fields: List[DataField]) -> List[DataField]:
    names = {f.name for f in fields}
    extras = [f for f in read._predicate_extra_fields if f.name not in names]
    return fields + extras


def _predicate_fields_outside_read_type(read, physical_names) -> List[DataField]:
    if read.predicate is None:
        return []
    read_names = {f.name for f in read._adapter_read_type}
    predicate_fields = predicate_field_names(read.predicate)
    missing = predicate_fields - read_names
    if not missing:
        return []
    unknown = missing - physical_names
    if unknown:
        raise ValueError(
            "Predicate fields %r are not in the table schema or the reader projection" % sorted(unknown))
    return [f for f in read._table_fields if f.name in missing]


def _declared_output_schema(read):
    # Resolving the read schema probes for the native runtime, which costs a failed import
    # when it is absent. The result only depends on the read type and the projection.
    key = (id(read.read_type), id(read.output_projection))
    cached = getattr(read, '_declared_output_schema_cache', None)
    if cached is None or cached[0] != key:
        cached = (key, output_schema(read_arrow_schema(read.read_type), read.output_projection))
        read._declared_output_schema_cache = cached
    return cached[1]


def extract_array(batch, path):
    array = batch.column(path[0])
    parents = []
    for name in path[1:]:
        if pyarrow.types.is_struct(array.type):
            if array.null_count:
                parents.append(pc.is_null(array))
            array = array.field(name)
        elif pyarrow.types.is_map(array.type):
            array = pc.map_lookup(array, name, 'first')
        else:
            raise ValueError("Cannot project path %r through %s" % (path, array.type))
    for nulls in reversed(parents):
        array = pc.if_else(nulls, pyarrow.scalar(None, type=array.type), array)
    return array


def adapter_output_paths(projection, adapter_fields, adapter_paths):
    """Resolve final outputs against a derived format adapter."""
    if projection is None:
        return [(field.name, [field.name]) for field in adapter_fields]
    outputs = []
    for alias, requested in projection.columns:
        matches = [(field, path) for field, path in zip(adapter_fields, adapter_paths)
                   if requested[:len(path)] == path]
        if not matches:
            raise ValueError("Projection path %r is missing from the reader type" % requested)
        field, path = max(matches, key=lambda pair: len(pair[1]))
        outputs.append((alias, [field.name] + requested[len(path):]))
    return outputs


def project_batch_to_output(read, batch: pyarrow.RecordBatch, include_row_kind=False) -> pyarrow.RecordBatch:
    keep_row_kind = include_row_kind and ROW_KIND_COLUMN in batch.schema.names
    if read.output_projection is not None:
        paths = read._adapter_paths
        outputs = adapter_output_paths(read.output_projection, read._adapter_read_type, paths)
        arrays = [extract_array(batch, path) for _, path in outputs]
        # Project the already masked schema, retaining captured nullability.
        adapted_projection = OutputProjection([(alias, path) for alias, path in outputs])
        actual = output_schema(batch.schema, adapted_projection)
        declared = _declared_output_schema(read)
        fields = [field.with_nullable(field.nullable or actual[i].nullable) for i, field in enumerate(declared)]
        if keep_row_kind:
            arrays.insert(0, batch.column(ROW_KIND_COLUMN))
            fields.insert(0, batch.schema.field(ROW_KIND_COLUMN))
        if not arrays:
            return zero_column_batch(batch.num_rows, batch.schema.metadata)
        return pyarrow.RecordBatch.from_arrays(
            arrays, schema=pyarrow.schema(fields, metadata=batch.schema.metadata))
    if not needs_output_projection(read):
        return batch
    output_names = list(read._output_column_names)
    if keep_row_kind:
        output_names.insert(0, ROW_KIND_COLUMN)
    if batch.schema.names == output_names:
        return batch
    name_to_pos = {name: i for i, name in enumerate(batch.schema.names)}
    arrays = [batch.column(name_to_pos[name]) for name in output_names]
    fields = [batch.schema.field(name_to_pos[name]) for name in output_names]
    if not arrays:
        return zero_column_batch(batch.num_rows, batch.schema.metadata)
    return pyarrow.RecordBatch.from_arrays(
        arrays, schema=pyarrow.schema(fields))
