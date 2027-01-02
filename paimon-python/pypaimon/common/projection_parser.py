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

"""Resolve list and named projections to physical paths and output columns."""

import ast
from typing import Dict, List, Optional, Sequence, Union

import pyarrow

from pypaimon.common.read_projection import (
    ROW_KIND_COLUMN, OutputProjection, project_columns, project_read_type, table_read_fields)
from pypaimon.schema.variant_read_type import with_variant_extractions
from pypaimon.schema.data_types import AtomicType, DataField, MapType, field_data_type
from pypaimon.utils.projection import MapKey, Projection, is_row_type

ProjectionPath = Sequence[Union[int, MapKey]]


def _string_literal(node: ast.AST) -> Optional[str]:
    if isinstance(node, ast.Str):
        return node.s
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _normalize_sql_literals(expression: str) -> str:
    """Decode SQL doubled quotes before validating the expression with AST."""
    normalized = []
    index = 0
    previous_was_literal = False
    while index < len(expression):
        quote = expression[index]
        if quote not in ("'", '"'):
            normalized.append(quote)
            if not quote.isspace():
                previous_was_literal = False
            index += 1
            continue
        if previous_was_literal:
            raise ValueError("Adjacent string literals are not supported")
        index += 1
        literal = []
        while index < len(expression):
            char = expression[index]
            if char == quote:
                if index + 1 < len(expression) and expression[index + 1] == quote:
                    literal.append(quote)
                    index += 2
                else:
                    index += 1
                    break
            else:
                literal.append(char)
                index += 1
        else:
            raise ValueError("Unterminated string literal in projection expression")
        normalized.append(repr(''.join(literal)))
        previous_was_literal = True
    return ''.join(normalized)


def parse_projection(table, projection):
    if projection is None:
        return None, None
    fields = table_read_fields(table)
    if isinstance(projection, dict):
        return parse_expression_projection(fields, projection)
    return project_columns(fields, resolve_projection_columns(fields, projection))


def resolve_projection_columns(fields, projection):
    """Resolve list selectors to ordered (output name, source path) pairs."""
    resolve = _path_resolver(fields)
    indexes = [path for path in map(resolve, projection) if path is not None]
    if all(len(path) == 1 for path in indexes):
        indexes = [path[0] for path in indexes]
    return Projection.of(indexes).columns(fields)


def parse_expression_projection(table_fields, expressions: Dict[str, str]):
    if not expressions:
        raise ValueError("Projection expression mapping must not be empty")
    resolve = _path_resolver(table_fields)

    def source_path(name):
        indexes = resolve(name)
        return Projection.of([indexes]).to_name_paths(table_fields)[0] if indexes else None

    projection = []
    variants = {}
    outputs = []
    direct_columns = set()
    for alias, expression in expressions.items():
        if not isinstance(alias, str) or not alias:
            raise TypeError("Projection output names must be non-empty strings")
        if alias == ROW_KIND_COLUMN:
            raise ValueError("Projection output name %r is reserved" % alias)
        if not isinstance(expression, str) or not expression:
            raise TypeError("Projection expressions must be non-empty strings")
        reader_path = source_path(expression)
        if reader_path:
            path = reader_path
            direct_columns.add(tuple(path))
        else:
            try:
                call = ast.parse(
                    _normalize_sql_literals(expression), mode='eval').body
            except SyntaxError as error:
                raise ValueError(
                    "Unsupported projection expression %r" % expression
                ) from error
            if (not isinstance(call, ast.Call)
                    or not isinstance(call.func, ast.Name)
                    or call.func.id.lower() not in ('variant_get', 'try_variant_get')
                    or len(call.args) != 3 or call.keywords
                    or not (isinstance(call.args[0], ast.Name)
                            or isinstance(call.args[0], ast.Attribute)
                            or _string_literal(call.args[0]) is not None)
                    or any(_string_literal(arg) is None
                           for arg in call.args[1:])):
                raise ValueError(
                    "Unsupported projection expression %r" % expression)
            source = _source_expression(call.args[0])
            reader_path = source_path(source) if source else None
            field = _field_at_path(table_fields, reader_path) if reader_path else None
            data_type = field_data_type(field) if field is not None else None
            if not isinstance(data_type, AtomicType) or data_type.type.upper() != 'VARIANT':
                raise ValueError("Variant extraction requires a VARIANT column: %r" % source)
            path, target_type = (_string_literal(arg) for arg in call.args[1:])
            if target_type.lower() != 'float':
                raise ValueError(
                    "Only float32 Variant extractions are supported")
            options = variants.setdefault(tuple(reader_path), {
                'paths': [], 'target_type': pyarrow.float32(),
                'fail_on_error': [],
            })
            child = len(options['paths'])
            options['paths'].append(path)
            options['fail_on_error'].append(
                call.func.id.lower() == 'variant_get')
            path = reader_path + [str(child)]
        projection.append(reader_path)
        outputs.append((alias, path))
    if any(variant[:i] in direct_columns for variant in variants for i in range(1, len(variant) + 1)):
        raise ValueError(
            "A VARIANT column cannot be read both whole and extracted")
    read_type = project_read_type(table_fields, projection)
    return with_variant_extractions(read_type, variants), OutputProjection(outputs, named=True)


def map_key_output_names(fields, projection):
    return {alias for alias, path in projection.columns
            if len(path) > 1 and isinstance(field_data_type(_field_at_path(fields, path[:-1])), MapType)}


def _path_resolver(table_fields):
    """Resolve list selectors and named expressions against the same field index."""
    top_index = {field.name: i for i, field in enumerate(table_fields)}

    def resolve(name: str) -> Optional[ProjectionPath]:
        # A literal top-level name can contain dots and takes precedence.
        if name in top_index:
            return [top_index[name]]
        selector = _map_key_selector(name, table_fields)
        if selector is not None:
            path, key = selector
            return path + [MapKey(key)]
        if "." not in name:
            return None

        parts = name.split(".")
        if parts[0] in top_index:
            path = _resolve_row_path(table_fields, top_index[parts[0]], parts[1:])
            if path is not None:
                return path

        # After an ordinary ROW path, try the longest dotted column prefix.
        for i in range(len(parts) - 1, 1, -1):
            index = top_index.get(".".join(parts[:i]))
            if index is not None and is_row_type(field_data_type(table_fields[index])):
                return _resolve_row_path(table_fields, index, parts[i:])
        return None

    return resolve


def _resolve_row_path(
    table_fields: List[DataField], top_index: int, parts: List[str]
) -> Optional[List[int]]:
    """Walk ROW children from a top-level field; return None for invalid paths."""
    path = [top_index]
    current_field = table_fields[top_index]
    for part in parts:
        data_type = field_data_type(current_field)
        if not is_row_type(data_type):
            return None
        child_fields = data_type.fields
        child_idx = next((i for i, f in enumerate(child_fields) if f.name == part), -1)
        if child_idx < 0:
            return None
        path.append(child_idx)
        current_field = child_fields[child_idx]
    return path


def _field_at_path(fields, path):
    for name in path[:-1]:
        field = next((f for f in fields if f.name == name), None)
        if field is None:
            return None
        fields = getattr(field_data_type(field), 'fields', [])
    return next((f for f in fields if f.name == path[-1]), None)


def _source_expression(node):
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _source_expression(node.value)
        return parent + '.' + node.attr if parent else None
    return _string_literal(node)


def _map_key_selector(name, table_fields):
    if not name.endswith("]"):
        return None
    candidates = []

    def visit(fields, prefix, indexes):
        for index, field in enumerate(fields):
            full = prefix + field.name
            if not name.startswith((full + "[", full + ".")):
                continue
            path = indexes + [index]
            data_type = field_data_type(field)
            if _is_string_key_map(data_type) and name.startswith(full + "["):
                candidates.append((full, path))
            elif is_row_type(data_type):
                visit(data_type.fields, full + '.', path)
    visit(table_fields, '', [])
    for full, path in sorted(candidates, key=lambda pair: len(pair[0]), reverse=True):
        try:
            key = ast.literal_eval(name[len(full) + 1:-1])
        except (SyntaxError, ValueError):
            continue
        if isinstance(key, str):
            return path, key
    return None


def _is_string_key_map(data_type) -> bool:
    return (
        isinstance(data_type, MapType)
        and isinstance(data_type.key, AtomicType)
        and data_type.key.type.upper() == 'STRING'
    )
