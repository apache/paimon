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

"""Field references and index binding for public predicates."""

from typing import Dict, List, Optional, Set, Union

import pyarrow

from pypaimon.common.predicate import ARRAY_METHODS, Predicate, TimeLiterals, TimestampLiterals
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.projection_parser import _field_at_path
from pypaimon.common.where_parser import parse_where_clause
from pypaimon.schema.data_types import AtomicType, DataField


_ENCODED_SCALAR_TYPES = (pyarrow.DictionaryScalar, pyarrow.UnionScalar, pyarrow.ExtensionScalar)
if hasattr(pyarrow, "RunEndEncodedScalar"):
    _ENCODED_SCALAR_TYPES += (pyarrow.RunEndEncodedScalar,)


def unwrap_encoded_scalar(value):
    # as_py() can turn a valid encoded timestamp into pandas.NaT.
    # Custom extension scalar classes can give their storage a different meaning.
    while type(value) in _ENCODED_SCALAR_TYPES and value.is_valid:
        value = value.value
    return value


def normalize_filter(predicate: Union[str, Predicate], fields: List[DataField]) -> Optional[Predicate]:
    """Normalize literals in a SQL-like WHERE string or a Predicate."""
    if isinstance(predicate, str):
        predicate = parse_where_clause(predicate, fields)
    return normalize_scalar_literals(predicate, fields)


def normalize_scalar_literals(predicate: Optional[Predicate],
                              fields: Optional[List[DataField]] = None) -> Optional[Predicate]:
    """Prepare literals once for both scan planning and row filtering."""
    if predicate is None or not predicate.literals or isinstance(predicate.literals, (TimeLiterals, TimestampLiterals)):
        return predicate
    literals = predicate.literals
    if predicate.method in ('and', 'or'):
        values = [normalize_scalar_literals(child, fields) for child in literals]
    else:
        float_membership = False
        if predicate.method in ('in', 'notIn') and fields:
            field = _field_at_path(fields, predicate.field_path or [predicate.field])
            float_membership = field is not None and isinstance(field.type, AtomicType) and field.type.type == 'FLOAT'
        if not float_membership and not any(isinstance(value, pyarrow.Scalar) for value in literals):
            return predicate
        # Keep valid timestamps in Arrow units; as_py() can lose precision
        # or turn the earliest valid nanosecond timestamp into pandas.NaT.
        values = []
        has_submicro_time = False
        for value in literals:
            value = unwrap_encoded_scalar(value)
            if (isinstance(value, pyarrow.Time64Scalar) and value.is_valid
                    and value.type == pyarrow.time64('ns') and TimeLiterals.to_nanos(value) % 1000):
                has_submicro_time = True
            elif isinstance(value, pyarrow.Scalar) and (not value.is_valid or not isinstance(
                    value, pyarrow.TimestampScalar)):
                value = value.as_py()
            if float_membership and isinstance(value, float):
                # Match Arrow's FLOAT membership comparison in file stats and row filters.
                rounded = pyarrow.scalar(value, type=pyarrow.float32()).as_py()
                if rounded != value:
                    value = rounded
            values.append(value)
        if has_submicro_time:
            return predicate.new_literals(TimeLiterals(values))
        if predicate.method not in ARRAY_METHODS and any(isinstance(v, pyarrow.TimestampScalar) for v in values):
            return predicate.new_literals(TimestampLiterals(values, predicate.method))
    if all(value is original for value, original in zip(values, literals)):
        return predicate
    return predicate.new_literals(values)


def _projected_map_keys(table, projection):
    if projection is None or projection.named:
        return set()
    from pypaimon.common.projection_parser import map_key_output_names
    from pypaimon.common.read_projection import table_read_fields
    return map_key_output_names(table_read_fields(table), projection)


def validate_map_key_filter(table, predicate, projection):
    if predicate is None:
        return
    keys = _projected_map_keys(table, projection)
    if keys:
        unsupported = predicate_field_names(predicate) & keys
        if unsupported:
            raise NotImplementedError("Filtering projected MAP keys is not supported: {}".format(sorted(unsupported)))


class ReadPredicateBuilder(PredicateBuilder):

    @classmethod
    def for_projection(cls, table, read_type, projection):
        fields = table.fields if read_type is None else read_type
        paths = {}
        if projection is not None and projection.predicate_paths() is not None:
            from pypaimon.common.read_projection import output_fields
            fields = output_fields(fields, projection)
            paths = dict(projection.columns)
        elif read_type is not None:
            paths = {field.name: [field.name] for field in fields}
        return cls(fields, _projected_map_keys(table, projection), paths)

    def __init__(self, fields, unsupported_fields, paths=None):
        super().__init__(fields)
        self._unsupported_fields = unsupported_fields
        self._paths = paths or {}

    def _build_predicate(self, method, field, literals=None):
        predicate = super()._build_predicate(method, field, literals)
        path = self._paths.get(field)
        if path:
            predicate.field_path = list(path)
        return predicate

    def _get_field_index(self, field: str) -> int:
        if field in self._unsupported_fields:
            raise NotImplementedError(
                "Filtering projected MAP keys is not supported: {}".format(
                    field))
        return super()._get_field_index(field)


def bind_key_predicate(predicate, keys):
    """Keep complete conjuncts on the key layout and bind them by name."""
    if not keys or predicate is None:
        return None
    positions = {name: i for i, name in enumerate(keys)}
    return PredicateBuilder.and_predicates([
        bind_predicate_indices(part, positions) for part in _split_and(predicate)
        if predicate_field_names(part).issubset(positions)])


def _split_and(input_predicate: Predicate):
    parts = []
    stack = [input_predicate]
    while stack:
        node = stack.pop()
        if node is None:
            continue
        if node.method == 'and':
            stack.extend(reversed(node.literals or []))
        else:
            parts.append(node)
    return parts


def rewrite_predicate_indices(
    input_predicate: Optional[Predicate],
    read_fields: List[DataField],
) -> Optional[Predicate]:
    """Bind table predicate leaves to a reordered or narrowed reader layout."""
    if input_predicate is None:
        return None
    return bind_predicate_indices(input_predicate, {f.name: i for i, f in enumerate(read_fields)})


def bind_predicate_indices(input_predicate: Predicate, name_to_pos: Dict[str, int]) -> Predicate:
    """Bind by name, preserving constants and the original predicate tree."""
    result = []
    pending = [(input_predicate, result)]
    while pending:
        predicate, siblings = pending.pop()
        if predicate.method in ('and', 'or'):
            children = []
            siblings.append(predicate.new_literals(children))
            pending.extend((child, children) for child in reversed(predicate._compound_children()))
        elif predicate.constant_value() is not None:
            siblings.append(predicate)
        elif predicate.field is not None and predicate.field in name_to_pos:
            siblings.append(predicate.new_index(name_to_pos[predicate.field]))
        else:
            raise ValueError(
                "Cannot rewrite predicate index for leaf {!r}: field {!r} is not "
                "in read fields {}. The caller must ensure all referenced columns "
                "are projected.".format(predicate, predicate.field, list(name_to_pos))
            )
    return result[0]


def _predicate_leaves(predicate):
    pending = [predicate] if predicate is not None else []
    while pending:
        node = pending.pop()
        if node.method in ('and', 'or'):
            pending.extend(node._compound_children())
        elif node.field is not None:
            yield node


def predicate_field_names(predicate: Predicate) -> Set[str]:
    """Return all column names referenced by predicate leaves."""
    return {node.field for node in _predicate_leaves(predicate)}


def validate_predicate_paths(predicate, projection):
    """Keep leaf aliases bound to their source paths after a projection change."""
    paths = None
    for node in _predicate_leaves(predicate):
        if not node.field_path or len(node.field_path) == 1:
            continue
        if paths is None:
            paths = {tuple(path) for _, path in projection.columns} if projection else set()
        if tuple(node.field_path) not in paths:
            raise ValueError("Predicate field %r with path %r is not in the reader projection"
                             % (node.field, node.field_path))


def predicate_for_physical_fields(predicate: Optional[Predicate], fields: List[DataField]) -> Optional[Predicate]:
    """Bind projected top-level leaves; omit nested leaves from file pruning.

    Like Java's NestedFieldTransform, a nested ROW leaf cannot use the parent
    column's stats, bucket key or scalar index. Its flat output name can also
    coincide with an unrelated physical column. Keep exact filtering on the
    original predicate after projection.
    """
    if predicate is None:
        return None
    if predicate.method in ('and', 'or'):
        children = [predicate_for_physical_fields(child, fields) for child in predicate.literals or []]
        if predicate.method == 'or' and any(child is None for child in children):
            return None
        kept = [child for child in children if child is not None]
        combine = (PredicateBuilder.and_predicates if predicate.method == 'and'
                   else PredicateBuilder.or_predicates)
        return combine(kept)
    if not predicate.field_path:
        return predicate
    if len(predicate.field_path) != 1:
        return None
    name = predicate.field_path[0]
    index = next((index for index, field in enumerate(fields) if field.name == name), None)
    if index is None:
        # Synthesized row-tracking columns are absent from table.fields but
        # already carry the physical name used by the row-range selector.
        if name == predicate.field:
            return predicate
        return None
    return Predicate(predicate.method, index, name, predicate.literals, predicate.field_path)


def predicate_matches_physical_names(predicate: Optional[Predicate]) -> bool:
    """Whether a predicate's output names denote the same physical columns."""
    if predicate is None:
        return True
    if predicate.method in ('and', 'or'):
        return all(predicate_matches_physical_names(child) for child in predicate.literals or [])
    return not predicate.field_path or predicate.field_path == [predicate.field]


def partition_selector(table, selector):
    """Capture partition specs now and let the selected backend bind them."""
    if isinstance(selector, dict):
        return dict(selector) or None
    if selector is not None and (
            not table.partition_keys or not predicate_matches_physical_names(selector)
            or not predicate_field_names(selector).issubset(table.partition_keys)):
        raise ValueError('Partition filter must reference only partition keys of a partitioned table')
    return normalize_scalar_literals(selector)
