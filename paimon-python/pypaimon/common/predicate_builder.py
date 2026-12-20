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

from typing import Any, List, Optional, Tuple

from pypaimon.common.like_optimization import try_optimize_like
from pypaimon.common.predicate import ARRAY_METHODS, ArrayLiterals, Predicate
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, RowType


class PredicateBuilder:
    """Implementation of PredicateBuilder using Predicate."""

    def __init__(self, row_field: List[DataField]):
        self._fields = list(row_field)
        self.field_names = [field.name for field in row_field]
        self._field_types = [field.type for field in row_field]

    def _get_field_index(self, field: str) -> int:
        """Get the index of a field in the schema."""
        try:
            return self.field_names.index(field)
        except ValueError:
            raise ValueError(f'The field {field} is not in field list {self.field_names}.')

    def _resolve_array_child(self, field: str) -> Tuple[int, DataField, int, DataField]:
        parent_name, child_name = field.split('.', 1)
        if parent_name not in self.field_names:
            raise ValueError(f'The field {field} is not in field list {self.field_names}.')
        parent_index = self.field_names.index(parent_name)
        parent_field = self._fields[parent_index]
        if not (isinstance(parent_field.type, ArrayType)
                and isinstance(parent_field.type.element, RowType)):
            raise ValueError(
                "Expected an ARRAY<ROW> field for {!r}, got {}".format(field, parent_field.type)
            )
        for child_index, child_field in enumerate(parent_field.type.element.fields):
            if child_field.name == child_name:
                return parent_index, parent_field, child_index, child_field
        raise ValueError(
            "The child field {!r} is not in ARRAY<ROW> column {!r}.".format(child_name, parent_name)
        )

    def _build_predicate(self, method: str, field: str, literals: Optional[List[Any]] = None) -> Predicate:
        """Build a predicate with the given method, field, and literals."""
        if method in ARRAY_METHODS and field not in self.field_names and '.' in field:
            parent_index, parent_field, child_index, child_field = self._resolve_array_child(field)
            array_literals = ArrayLiterals(
                field,
                parent_field.type,
                literals,
                child_field=child_field,
                child_index=child_index,
            )
            return Predicate(
                method=method,
                index=parent_index,
                field=parent_field.name,
                literals=array_literals,
            )
        index = self._get_field_index(field)
        if method in ARRAY_METHODS:
            literals = ArrayLiterals(field, self._field_types[index], literals)
        return Predicate(
            method=method,
            index=index,
            field=field,
            literals=literals
        )

    def equal(self, field: str, literal: Any) -> Predicate:
        """Create an equality predicate."""
        return self._build_predicate('equal', field, [literal])

    def not_equal(self, field: str, literal: Any) -> Predicate:
        """Create a not-equal predicate."""
        return self._build_predicate('notEqual', field, [literal])

    def less_than(self, field: str, literal: Any) -> Predicate:
        """Create a less-than predicate."""
        return self._build_predicate('lessThan', field, [literal])

    def less_or_equal(self, field: str, literal: Any) -> Predicate:
        """Create a less-or-equal predicate."""
        return self._build_predicate('lessOrEqual', field, [literal])

    def greater_than(self, field: str, literal: Any) -> Predicate:
        """Create a greater-than predicate."""
        return self._build_predicate('greaterThan', field, [literal])

    def greater_or_equal(self, field: str, literal: Any) -> Predicate:
        """Create a greater-or-equal predicate."""
        return self._build_predicate('greaterOrEqual', field, [literal])

    def is_null(self, field: str) -> Predicate:
        """Create an is-null predicate."""
        return self._build_predicate('isNull', field)

    def is_not_null(self, field: str) -> Predicate:
        """Create an is-not-null predicate."""
        return self._build_predicate('isNotNull', field)

    def is_nan(self, field: str) -> Predicate:
        """Match floating-point NaN values."""
        return self._build_predicate('isNaN', field)

    def startswith(self, field: str, pattern_literal: Any) -> Predicate:
        """Create a starts-with predicate."""
        return self._build_predicate('startsWith', field, [pattern_literal])

    def endswith(self, field: str, pattern_literal: Any) -> Predicate:
        """Create an ends-with predicate."""
        return self._build_predicate('endsWith', field, [pattern_literal])

    def contains(self, field: str, pattern_literal: Any) -> Predicate:
        """Create a contains predicate."""
        return self._build_predicate('contains', field, [pattern_literal])

    def array_contains(self, field: str, element_literal: Any) -> Predicate:
        """Test whether an array contains the given non-null element."""
        return self._build_predicate('arrayContains', field, [element_literal])

    def arrays_overlap(self, field: str, element_literals: List[Any]) -> Predicate:
        """Test whether an array contains any non-null candidate."""
        return self._build_predicate('arraysOverlap', field, element_literals)

    def array_contains_all(self, field: str, element_literals: List[Any]) -> Predicate:
        """Test whether a non-null array contains every candidate."""
        return self._build_predicate('arrayContainsAll', field, element_literals)

    def is_in(self, field: str, literals: List[Any]) -> Predicate:
        """Create an in predicate."""
        return self._build_predicate('in', field, literals)

    def is_not_in(self, field: str, literals: List[Any]) -> Predicate:
        """Create a not-in predicate."""
        return self._build_predicate('notIn', field, literals)

    def between(self, field: str, included_lower_bound: Any, included_upper_bound: Any) -> Predicate:
        """Create a between predicate."""
        return self._build_predicate('between', field, [included_lower_bound, included_upper_bound])

    def not_between(self, field: str, included_lower_bound: Any, included_upper_bound: Any) -> Predicate:
        """Create a not-between predicate."""
        return self._build_predicate('notBetween', field, [included_lower_bound, included_upper_bound])

    def like(self, field: str, pattern_literal: Any) -> Predicate:
        """Create a SQL LIKE predicate. Supports '%' (any sequence) and '_' (any single char)."""
        predicate = self._build_predicate('like', field, [pattern_literal])
        field_type = self._field_types[predicate.index]
        if not isinstance(pattern_literal, str) or not isinstance(field_type, AtomicType):
            return predicate
        if field_type.type.upper().partition('(')[0].strip() in ('STRING', 'CHAR', 'VARCHAR'):
            optimized = try_optimize_like(pattern_literal)
            if optimized is not None:
                method, literal = optimized
                predicate.method = {'starts_with': 'startsWith', 'ends_with': 'endsWith'}.get(method, method)
                predicate.literals = [literal]
        return predicate

    def not_like(self, field: str, pattern_literal: Any) -> Predicate:
        """Match non-null strings that do not match the SQL LIKE pattern."""
        return self._build_predicate('notLike', field, [pattern_literal])

    @staticmethod
    def always_true() -> Predicate:
        """Create a predicate that matches every row."""
        return Predicate('alwaysTrue', None, None, [])

    @staticmethod
    def always_false() -> Predicate:
        """Create a predicate that matches no rows."""
        return Predicate('alwaysFalse', None, None, [])

    @staticmethod
    def and_predicates(predicates: List[Predicate]) -> Optional[Predicate]:
        """Create an AND predicate from multiple predicates."""
        if len(predicates) == 0:
            return None
        if len(predicates) == 1:
            return predicates[0]
        return _fold_constants(Predicate('and', None, None, predicates))

    @staticmethod
    def or_predicates(predicates: List[Predicate]) -> Optional[Predicate]:
        """Create an OR predicate from multiple predicates."""
        if len(predicates) == 0:
            return None
        if len(predicates) == 1:
            return predicates[0]
        return _fold_constants(Predicate('or', None, None, predicates))


def _validate_compound_children(predicate: Predicate) -> None:
    stack = [(predicate, None)]
    while stack:
        node, parent = stack.pop()
        if node.method in ('and', 'or'):
            children = node._compound_children()
            if not children and parent is not None and node.method != parent:
                raise ValueError(f"Empty {node.method.upper()} cannot be used inside {parent.upper()}.")
            stack.extend((child, node.method) for child in children)


def _fold_constants(predicate: Predicate, recursive: bool = False) -> Predicate:
    if predicate.method not in ('and', 'or'):
        return predicate
    # FALSE decides an AND, TRUE decides an OR.
    decisive = predicate.method == 'or'
    children = []
    unchanged = True
    for child in predicate._compound_children():
        folded = _fold_constants(child, recursive=True) if recursive else child
        value = folded.constant_value()
        if value is decisive:
            # Check all branches before a constant can hide a malformed delete predicate.
            _validate_compound_children(predicate)
            return folded
        if value is None:
            children.append(folded)
        unchanged = unchanged and folded is child and value is None
    if not children:
        return PredicateBuilder.always_false() if decisive else PredicateBuilder.always_true()
    if unchanged:
        return predicate
    if len(children) == 1:
        return children[0]
    return predicate.new_literals(children)
