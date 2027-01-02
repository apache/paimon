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

from typing import Any, List, Optional

from pypaimon.common.predicate import ARRAY_METHODS, ArrayLiterals, Predicate
from pypaimon.schema.data_types import AtomicType, DataField, field_data_type


def try_optimize_like(literal):
    """Follow Java LikeOptimization, leaving escaped/underscore patterns intact."""
    if literal is None:
        return None
    pattern = str(literal)
    if "_" in pattern or "\\" in pattern:
        return None
    if "%" not in pattern and pattern:
        return "equal", pattern
    if (pattern.startswith("%") and pattern.endswith("%")
            and pattern.count("%") == 2 and pattern[1:-1]):
        return "contains", pattern[1:-1]
    if pattern.startswith("%") and pattern.count("%") == 1 and pattern[1:]:
        return "ends_with", pattern[1:]
    if pattern.endswith("%") and pattern.count("%") == 1 and pattern[:-1]:
        return "starts_with", pattern[:-1]
    return None


class PredicateBuilder:
    """Implementation of PredicateBuilder using Predicate."""

    def __init__(self, row_field: List[DataField]):
        self.field_names = []
        self._fields = tuple(row_field)
        self._indices = {}
        for index, field in enumerate(self._fields):
            self.field_names.append(field.name)
            # Preserve the first match when projections contain duplicate names.
            self._indices.setdefault(field.name, index)

    def field_type(self, field: str):
        return field_data_type(self._fields[self._get_field_index(field)])

    def _get_field_index(self, field: str) -> int:
        """Get the index of a field in the schema."""
        try:
            return self._indices[field]
        except KeyError:
            raise ValueError(f'The field {field} is not in field list {self.field_names}.') from None

    def _build_predicate(self, method: str, field: str, literals: Optional[List[Any]] = None) -> Predicate:
        """Build a predicate with the given method, field, and literals."""
        index = self._get_field_index(field)
        if method in ARRAY_METHODS:
            literals = ArrayLiterals(field, field_data_type(self._fields[index]), literals)
        return Predicate(method, index, field, literals)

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
        field_type = field_data_type(self._fields[predicate.index])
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
        return _compound('and', predicates)

    @staticmethod
    def or_predicates(predicates: List[Predicate]) -> Optional[Predicate]:
        return _compound('or', predicates)


def _compound(method, predicates):
    if not predicates:
        return None
    if len(predicates) == 1:
        return predicates[0]
    return _fold_constants(Predicate(method, None, None, predicates))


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
