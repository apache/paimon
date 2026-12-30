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

"""Python scanner pruning and Arrow filter eligibility."""

from datetime import datetime
from typing import Dict, List, Optional, Sequence, Set, Union

from pypaimon.common.predicate import ARRAY_METHODS, Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.read.push_down_utils import _split_and, predicate_field_names, predicate_matches_physical_names

_UNSAFE_ARROW_FILTER_METHODS = frozenset([
    'startsWith',
    'endsWith',
    'contains',
    'like',
    'notLike',
    'isNaN',
]) | ARRAY_METHODS

# Large boolean trees can overflow or crash native Dataset scanners even when
# balanced. Keep complex predicates on Paimon's exact row-filter path instead.
_MAX_ARROW_FILTER_LEAVES = 256


def extract_partition_spec_from_predicate(
    predicate: Predicate, partition_keys: List[str]
) -> Optional[Dict[str, Union[str, datetime]]]:
    if not predicate or not partition_keys:
        return None
    parts = _split_and(predicate)
    spec: Dict[str, Union[str, datetime]] = {}
    for p in parts:
        if p.method != "equal" or p.field is None or p.literals is None or len(p.literals) != 1:
            continue
        if p.field in partition_keys:
            value = p.literals[0]
            spec[p.field] = value if isinstance(value, datetime) and value.tzinfo is None else str(value)
    if set(spec.keys()) == set(partition_keys):
        return spec
    return None


def has_non_partition_filter(predicate: Optional[Predicate], partition_keys: Sequence[str]) -> bool:
    """Mirror Java ``SnapshotReaderImpl.hasNonPartitionFilter``."""
    if predicate is None:
        return False
    if not predicate_matches_physical_names(predicate):
        return True
    partition_keys = set(partition_keys or [])
    return not predicate_field_names(predicate).issubset(partition_keys)


def has_array_predicate(predicate):
    if predicate is None:
        return False
    if predicate.method in ('and', 'or'):
        return any(has_array_predicate(child) for child in predicate.literals)
    return predicate.method in ARRAY_METHODS


def predicate_supports_arrow_filter(predicate: Optional[Predicate]) -> bool:
    """Whether the Arrow expression is safe for batch filtering.

    PyArrow 6 accepts dataset expressions for comparisons, null checks, and
    isin, but string match compute functions do not accept dataset expressions.
    The Python converter can return a truthy expression or None for
    those methods, which is safe for file pruning but not for final row filters.
    NOT LIKE and IS_NAN are evaluated by the row reader.
    """
    if predicate is None:
        return True

    leaves = 0
    pending = [predicate]
    while pending:
        current = pending.pop()
        if current.method == 'and' or current.method == 'or':
            pending.extend(current.literals or [])
            continue
        if current.method in _UNSAFE_ARROW_FILTER_METHODS:
            return False
        leaves += 1
        if leaves > _MAX_ARROW_FILTER_LEAVES:
            return False
    return True


def remove_row_id_filter(predicate: Predicate) -> Optional[Predicate]:
    """Drop conjuncts covered by row ranges. Keep mixed disjunctions intact."""
    from pypaimon.table.special_fields import SpecialFields

    return PredicateBuilder.and_predicates([
        part for part in _split_and(predicate)
        if predicate_field_names(part) != {SpecialFields.ROW_ID.name}
    ])


def exclude_predicate_with_fields(predicate: Optional[Predicate], fields: Set[str]) -> Optional[Predicate]:
    """A disjunction touching an excluded column cannot be used for pruning."""
    if not predicate or not fields:
        return predicate
    return PredicateBuilder.and_predicates([
        part for part in _split_and(predicate) if predicate_field_names(part).isdisjoint(fields)
    ])
