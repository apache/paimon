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

from datetime import datetime
from typing import Dict, List, Optional, Sequence, Set, Union

from pypaimon.common.predicate import ARRAY_METHODS, Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.read.push_down_utils import _get_all_fields, _split_and, predicate_matches_physical_names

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
    return not _get_all_fields(predicate).issubset(partition_keys)


def has_array_predicate(predicate):
    if predicate is None:
        return False
    if predicate.method in ('and', 'or'):
        return any(has_array_predicate(child) for child in predicate.literals)
    return predicate.method in ARRAY_METHODS


def predicate_supports_arrow_filter(predicate: Optional[Predicate]) -> bool:
    """Whether ``predicate.to_arrow()`` is safe for batch filtering.

    PyArrow 6 accepts dataset expressions for comparisons, null checks, and
    isin, but string match compute functions do not accept dataset expressions.
    Predicate.to_arrow() currently falls back to a truthy expression or None for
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
    from pypaimon.table.special_fields import SpecialFields

    if not predicate:
        return None
    if predicate.field == SpecialFields.ROW_ID.name:
        return None
    if predicate.method == "and":
        parts = _split_and(predicate)
        non_row_id = [
            p for p in parts
            if _get_all_fields(p) != {SpecialFields.ROW_ID.name}
        ]
        if not non_row_id:
            return None
        filtered = []
        for p in non_row_id:
            r = remove_row_id_filter(p)
            if r is None:
                return None
            filtered.append(r)
        return PredicateBuilder.and_predicates(filtered)
    if predicate.method == "or":
        fields = _get_all_fields(predicate)
        if (
            SpecialFields.ROW_ID.name in fields
            and fields != {SpecialFields.ROW_ID.name}
        ):
            return predicate
        new_children = []
        for c in predicate.literals or []:
            r = remove_row_id_filter(c)
            if r is not None:
                new_children.append(r)
        if not new_children:
            return None
        if len(new_children) == 1:
            return new_children[0]
        return PredicateBuilder.or_predicates(new_children)
    return predicate


def exclude_predicate_with_fields(predicate: Optional[Predicate], fields: Set[str]) -> Optional[Predicate]:
    """Drop predicate parts referencing any of ``fields`` (mirrors Java
    PredicateBuilder.excludePredicateWithFields)."""
    if not predicate or not fields:
        return predicate
    if predicate.method == "and":
        kept = []
        for p in _split_and(predicate):
            r = exclude_predicate_with_fields(p, fields)
            if r is not None:
                kept.append(r)
        return PredicateBuilder.and_predicates(kept) if kept else None
    # leaf or OR: drop the whole thing if it touches any field (OR isn't split apart)
    if _get_all_fields(predicate) & fields:
        return None
    return predicate
