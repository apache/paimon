################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Validate projected fields and collect additional columns required by query rules."""

from typing import Dict, List, Optional

from pypaimon.common.predicate_json_parser import _collect_all_field_refs_from_transform
from pypaimon.schema.data_types import DataField
from pypaimon.table.special_fields import SpecialFields

_SYSTEM_FIELD_IDS = {
    field.name: field.id
    for field in (SpecialFields.SEQUENCE_NUMBER,
                  SpecialFields.VALUE_KIND,
                  SpecialFields.ROW_ID)
}


def rule_inputs(filter_fields: set, masking: Dict[str, dict], readable: Optional[set] = None) -> set:
    names = set(filter_fields)
    for target, transform in masking.items():
        # an unreadable target makes the mask inert, so its inputs bind nothing
        if readable is None or target in readable:
            _collect_all_field_refs_from_transform(transform, names)
    return names


def validate_read_type(
        filter_fields: set,
        masking: Dict[str, dict],
        table_fields: List[DataField],
        read_fields: List[DataField],
        nested_name_paths: Optional[List[List[str]]] = None,
        snapshot_fields: Optional[List[DataField]] = None,
):
    read_names = {f.name for f in read_fields}
    inputs = rule_inputs(filter_fields, masking, read_names)
    rule_fields = inputs.union(masking)
    # Synthetic columns can only be bound if the query already projects them.
    unbound = inputs.intersection(SpecialFields.SYSTEM_FIELD_NAMES) - read_names
    if unbound:
        raise RuntimeError(
            "Query auth rules need system column(s) {} which the query does not project; "
            "a system column cannot be added to the read.".format(sorted(unbound)))
    # identity from the schema the rules name, type from the one the split was written
    # under, which may since have been widened
    table_by_name = {f.name: f for f in table_fields}
    type_by_name = {f.name: f for f in (snapshot_fields or table_fields)}
    expected_id = {n: table_by_name[n].id for n in rule_fields if n in table_by_name}
    # a system column is absent from the table schema, so bind it by its canonical id:
    # a projected subfield flattens to a top-level name and could otherwise pass as one
    expected_id.update(
        {n: i for n, i in _SYSTEM_FIELD_IDS.items() if n in rule_fields})
    # a masked column reached through a generated name (email -> email__0) is published
    # raw; a filter operand still binds by its own name
    masked_ids = {expected_id[n] for n in masking if n in expected_id}
    for field in read_fields:
        if field.name not in rule_fields:
            if field.id in masked_ids:
                raise RuntimeError(
                    "Query auth rules mask field id {}, which the query also projects "
                    "under the generated name '{}'; the second copy would be raw."
                    .format(field.id, field.name))
            continue
        want = expected_id.get(field.name)
        if want is not None and field.id != want:
            raise RuntimeError(
                "Query auth rules involve column '{}', which the query projects as a "
                "different column (field id {} instead of {}); cannot bind the rules "
                "by name.".format(field.name, field.id, want))
        table_field = type_by_name.get(field.name)
        if table_field is None:
            continue
        if field.type != table_field.type:
            raise RuntimeError(
                "Query auth rules involve column '{}', which the query projects with a "
                "pruned type {} instead of its table type {}; cannot apply the rules to "
                "a partial column.".format(field.name, field.type, table_field.type))
    # a projected ROW subfield becomes a new top-level column, so the pruned parent never
    # shows up by name above
    complete = {path[0] for path in (nested_name_paths or []) if len(path) == 1}
    for path in nested_name_paths or []:
        if len(path) <= 1 or path[0] not in rule_fields:
            continue
        if path[0] not in complete:
            raise RuntimeError(
                "Query auth rules involve column '{}', which the query projects only as "
                "nested field '{}'; cannot apply the rules to a partial column."
                .format(path[0], '.'.join(path)))
        # the whole column is projected too, so the rules still bind to it; a mask is the
        # exception, because the nested copy carries the leaf id and stays raw
        if path[0] in masking:
            raise RuntimeError(
                "Query auth rules mask column '{}', which the query also projects as "
                "nested field '{}'; the second copy would be raw."
                .format(path[0], '.'.join(path)))


def get_extra_fields(
        filter_fields: set,
        masking: Dict[str, dict],
        read_fields: List[DataField],
        table_fields: List[DataField],
) -> List[DataField]:
    projected = {f.name for f in read_fields}
    readable = projected | filter_fields
    pending = list(readable.intersection(masking))
    while pending:
        inputs = _collect_all_field_refs_from_transform(masking[pending.pop()]) - readable
        readable.update(inputs)
        pending.extend(inputs.intersection(masking))
    by_name = {f.name: f for f in table_fields}
    return [by_name[name] for name in sorted(readable - projected) if name in by_name]
