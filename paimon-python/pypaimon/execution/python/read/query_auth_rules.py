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

"""Bind query authorization rules to the table schema and the Python read projection."""

import json
from typing import Dict, List, Optional

from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.common.predicate_json_parser import (
    _collect_all_field_refs_from_transform, parse_column_masking)
from pypaimon.schema.data_types import DataField
from pypaimon.table.special_fields import SpecialFields

_SYSTEM_FIELD_IDS = {
    field.name: field.id
    for field in (SpecialFields.SEQUENCE_NUMBER,
                  SpecialFields.VALUE_KIND,
                  SpecialFields.ROW_ID)
}

# SchemaValidation forbids a stored column from carrying one of these names, so such a rule
# always means the synthetic field, which binds only where the query already projects it.
_RESERVED_RULE_NAMES = SpecialFields.SYSTEM_FIELD_NAMES


def extract_referenced_fields(json_str: str) -> set:
    """Collect transform inputs from the leaves of a row filter."""
    fields = set()
    pending = [json.loads(json_str)]
    while pending:
        node = pending.pop()
        if node.get("kind") == "COMPOUND":
            pending.extend(node["children"])
        elif node.get("kind") == "LEAF":
            _collect_all_field_refs_from_transform(node["transform"], fields)
    return fields


def _check_field_exists(
        rule: str,
        field: str,
        table_field_names: List[str],
):
    if field in _RESERVED_RULE_NAMES:
        return
    if field not in table_field_names:
        raise ValueError(
            "{} references column '{}' which does not exist in table schema {}. "
            "The rule may be stale after a column rename or drop; refusing to read."
            .format(rule, field, table_field_names))


def _check_not_renamed(
        rule: str,
        field: str,
        latest_by_name: Dict[str, DataField],
        read_by_name: Dict[str, DataField],
        read_by_id: Dict[int, DataField],
):
    # absent from latest: already reported by validate_against_schema
    if field not in latest_by_name:
        return
    field_id = latest_by_name[field].id
    read_field = read_by_name.get(field)
    if read_field is not None:
        # a dropped and re-added column keeps the name but gets a fresh id
        if read_field.id != field_id:
            raise ValueError(
                "{} references column '{}' which the snapshot being read exposes as a "
                "different column of the same name (dropped and re-added since); refusing "
                "to read to avoid applying the rule to unrelated data.".format(rule, field))
        return
    renamed = read_by_id.get(field_id)
    if renamed is not None:
        raise ValueError(
            "{} references column '{}' which the snapshot being read exposes as '{}' "
            "(renamed since); refusing to read to avoid applying the rule by a stale name."
            .format(rule, field, renamed.name))


class QueryAuthRules:
    """Parse a captured result once for schema validation and projection."""

    def __init__(self, result: TableQueryAuthResult):
        self.mask_inputs = {
            target: _collect_all_field_refs_from_transform(transform)
            for target, transform in parse_column_masking(result.column_masking).items()
        }
        self.filter_fields = set()
        for rule in result.filter or []:
            self.filter_fields.update(extract_referenced_fields(rule))

    def validate_against_schema(
            self,
            table_fields: List[DataField],
    ):
        """Validate that every column the auth rules reference exists in the table's latest
        schema. A rule keyed by a since-renamed column would silently stop masking; fail closed.
        """
        table_field_names = [f.name for f in table_fields]
        for target, inputs in self.mask_inputs.items():
            _check_field_exists("Column masking", target, table_field_names)
            for source in inputs:
                _check_field_exists("Column masking", source, table_field_names)
                # a transform reads the raw row, so a masked input would be published
                # unmasked through this target
                if source != target and source in self.mask_inputs:
                    raise ValueError(
                        "Column masking on '{}' reads column '{}', which is masked too. "
                        "The mask would be computed from the raw value of '{}' and expose "
                        "it through '{}'.".format(target, source, source, target))
        for operand in self.filter_fields:
            _check_field_exists("Row filter", operand, table_field_names)

    def validate_readable_without_rename(
            self,
            latest_fields: List[DataField],
            snapshot_fields: List[DataField],
    ):
        """Fail closed when the snapshot being read exposes a rule's column under a different
        name, where enforcing by name would skip it. A column absent from it stays inert.
        """
        latest_by_name = {f.name: f for f in latest_fields}
        read_by_name = {f.name: f for f in snapshot_fields}
        read_by_id = {f.id: f for f in snapshot_fields}
        for target, inputs in self.mask_inputs.items():
            _check_not_renamed("Column masking", target, latest_by_name, read_by_name, read_by_id)
            # a mask whose target is absent from the read schema is inert; skip its inputs
            if target in read_by_name:
                for source in inputs:
                    _check_not_renamed(
                        "Column masking", source, latest_by_name, read_by_name, read_by_id)
        for operand in self.filter_fields:
            _check_not_renamed("Row filter", operand, latest_by_name, read_by_name, read_by_id)

    def validate_read_type(
            self,
            table_fields: List[DataField],
            read_fields: List[DataField],
            nested_name_paths: Optional[List[List[str]]] = None,
            snapshot_fields: Optional[List[DataField]] = None,
    ):
        read_names = {f.name for f in read_fields}
        inputs = set(self.filter_fields)
        # A mask only needs its inputs when the projection includes its target.
        for target in read_names.intersection(self.mask_inputs):
            inputs.update(self.mask_inputs[target])
        rule_fields = inputs.union(self.mask_inputs)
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
        masked_ids = {expected_id[n] for n in self.mask_inputs if n in expected_id}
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
            if path[0] in self.mask_inputs:
                raise RuntimeError(
                    "Query auth rules mask column '{}', which the query also projects as "
                    "nested field '{}'; the second copy would be raw."
                    .format(path[0], '.'.join(path)))

    def get_extra_fields(
            self,
            read_fields: List[DataField],
            table_fields: List[DataField],
    ) -> List[DataField]:
        projected = {f.name for f in read_fields}
        readable = projected | self.filter_fields
        pending = list(readable.intersection(self.mask_inputs))
        while pending:
            inputs = self.mask_inputs[pending.pop()] - readable
            readable.update(inputs)
            pending.extend(inputs.intersection(self.mask_inputs))
        by_name = {f.name: f for f in table_fields}
        return [by_name[name] for name in sorted(readable - projected) if name in by_name]
