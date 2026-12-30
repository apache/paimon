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

import json
from typing import Callable, Dict, List, Optional

import pyarrow as pa

from pypaimon.common.predicate_json_parser import (
    _collect_all_field_refs_from_transform,
    extract_referenced_fields,
)
from pypaimon.read import query_auth_projection
from pypaimon.schema.data_types import DataField
from pypaimon.table.special_fields import SpecialFields

# SchemaValidation forbids a stored column from carrying one of these names, so such a rule
# always means the synthetic field, which binds only where the query already projects it.
_RESERVED_RULE_NAMES = SpecialFields.SYSTEM_FIELD_NAMES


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


class TableQueryAuthResult:

    def __init__(self, filter: Optional[List[str]], column_masking: Optional[Dict[str, str]]):
        # A blank rule is a malformed response, not the absence of one: skipping it would read
        # every row or return the column unmasked, so refuse the read as Java does.
        if filter is not None and not isinstance(filter, list):
            raise ValueError(
                "Row filter must be a list, not {}; refusing to read.".format(
                    type(filter).__name__))
        if column_masking is not None and not isinstance(column_masking, dict):
            raise ValueError(
                "Column masking must be a map, not {}; refusing to read.".format(
                    type(column_masking).__name__))
        for rule in filter or []:
            if not rule:
                raise ValueError(
                    "Row filter cannot be empty; refusing to read rather than returning "
                    "every row.")
        for column, transform in (column_masking or {}).items():
            if not column:
                raise ValueError("Column masking target cannot be empty; refusing to read.")
            if not transform:
                raise ValueError(
                    "Column masking on '{}' cannot be empty; refusing to read rather than "
                    "returning the column unmasked.".format(column))
        self.filter = filter
        self.column_masking = column_masking

    @property
    def has_restrictions(self):
        return bool(self.filter) or bool(self.column_masking)

    def convert_plan(self, plan):
        from pypaimon.read.query_auth_split import wrap_plan_with_auth
        return wrap_plan_with_auth(self, plan)

    def extract_row_filter(self) -> Optional[Callable[[pa.RecordBatch], pa.Array]]:
        if not self.filter:
            return None
        from pypaimon.execution.python.read.arrow_predicate import compile_row_filter
        return compile_row_filter(self.filter)

    def parsed_column_masking(self) -> Dict[str, dict]:
        if not self.column_masking:
            return {}
        parsed = {}
        for column, transform_json in self.column_masking.items():
            transform = json.loads(transform_json)
            if transform is None:
                raise ValueError(
                    "Column masking on '{}' is JSON null; refusing to read rather than "
                    "returning the column unmasked.".format(column))
            parsed[column] = transform
        return parsed

    def filter_field_names(self) -> set:
        names = set()
        for json_str in self.filter or []:
            names.update(extract_referenced_fields(json_str))
        return names

    def rule_field_names(self, readable: Optional[set] = None) -> set:
        masking = self.parsed_column_masking()
        inputs = query_auth_projection.rule_inputs(self.filter_field_names(), masking, readable)
        return inputs.union(masking)

    def validate_against_schema(
            self,
            table_fields: List[DataField],
    ):
        """Validate that every column the auth rules reference exists in the table's latest
        schema. A rule keyed by a since-renamed column would silently stop masking; fail closed.
        """
        masking = self.parsed_column_masking()
        table_field_names = [f.name for f in table_fields]
        for target, transform in masking.items():
            _check_field_exists("Column masking", target, table_field_names)
            for source in _collect_all_field_refs_from_transform(transform):
                _check_field_exists("Column masking", source, table_field_names)
                # a transform reads the raw row, so a masked input would be published
                # unmasked through this target
                if source != target and source in masking:
                    raise ValueError(
                        "Column masking on '{}' reads column '{}', which is masked too. "
                        "The mask would be computed from the raw value of '{}' and expose "
                        "it through '{}'.".format(target, source, source, target))
        for operand in self.filter_field_names():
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
        read_names = set(read_by_name)
        for target, transform in self.parsed_column_masking().items():
            _check_not_renamed("Column masking", target, latest_by_name, read_by_name, read_by_id)
            # a mask whose target is absent from the read schema is inert; skip its inputs
            if target in read_names:
                for source in _collect_all_field_refs_from_transform(transform):
                    _check_not_renamed(
                        "Column masking", source, latest_by_name, read_by_name, read_by_id)
        for operand in self.filter_field_names():
            _check_not_renamed("Row filter", operand, latest_by_name, read_by_name, read_by_id)

    def validate_read_type(
            self,
            table_fields: List[DataField],
            read_fields: List[DataField],
            nested_name_paths: Optional[List[List[str]]] = None,
            snapshot_fields: Optional[List[DataField]] = None,
    ):
        """Validate a physical projection before adding columns required by authorization
        rules: a rule must never be applied to a partially projected column.
        """
        query_auth_projection.validate_read_type(
            self.filter_field_names(), self.parsed_column_masking(), table_fields,
            read_fields, nested_name_paths, snapshot_fields)

    def get_extra_fields(
            self,
            read_fields: List[DataField],
            table_fields: List[DataField],
    ) -> List[DataField]:
        """Columns the rules read that the projection does not carry: every filter operand,
        and the inputs of every mask whose target is readable. A mask whose target stays
        outside the projection is inert and widens nothing."""
        if not self.has_restrictions:
            return []
        return query_auth_projection.get_extra_fields(
            self.filter_field_names(), self.parsed_column_masking(), read_fields, table_fields)
