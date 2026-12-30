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

"""Shared MERGE input validation and normalization without table execution."""

from typing import Any, Mapping

import pyarrow as pa

from pypaimon.table.special_fields import SpecialFields
from pypaimon.table.table import Table
from pypaimon.write.merge_types import (
    LiteralValue,
    SourceColumnRef,
    TargetColumnRef,
    _NormalizedClause,
)


def _prepare(target_table, source, when_matched, when_not_matched, target_on_cols, source_on_cols,
             is_self_merge, *, source_names=None, source_loader=None):
    matched_specs, not_matched_specs = _prepare_clauses(
        target_table, when_matched, when_not_matched, target_on_cols, source_on_cols, is_self_merge,
    )
    source_table = None
    if not is_self_merge and source_names is None:
        source_table = (source_loader(source, source_on_cols) if source_loader is not None
                        else _normalize_memory_source(source))
        source_names = source_table.schema.names
    _validate_source_columns(target_table, source_names, source_on_cols, matched_specs, not_matched_specs)
    return source_table, matched_specs, not_matched_specs


def _prepare_clauses(target_table, when_matched, when_not_matched, target_on_cols, source_on_cols, is_self_merge):
    if not when_matched and not when_not_matched:
        raise ValueError("At least one of when_matched or when_not_matched must be non-empty.")
    for label, clauses in (("when_matched", when_matched), ("when_not_matched", when_not_matched)):
        for index, clause in enumerate(clauses[:-1]):
            if clause.condition is None:
                raise ValueError(f"Only the last {label} clause may omit its condition. "
                                 f"Clause at index {index} has no condition, making subsequent clauses unreachable.")

    names = target_table.field_names
    on = dict(zip(target_on_cols, source_on_cols))
    partitions = set(target_table.partition_keys or ())
    matched = []
    for clause in when_matched:
        spec = {} if clause.delete else _normalize_set_spec(clause.update, names, on)
        modified = partitions.intersection(spec)
        if modified:
            raise ValueError(f"merge_into does not support updating partition columns {sorted(modified)}; "
                             "cross-partition row movement is not implemented.")
        matched.append(_NormalizedClause(spec, clause.condition, clause.delete))

    inserts = []
    for clause in when_not_matched:
        spec = _normalize_set_spec(clause.insert, names, on, allow_target_refs=False)
        for target, source in on.items():
            if target in names and target not in spec:
                spec[target] = SourceColumnRef(source)
        inserts.append(_NormalizedClause(spec, clause.condition))
    if is_self_merge and inserts:
        raise ValueError("Self-merge (source == target with ON _ROW_ID) does not support WHEN NOT MATCHED clauses.")
    return matched, inserts


def _validate_source_columns(target_table, source_names, source_on_cols, matched_specs, not_matched_specs):
    if source_names is None:
        names = set(target_table.field_names) | set(source_on_cols)
    else:
        names = set(source_names)
        missing = [name for name in source_on_cols if name not in names]
        if missing:
            raise ValueError(f"'on' columns {missing} missing from source schema {list(source_names)}.")
    required = {value.column for clause in matched_specs + not_matched_specs
                for value in clause.spec.values() if isinstance(value, SourceColumnRef)}
    if not required.issubset(names):
        raise ValueError(f"source is missing columns {sorted(required - names)} referenced by SET spec")


def _normalize_on(on):
    targets = list(on)
    if not targets:
        raise ValueError("'on' must be non-empty.")
    return targets, list(on.values()) if isinstance(on, Mapping) else targets.copy()


def _normalize_set_spec(spec, target_field_names, on_map=None, allow_target_refs=True):
    if spec == "*":
        on = on_map or {}
        return {name: SourceColumnRef(on.get(name, name)) for name in target_field_names}
    if not isinstance(spec, Mapping):
        raise TypeError(f"SET spec must be '*' or a mapping, got {type(spec).__name__}")
    if not spec:
        raise ValueError("SET spec must not be empty")

    target_names = set(target_field_names)
    result = {}
    for key, value in spec.items():
        if key not in target_names:
            raise ValueError(f"SET spec references unknown target column '{key}'")
        if isinstance(value, str) and value.startswith(("s.", "t.")):
            value = SourceColumnRef(value[2:]) if value.startswith("s.") else TargetColumnRef(value[2:])
        if isinstance(value, TargetColumnRef):
            if not allow_target_refs:
                raise ValueError(f"INSERT spec must not reference target columns (t.*), but found: 't.{value.column}'")
            if value.column not in target_names:
                raise ValueError(f"SET spec references unknown target column '{value.column}'")
            if value.column == key:
                continue
        elif not isinstance(value, (SourceColumnRef, LiteralValue)) and (
                not callable(value) or isinstance(value, type)):
            value = LiteralValue(value)
        result[key] = value
    return result


def _is_self_merge(target_table, source, target_on, source_on) -> bool:
    row_id_name = SpecialFields.ROW_ID.name
    return (
        _is_table_like(source)
        and _same_table(target_table, source)
        and (source is target_table or not (
            _has_selected_read_view(target_table) or _has_selected_read_view(source)))
        and target_on == [row_id_name]
        and source_on == [row_id_name]
    )


def _has_selected_read_view(table):
    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    return table.is_snapshot_pinned() or not set(SCAN_KEYS).isdisjoint(table.options())


def _is_table_like(obj) -> bool:
    return isinstance(obj, Table)


def _same_table(left, right) -> bool:
    if left is right:
        return True
    return left.location() == right.location() and left.identifier == right.identifier


def _normalize_memory_source(source: Any) -> pa.Table:
    if isinstance(source, pa.Table):
        return source
    try:
        import pandas as pd
    except ImportError:
        pd = None
    if pd is not None and isinstance(source, pd.DataFrame):
        return pa.Table.from_pandas(source, preserve_index=False)
    raise TypeError(
        "source must be a pyarrow.Table, a pandas.DataFrame, or a "
        "Paimon table; got {}.".format(type(source).__name__)
    )
