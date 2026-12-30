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

"""Select the first matching MERGE action for each Python input row."""

from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

import pyarrow as pa

from pypaimon.execution.python.write.merge_condition import _load_datafusion
from pypaimon.write.merge_types import SourceColumnRef, TargetColumnRef, _NormalizedClause
from pypaimon.write.merge_transform import (
    cast_to_schema,
    vectorized_delete_transform,
    vectorized_insert_transform,
    vectorized_matched_transform,
)


def _condition_columns(clauses, source_names, target_names=None):
    from pypaimon.execution.python.write.merge_condition import extract_columns, rewrite_condition

    target, source = set(), set()
    for clause in clauses:
        if clause.condition is None:
            continue
        for ref in extract_columns(clause.condition):
            alias, name = ref.split(".", 1)
            if alias == "t":
                if target_names is None:
                    raise ValueError(f"WhenNotMatched condition must not reference target columns (t.*): {name}")
                if name not in target_names:
                    raise ValueError(f"condition references unknown target column '{name}'")
                target.add(name)
            else:
                if name not in source_names:
                    raise ValueError(f"condition references unknown source column '{name}'")
                source.add(name)
        clause.condition = rewrite_condition(clause.condition)
    return target, source


@dataclass(frozen=True)
class _MergePlan:
    update_columns: List[str]
    update_target: List[str]
    update_source: List[str]
    delete_target: List[str]
    delete_source: List[str]
    insert_source: List[str]
    source_projection: List[str]
    has_delete: bool
    matched_conditions: List[Optional[str]]


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon.table.special_fields import SpecialFields

    target_columns = target_schema.names
    row_id = SpecialFields.ROW_ID.name
    self_merge = source_columns is None
    if self_merge:
        source_columns = target_columns
    extra = {row_id} if self_merge else set()
    source_names = set(source_columns) | extra
    delete_target, delete_source = _condition_columns(matched, source_names, set(target_columns) | extra)
    _, insert_source = _condition_columns(inserts, source_names)

    def assignments(clauses, target, source):
        for clause in clauses:
            for value in clause.spec.values():
                if isinstance(value, TargetColumnRef):
                    target.add(value.column)
                elif isinstance(value, SourceColumnRef):
                    source.add(value.column)
                elif callable(value) and not isinstance(value, type):
                    target.update(read_columns if self_merge and read_columns else target_columns)
                    if not self_merge:
                        source.update(source_columns)

    def target_projection(target, source):
        needed = target | source if self_merge else target
        return [row_id] + [c for c in target_columns if c in needed and c != row_id]

    def source_projection(needed):
        return [c for c in source_columns if c in needed]

    delete_target.update(on)
    delete_source.update(on.values())
    target, source = delete_target.copy(), delete_source.copy()
    updates = [c for c in matched if not c.delete]
    outputs = list(dict.fromkeys(name for c in updates for name in c.spec))
    target.update(name for name in outputs if any(name not in c.spec for c in updates))
    assignments(updates, target, source)
    insert_source.update(on.values())
    assignments(inserts, set(), insert_source)
    return _MergePlan(
        outputs, target_projection(target, source), source_projection(source),
        target_projection(delete_target, delete_source), source_projection(delete_source),
        source_projection(insert_source), source_projection(source | insert_source),
        any(c.delete for c in matched), [c.condition for c in matched],
    )


def scan_predicate(plan, fields):
    from pypaimon.common.predicate_builder import PredicateBuilder
    from pypaimon.execution.python.write.self_merge_predicate import try_parse_self_merge_predicate

    predicates = []
    for condition in plan.matched_conditions:
        predicate = try_parse_self_merge_predicate(condition, fields)
        if predicate is None:
            return None
        predicates.append(predicate)
    return PredicateBuilder.or_predicates(predicates) if predicates else None


def _build_matched_transform(
    clauses: List[_NormalizedClause],
    on_map: Dict[str, str],
    on_pairs: List[Tuple[str, str]],
    update_cols: List[str],
    row_id_name: str,
    update_schema: pa.Schema,
    callable_input_columns: Optional[Sequence[str]] = None,
):
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            from pypaimon.execution.python.write.merge_condition import (
                remap_source_on_keys, rewrite_condition,
            )
            rewritten = remap_source_on_keys(
                rewrite_condition(clause.condition), on_map,
            )
        prepared_clauses.append((clause.spec, rewritten, clause.delete))

    _filter_batch = None
    if any(r is not None for _, r, _ in prepared_clauses):
        _load_datafusion()
        from pypaimon.execution.python.write.merge_condition import filter_batch as _filter_batch

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = batch
        parts = []
        for spec, rewritten, is_delete in prepared_clauses:
            if remaining.num_rows == 0:
                break
            if rewritten is not None:
                matched = _filter_batch(
                    remaining, rewritten, _pre_rewritten=True,
                )
            else:
                matched = remaining
            if matched.num_rows == 0:
                continue
            if not is_delete:
                callable_input = None
                if (callable_input_columns is not None
                        and any(callable(value) and not isinstance(value, type)
                                for value in spec.values())):
                    callable_input = pa.Table.from_arrays(
                        [matched.column(f"t.{col}")
                         for col in callable_input_columns],
                        names=list(callable_input_columns),
                    )
                parts.append(vectorized_matched_transform(
                    matched, spec, on_pairs,
                    update_cols, row_id_name,
                    update_schema,
                    callable_input=callable_input,
                ))
            if rewritten is not None and matched.num_rows < remaining.num_rows:
                not_cond = f"COALESCE(NOT ({rewritten}), TRUE)"
                remaining = _filter_batch(
                    remaining, not_cond, _pre_rewritten=True,
                )
            else:
                remaining = remaining.slice(0, 0)
        if not parts:
            return update_schema.empty_table()
        return pa.concat_tables(parts)

    return _transform


def _build_matched_delete_transform(
    clauses: List[_NormalizedClause],
    on_map: Dict[str, str],
    row_id_name: str,
    delete_schema: pa.Schema,
):
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            from pypaimon.execution.python.write.merge_condition import (
                remap_source_on_keys, rewrite_condition,
            )
            rewritten = remap_source_on_keys(
                rewrite_condition(clause.condition), on_map,
            )
        prepared_clauses.append((rewritten, clause.delete))

    _filter_batch = None
    if any(r is not None for r, _ in prepared_clauses):
        _load_datafusion()
        from pypaimon.execution.python.write.merge_condition import filter_batch as _filter_batch

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = batch
        parts = []
        for rewritten, is_delete in prepared_clauses:
            if remaining.num_rows == 0:
                break
            if rewritten is not None:
                matched = _filter_batch(
                    remaining, rewritten, _pre_rewritten=True,
                )
            else:
                matched = remaining
            if matched.num_rows > 0 and is_delete:
                parts.append(
                    vectorized_delete_transform(
                        matched, row_id_name, delete_schema,
                    )
                )
            if rewritten is not None and matched.num_rows < remaining.num_rows:
                not_cond = f"COALESCE(NOT ({rewritten}), TRUE)"
                remaining = _filter_batch(
                    remaining, not_cond, _pre_rewritten=True,
                )
            else:
                remaining = remaining.slice(0, 0)
        if not parts:
            return delete_schema.empty_table()
        return pa.concat_tables(parts)

    return _transform


def _build_insert_transform(
    clauses: List[_NormalizedClause],
    target_field_names: Sequence[str],
    target_pa_schema: pa.Schema,
):
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            from pypaimon.execution.python.write.merge_condition import rewrite_condition

            rewritten = rewrite_condition(clause.condition)
        prepared_clauses.append((clause.spec, rewritten))

    _filter_batch = None
    if any(r is not None for _, r in prepared_clauses):
        _load_datafusion()
        from pypaimon.execution.python.write.merge_condition import filter_batch as _filter_batch

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = batch
        parts = []
        for spec, rewritten in prepared_clauses:
            if remaining.num_rows == 0:
                break
            if rewritten is not None:
                matched = _filter_batch(
                    remaining, rewritten, _pre_rewritten=True
                )
                if matched.num_rows > 0:
                    parts.append(
                        vectorized_insert_transform(
                            matched,
                            spec,
                            target_field_names,
                            target_pa_schema,
                        )
                    )
                if matched.num_rows < remaining.num_rows:
                    not_cond = "COALESCE(NOT ({}), TRUE)".format(rewritten)
                    remaining = _filter_batch(
                        remaining, not_cond, _pre_rewritten=True
                    )
                else:
                    remaining = remaining.slice(0, 0)
            else:
                parts.append(
                    vectorized_insert_transform(
                        remaining,
                        spec,
                        target_field_names,
                        target_pa_schema,
                    )
                )
                remaining = remaining.slice(0, 0)
        if not parts:
            return target_pa_schema.empty_table()
        return cast_to_schema(pa.concat_tables(parts), target_pa_schema)

    return _transform
