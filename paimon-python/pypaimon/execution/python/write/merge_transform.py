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
from typing import List, Optional

import pyarrow as pa

from pypaimon.execution.python.write.merge_assignment import (
    cast_to_schema,
    vectorized_delete_transform,
    vectorized_insert_transform,
    vectorized_matched_transform,
)
from pypaimon.execution.python.write.merge_condition import (
    _load_datafusion, extract_columns, filter_batch, has_subquery, rewrite_condition,
)
from pypaimon.execution.common.merge_arrow import restore_join_keys
from pypaimon.write.merge_transform import build_delete_schema, build_update_schema
from pypaimon.write.merge_types import SourceColumnRef, TargetColumnRef


def _condition_columns(clauses, source_names, target_names=None):
    target, source = set(), set()
    for clause in clauses:
        if clause.condition is None:
            continue
        if has_subquery(clause.condition):
            # Only the SQL planner can distinguish correlated inputs from
            # names declared in the subquery.
            target.update(target_names or ())
            source.update(source_names)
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
    return target, source


@dataclass(frozen=True)
class _MergeProjection:
    target_columns: List[str]
    source_columns: List[str]
    output_schema: pa.Schema


@dataclass(frozen=True)
class _MergePlan:
    updates: Optional[_MergeProjection]
    deletes: Optional[_MergeProjection]
    inserts: Optional[_MergeProjection]
    source_projection: List[str]
    matched_conditions: List[Optional[str]]


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon.table.special_fields import SpecialFields

    row_id = SpecialFields.ROW_ID.name
    if row_id in target_schema.names:
        target_schema = target_schema.remove(target_schema.get_field_index(row_id))
    target_columns = target_schema.names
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
        return [] if self_merge else [c for c in source_columns if c in needed]

    delete_target.update(on)
    delete_source.update(on.values())
    target, source = delete_target.copy(), delete_source.copy()
    updates = [c for c in matched if not c.delete]
    assigned = {name for c in updates for name in c.spec}
    outputs = [name for name in target_columns if name in assigned]
    target.update(name for name in outputs if any(name not in c.spec for c in updates))
    assignments(updates, target, source)
    insert_source.update(on.values())
    assignments(inserts, set(), insert_source)
    return _MergePlan(
        updates=_MergeProjection(
            target_projection(target, source), source_projection(source),
            build_update_schema(target_schema, outputs, row_id),
        ) if outputs else None,
        deletes=_MergeProjection(
            target_projection(delete_target, delete_source), source_projection(delete_source),
            build_delete_schema(row_id),
        ) if any(c.delete for c in matched) else None,
        inserts=_MergeProjection(list(on), source_projection(insert_source), target_schema) if inserts else None,
        source_projection=source_projection(source | insert_source),
        matched_conditions=[c.condition for c in matched],
    )


def scan_predicate(plan, fields):
    from pypaimon.common.predicate_builder import PredicateBuilder
    from pypaimon.execution.python.write.self_merge_predicate import try_parse_self_merge_predicate

    predicates = []
    for condition in plan.matched_conditions:
        predicate = try_parse_self_merge_predicate(rewrite_condition(condition) if condition else None, fields)
        if predicate is None:
            return None
        predicates.append(predicate)
    return PredicateBuilder.or_predicates(predicates) if predicates else None


def _transform(clauses, on_pairs, output_schema, project, *, delete=False):
    """Consume each matching row once, even if this pass emits a different action."""
    prepared = [(clause, rewrite_condition(clause.condition) if clause.condition is not None else None)
                for clause in clauses]
    if any(condition is not None for _, condition in prepared):
        _load_datafusion()

    def execute(batch):
        remaining = restore_join_keys(batch, on_pairs)
        parts = []
        for clause, condition in prepared:
            if not remaining.num_rows:
                break
            matched = (remaining if condition is None else
                       filter_batch(remaining, condition, _pre_rewritten=True))
            if not matched.num_rows:
                continue
            if clause.delete == delete:
                parts.append(project(matched, clause.spec))
            if matched.num_rows == remaining.num_rows:
                break
            # A SQL NULL condition leaves the row for the next clause.
            remaining = filter_batch(remaining, f"COALESCE(NOT ({condition}), TRUE)", _pre_rewritten=True)
        return pa.concat_tables(parts) if parts else output_schema.empty_table()

    return execute


def for_updates(clauses, on_pairs, output_schema, callable_input_columns=None):
    row_id, *columns = output_schema.names

    def project(batch, spec):
        view = None
        if callable_input_columns is not None and any(
                callable(value) and not isinstance(value, type) for value in spec.values()):
            view = pa.Table.from_arrays([batch.column(f"t.{name}") for name in callable_input_columns],
                                        names=list(callable_input_columns))
        return vectorized_matched_transform(batch, spec, (), columns, row_id, output_schema,
                                            callable_input=view)

    return _transform(clauses, on_pairs, output_schema, project)


def for_deletes(clauses, on_pairs, output_schema):
    def project(batch, spec):
        return vectorized_delete_transform(batch, output_schema.names[0], output_schema)

    return _transform(clauses, on_pairs, output_schema, project, delete=True)


def for_inserts(clauses, output_schema):
    def project(batch, spec):
        return vectorized_insert_transform(batch, spec, output_schema.names, output_schema)

    execute = _transform(clauses, (), output_schema, project)
    return lambda batch: cast_to_schema(execute(batch), output_schema)
