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
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pyarrow as pa

from pypaimon.execution.python.write.merge_condition import (
    _load_datafusion, extract_columns, has_subquery, rewrite_condition,
)
from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.write.merge_types import LiteralValue, SourceColumnRef, TargetColumnRef, _NormalizedClause
from pypaimon.write.merge_transform import _merge_callable_input, build_update_schema, restore_join_keys


def vectorized_matched_transform(
    batch: pa.Table,
    spec: Dict[str, Any],
    on_pairs: Sequence[Tuple[str, str]],
    update_cols: Sequence[str],
    row_id_name: str,
    update_schema: pa.Schema,
    callable_input: Optional[pa.Table] = None,
) -> pa.Table:
    available = set(batch.schema.names)
    arrays: list = [batch.column(f"t.{row_id_name}")]
    for col in update_cols:
        out_type = update_schema.field(col).type
        if col in spec:
            arrays.append(
                _resolve_spec_array(
                    spec[col], batch, available, on_pairs, out_type,
                    callable_input=callable_input,
                )
            )
        else:
            arrays.append(batch.column(f"t.{col}"))
    return pa.Table.from_arrays(arrays, schema=update_schema)


def vectorized_delete_transform(
    batch: pa.Table,
    row_id_name: str,
    delete_schema: pa.Schema,
) -> pa.Table:
    return pa.Table.from_arrays(
        [batch.column(f"t.{row_id_name}")], schema=delete_schema
    )


def vectorized_insert_transform(
    batch: pa.Table,
    spec: Dict[str, Any],
    target_field_names: Sequence[str],
    target_pa_schema: pa.Schema,
) -> pa.Table:
    available = set(batch.schema.names)
    arrays: list = []
    for col in target_field_names:
        out_type = target_pa_schema.field(col).type
        if col in spec:
            arrays.append(
                _resolve_spec_array(
                    spec[col], batch, available, (), out_type
                )
            )
        else:
            arrays.append(pa.nulls(batch.num_rows, type=out_type))
    return pa.Table.from_arrays(arrays, schema=target_pa_schema)


def cast_to_schema(batch: pa.Table, schema: pa.Schema) -> pa.Table:
    return batch if batch.schema == schema else cast_arrow(batch, schema)


def build_delete_schema(row_id_name: str) -> pa.Schema:
    return pa.schema([pa.field(row_id_name, pa.int64(), nullable=False)])


def _resolve_spec_array(
    val: Any,
    batch: pa.Table,
    available: set,
    on_pairs: Sequence[Tuple[str, str]],
    out_type: pa.DataType,
    callable_input: Optional[pa.Table] = None,
):
    if callable(val) and not isinstance(val, type):
        # Public MERGE callbacks see the joined t./s. columns. The internal
        # predicate-update adapter supplies its existing unqualified read view.
        result = val(_merge_callable_input(batch, on_pairs) if callable_input is None else callable_input)
        if not isinstance(result, (pa.Array, pa.ChunkedArray)):
            raise ValueError(
                "Callable SET values must return a pyarrow.Array or "
                "pyarrow.ChunkedArray."
            )
        if len(result) != batch.num_rows:
            raise ValueError(
                "Callable SET result length must match matched row count: "
                f"{len(result)} != {batch.num_rows}."
            )
        if result.type != out_type:
            result = cast_arrow(result, out_type)
        return result
    if isinstance(val, LiteralValue):
        return pa.array([val.value] * batch.num_rows, type=out_type)
    if isinstance(val, SourceColumnRef):
        ref = val.column
        if f"s.{ref}" in available:
            return batch.column(f"s.{ref}")
        for sk, tk in on_pairs:
            if sk == ref and f"t.{tk}" in available:
                return batch.column(f"t.{tk}")
        return pa.nulls(batch.num_rows, type=out_type)
    if isinstance(val, TargetColumnRef):
        col_name = f"t.{val.column}"
        return batch.column(col_name) if col_name in available else pa.nulls(
            batch.num_rows, type=out_type
        )
    raise TypeError(f"unexpected spec value type: {type(val).__name__}")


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


def for_updates(
    clauses: List[_NormalizedClause],
    on_pairs: List[Tuple[str, str]],
    output_schema: pa.Schema,
    callable_input_columns: Optional[Sequence[str]] = None,
):
    row_id_name, *update_cols = output_schema.names
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            rewritten = rewrite_condition(clause.condition)
        prepared_clauses.append((clause.spec, rewritten, clause.delete))

    _filter_batch = None
    if any(r is not None for _, r, _ in prepared_clauses):
        _load_datafusion()
        from pypaimon.execution.python.write.merge_condition import filter_batch as _filter_batch

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = restore_join_keys(batch, on_pairs)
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
                    output_schema,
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
            return output_schema.empty_table()
        return pa.concat_tables(parts)

    return _transform


def for_deletes(
    clauses: List[_NormalizedClause],
    on_pairs: List[Tuple[str, str]],
    output_schema: pa.Schema,
):
    row_id_name = output_schema.names[0]
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            rewritten = rewrite_condition(clause.condition)
        prepared_clauses.append((rewritten, clause.delete))

    _filter_batch = None
    if any(r is not None for r, _ in prepared_clauses):
        _load_datafusion()
        from pypaimon.execution.python.write.merge_condition import filter_batch as _filter_batch

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = restore_join_keys(batch, on_pairs)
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
                        matched, row_id_name, output_schema,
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
            return output_schema.empty_table()
        return pa.concat_tables(parts)

    return _transform


def for_inserts(clauses: List[_NormalizedClause], output_schema: pa.Schema):
    target_field_names = output_schema.names
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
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
                            output_schema,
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
                        output_schema,
                    )
                )
                remaining = remaining.slice(0, 0)
        if not parts:
            return output_schema.empty_table()
        return cast_to_schema(pa.concat_tables(parts), output_schema)

    return _transform
