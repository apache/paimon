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

from dataclasses import dataclass, field
from typing import Callable, List, Optional, Tuple

import pyarrow as pa

from pypaimon.execution.python.write.merge_assignment import (
    cast_to_schema,
    restore_join_keys,
    vectorized_insert_transform,
    vectorized_matched_transform,
)
from pypaimon.execution.python.write.merge_condition import (
    _load_datafusion, extract_columns, has_subquery, partition_batch, rewrite_condition,
)
from pypaimon.execution.common.merge_arrow import build_delete_schema, build_update_schema
from pypaimon.execution.common.merge_inputs import _has_selected_read_view
from pypaimon.execution.python.write.merge_inputs import (
    _NormalizedClause, _normalize_on, _prepare_clauses,
)
from pypaimon.table.data_evolution_merge_into import SourceColumnRef, TargetColumnRef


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
    self_merge_execution: Optional[Callable]


def resolve_merge(table, on, matched, inserts, *, source_table=None, read_columns=()):
    from pypaimon.common.options.core_options import CoreOptions
    from pypaimon.table.special_fields import SpecialFields
    target = table.identifier
    pairs = _normalize_on(on)
    if not table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
        raise ValueError(
            f"merge_into requires 'data-evolution.enabled' = 'true' on '{target}'."
        )
    if not table.options.get(CoreOptions.ROW_TRACKING_ENABLED):
        raise ValueError(
            f"merge_into requires 'row-tracking.enabled' = 'true' on '{target}'."
        )
    if any(c.delete for c in matched) and not (
        table.options.get(CoreOptions.DELETION_VECTORS_ENABLED)
    ):
        raise ValueError(
            f"merge_into DELETE requires 'deletion-vectors.enabled' = "
            f"'true' on '{target}'."
        )

    row_id = SpecialFields.ROW_ID.name
    for name, _ in pairs:
        if name != row_id and name not in table.field_names:
            raise ValueError(f"unknown target column '{name}'")
    self_merge = (
        source_table is not None and pairs == [(row_id, row_id)]
        and table.location() == source_table.location()
        and table.current_branch() == source_table.current_branch()
        and not _has_selected_read_view(table) and not _has_selected_read_view(source_table)
        and 'scan.bucket' not in table.options() and 'scan.bucket' not in source_table.options()
    )
    updates, appends = _prepare_clauses(table, matched, inserts, dict(pairs), self_merge)
    read_columns = tuple(dict.fromkeys(read_columns))
    if read_columns:
        if not any(callable(value) and not isinstance(value, type)
                   for clause in updates for value in clause.spec.values()):
            raise ValueError("read_columns requires a callable SET value.")
        for col in read_columns:
            if col not in table.field_names:
                raise ValueError(
                    f"Read column {col!r} is not in target '{table.identifier}'."
                )

    from pypaimon.common.read_projection import table_arrow_schema
    return MergeActions(table_arrow_schema(table), pairs, updates, appends, self_merge, read_columns)


@dataclass(frozen=True)
class MergeActions:
    """Target columns and resolved clauses, before reading the source."""
    target_schema: pa.Schema
    on: List[Tuple[str, str]]
    matched: List[_NormalizedClause] = field(default_factory=list)
    inserts: List[_NormalizedClause] = field(default_factory=list)
    self_merge: bool = False
    read_columns: Tuple[str, ...] = ()

    @property
    def target_keys(self):
        return [target for target, _ in self.on]

    @property
    def source_keys(self):
        return [source for _, source in self.on]

    @property
    def source_to_target(self):
        return [(source, target) for target, source in self.on]

    def plan(self, source_columns=None) -> _MergePlan:
        from pypaimon.table.special_fields import SpecialFields

        target_schema = self.target_schema
        row_id = SpecialFields.ROW_ID.name
        if row_id in target_schema.names:
            target_schema = target_schema.remove(target_schema.get_field_index(row_id))
        target_columns = target_schema.names
        matched, inserts = self.matched, self.inserts
        self_merge = self.self_merge
        if self_merge:
            source_columns = target_columns
            source_names = set(target_columns) | {row_id}
        else:
            if source_columns is None:
                raise ValueError('MERGE join needs source columns')
            source_names = set(source_columns)
            missing = [key for key in self.source_keys if key not in source_names]
            if missing:
                raise ValueError(f"'on' columns {missing} missing from source schema {list(source_columns)}.")
        required = {value.column for clause in matched + inserts for value in clause.spec.values()
                    if isinstance(value, SourceColumnRef)}
        if not required.issubset(source_names):
            raise ValueError(f"source is missing columns {sorted(required - source_names)} referenced by SET spec")
        # The target projection always carries the row ID, including windowed self-table joins.
        delete_target, delete_source = _condition_columns(matched, source_names, set(target_columns) | {row_id})
        _, insert_source = _condition_columns(inserts, source_names)

        def assignments(clauses, target, source):
            for clause in clauses:
                for value in clause.spec.values():
                    if isinstance(value, TargetColumnRef):
                        target.add(value.column)
                    elif isinstance(value, SourceColumnRef):
                        source.add(value.column)
                    elif callable(value) and not isinstance(value, type):
                        target.update(self.read_columns if self_merge and self.read_columns else target_columns)
                        if not self_merge:
                            source.update(source_columns)

        def target_projection(target, source):
            needed = target | source if self_merge else target
            return [row_id] + [c for c in target_columns if c in needed and c != row_id]

        def source_projection(needed):
            return [] if self_merge else [c for c in source_columns if c in needed]

        delete_target.update(self.target_keys)
        delete_source.update(self.source_keys)
        target, source = delete_target.copy(), delete_source.copy()
        updates = [c for c in matched if not c.delete]
        assigned = {name for c in updates for name in c.spec}
        outputs = [name for name in target_columns if name in assigned]
        target.update(name for name in outputs if any(name not in c.spec for c in updates))
        assignments(updates, target, source)
        insert_source.update(self.source_keys)
        assignments(inserts, set(), insert_source)
        update = _MergeProjection(
            target_projection(target, source), source_projection(source),
            build_update_schema(target_schema, outputs, row_id),
        ) if outputs else None
        delete = _MergeProjection(
            target_projection(delete_target, delete_source), source_projection(delete_source),
            build_delete_schema(row_id),
        ) if any(c.delete for c in matched) else None
        projection = update or delete
        execution = None
        if self_merge and projection:
            execution = _matched(matched, [], projection.output_schema,
                                 updates=bool(update), deletes=True, scan=self)
        return _MergePlan(
            updates=update,
            deletes=delete,
            self_merge_execution=execution,
            inserts=_MergeProjection(
                self.target_keys, source_projection(insert_source), target_schema,
            ) if inserts else None,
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


def _matched(
    clauses: List[_NormalizedClause],
    on_pairs: List[Tuple[str, str]],
    output_schema: pa.Schema,
    *, updates, deletes, scan: Optional[MergeActions] = None,
):
    row_id_name, *update_cols = output_schema.names
    self_merge = scan is not None
    requested = [*scan.read_columns, row_id_name] if self_merge and scan.read_columns else []
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            rewritten = rewrite_condition(clause.condition)
        prepared_clauses.append((clause.spec, rewritten, clause.delete))

    if any(r is not None for _, r, _ in prepared_clauses):
        _load_datafusion()

    def _transform(batch):
        if self_merge:
            names = [f"{side}.{name}" for side in ("t", "s") for name in batch.column_names]
            remaining = pa.Table.from_arrays(batch.columns * 2, names=names, metadata=batch.schema.metadata)
        else:
            remaining = restore_join_keys(batch, on_pairs)
        parts, deleted = [], []
        for spec, rewritten, is_delete in prepared_clauses:
            if remaining.num_rows == 0:
                break
            matched, remaining = partition_batch(remaining, rewritten)
            if matched.num_rows == 0:
                continue
            if is_delete and deletes:
                deleted.extend(matched.column(f"t.{row_id_name}").chunks)
            if not is_delete and updates:
                callable_input = None
                if requested and any(callable(v) and not isinstance(v, type) for v in spec.values()):
                    callable_input = pa.Table.from_arrays(
                        [matched.column(f"t.{col}") for col in requested],
                        names=requested, metadata=batch.schema.metadata)
                parts.append(vectorized_matched_transform(
                    matched, spec, on_pairs,
                    update_cols, row_id_name,
                    output_schema,
                    callable_input=callable_input,
                ))
        ids = pa.chunked_array(deleted, type=pa.int64())
        if not updates:
            return pa.Table.from_arrays([ids], schema=output_schema)
        selected = pa.concat_tables(parts) if parts else output_schema.empty_table()
        if not deletes:
            return selected
        import pyarrow.compute as pc
        actions = pa.chunked_array(selected.column(row_id_name).chunks + deleted, type=pa.int64())
        if pc.count_distinct(actions).as_py() != len(actions):
            raise ValueError("MERGE matched multiple source rows to the same target _ROW_ID")
        return selected, ids.combine_chunks()

    return _transform


def for_matched(clauses, on_pairs, output_schema):
    return _matched(clauses, on_pairs, output_schema, updates=True, deletes=True)


def for_updates(clauses, on_pairs, output_schema):
    return _matched(clauses, on_pairs, output_schema, updates=True, deletes=False)


def for_deletes(clauses, on_pairs, output_schema):
    return _matched(clauses, on_pairs, output_schema, updates=False, deletes=True)


def for_inserts(clauses: List[_NormalizedClause], output_schema: pa.Schema):
    target_field_names = output_schema.names
    prepared_clauses = []
    for clause in clauses:
        rewritten = None
        if clause.condition is not None:
            rewritten = rewrite_condition(clause.condition)
        prepared_clauses.append((clause.spec, rewritten))

    if any(r is not None for _, r in prepared_clauses):
        _load_datafusion()

    def _transform(batch: pa.Table) -> pa.Table:
        remaining = batch
        parts = []
        for spec, rewritten in prepared_clauses:
            if remaining.num_rows == 0:
                break
            matched, remaining = partition_batch(remaining, rewritten)
            if matched.num_rows:
                parts.append(vectorized_insert_transform(matched, spec, target_field_names, output_schema))
        if not parts:
            return output_schema.empty_table()
        return cast_to_schema(pa.concat_tables(parts), output_schema)

    return _transform
