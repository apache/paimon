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

"""Transport joined Arrow batches to the Core MERGE action executor."""


from collections.abc import Mapping
from functools import partial


def _callable_assignment(function, on_pairs, callable_input_columns, batch):
    from pypaimon.execution.common.merge_arrow import _merge_callable_input

    if callable_input_columns is None:
        return function(_merge_callable_input(batch, on_pairs))

    import pyarrow as pa
    view = pa.Table.from_arrays(
        [batch.column('t.' + name) for name in callable_input_columns],
        names=list(callable_input_columns),
    )
    return function(view)


def _adapt_spec(spec, on_pairs=(), callable_input_columns=None):
    """Leave wildcard expansion, ordinary references and literals to the SDK."""
    from pypaimon_rust.datafusion import MergeAssignment
    from pypaimon.write.merge_types import SourceColumnRef, TargetColumnRef, LiteralValue

    if not isinstance(spec, Mapping):
        return spec
    values = spec
    for name, value in spec.items():
        if isinstance(value, (SourceColumnRef, TargetColumnRef)):
            source = isinstance(value, SourceColumnRef)
            reference = MergeAssignment.source_column if source else MergeAssignment.target_column
            value = reference(value.column)
        elif isinstance(value, LiteralValue):
            value = MergeAssignment.literal(value.value)
        elif callable(value) and not isinstance(value, type):
            value = MergeAssignment.function(partial(
                _callable_assignment, value, on_pairs, callable_input_columns))
        else:
            continue
        if values is spec:
            values = dict(spec)
        values[name] = value
    return values


def normalize_on(on):
    from pypaimon_rust.datafusion import MergePlan
    return MergePlan.normalize_on(on)


def validate_source_columns(table, names, keys, required):
    from pypaimon_rust.datafusion import MergePlan
    MergePlan.validate_source_columns(table.field_names if names is None else names, keys, required,
                                      table_source=names is None)


def prepare_clauses(table, matched, inserts, target_keys, source_keys, self_merge, read_columns=()):
    """Resolve assignments once, before the driver chooses the join projection."""
    from pypaimon_rust.datafusion import MergePlan
    from pypaimon.table.special_fields import SpecialFields

    on_pairs = list(zip(source_keys, target_keys))
    columns = list(read_columns) + [SpecialFields.ROW_ID.name] if self_merge and read_columns else None
    return MergePlan.prepare_clauses(
        table.field_names, dict(zip(target_keys, source_keys)),
        [(c.condition, _adapt_spec(c.update, on_pairs, columns)) for c in matched],
        [(c.condition, _adapt_spec(c.insert)) for c in inserts],
        partition_keys=table.partition_keys, self_merge=self_merge)


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan

    actions = _actions(matched)
    if source_columns is None:
        return MergePlan.for_self_merge(target_schema, actions, read_columns)
    return MergePlan.for_join(target_schema, source_columns, on, actions, _actions(inserts, insert=True))


def scan_predicate(plan, fields):
    return plan.scan_predicate


def _actions(clauses, *, insert=False, **bindings):
    from pypaimon.execution.common.merge_inputs import _NormalizedClause
    if not clauses or not isinstance(clauses[0], _NormalizedClause):
        return clauses

    # Direct transform callers supply already-normalized clauses.
    from pypaimon_rust.datafusion import WhenMatched, WhenNotMatched
    actions = []
    for clause in clauses:
        if clause.delete:
            actions.append(WhenMatched.delete(clause.condition))
        else:
            factory = WhenNotMatched if insert else WhenMatched.update
            actions.append(factory(_adapt_spec(clause.spec, **bindings), clause.condition))
    return actions


def for_matched(clauses, on_pairs, output_schema, callable_input_columns=None):
    from pypaimon_rust.datafusion import MergeBatchExecution
    actions = _actions(clauses, on_pairs=on_pairs, callable_input_columns=callable_input_columns)
    return MergeBatchExecution.for_matched(None, output_schema, actions, on_pairs=on_pairs)


def for_updates(clauses, on_pairs, output_schema, callable_input_columns=None):
    from pypaimon_rust.datafusion import MergeBatchExecution
    actions = _actions(clauses, on_pairs=on_pairs, callable_input_columns=callable_input_columns)
    return MergeBatchExecution.for_updates(None, output_schema, actions, on_pairs=on_pairs)


def for_deletes(clauses, on_pairs, output_schema):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_deletes(
        None, _actions(clauses, on_pairs=on_pairs), output_schema=output_schema, on_pairs=on_pairs)


def for_inserts(clauses, output_schema):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_inserts(None, output_schema, _actions(clauses, insert=True))
