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


from collections.abc import Mapping, Sequence
from dataclasses import dataclass


def _callable_assignment(function, on_pairs, callable_input_columns=None, hidden_columns=()):
    from pypaimon.execution.common.merge_arrow import _merge_callable_input

    def evaluate(batch):
        if hidden_columns:
            batch = batch.drop(hidden_columns)
        if callable_input_columns is not None:
            import pyarrow as pa
            view = pa.Table.from_arrays(
                [batch.column('t.' + name) for name in callable_input_columns],
                names=list(callable_input_columns),
            )
        else:
            view = _merge_callable_input(batch, on_pairs)
        return function(view)

    return evaluate


def _adapt_spec(spec, on_pairs=(), callable_input_columns=None, hidden_columns=(), available=None):
    """Leave wildcard expansion, ordinary references and literals to the SDK."""
    from pypaimon_rust.datafusion import MergeAssignment
    from pypaimon.write.merge_types import SourceColumnRef, TargetColumnRef, LiteralValue

    if not isinstance(spec, Mapping):
        return spec
    values = spec
    for name, value in spec.items():
        if isinstance(value, (SourceColumnRef, TargetColumnRef)):
            source = isinstance(value, SourceColumnRef)
            if available is not None and ('s.' if source else 't.') + value.column not in available:
                value = MergeAssignment.literal(None)
            else:
                reference = MergeAssignment.source_column if source else MergeAssignment.target_column
                value = reference(value.column)
        elif isinstance(value, LiteralValue):
            value = MergeAssignment.literal(value.value)
        elif callable(value) and not isinstance(value, type):
            value = MergeAssignment.function(_callable_assignment(
                value, on_pairs, callable_input_columns, hidden_columns))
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


def compile_actions(names, on, matched, inserts, *, partition_keys=(), self_merge=False, **bindings):
    from pypaimon_rust.datafusion import MergePlan
    return MergePlan.prepare_clauses(
        names, on,
        [(c.condition, _adapt_spec(c.update, **bindings)) for c in matched],
        [(c.condition, _adapt_spec(c.insert, **bindings)) for c in inserts],
        partition_keys=partition_keys, self_merge=self_merge)


@dataclass
class _Branch(Sequence):
    """Transport only the public descriptions to Ray. Compile once per worker."""
    names: list
    on: dict
    clauses: list
    actions: list

    def __getitem__(self, index):
        return self.clauses[index]

    def __len__(self):
        return len(self.clauses)

    def __getstate__(self):
        return dict(self.__dict__, actions=None)


def prepare_clauses(table, matched, inserts, target_keys, source_keys, self_merge):
    on = dict(zip(target_keys, source_keys))
    names = table.field_names
    updates, appends, required = compile_actions(
        names, on, matched, inserts, partition_keys=table.partition_keys, self_merge=self_merge)
    return _Branch(names, on, matched, updates), _Branch(names, on, inserts, appends), required


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan

    actions = _actions(matched)
    if source_columns is None:
        return MergePlan.for_self_merge(target_schema, actions, read_columns)
    return MergePlan.for_join(target_schema, source_columns, on, actions, _actions(inserts, insert=True))


def scan_predicate(plan, fields):
    from pypaimon.common.predicate import Predicate

    def convert(node):
        if 'children' in node:
            return Predicate(node['method'], None, None, [convert(child) for child in node['children']])
        return Predicate(node['method'], node['index'], node['field'], node['literals'] or None)

    return convert(plan.scan_predicate) if plan.scan_predicate else None


def _actions(clauses, *, insert=False, **bindings):
    if isinstance(clauses, _Branch):
        if not bindings and clauses.actions is not None:
            return clauses.actions
        updates, inserts = ([], clauses.clauses) if insert else (clauses.clauses, [])
        matched, not_matched, _ = compile_actions(clauses.names, clauses.on, updates, inserts, **bindings)
        return not_matched if insert else matched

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


class _NativeMergeTransform:
    def __init__(self, clauses, output_schema, mode, on_pairs=(),
                 callable_input_columns=None):
        # Require this release's protocol before consuming input. An installed
        # incompatible SDK must not silently select another executor.
        from pypaimon_rust.datafusion import (  # noqa: F401
            MergeAssignment, MergeBatchExecution, WhenMatched, WhenNotMatched,
        )

        self.clauses = clauses
        self.output_schema = output_schema
        self.mode = mode
        self.on_pairs = on_pairs
        self.callable_input_columns = callable_input_columns
        self.row_id_name = output_schema.names[0] if mode != 'insert' else None
        self._execution = None

    def __getstate__(self):
        # Ray transports the request; each worker compiles its own operator.
        state = self.__dict__.copy()
        state['_execution'] = None
        return state

    def __call__(self, batch):
        if batch.num_rows == 0 and self.mode != 'matched':
            return self.output_schema.empty_table()
        output_schema = self.output_schema
        hidden_columns = ()
        if self.mode != 'insert' and self.row_id_name != '_ROW_ID':
            batch = batch.append_column('t._ROW_ID', batch.column('t.' + self.row_id_name))
            hidden_columns = ('t._ROW_ID',)
            index = output_schema.get_field_index(self.row_id_name)
            output_schema = output_schema.set(index, output_schema.field(index).with_name('_ROW_ID'))
        if self._execution is None:
            from pypaimon_rust.datafusion import MergeBatchExecution

            available = set(batch.schema.names)
            available.update('s.' + source for source, target in self.on_pairs if 't.' + target in available)
            clauses = _actions(
                self.clauses, insert=self.mode == 'insert', available=available,
                callable_input_columns=self.callable_input_columns, hidden_columns=hidden_columns)
            if self.mode == 'insert':
                self._execution = MergeBatchExecution.for_inserts(batch.schema, output_schema, clauses)
            elif self.mode == 'delete':
                self._execution = MergeBatchExecution.for_deletes(batch.schema, clauses, on_pairs=self.on_pairs)
            else:
                factory = (MergeBatchExecution.for_matched if self.mode == 'matched'
                           else MergeBatchExecution.for_updates)
                self._execution = factory(batch.schema, output_schema, clauses, on_pairs=self.on_pairs)
        result = self._execution.execute(batch)
        if self.mode == 'matched':
            updates, deletes = result
            if hidden_columns:
                import pyarrow as pa
                updates = pa.Table.from_arrays(updates.columns, schema=self.output_schema)
            return updates, deletes
        if hidden_columns or (self.mode == 'delete' and not result.schema.equals(
                self.output_schema, check_metadata=True)):
            import pyarrow as pa
            result = pa.Table.from_arrays(result.columns, schema=self.output_schema)
        return result


def for_matched(clauses, on_pairs, output_schema, callable_input_columns=None):
    return _NativeMergeTransform(clauses, output_schema, 'matched', on_pairs, callable_input_columns)


def for_updates(clauses, on_pairs, output_schema, callable_input_columns=None):
    return _NativeMergeTransform(clauses, output_schema, 'update', on_pairs, callable_input_columns)


def for_deletes(clauses, on_pairs, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'delete', on_pairs)


def for_inserts(clauses, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'insert')
