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


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan

    actions = [encode_merge_clause(c) for c in matched]
    if source_columns is None:
        return MergePlan.for_self_merge(target_schema, actions, read_columns)
    return MergePlan.for_join(
        target_schema, source_columns, on, actions,
        [encode_merge_clause(c, not_matched=True) for c in inserts],
    )


def scan_predicate(plan, fields):
    from pypaimon.common.predicate import Predicate

    def convert(node):
        if 'children' in node:
            return Predicate(node['method'], None, None, [convert(child) for child in node['children']])
        return Predicate(node['method'], node['index'], node['field'], node['literals'] or None)

    return convert(plan.scan_predicate) if plan.scan_predicate else None


def encode_merge_clause(clause, on_pairs=(), input_schema=None,
                        callable_input_columns=None, hidden_columns=(), not_matched=False):
    """Adapt a normalized PyPaimon clause to the typed SDK without running callbacks."""
    from pypaimon_rust.datafusion import MergeAssignment, WhenMatched, WhenNotMatched
    from pypaimon.write.merge_types import SourceColumnRef, TargetColumnRef, LiteralValue

    available = None if input_schema is None else set(input_schema.names)
    values = {}
    for name, value in clause.spec.items():
        if isinstance(value, SourceColumnRef):
            if available is not None and 's.' + value.column not in available:
                values[name] = MergeAssignment.literal(None)
            else:
                values[name] = MergeAssignment.source_column(value.column)
        elif isinstance(value, TargetColumnRef):
            if available is not None and 't.' + value.column not in available:
                values[name] = MergeAssignment.literal(None)
            else:
                values[name] = MergeAssignment.target_column(value.column)
        elif isinstance(value, LiteralValue):
            values[name] = MergeAssignment.literal(value.value)
        elif callable(value) and not isinstance(value, type):
            values[name] = MergeAssignment.function(_callable_assignment(
                value, on_pairs, callable_input_columns, hidden_columns))
        else:
            return None
    condition = clause.condition
    if not_matched:
        return WhenNotMatched(values, condition)
    if clause.delete:
        return WhenMatched.delete(condition)
    return WhenMatched.update(values, condition)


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
        from pypaimon.execution.common.merge_arrow import restore_join_keys

        batch = restore_join_keys(batch, self.on_pairs)
        output_schema = self.output_schema
        hidden_columns = ()
        if self.mode != 'insert' and self.row_id_name != '_ROW_ID':
            batch = batch.append_column('t._ROW_ID', batch.column('t.' + self.row_id_name))
            hidden_columns = ('t._ROW_ID',)
            index = output_schema.get_field_index(self.row_id_name)
            output_schema = output_schema.set(index, output_schema.field(index).with_name('_ROW_ID'))
        if self._execution is None:
            from pypaimon_rust.datafusion import MergeBatchExecution

            clauses = [encode_merge_clause(
                clause, input_schema=batch.schema, callable_input_columns=self.callable_input_columns,
                hidden_columns=hidden_columns, not_matched=self.mode == 'insert',
            ) for clause in self.clauses]
            if any(clause is None for clause in clauses):
                raise TypeError('Unsupported normalized MERGE assignment')
            if self.mode == 'matched':
                self._execution = MergeBatchExecution.for_matched(batch.schema, output_schema, clauses)
            elif self.mode == 'update':
                self._execution = MergeBatchExecution.for_updates(batch.schema, output_schema, clauses)
            elif self.mode == 'delete':
                self._execution = MergeBatchExecution.for_deletes(batch.schema, clauses)
            else:
                self._execution = MergeBatchExecution.for_inserts(batch.schema, output_schema, clauses)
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
