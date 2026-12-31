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


def _adapt_spec(spec):
    """Leave wildcard expansion, ordinary references and literals to the SDK."""
    from pypaimon_rust.datafusion import MergeAssignment
    from pypaimon.table.data_evolution_merge_into import SourceColumnRef, TargetColumnRef, LiteralValue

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
            value = MergeAssignment.function(value)
        else:
            continue
        if values is spec:
            values = dict(spec)
        values[name] = value
    return values


def native_clauses(matched, inserts):
    return {
        'when_matched': [(c.condition, _adapt_spec(c.update)) for c in matched],
        'when_not_matched': [(c.condition, _adapt_spec(c.insert)) for c in inserts],
    }


def resolve_merge(table, on, matched, inserts, *, same_view, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan
    from pypaimon.execution.native.table import _native_table

    return MergePlan.resolve(_native_table(table), on, same_view=same_view, read_columns=read_columns,
                             **native_clauses(matched, inserts))


def scan_predicate(plan, fields):
    return plan.scan_predicate


class _NativeMergeTransform:
    def __init__(self, clauses, output_schema, mode, on_pairs=(), callable_input_columns=None):
        # Require this release's protocol before consuming input. An installed
        # incompatible SDK must not silently select another executor.
        from pypaimon_rust.datafusion import (  # noqa: F401
            MergeAssignment, MergeBatchExecution, WhenMatched, WhenNotMatched,
        )

        self.clauses = clauses
        self.output_schema = output_schema
        self.mode = mode
        self.on_pairs = on_pairs
        self.callable_input_columns = callable_input_columns or ()
        self._execution = None

    def __getstate__(self):
        # Ray transports the request; each worker compiles its own operator.
        state = self.__dict__.copy()
        state['_execution'] = None
        return state

    def __call__(self, batch):
        if batch.num_rows == 0 and self.mode != 'matched':
            return self.output_schema.empty_table()
        if self._execution is None:
            from pypaimon_rust.datafusion import MergeBatchExecution
            if self.mode == 'insert':
                self._execution = MergeBatchExecution.for_inserts(batch.schema, self.output_schema, self.clauses)
            elif self.mode == 'delete':
                self._execution = MergeBatchExecution.for_deletes(
                    batch.schema, self.clauses, output_schema=self.output_schema, on_pairs=self.on_pairs)
            else:
                factory = (MergeBatchExecution.for_matched if self.mode == 'matched'
                           else MergeBatchExecution.for_updates)
                self._execution = factory(
                    batch.schema, self.output_schema, self.clauses,
                    on_pairs=self.on_pairs, callable_input_columns=self.callable_input_columns)
        return self._execution.execute(batch)


def for_matched(clauses, on_pairs, output_schema, callable_input_columns=None):
    return _NativeMergeTransform(clauses, output_schema, 'matched', on_pairs, callable_input_columns)


def for_updates(clauses, on_pairs, output_schema, callable_input_columns=None):
    return _NativeMergeTransform(clauses, output_schema, 'update', on_pairs, callable_input_columns)


def for_deletes(clauses, on_pairs, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'delete', on_pairs)


def for_inserts(clauses, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'insert')
