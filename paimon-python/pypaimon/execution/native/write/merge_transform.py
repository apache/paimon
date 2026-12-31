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


def _callable_assignment(function, callable_input_columns, batch):
    # The SDK exposes both ON aliases, including keys coalesced by Ray.
    if callable_input_columns is None:
        return function(batch.select(sorted(name for name in batch.column_names
                                            if name.startswith(('t.', 's.')))))
    import pyarrow as pa
    view = pa.Table.from_arrays(
        [batch.column('t.' + name) for name in callable_input_columns],
        names=list(callable_input_columns),
    )
    return function(view)


def _adapt_spec(spec, callable_input_columns=None):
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
            value = MergeAssignment.function(partial(
                _callable_assignment, value, callable_input_columns))
        else:
            continue
        if values is spec:
            values = dict(spec)
        values[name] = value
    return values


def distributed_keys(table, on, same_table, has_delete):
    from pypaimon_rust.datafusion import MergePlan
    from pypaimon.execution.native.table import _native_table
    return MergePlan.distributed_keys(_native_table(table), on, same_table, has_delete)


def validate_source_columns(table, names, keys, required):
    from pypaimon_rust.datafusion import MergePlan
    MergePlan.validate_source_columns(table.field_names if names is None else names, keys, required,
                                      table_source=names is None)


def prepare_clauses(table, matched, inserts, target_keys, source_keys, self_merge, read_columns=()):
    """Resolve assignments once, before the driver chooses the join projection."""
    from pypaimon_rust.datafusion import MergePlan
    from pypaimon.table.special_fields import SpecialFields

    columns = list(read_columns) + [SpecialFields.ROW_ID.name] if self_merge and read_columns else None
    return MergePlan.prepare_clauses(
        table.field_names, dict(zip(target_keys, source_keys)),
        [(c.condition, _adapt_spec(c.update, columns)) for c in matched],
        [(c.condition, _adapt_spec(c.insert)) for c in inserts],
        partition_keys=table.partition_keys, self_merge=self_merge, read_columns=read_columns)


def plan_merge(target_schema, source_columns, on, matched, inserts, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan

    if source_columns is None:
        return MergePlan.for_self_merge(target_schema, matched, read_columns)
    return MergePlan.for_join(target_schema, source_columns, on, matched, inserts)


def scan_predicate(plan, fields):
    from pypaimon.common.predicate import Predicate

    def convert(node):
        if 'children' in node:
            return Predicate(node['method'], None, None, [convert(child) for child in node['children']])
        return Predicate(node['method'], node['index'], node['field'], node['literals'] or None)

    return convert(plan.scan_predicate) if plan.scan_predicate else None


class _NativeMergeTransform:
    def __init__(self, clauses, output_schema, mode, on_pairs=()):
        # Require this release's protocol before consuming input. An installed
        # incompatible SDK must not silently select another executor.
        from pypaimon_rust.datafusion import (  # noqa: F401
            MergeAssignment, MergeBatchExecution, WhenMatched, WhenNotMatched,
        )

        self.clauses = clauses
        self.output_schema = output_schema
        self.mode = mode
        self.on_pairs = on_pairs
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
                self._execution = factory(batch.schema, self.output_schema, self.clauses, on_pairs=self.on_pairs)
        return self._execution.execute(batch)


def for_matched(clauses, on_pairs, output_schema, callable_input_columns=None):
    return _NativeMergeTransform(clauses, output_schema, 'matched', on_pairs)


def for_updates(clauses, on_pairs, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'update', on_pairs)


def for_deletes(clauses, on_pairs, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'delete', on_pairs)


def for_inserts(clauses, output_schema):
    return _NativeMergeTransform(clauses, output_schema, 'insert')
