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


def resolve_merge(table, on, matched, inserts, *, source_table=None, read_columns=()):
    from pypaimon_rust.datafusion import MergePlan
    from pypaimon.execution.native.read.builder import _native_read_builder
    from pypaimon.execution.native.table import _native_table

    source_read = _native_read_builder(source_table) if source_table is not None else None
    return MergePlan.resolve(_native_table(table), on, source_read=source_read, read_columns=read_columns,
                             **native_clauses(matched, inserts))


def scan_predicate(plan, fields):
    return plan.scan_predicate


def for_matched(clauses, on_pairs, output_schema, callable_input_columns=None):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_matched(
        None, output_schema, clauses, on_pairs=on_pairs, callable_input_columns=callable_input_columns or ())


def for_updates(clauses, on_pairs, output_schema, callable_input_columns=None):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_updates(
        None, output_schema, clauses, on_pairs=on_pairs, callable_input_columns=callable_input_columns or ())


def for_deletes(clauses, on_pairs, output_schema):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_deletes(None, clauses, output_schema=output_schema, on_pairs=on_pairs)


def for_inserts(clauses, output_schema):
    from pypaimon_rust.datafusion import MergeBatchExecution
    return MergeBatchExecution.for_inserts(None, output_schema, clauses)
