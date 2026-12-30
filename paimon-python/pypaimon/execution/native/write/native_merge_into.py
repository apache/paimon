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

"""Transport existing MERGE inputs into the core operation."""

from pypaimon.execution.native.read.builder import _native_read_builder, _with_snapshot
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.write.merge_transform import _callable_assignment


def encode_merge_clause(clause, names, on, required, *, insert=False):
    """Pass raw assignments to Rust and adapt explicit references and Python callbacks."""
    from pypaimon_rust.datafusion import MergeAssignment, WhenMatched, WhenNotMatched
    from pypaimon.execution.common.merge_inputs import _set_items
    from pypaimon.write.merge_types import LiteralValue, SourceColumnRef, TargetColumnRef

    if not insert and clause.delete:
        return WhenMatched.delete(clause.condition)
    values = {}
    for name, value in _set_items(clause.insert if insert else clause.update, names, on):
        if isinstance(value, SourceColumnRef):
            required.add(value.column)
            value = MergeAssignment.source_column(value.column)
        elif isinstance(value, TargetColumnRef):
            if not insert and name == value.column:
                continue
            value = MergeAssignment.target_column(value.column)
        elif isinstance(value, LiteralValue):
            value = MergeAssignment.literal(value.value)
        elif callable(value) and not isinstance(value, type):
            pairs = [(source, target) for target, source in on.items()]
            value = MergeAssignment.function(_callable_assignment(value, pairs))
        elif isinstance(value, str):
            if value.startswith('s.'):
                required.add(value[2:])
            elif not insert and value == 't.' + name:
                continue
        values[name] = value
    if insert:
        for target, source in on.items():
            if target in names and target not in values:
                values[target] = MergeAssignment.source_column(source)
        return WhenNotMatched(values, clause.condition)
    return WhenMatched.update(values, clause.condition)


def create_native_merge_into(table, source, on, matched, not_matched, commit_user, commit_identifier, *, stream):
    from pypaimon.execution.common.merge_arrow import _normalize_memory_source
    from pypaimon.execution.common.merge_inputs import (
        _is_self_merge, _is_table_like, _normalize_on, _validate_clauses,
    )

    target_keys, source_keys = _normalize_on(on)
    self_merge = _is_self_merge(table, source, target_keys, source_keys)
    _validate_clauses(matched, not_matched, self_merge)
    native_table = _native_table(table)
    keys = dict(zip(target_keys, source_keys))
    required = set()
    names = table.field_names
    encoded_matched = [encode_merge_clause(c, names, keys, required) for c in matched]
    encoded_not_matched = [encode_merge_clause(c, names, keys, required, insert=True) for c in not_matched]
    if _is_table_like(source):
        if not self_merge and source.is_primary_key_table and not source.trimmed_primary_keys:
            unsupported_native("MERGE source")
        missing = required.difference(source.field_names, source_keys)
        if missing:
            raise ValueError(f"source is missing columns {sorted(missing)} referenced by SET spec")
        source = None if self_merge else _native_read_builder(source)
    else:
        source = _normalize_memory_source(source)

    builder = native_table.new_stream_write_builder() if stream else native_table.new_batch_write_builder()
    builder = builder.with_commit_user(commit_user)
    writer = _with_snapshot(table, builder.new_update())
    return NativeTableMergeInto(writer, source,
                                list(zip(target_keys, source_keys)),
                                encoded_matched, encoded_not_matched, commit_identifier if stream else None)


class NativeTableMergeInto:
    def __init__(self, writer, source, on, matched, not_matched, commit_identifier):
        self.writer = writer
        self.source = source
        self.on = on
        self.matched = matched
        self.not_matched = not_matched
        self.commit_identifier = commit_identifier

    def prepare_commit(self):
        # The core operation owns the snapshot, matching, action selection and staging.
        # Never retry via Python after it starts or delete prepared messages on failure.
        kwargs = ({} if self.commit_identifier is None else
                  dict(commit_identifier=self.commit_identifier))
        return self.writer.merge_into(
            self.source, on=self.on, when_matched=self.matched, when_not_matched=self.not_matched, **kwargs)
