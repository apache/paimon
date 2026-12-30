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

from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.native.read.builder import _native_read_builder, _with_snapshot
from pypaimon.execution.native.write.native_commit import from_native_commit_messages
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.write.merge_transform import encode_merge_clause


def create_native_merge_into(table, source, on, matched, not_matched, commit_user, commit_identifier):
    from pypaimon.execution.common.merge_arrow import _normalize_memory_source
    from pypaimon.execution.common.merge_inputs import (
        _is_self_merge, _is_table_like, _normalize_on, _prepare_clauses, _validate_source_columns,
    )

    target_keys, source_keys = _normalize_on(on)
    self_merge = _is_self_merge(table, source, target_keys, source_keys)
    native_table = _native_table(table)
    matched, not_matched = _prepare_clauses(table, matched, not_matched, target_keys, source_keys, self_merge)
    if _is_table_like(source):
        if not self_merge and source.is_primary_key_table and not source.trimmed_primary_keys:
            unsupported_native("MERGE source")
        _validate_source_columns(source, None, source_keys, matched, not_matched)
        source = None if self_merge else _native_read_builder(source)
    else:
        source = _normalize_memory_source(source)

    on_pairs = list(zip(source_keys, target_keys))
    encoded_matched = [encode_merge_clause(clause, on_pairs) for clause in matched]
    encoded_not_matched = [encode_merge_clause(clause, on_pairs, not_matched=True) for clause in not_matched]
    if any(clause is None for clause in encoded_matched + encoded_not_matched):
        unsupported_native("MERGE assignment")
    builder = (native_table.new_batch_write_builder().with_commit_user(commit_user)
               if commit_identifier == BATCH_COMMIT_IDENTIFIER else
               native_table.new_stream_write_builder().with_commit_user(commit_user))
    writer = _with_snapshot(table, builder.new_update())
    return NativeTableMergeInto(table, writer, source, list(zip(target_keys, source_keys)),
                                encoded_matched, encoded_not_matched, commit_identifier)


class NativeTableMergeInto:
    def __init__(self, table, writer, source, on, matched, not_matched, commit_identifier):
        self.table = table
        self.writer = writer
        self.source = source
        self.on = on
        self.matched = matched
        self.not_matched = not_matched
        self.commit_identifier = commit_identifier

    def prepare_commit(self):
        # The core operation owns the snapshot, matching, action selection and staging.
        # Never retry via Python after it starts or delete prepared messages on failure.
        kwargs = ({} if self.commit_identifier == BATCH_COMMIT_IDENTIFIER else
                  dict(commit_identifier=self.commit_identifier))
        return from_native_commit_messages(self.table, self.writer.merge_into(
            self.source, on=self.on, when_matched=self.matched, when_not_matched=self.not_matched, **kwargs))
