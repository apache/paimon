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
from pypaimon.execution.native.write.native_commit import create_native_write_table
from pypaimon.common.native_support import unsupported_native
from pypaimon.execution.native.write.merge_transform import encode_merge_clause


def create_native_merge_into(table, source, on, matched, not_matched, commit_user, commit_identifier):
    from pypaimon.write.merge_inputs import _is_self_merge, _is_table_like, _prepare
    from pypaimon.write.merge_inputs import _normalize_on

    target_keys, source_keys = _normalize_on(on)
    self_merge = _is_self_merge(table, source, target_keys, source_keys)
    native_table = create_native_write_table(table)
    source_names = None
    native_source = None
    if _is_table_like(source) and not self_merge:
        # The source can be an append or PK table; only the target requires DE.
        from pypaimon.execution.native.table import validate_native_blob_view
        from pypaimon.table.table_factory import is_rust_table
        if (not is_rust_table(source)
                or (source.is_primary_key_table and not source.trimmed_primary_keys)):
            unsupported_native("MERGE source")
        validate_native_blob_view(source, source.field_names)
        projection = list(dict.fromkeys(list(source.field_names) + source_keys))
        source_fields = source.new_read_builder().with_projection(projection).read_type()
        source_names = [field.name for field in source_fields]
        native_source = _native_read_builder(source)
    source, matched, not_matched = _prepare(
        table, source, list(matched), list(not_matched), target_keys, source_keys, self_merge,
        source_names=source_names)

    on_pairs = list(zip(source_keys, target_keys))
    encoded_matched = [encode_merge_clause(clause, on_pairs) for clause in matched]
    encoded_not_matched = [encode_merge_clause(clause, on_pairs, not_matched=True) for clause in not_matched]
    if any(clause is None for clause in encoded_matched + encoded_not_matched):
        unsupported_native("MERGE assignment")
    builder = (native_table.new_batch_write_builder().with_commit_user(commit_user)
               if commit_identifier == BATCH_COMMIT_IDENTIFIER else
               native_table.new_stream_write_builder().with_commit_user(commit_user))
    writer = _with_snapshot(table, builder.new_update())
    return NativeTableMergeInto(table, writer, native_source if native_source is not None else source,
                                list(zip(target_keys, source_keys)),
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
