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

from pypaimon.execution.native.read.builder import _native_read_builder
from pypaimon.execution.native.runtime import unsupported_native
from pypaimon.execution.native.write.merge_transform import compile_actions
from pypaimon.execution.native.write.native_update import _new_update


def create_native_merge_into(table, source, on, matched, not_matched, commit_user, commit_identifier, *,
                             stream, configured=None):
    from pypaimon.execution.common.merge_arrow import _normalize_memory_source
    from pypaimon.execution.common.merge_inputs import _is_self_merge, _is_table_like, _normalize_on

    target_keys, source_keys = _normalize_on(on)
    self_merge = _is_self_merge(table, source, target_keys, source_keys)
    keys = dict(zip(target_keys, source_keys))
    actions, inserts, required = compile_actions(
        table.field_names, keys, matched, not_matched, partition_keys=table.partition_keys,
        self_merge=self_merge, on_pairs=list(zip(source_keys, target_keys)))
    if _is_table_like(source):
        if not self_merge and source.is_primary_key_table and not source.trimmed_primary_keys:
            unsupported_native("MERGE source")
        # A table read exposes metadata columns only when requested as join keys.
        missing = required.difference(source.field_names, source_keys)
        if missing:
            raise ValueError(f"source is missing columns {sorted(missing)} referenced by SET spec")
        source = None if self_merge else _native_read_builder(source)
    else:
        source = _normalize_memory_source(source)

    writer = _new_update(table, commit_user, stream=stream, configured=configured)
    kwargs = dict(commit_identifier=commit_identifier) if stream else {}
    return writer.merge_into(
        source, on=list(zip(target_keys, source_keys)), when_matched=actions, when_not_matched=inserts, **kwargs)
