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
from pypaimon.execution.native.write.merge_transform import _adapt_spec
from pypaimon.execution.native.write.native_update import create_native_update


def create_native_merge_into(table, source, on, matched, not_matched, commit_user, commit_identifier, *,
                             stream, owner=None):
    from pypaimon.execution.common.merge_arrow import _normalize_memory_source
    from pypaimon.execution.common.merge_inputs import _same_read_view, _is_table_like
    from pypaimon_rust.datafusion import MergePlan

    table_source = _is_table_like(source)
    # Callbacks run only during execution. Bind their source/target aliases
    # from the SDK's ordered keys without iterating the user's ON input twice.
    aliases = []
    pairs, actions, inserts, self_merge = MergePlan.prepare(
        table.field_names, on,
        [(c.condition, _adapt_spec(c.update, aliases)) for c in matched],
        [(c.condition, _adapt_spec(c.insert)) for c in not_matched],
        partition_keys=table.partition_keys, source_columns=source.field_names if table_source else None,
        same_view=_same_read_view(table, source))
    aliases.extend((s, t) for t, s in pairs)
    if table_source:
        if not self_merge and source.is_primary_key_table and not source.trimmed_primary_keys:
            unsupported_native("MERGE source")
        source = None if self_merge else _native_read_builder(source)
    else:
        source = _normalize_memory_source(source)

    writer = create_native_update(table, commit_user, stream=stream, owner=owner)
    kwargs = dict(commit_identifier=commit_identifier) if stream else {}
    return writer.merge_into(
        source, on=pairs, when_matched=actions, when_not_matched=inserts, **kwargs)
