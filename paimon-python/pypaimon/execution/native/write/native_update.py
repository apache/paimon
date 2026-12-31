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

"""Native row-ID updates for data-evolution tables."""

from pypaimon.execution.native.read.builder import _with_snapshot
from pypaimon.execution.native.schema import read_type_json
from pypaimon.schema.data_types import AtomicType
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.native.table import _native_table


class _UpdateContext:
    """One mutable SDK update per request. Workers rebuild it from the public configuration."""

    def __init__(self, table, context, columns=None):
        self.context = context
        self.update = _with_snapshot(table, context.builder.new_update(update_cols=columns))

    def __reduce__(self):
        return type(None), ()


def create_native_update(table, commit_user, columns=None, *, stream=False, plan=None, owner=None):
    from pypaimon.execution.native.write.builder import _WriteContext
    native = _native_table(table)
    current = getattr(owner, '_write_context', None)
    context = current.context if current is not None else None
    if (context is None or context.native is not native or context.user != commit_user
            or context.stream != stream):
        context = _WriteContext(native, stream, commit_user)
        current = None
    if plan is None:
        if current is not None and current.update.update_columns == columns:
            return current.update
        # MERGE and predicate operations have their own assignments. Do not replace
        # the caller's configured column selection when executing those operations.
        request = _UpdateContext(table, context, columns)
        if owner is not None and current is None:
            owner._write_context = request
        return request.update

    # with_plan mutates its receiver. A worker plan must stay local to this shard.
    update = context.builder.new_update(update_cols=columns)
    from pypaimon_rust import Plan, RowIdPlan
    if not isinstance(plan, (Plan, RowIdPlan)):
        raise ValueError('Row-ID plan and table must use the same execution backend')
    update.with_plan(plan)
    return update


def create_native_update_by_row_id(table, commit_user, commit_identifier, plan=None, *, stream=None, owner=None):
    """Create a core updater sharing one snapshot across incremental calls."""
    if stream is None:
        stream = commit_identifier != BATCH_COMMIT_IDENTIFIER
    update = create_native_update(table, commit_user, stream=stream, plan=plan, owner=owner)
    return update.new_update_by_row_id(commit_identifier) if stream else update.new_update_by_row_id()


def _simple_projection(table, names):
    if not isinstance(names, (list, tuple)) or not all(isinstance(name, str) for name in names):
        return False
    if len(set(names)) != len(names):
        return False
    return all(name in ('_ROW_ID', '_SEQUENCE_NUMBER') or
               (name in table.field_dict and isinstance(table.field_dict[name].type, AtomicType))
               for name in names)


def create_native_shard_updator(table, commit_user, projection, columns, shard, shard_count,
                                stream=False, plan=None, owner=None):
    """Core owns whole-file sharding, the captured reader and positional updates."""
    update = create_native_update(table, commit_user, columns, stream=stream, plan=plan, owner=owner)
    names = table.field_names if projection is None else projection
    if _simple_projection(table, names):
        return update.new_shard_updator(shard, shard_count, projection=names).with_pyarrow_reader()

    read_builder = table.new_read_builder()
    if projection is not None:
        read_builder.with_projection(projection)
    from pypaimon.execution.native.read.table_read import output_projection
    output = output_projection(read_builder.new_read())
    return update.new_shard_updator(
        shard, shard_count, read_type=read_type_json(read_builder.read_type())).with_pyarrow_reader(output)


def upsert_by_key(table, commit_user, data, keys, columns, *, owner=None, stream=False):
    writer = create_native_update(table, commit_user, columns, owner=owner, stream=stream)
    return writer.upsert_by_key(data, keys)


def create_native_predicate_update(table, commit_user, predicate, *, stream=False, owner=None):
    from pypaimon.execution.native.read.builder import _predicate_to_native
    native_predicate = None if predicate is None else _predicate_to_native(predicate)
    return create_native_update(table, commit_user, stream=stream, owner=owner), native_predicate
