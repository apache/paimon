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

import json
from copy import copy

import pyarrow as pa

from pypaimon.execution.native.read.builder import _with_snapshot
from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import AtomicType, RowType
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.execution.native.table import _native_table


def update_template(table, commit_user, columns, *, stream, owner):
    """Validate the projection without binding an operation to a snapshot."""
    from pypaimon.execution.native.write.builder import _WriteContext
    native = _native_table(table)
    context = getattr(owner, '_write_context', None)
    if (context is None or context.native is not native or context.user != commit_user
            or context.stream != stream):
        context = _WriteContext(native, stream, commit_user)
        if owner is not None:
            owner._write_context = context
    return context.update(columns)


def create_native_update(table, commit_user, columns=None, *, stream=False, plan=None, owner=None):
    # Snapshots, row-ID plans and BLOB readers belong to one operation.
    update = copy(update_template(table, commit_user, columns, stream=stream, owner=owner))
    if plan is None:
        return _with_snapshot(table, update)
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
    from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
    encoder = NativeBlobRows.update_encoder(table)
    if stream:
        return update.new_update_by_row_id(commit_identifier, blob_row_encoder=encoder)
    return update.new_update_by_row_id(blob_row_encoder=encoder)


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
    read_type = runtime_read_type(RowType(True, read_builder.read_type()))
    return update.new_shard_updator(
        shard, shard_count, read_type=json.dumps(read_type.to_dict())).with_pyarrow_reader(output)


def upsert_by_key(table, commit_user, data, keys, columns, *, owner=None, stream=False):
    """Validate keys and read Arrow, dictionaries and positional rows in the SDK."""
    writer = create_native_update(table, commit_user, columns, owner=owner, stream=stream)
    if not isinstance(data, (pa.Table, pa.RecordBatch)):
        from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
        encoder = NativeBlobRows.update_encoder(table)
        if encoder is not None:
            return writer.upsert_by_key(data, keys, blob_row_encoder=encoder)
    return writer.upsert_by_key(data, keys)


def create_native_predicate_update(table, commit_user, predicate, *, stream=False, owner=None):
    from pypaimon.execution.native.read.builder import _predicate_to_native
    native_predicate = None if predicate is None else _predicate_to_native(predicate)
    return create_native_update(table, commit_user, stream=stream, owner=owner), native_predicate
