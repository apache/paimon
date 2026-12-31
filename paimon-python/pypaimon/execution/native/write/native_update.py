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

from pypaimon.execution.native.read.builder import _native_read_builder, _with_snapshot
from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import AtomicType, RowType
from pypaimon.execution.native.table import _native_table


def update_template(request, columns):
    """Cache projection validation, never a snapshot or a worker plan."""
    from pypaimon.execution.native.write.builder import _WriteContext
    native = _native_table(request.table)
    context = getattr(request, '_write_context', None)
    if (context is None or context.native is not native or context.user != request.commit_user
            or context.stream != request._stream):
        context = _WriteContext(native, request._stream, request.commit_user)
        request._write_context = context
    return context.update(columns)


def create_native_update(request, columns=None, *, plan=None):
    table = request.table
    update = copy(update_template(request, columns))
    if plan is None:
        return _with_snapshot(table, update)
    from pypaimon_rust import Plan, RowIdPlan
    if not isinstance(plan, (Plan, RowIdPlan)):
        raise ValueError('Row-ID plan and table must use the same execution backend')
    update.with_plan(plan)
    return update


def create_native_update_by_row_id(request, commit_identifier, plan=None):
    update = create_native_update(request, plan=plan)
    from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
    encoder = NativeBlobRows.update_encoder(request.table)
    if request._stream:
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


def create_native_shard_updator(request, shard, shard_count, plan=None):
    table, projection = request.table, request.projection
    update = create_native_update(request, request.update_cols, plan=plan)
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


def upsert_by_key(request, data, keys):
    writer = create_native_update(request, request.update_cols)
    if not isinstance(data, (pa.Table, pa.RecordBatch)):
        from pypaimon.execution.native.write.native_blob_rows import NativeBlobRows
        encoder = NativeBlobRows.update_encoder(request.table)
        if encoder is not None:
            return writer.upsert_by_key(data, keys, blob_row_encoder=encoder)
    return writer.upsert_by_key(data, keys)


def create_native_predicate_update(request, predicate):
    from pypaimon.execution.native.read.builder import _predicate_to_native
    native_predicate = None if predicate is None else _predicate_to_native(predicate)
    return create_native_update(request), native_predicate


def create_native_merge_into(request, source, on, matched, not_matched, commit_identifier):
    from pypaimon.execution.common.merge_arrow import _normalize_memory_source
    from pypaimon.execution.common.merge_inputs import _same_read_view, _is_table_like
    from pypaimon.execution.native.runtime import unsupported_native
    from pypaimon.execution.native.write.merge_transform import _adapt_spec
    from pypaimon_rust.datafusion import MergePlan

    table = request.table
    table_source = _is_table_like(source)
    # Callbacks run only during execution. Bind their source/target aliases
    # from the SDK's ordered keys without iterating the user's ON input twice.
    aliases = []
    plan = MergePlan.prepare(
        table.field_names, on,
        [(c.condition, _adapt_spec(c.update, aliases)) for c in matched],
        [(c.condition, _adapt_spec(c.insert)) for c in not_matched],
        partition_keys=table.partition_keys, source_columns=source.field_names if table_source else None,
        same_view=_same_read_view(table, source))
    aliases.extend((s, t) for t, s in plan.on)
    if table_source:
        if not plan.self_merge and source.is_primary_key_table and not source.trimmed_primary_keys:
            unsupported_native("MERGE source")
        source = None if plan.self_merge else _native_read_builder(source)
    else:
        source = _normalize_memory_source(source)

    writer = create_native_update(request)
    kwargs = dict(commit_identifier=commit_identifier) if request._stream else {}
    return writer.merge_prepared(source, plan, **kwargs)
