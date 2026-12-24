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

"""Translate canonical read requests into Native builders."""

import json
from typing import List, Optional

from pypaimon.common.predicate import Predicate
from pypaimon.execution.native import table as native_table
from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import DataField, RowType


def _predicate_to_native(predicate: Predicate) -> dict:
    """Convert PyPaimon's predicate tree to pypaimon-rust's dict API."""
    if predicate.method in ('and', 'or'):
        children = predicate.literals
        if not children:
            # Keep malformed subtrees out of native updates and deletes.
            raise ValueError("Native compound predicate requires children")
        return {
            'method': predicate.method,
            'children': [_predicate_to_native(child) for child in children],
        }
    if predicate.has_null_literal():
        # Java binary and ternary comparisons with NULL never match, even under negation.
        return {'method': 'alwaysFalse'}
    result = {
        'method': predicate.method,
        'field': predicate.field,
        'literals': list(predicate.literals or []),
    }
    if predicate.field_path:
        result['field'] = predicate.field_path[0]
        if len(predicate.field_path) > 1:
            result['nested_path'] = list(predicate.field_path[1:])
    return result


def _snapshot_schema_view(table, snapshot):
    """Read historical field metadata without rewriting the table's scan options."""
    if snapshot.schema_id is None:
        raise ValueError(f"Snapshot {snapshot.id} does not contain a schema ID.")
    if snapshot.schema_id == table.table_schema.id:
        return table
    native = table._native_table()
    if table._applied_dynamic_options:
        # A worker may only have the effective schema. Replay explicit field overrides.
        native = native.copy(native_table._native_option_changes(table._applied_dynamic_options))
    read = native.new_read_builder().with_snapshot(_native_snapshot(table, snapshot))
    return table._wrap_native(read.table())


def _native_read_builder(table):
    builder = _with_snapshot(table, native_table._native_table(table).new_read_builder())
    if getattr(table, '_read_full_scan', False):
        builder.with_full_scan()
    return builder


def _with_snapshot(table, builder, *, search=None):
    """Attach a captured head to this read only. None captures an empty table."""
    if search is not None and '_native_snapshot' in vars(search):
        return builder.with_snapshot(search._native_snapshot)
    if '_read_snapshot' not in vars(table):
        return builder
    return builder.with_snapshot(_native_snapshot(table, table._read_snapshot))


def _native_snapshot(table, snapshot):
    if snapshot is None:
        return None

    from pypaimon_rust.datafusion import Snapshot
    from pypaimon.catalog.rust_catalog import _ProcessLocalHandles
    from pypaimon.common.json_util import JSON

    # Share Rust's metadata verification across stages, never across processes.
    cache = vars(table).setdefault('_native_read_snapshot', _ProcessLocalHandles())
    value = JSON.to_json(snapshot)
    return cache.get_or_create(value, lambda: Snapshot._from_json(value))


def _configure_native_read_builder(builder, predicate, limit, projection,
                                   read_type: Optional[List[DataField]] = None,
                                   include_row_kind=False):
    if read_type is not None:
        builder = builder.with_read_type(
            json.dumps(runtime_read_type(RowType(True, read_type)).to_dict()))
    if projection is not None and read_type is None:
        builder = builder.with_projection(projection)
    if predicate is not None:
        builder = builder.with_filter(_predicate_to_native(predicate))
    if limit is not None:
        builder = builder.with_limit(limit)
    if include_row_kind:
        builder = builder.with_include_row_kind(True)
    return builder
