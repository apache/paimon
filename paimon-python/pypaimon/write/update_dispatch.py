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

"""Select update execution before mutations, preserving public owner hooks."""

from typing import Any, Iterable, List, Mapping, Optional, Sequence

import pyarrow as pa

from pypaimon.common.predicate import Predicate
from pypaimon.write.backend_dispatch import (
    create_python_merge_into_operation, create_python_update_operation, create_python_upsert_operation,
    prepare_native_write_operation,
)
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.table.special_fields import SpecialFields
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.row_input import RowIdInput, normalize_row_ids


def new_shard_updator(context, shard_num: int, total_shard_count: int):
    from pypaimon.write.table_update import ShardTableUpdator, StreamTableUpdate
    if total_shard_count <= 0 or shard_num < 0 or shard_num >= total_shard_count:
        raise ValueError('Shard index must be smaller than a positive shard count')
    if context.update_cols == []:
        raise ValueError('Shard update columns must not be empty')
    native = prepare_native_write_operation(
        'shard_update', context.table, context.commit_user, context.projection, context.update_cols,
        shard_num, total_shard_count, stream=isinstance(context, StreamTableUpdate))
    if native is not None:
        return native
    return ShardTableUpdator._from_python(
        context.table, context.projection, context.update_cols, context.commit_user, shard_num, total_shard_count)


def update_by_arrow_with_row_id(context, table: pa.Table, commit_identifier: int) -> List[CommitMessage]:
    cols = context.update_cols if context.update_cols is not None else [
        c for c in table.column_names if c != SpecialFields.ROW_ID.name]
    if not cols:
        raise ValueError("column_names cannot be empty")
    if SpecialFields.ROW_ID.name not in table.column_names:
        raise ValueError(f"Input data must contain {SpecialFields.ROW_ID.name} column")
    if not table.num_rows:
        return []
    operation = prepare_native_write_operation('update', context.table, context.commit_user, cols)
    if operation is None:
        operation = create_python_update_operation(context, commit_identifier)
    return operation.update_by_arrow_with_row_id(table)


def update_by_predicate(
        context, predicate: Optional[Predicate], assignments: Mapping[str, Any],
        commit_identifier: int, read_columns: Optional[Sequence[str]] = None) -> List[CommitMessage]:
    has_callable = any(callable(value) for value in assignments.values())
    has_array = any(isinstance(value, (pa.Array, pa.ChunkedArray)) for value in assignments.values())
    read_columns = tuple(read_columns or ())
    context._validate_predicate_update(assignments, read_columns, has_callable, has_array)
    operation = None
    if context.table.options.native_write_enabled():
        operation = prepare_native_write_operation(
            'predicate_update', context.table, context.commit_user, predicate, list(assignments))
    if operation is None:
        operation = create_python_update_operation(
            context, commit_identifier, predicate, has_callable=has_callable, has_array=has_array)
    return operation.update(assignments, read_columns)


def delete_by_predicate(context, predicate: Optional[Predicate], commit_identifier: int) -> List[CommitMessage]:
    operation = prepare_native_write_operation('predicate_delete', context.table, context.commit_user, predicate)
    if operation is None:
        operation = create_python_update_operation(context, commit_identifier, predicate)
    return operation.delete()


def delete_by_row_id(context, row_ids: RowIdInput, commit_identifier: int) -> List[CommitMessage]:
    row_ids = normalize_row_ids(row_ids)
    operation = prepare_native_write_operation('delete', context.table, context.commit_user)
    if operation is None:
        operation = create_python_update_operation(context, commit_identifier)
    return operation.delete_by_row_id(row_ids)


def update_by_arrow_batches_with_row_id(context, tables: Iterable[pa.Table]) -> List[CommitMessage]:
    operation = prepare_native_write_operation('update', context.table, context.commit_user, context.update_cols)
    if operation is None:
        operation = create_python_update_operation(context, BATCH_COMMIT_IDENTIFIER)
    return operation.update_by_arrow_batches_with_row_id(tables)


def upsert(context, data, upsert_keys, update_cols, *, rows=False):
    if update_cols is not None and len(update_cols) == len(context.table.field_names):
        update_cols = None
    columns = list(update_cols if update_cols is not None else context.table.field_names)
    operation = context._create_native_upsert(
        [values for _, values in data] if rows else data, upsert_keys, columns)
    if operation is None:
        operation = create_python_upsert_operation(context, data, upsert_keys, update_cols, rows=rows)
    return operation.upsert()


def merge_into(
        target_table, source, *, on, when_matched=(), when_not_matched=(),
        commit_user, commit_identifier=BATCH_COMMIT_IDENTIFIER):
    """Select MERGE execution before consuming source input or staging files."""
    from pypaimon.table.table_factory import is_rust_table
    from pypaimon.write.merge_inputs import _is_table_like

    if _is_table_like(source) and is_rust_table(target_table) != is_rust_table(source):
        raise ValueError('MERGE source and target tables must use the same execution backend')
    if target_table.options.native_write_enabled():
        from pypaimon.write.backend_dispatch import prepare_native_merge_into

        native = prepare_native_merge_into(
            target_table, source, on, when_matched, when_not_matched,
            commit_user, commit_identifier,
        )
        return native.prepare_commit()

    return create_python_merge_into_operation(
        target_table, source, on=on, when_matched=when_matched,
        when_not_matched=when_not_matched, commit_user=commit_user,
        commit_identifier=commit_identifier,
    ).prepare_commit()
