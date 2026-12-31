################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Single-process Python execution for data-evolution MERGE INTO."""

from dataclasses import dataclass
from typing import Any, List, Optional, Sequence

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.write.merge_transform import (
    _MergePlan,
    for_deletes,
    for_matched,
    for_inserts,
    for_updates,
    plan_merge,
    prepare_clauses,
)
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.table.special_fields import SpecialFields
from pypaimon.write.commit_message import CommitMessage
from pypaimon.execution.common.merge_arrow import _normalize_memory_source
from pypaimon.execution.python.write.builder import create_python_writer
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
from pypaimon.execution.common.merge_inputs import (
    _is_self_merge,
    _is_table_like,
)
from pypaimon.execution.python.write.merge_inputs import (
    _normalize_on,
    _validate_source_columns,
)
from pypaimon.write.merge_types import (
    OnSpec, WhenMatched, WhenNotMatched)


@dataclass(frozen=True)
class _PrepareCtx:
    target_on_cols: List[str]
    source_on_cols: List[str]
    plan: _MergePlan
    is_self_merge: bool = False


class PythonTableMergeInto:
    """Execute one prepared MERGE request using the Python backend."""

    def __init__(
            self, target_table, source: Any, *, on: OnSpec,
            when_matched: Sequence[WhenMatched] = (),
            when_not_matched: Sequence[WhenNotMatched] = (),
            commit_user: str, commit_identifier: int = BATCH_COMMIT_IDENTIFIER):
        self._target_table = target_table
        self._source = source
        self._on = on
        self._when_matched = when_matched
        self._when_not_matched = when_not_matched
        self._commit_user = commit_user
        self._commit_identifier = commit_identifier

    def prepare_commit(self) -> List[CommitMessage]:
        """Prepare MERGE INTO commit messages in the current Python process.

        The returned messages must be committed by the caller's matching
        ``TableCommit``.

        SET and INSERT mappings may contain callables accepting an Arrow table
        with qualified ``t.`` target and ``s.`` source columns (INSERT has only
        source columns). Each callable evaluates the rows selected by its clause
        and returns an Arrow Array or ChunkedArray of the same length. Empty
        clauses do not invoke callbacks; callback errors propagate to the caller.
        """
        target_table = self._target_table
        source = self._source
        on = self._on
        when_matched = self._when_matched
        when_not_matched = self._when_not_matched
        commit_user = self._commit_user
        commit_identifier = self._commit_identifier
        # Empty-target INSERT skips the target scan, but still needs the same
        # unrestricted whole-table grant before any user callback or staging.
        from pypaimon.execution.python.read.auth_support import _authorize_update
        _authorize_update(target_table)
        if any(clause.condition is not None
               for clauses in (when_matched, when_not_matched) for clause in clauses):
            from pypaimon.execution.python.write.merge_condition import _load_datafusion
            _load_datafusion()
        if not target_table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            raise ValueError(
                "merge_into requires 'data-evolution.enabled' = 'true' on target table."
            )
        if not target_table.options.get(CoreOptions.ROW_TRACKING_ENABLED):
            raise ValueError(
                "merge_into requires 'row-tracking.enabled' = 'true' on target table."
            )
        if any(c.delete for c in when_matched) and not (
            target_table.options.get(CoreOptions.DELETION_VECTORS_ENABLED)
        ):
            raise ValueError(
                "merge_into DELETE requires 'deletion-vectors.enabled' = "
                "'true' on target table."
            )

        target_on, source_on = _normalize_on(on)
        self_merge = _is_self_merge(target_table, source, target_on, source_on)
        base_snapshot = target_table.resolve_snapshot()
        target_table = target_table._copy_with_snapshot(base_snapshot)
        matched_specs, not_matched_specs, required = prepare_clauses(
            target_table, when_matched, when_not_matched, target_on, source_on, self_merge)
        source_table = None if self_merge else _normalize_source(source, source_on)
        source_names = None if self_merge else source_table.schema.names
        _validate_source_columns(target_table, source_names, source_on, required)
        from pypaimon.schema.data_types import PyarrowFieldParser
        schema = PyarrowFieldParser.from_paimon_schema(target_table.fields)
        plan = plan_merge(schema, source_names,
                          dict(zip(target_on, source_on)), matched_specs, not_matched_specs)
        ctx = _PrepareCtx(target_on, source_on, plan, self_merge)

        tables = _build_tables(target_table, source_table, matched_specs, not_matched_specs, ctx,
                               target_empty=base_snapshot is None)
        return _prepare_commit_messages(target_table, *tables, commit_user, commit_identifier)


def _build_tables(target_table, source_table, matched, not_matched, ctx: _PrepareCtx, *, target_empty):
    if not ctx.is_self_merge and not source_table.num_rows:
        return None, None, None
    updates, deletes, inserts = ctx.plan.updates, ctx.plan.deletes, ctx.plan.inserts
    # UPDATE includes the conditions of every matched clause. Its input also
    # covers DELETE, and every non-self projection includes the join keys.
    actions = updates or deletes
    columns = actions.target_columns if actions else ctx.target_on_cols
    target = None
    if not target_empty and (actions or inserts or (matched and not ctx.is_self_merge)):
        target = _read_table(target_table, projection=columns)
    target_keys = ["t." + name for name in ctx.target_on_cols]
    source_keys = ["s." + name for name in ctx.source_on_cols]
    target = _rename_with_prefix(target, "t.") if target is not None and target.num_rows else None
    update_table = delete_table = insert_table = None
    if matched and target is not None:
        on_pairs = list(zip(ctx.source_on_cols, ctx.target_on_cols))
        if ctx.is_self_merge:
            joined = _add_self_merge_source_aliases(target, columns, SpecialFields.ROW_ID.name)
        else:
            # An identity UPDATE still requires a cardinality check.
            source_columns = actions.source_columns if actions else ctx.source_on_cols
            unconditional_delete = len(matched) == 1 and matched[0].delete and matched[0].condition is None
            joined = _join_with_row_indices(
                target, _rename_with_prefix(source_table.select(source_columns), "s."),
                target_keys, source_keys, "inner", check_cardinality=not unconditional_delete,
                deduplicate_left=unconditional_delete)
        if updates and deletes:
            update_table, ids = for_matched(matched, on_pairs, updates.output_schema)(joined)
            delete_table = pa.Table.from_arrays([ids], schema=deletes.output_schema)
        elif updates:
            update_table = for_updates(matched, on_pairs, updates.output_schema)(joined)
        elif deletes:
            delete_table = for_deletes(matched, on_pairs, deletes.output_schema)(joined)
    if inserts:
        unmatched = _rename_with_prefix(source_table.select(inserts.source_columns), "s.")
        if target is not None and unmatched.num_rows:
            unmatched = _join_with_row_indices(unmatched, target, source_keys, target_keys, "left anti")
        insert_table = for_inserts(not_matched, inserts.output_schema)(unmatched)
    return update_table, delete_table, insert_table


def _join_with_row_indices(left, right, keys, right_keys, join_type,
                           check_cardinality=False, deduplicate_left=False):
    """Keep nested payloads out of Arrow's join, then gather matched rows."""
    key_names = ["key_%d" % index for index in range(len(keys))]
    left_keys = left.select(keys).rename_columns(key_names).append_column(
        "left_index", pa.array(range(left.num_rows), type=pa.int64()))
    right_keys_table = right.select(right_keys).rename_columns(key_names)
    if join_type == "inner":
        right_keys_table = right_keys_table.append_column(
            "right_index", pa.array(range(right.num_rows), type=pa.int64()))
    indices = left_keys.join(right_keys_table, keys=key_names, join_type=join_type)
    # Spark checks source-match cardinality before action predicates. A sole
    # unconditional DELETE is unambiguous and may collapse duplicate matches.
    if check_cardinality and pc.count_distinct(indices["left_index"]).as_py() != indices.num_rows:
        raise ValueError("MERGE matched multiple source rows to the same target _ROW_ID. "
                         "Deduplicate the source before merging.")
    if deduplicate_left:
        indices = indices.group_by("left_index", use_threads=False).aggregate([
            ("right_index", "first")]).rename_columns(["left_index", "right_index"])
    result = left.take(indices["left_index"])
    if join_type == "inner":
        # Match Table.join's coalesced-key schema: keep only the left keys.
        payload = right.select([
            name for name in right.column_names if name not in right_keys
        ]).take(indices["right_index"])
        for field, column in zip(payload.schema, payload.columns):
            result = result.append_column(field, column)
    return result


def _prepare_commit_messages(
    table,
    update_table: Optional[pa.Table],
    delete_table: Optional[pa.Table],
    insert_table: Optional[pa.Table],
    commit_user: str,
    commit_identifier: int,
) -> List[CommitMessage]:
    all_msgs: list = []
    _validate_unique_action_row_ids(update_table, delete_table)

    if update_table is not None and update_table.num_rows > 0:
        from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId

        updater = PythonTableUpdateByRowId(
            table, commit_user, commit_identifier)
        update_msgs = updater.update_columns(
            update_table, update_table.column_names[1:]
        )
        all_msgs.extend(update_msgs)

    if delete_table is not None and delete_table.num_rows > 0:
        deleter = PythonTableDeleteByRowId(table)
        row_id_name = SpecialFields.ROW_ID.name
        delete_msgs = deleter.delete(
            delete_table.column(row_id_name)
        )
        all_msgs.extend(delete_msgs)

    if insert_table is not None and insert_table.num_rows > 0:
        writer = create_python_writer(table, commit_user, stream=commit_identifier != BATCH_COMMIT_IDENTIFIER)
        try:
            writer.write_arrow(insert_table)
            all_msgs.extend(writer.prepare_commit(commit_identifier))
        finally:
            writer.close()

    return all_msgs


def _normalize_source(source: Any, on_columns=()) -> pa.Table:
    if _is_table_like(source):
        # Let the read resolve its branch and point-in-time selectors once.
        # Pinning the latest snapshot here would override the source's options.
        projection = list(dict.fromkeys(list(source.field_names) + list(on_columns)))
        return _read_table(source, projection=projection)
    return _normalize_memory_source(source)


def _read_table(table, projection: Optional[List[str]] = None) -> pa.Table:
    read_builder = table.new_read_builder()
    if projection is not None:
        read_builder.with_projection(projection)
    scan = read_builder.new_scan()
    return read_builder.new_read().to_arrow(scan.plan(all_files=True).splits())


def _validate_unique_action_row_ids(
    update_table: Optional[pa.Table],
    delete_table: Optional[pa.Table],
) -> None:
    chunks = []
    total_rows = 0
    row_id_name = SpecialFields.ROW_ID.name
    for table in (update_table, delete_table):
        if table is None or table.num_rows == 0:
            continue
        total_rows += table.num_rows
        chunks.extend(table.column(row_id_name).chunks)
    if not chunks:
        return
    row_ids = pa.chunked_array(chunks)
    if pc.count_distinct(row_ids).as_py() != total_rows:
        raise ValueError(
            "MERGE matched multiple source rows to the same target _ROW_ID. "
            "Deduplicate the source before merging."
        )


def _rename_with_prefix(table: pa.Table, prefix: str) -> pa.Table:
    return table.rename_columns(
        ["{}{}".format(prefix, name) for name in table.schema.names]
    )


def _add_self_merge_source_aliases(
    target_renamed: pa.Table, orig_names: Sequence[str], row_id_name: str
) -> pa.Table:
    columns = list(target_renamed.columns)
    names = list(target_renamed.schema.names)
    for orig in orig_names:
        if orig == row_id_name:
            continue
        target_name = "t.{}".format(orig)
        if target_name in names:
            idx = names.index(target_name)
            columns.append(columns[idx])
            names.append("s.{}".format(orig))
    return pa.table(columns, names=names)
