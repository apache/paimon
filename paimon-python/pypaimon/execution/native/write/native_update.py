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

from pypaimon.execution.common.merge_inputs import check_merge_backend, _is_table_like, _same_read_view
from pypaimon.execution.common.write import BatchUpdate, StreamUpdate
from pypaimon.execution.native.write.builder import prepare_native
from pypaimon.execution.native.read.builder import _native_read_builder, _predicate_to_native, _with_snapshot
from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import AtomicType, RowType
from pypaimon.snapshot.snapshot import validate_commit_identifier


def worker_update(table, commit_user, plan, *, columns=None, stream=False):
    """A distributed plan carries its own snapshot, independent of the table view."""
    from pypaimon.execution.native.table import _native_table
    native = _native_table(table)
    builder = native.new_stream_write_builder() if stream else native.new_batch_write_builder()
    if commit_user is not None:
        builder.with_commit_user(commit_user)
    update = builder.new_update(update_cols=columns)
    if plan is None:
        return _with_snapshot(table, update)
    from pypaimon_rust import Plan, RowIdPlan
    if not isinstance(plan, (Plan, RowIdPlan)):
        raise ValueError('Row-ID plan and table must use the same execution backend')
    return update.with_plan(plan)


def _simple_projection(table, names):
    if not isinstance(names, (list, tuple)) or not all(isinstance(name, str) for name in names):
        return False
    if len(set(names)) != len(names):
        return False
    return all(name in ('_ROW_ID', '_SEQUENCE_NUMBER') or
               (name in table.field_dict and isinstance(table.field_dict[name].type, AtomicType))
               for name in names)


def shard_updator(table, update, projection, shard, shard_count):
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


def _predicate(predicate):
    return None if predicate is None else prepare_native(_predicate_to_native, predicate)


class _NativeUpdate:
    """Own one SDK update. Only explicitly pinned tables bind a snapshot."""

    def __init__(self, table, commit_user, builder):
        super().__init__(table, commit_user)
        self._update = _with_snapshot(table, builder.new_update())

    @property
    def update_cols(self):
        return self._update.update_columns

    def __getstate__(self):
        return self.table, self.commit_user, self.projection, self.update_cols

    def __setstate__(self, state):
        self.table, self.commit_user, self.projection, columns = state
        self._update = worker_update(self.table, self.commit_user, None, columns=columns,
                                     stream=isinstance(self, StreamUpdate))

    def with_update_type(self, update_cols):
        prepare_native(self._update.with_update_type, list(update_cols))
        return self

    def _shard(self, shard, count):
        return prepare_native(shard_updator, self.table, self._update, self.projection, shard, count)

    def _merge(self, source, on, matched, inserts):
        from pypaimon.execution.common.merge_arrow import _normalize_memory_source
        from pypaimon.execution.native.write.merge_transform import _adapt_spec

        check_merge_backend(self.table, source)
        same_view = _same_read_view(self.table, source)
        source = _native_read_builder(source) if _is_table_like(source) else _normalize_memory_source(source)
        return self._update.merge_from(
            source, on=on, same_view=same_view,
            when_matched=[(c.condition, _adapt_spec(c.update)) for c in matched],
            when_not_matched=[(c.condition, _adapt_spec(c.insert)) for c in inserts])


class NativeBatchTableUpdate(_NativeUpdate, BatchUpdate):
    def new_update_by_row_id(self):
        return prepare_native(self._update.new_update_by_row_id)

    def update_by_arrow_with_row_id(self, table):
        return prepare_native(self._update.update_by_arrow_with_row_id, table)

    def update_by_arrow_batches_with_row_id(self, tables):
        return prepare_native(self._update.update_by_arrow_batches_with_row_id, tables)

    def upsert_by_key(self, rows, upsert_keys):
        return prepare_native(self._update.upsert_by_key, rows, upsert_keys)

    def update_by_predicate(self, predicate, assignments, read_columns=None):
        return prepare_native(
            self._update.update_by_predicate, _predicate(predicate), dict(assignments),
            read_columns=list(read_columns or ()))

    def delete_by_predicate(self, predicate):
        return prepare_native(self._update.delete_by_predicate, _predicate(predicate))

    def delete_by_row_id(self, row_ids):
        return prepare_native(self._update.delete_by_row_id, row_ids, coerce_sequence=True)

    def merge_into(self, source, *, on, when_matched=(), when_not_matched=()):
        return self._merge(source, on, when_matched, when_not_matched)


class NativeStreamTableUpdate(_NativeUpdate, StreamUpdate):
    def new_update_by_row_id(self, commit_identifier):
        return prepare_native(self._update.new_update_by_row_id, validate_commit_identifier(commit_identifier))

    def update_by_arrow_with_row_id(self, table, commit_identifier):
        identifier = validate_commit_identifier(commit_identifier)
        return prepare_native(self._update.update_by_arrow_with_row_id, table, identifier)

    def upsert_by_key(self, rows, upsert_keys, commit_identifier):
        # The stream committer attaches the identifier to prepared messages.
        validate_commit_identifier(commit_identifier)
        return prepare_native(self._update.upsert_by_key, rows, upsert_keys)

    def update_by_predicate(self, predicate, assignments, commit_identifier, read_columns=None):
        identifier = validate_commit_identifier(commit_identifier)
        return prepare_native(
            self._update.update_by_predicate, _predicate(predicate), dict(assignments), identifier,
            read_columns=list(read_columns or ()))

    def delete_by_predicate(self, predicate, commit_identifier):
        identifier = validate_commit_identifier(commit_identifier)
        return prepare_native(self._update.delete_by_predicate, _predicate(predicate), identifier)

    def delete_by_row_id(self, row_ids, commit_identifier):
        return prepare_native(
            self._update.delete_by_row_id, row_ids, validate_commit_identifier(commit_identifier), coerce_sequence=True)

    def merge_into(self, source, *, on, when_matched=(), when_not_matched=(), commit_identifier):
        validate_commit_identifier(commit_identifier)
        return self._merge(source, on, when_matched, when_not_matched)
