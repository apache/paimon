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

"""Bind file groups to their original table and snapshot before dispatching mutations."""


def normalize_arrow_row_ids(row_ids):
    """Validate identity before casting Arrow chunks for distributed readers and writers."""
    import pyarrow as pa
    if not isinstance(row_ids, (pa.Array, pa.ChunkedArray)) or not pa.types.is_integer(row_ids.type):
        raise TypeError('_ROW_ID input must be an integer Arrow array')
    if row_ids.null_count:
        raise ValueError('_ROW_ID value must not be null.')
    return row_ids.cast(pa.int64(), safe=True)


def capture_row_id_plan(table, plan=None):
    """Reuse a matching scan or capture complete file groups in the selected backend."""
    if plan is not None:
        from pypaimon.table.source.plan import plan_snapshot_id
        snapshot = table.resolve_snapshot()
        if (snapshot.id if snapshot is not None else None) != plan_snapshot_id(plan):
            raise ValueError('Row-ID plan does not belong to the captured snapshot')
    return table._write.create_row_id_plan(table, plan)


def create_shard_update_execution(table, projection, columns, commit_user, shard, shard_count, *, plan=None):
    """Restore a distributed batch request with the coordinator's projection."""
    from pypaimon.write.table_update import BatchTableUpdate
    request = BatchTableUpdate(table, commit_user)
    request.projection = projection
    request.update_cols = columns
    return shard_update(request, shard, shard_count, plan)


def shard_update(request, shard, shard_count, plan=None):
    if not 0 <= shard < shard_count:
        raise ValueError('Shard index must be smaller than a positive shard count')
    if request.update_cols == []:
        raise ValueError('Shard update columns must not be empty')
    return request.table._write.shard_update(request, shard, shard_count, plan)


class RowIdExistenceConflict(RuntimeError):
    """A staged row-ID file no longer matches the current base-file layout."""

    def __init__(self, file_name, first_row_id, row_count, bucket,
                 current_first_row_id=None, current_row_count=None, entry=None):
        self.file_name = file_name
        self.first_row_id = first_row_id
        self.row_count = row_count
        self.bucket = bucket
        self.current_first_row_id = current_first_row_id
        self.current_row_count = current_row_count
        self.entry = entry
        super().__init__(conflict_message(file_name, first_row_id, row_count, bucket,
                                          current_first_row_id, current_row_count))

    def __reduce__(self):
        return type(self), (self.file_name, self.first_row_id, self.row_count, self.bucket,
                            self.current_first_row_id, self.current_row_count, self.entry)


def conflict_message(file_name, first_row_id, row_count, bucket, current_first_row_id, current_row_count):
    first_id_text = 'null' if first_row_id is None else first_row_id
    if current_row_count is None:
        return (
            "Row ID existence conflict: file '{}' references "
            "firstRowId={}, rowCount={} in bucket {}, "
            "but no matching file exists in the current snapshot. "
            "The referenced file may have been rewritten by a "
            "concurrent compaction or removed by an overwrite.".format(
                file_name, first_id_text, row_count, bucket))
    else:
        return (
            "Row ID existence conflict: DELETE for file '{}' references "
            "firstRowId={}, rowCount={} in bucket {}, but the current file "
            "has firstRowId={}, rowCount={}. The file may have been "
            "reassigned by a concurrent commit.".format(
                file_name, first_id_text, row_count, bucket,
                'null' if current_first_row_id is None else current_first_row_id, current_row_count))


def message_snapshot(message):
    """Rust messages expose a method, Python messages a mutable field."""
    snapshot = message.check_from_snapshot
    return snapshot() if callable(snapshot) else snapshot


def check_row_id_conflicts(table, messages, latest_snapshot_id, check_from_snapshot):
    """Check logical writes before a rebase, without opening a publisher."""
    if (any(not isinstance(value, int) or isinstance(value, bool)
            or value <= 0 or value > (1 << 63) - 1
            for value in (latest_snapshot_id, check_from_snapshot))
            or check_from_snapshot > latest_snapshot_id):
        raise ValueError('Row-ID conflict checks require 0 < check-from snapshot <= latest snapshot')
    return table._write.check_row_id_conflicts(table, messages, latest_snapshot_id, check_from_snapshot)
