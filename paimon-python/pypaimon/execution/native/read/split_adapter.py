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

"""Pass native splits through and transport explicitly supplied Python splits."""

from pypaimon.table.source.indexed_split import split_selections
from pypaimon.common import split_serializer
from pypaimon.table.source.split import DataSplit, is_native_split


class _DataSplit(DataSplit):
    """Restore the lazy Python wrapper stored in older native datasets."""

    def __setstate__(self, state):
        source = state.pop('_source', None)
        if source is not None:
            from pypaimon.table.source.query_auth_split import QueryAuthSplit

            # The old pickle already wraps this physical split with its selectors and auth.
            split = split_serializer.deserialize_split_v1(
                source.serialize(), state.pop('_partition_fields'), state.pop('_key_fields'))
            while isinstance(split, QueryAuthSplit):
                split = split.split
            base, _ = split_selections(split)
            vars(self).update(vars(base))
            state.pop('_native_split', None)
        vars(self).update(state)


def plan_split(split):
    if is_native_split(split):
        return split
    from pypaimon_rust.datafusion import Split
    return Split.deserialize(split_serializer.serialize_split_v1(split))


def read_split(table, split):
    """Return a native Split with all selectors applied in the table's coordinates."""
    if is_native_split(split):
        return split

    from pypaimon.table.source.sliced_split import SlicedSplit
    base, selectors = split_selections(split)
    native = plan_split(base)
    if not selectors:
        return native
    select = table._native_table().select_split
    for selector in selectors:
        if isinstance(selector, SlicedSplit):
            native = select(native, file_slices=selector.shard_file_idx_map())
        else:
            native = select(native, row_ranges=[(r.from_, r.to) for r in selector.row_ranges()])
    return native


def read_splits(table, splits):
    """Pass captured plans through and adapt explicit split lists once per read."""
    from pypaimon_rust import Plan
    from pypaimon.table.source.plan import resolve_read_input

    splits = resolve_read_input(splits)
    if isinstance(splits, Plan):
        return splits
    return [read_split(table, split) for split in splits]


class NativeRowIdReadIndex:
    """Keep the captured files and authorization in Rust between batches."""

    def __init__(self, splits):
        from pypaimon_rust import RowIdReadIndex
        self._index = RowIdReadIndex(splits)
        self._count = self._index.position_count()

    @staticmethod
    def take_indices(found, requested):
        from pypaimon.utils.arrow_utils import as_array
        from pypaimon_rust import RowIdReadIndex
        return RowIdReadIndex.take_indices(as_array(found), as_array(requested))

    def __contains__(self, row_id):
        return row_id in self._index

    def positions(self):
        return self if self._count is not None else None

    def __len__(self):
        return self._count or 0

    def take(self, indices):
        return self._index.row_ids_at(indices)

    def preload_blob_descriptors(self, read, max_bytes):
        return read.preload_blob_descriptors(self._index, max_bytes)

    def read(self, read, row_ids, *, blob_parallelism=None):
        import pyarrow as pa
        from pypaimon.execution.native.read.table_read import _table_reader, arrow_reader, project_reader

        reader = _table_reader(read, blob_parallelism).read_row_ids(
            self._index, pa.array(row_ids, type=pa.int64()))
        with arrow_reader(project_reader(reader, read), read) as batches:
            return batches.read_all()
