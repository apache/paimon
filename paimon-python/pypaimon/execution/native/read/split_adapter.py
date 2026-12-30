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

"""Convert public Python split values for Native execution."""

from functools import cached_property

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.native.file_metadata import data_file
from pypaimon.read import split_serializer
from pypaimon.read.split import DataSplit
from pypaimon.table.row.generic_row import GenericRowDeserializer
from pypaimon.utils.path import to_file_io_path


class _DataSplit(DataSplit):
    """Only materialize file metadata when a Python caller inspects it."""

    def __init__(self, table, split):
        self._source = split
        self._table = getattr(table, "_native", None)
        self._key_fields = table.trimmed_primary_keys_fields
        self._partition_fields = table.partition_keys_fields
        self._bucket = split.bucket()
        self.raw_convertible = split.raw_convertible()
        self.snapshot_id = split.snapshot_id()
        self.is_streaming = split.is_streaming()
        self.bucket_path = split.bucket_path()
        self.total_buckets = split.total_buckets()

    @property
    def row_count(self):
        # IndexedSplit owns the selection. Its inner DataSplit reports physical rows.
        if '_files' not in vars(self) and self._source.row_ranges() is None:
            return self._source.row_count()
        return super().row_count

    @property
    def file_size(self):
        if '_files' not in vars(self):
            return self._source.total_size()
        return super().file_size

    def merged_row_count(self):
        if (vars(self).keys().isdisjoint(('_files', 'data_deletion_files'))
                and self._source.row_ranges() is None
                and self.raw_convertible == self._source.raw_convertible()
                and self.is_streaming == self._source.is_streaming()):
            return self._source.merged_row_count()
        return super().merged_row_count()

    @cached_property
    def _partition(self):
        return GenericRowDeserializer.from_bytes(self._source.partition_bytes(), self._partition_fields)

    @cached_property
    def data_deletion_files(self):
        from pypaimon.table.source.deletion_file import DeletionFile
        deletions = self._source.deletion_files()
        return None if deletions is None else [
            None if d is None else DeletionFile(to_file_io_path(d[0]), *d[1:]) for d in deletions]

    @cached_property
    def _files(self):
        return [data_file(f, self._key_fields, self.bucket_path) for f in self._source.data_files(self._table)]


def from_native_split(table, native):
    from pypaimon.globalindex.indexed_split import IndexedSplit
    from pypaimon.utils.range import Range

    split = _DataSplit(table, native)
    ranges = native.row_ranges()
    if ranges is not None:
        split = IndexedSplit(split, [Range(*r) for r in ranges], native.scores())
    split._native_split = native
    return _with_auth(split, native)


def _with_auth(split, native):
    auth = native.auth_result()
    if auth is None:
        return split
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.read.query_auth_split import QueryAuthSplit
    wrapped = QueryAuthSplit(split, TableQueryAuthResult(auth.filter, auth.column_masking))
    wrapped._native_split = native
    return wrapped


def _captured_split(split):
    """Share the reuse check between reads and row ID routing."""
    from pypaimon.globalindex.indexed_split import IndexedSplit
    from pypaimon.read.query_auth_split import QueryAuthSplit

    native = getattr(split, '_native_split', None)
    if native is None:
        return None
    if isinstance(split, QueryAuthSplit):
        auth = native.auth_result()
        if (auth is None or split.auth_result is None or split.auth_result.filter != auth.filter
                or split.auth_result.column_masking != auth.column_masking):
            return None
        split = split.split
    if isinstance(split, IndexedSplit):
        if [(r.from_, r.to) for r in split.row_ranges()] != native.row_ranges() or split.scores() != native.scores():
            return None
        split = split.data_split()
    if not isinstance(split, _DataSplit):
        # Format, object and raw SDK splits have no Python DataSplit view.
        return native
    if (split._source is native
            and split.snapshot_id == native.snapshot_id()
            and split.bucket_path == native.bucket_path()
            and split.total_buckets == native.total_buckets()
            and split.is_streaming == native.is_streaming()
            and split.raw_convertible == native.raw_convertible()):
        return native
    return None


def plan_split(split, prepare=None):
    """Reuse an intact native split. Respect Python edits and outer selectors."""
    # Search and mutation plans can replace the physical file and deletion lists.
    if isinstance(split, _DataSplit) and vars(split).keys().isdisjoint(('_files', '_partition', 'data_deletion_files')):
        native = _captured_split(split)
        if native is not None:
            return native
    from pypaimon_rust.datafusion import Split
    return Split.deserialize(split_serializer.serialize_split_v1(prepare(split) if prepare else split))


def _native_read_split(split, ranges_use_row_ids, table=None):
    """Express Python's file slices with the existing indexed-split selector."""
    from pypaimon.globalindex.indexed_split import IndexedSplit
    from pypaimon.read.query_auth_split import QueryAuthSplit
    from pypaimon.read.sliced_split import SlicedSplit
    from pypaimon.utils.range import Range

    def select_rows(base, ranges):
        if isinstance(base, QueryAuthSplit):
            return QueryAuthSplit(select_rows(base.split, ranges), base.auth_result)
        if isinstance(base, IndexedSplit):
            return select_rows(base.data_split(), Range.and_(base.row_ranges(), ranges))
        return IndexedSplit(base, ranges)

    if isinstance(split, QueryAuthSplit):
        base = _native_read_split(split.split, ranges_use_row_ids, table)
        return split if base is split.split else QueryAuthSplit(base, split.auth_result)
    if isinstance(split, IndexedSplit):
        base = _native_read_split(split.data_split(), ranges_use_row_ids, table)
        return split if base is split.data_split() else select_rows(base, split.row_ranges())
    if not isinstance(split, SlicedSplit):
        return split
    if ranges_use_row_ids is None and table is not None:
        ranges_use_row_ids = (table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
                              or table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED))
    if ranges_use_row_ids is None:
        raise ValueError('Native file-slice conversion requires the reader row-tracking mode')
    ranges = []
    offset = 0
    slices = split.shard_file_idx_map()
    for file in split.files:
        start, end = slices.get(file.file_name, (0, file.row_count))
        start, end = max(0, start), min(file.row_count, end)
        if start < end:
            base = file.first_row_id if ranges_use_row_ids else offset
            if base is None:
                raise ValueError("Row-tracked file '%s' is missing first_row_id" % file.file_name)
            ranges.append(Range(base + start, base + end - 1))
        offset += file.row_count
    return select_rows(_native_read_split(split.data_split(), ranges_use_row_ids, table), ranges)


def native_split_from_python(split, *, ranges_use_row_ids=None, table=None):
    """Convert a Python-planned split for the Rust reader.

    Vector scores intentionally stay on the Python IndexedSplit. Rust needs
    only its row ranges to perform the physical read. File slices need the
    reader's tracking mode to map their local offsets to those ranges.
    """
    from pypaimon.table.format.format_data_split import FormatDataSplit
    from pypaimon.table.object.object_split import ObjectSplit
    if isinstance(split, (FormatDataSplit, ObjectSplit)):
        raise ValueError("Native reads require splits planned by the native table")
    data = split_serializer.serialize_split_v1(
        _native_read_split(split, ranges_use_row_ids, table), include_scores=False)
    from pypaimon_rust.datafusion import Split as NativeSplit
    return NativeSplit.deserialize(data)


def read_split(split, ranges_use_row_ids=None, *, table=None):
    # Inspecting files does not change a read selection. Re-encoding a native
    # diff as a Java DataSplit would discard the before-image of the bucket.
    native = _captured_split(split)
    if native is not None:
        return native
    from pypaimon_rust import Split
    if isinstance(split, Split):
        return split
    return native_split_from_python(split, ranges_use_row_ids=ranges_use_row_ids, table=table)


class NativeRowIdReadIndex:
    """Keep the captured files and authorization in Rust between batches."""

    def __init__(self, splits):
        from pypaimon.read.plan import Plan
        from pypaimon_rust import Plan as NativePlan, RowIdReadIndex

        plan = splits._read_input() if isinstance(splits, Plan) else splits
        if not isinstance(plan, NativePlan):
            plan = [read_split(split, True) for split in plan]
        self._index = RowIdReadIndex(plan)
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
