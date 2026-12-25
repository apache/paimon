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

from pypaimon.read import split_serializer
from pypaimon.read.split import DataSplit
from pypaimon.table.row.generic_row import GenericRowDeserializer
from pypaimon.utils.path import to_file_io_path


def data_file(value, key_fields, bucket_path=None):
    from pypaimon.data.timestamp import Timestamp
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    from pypaimon.manifest.schema.simple_stats import SimpleStats
    from pypaimon.table.row.binary_row import BinaryRow

    def stats(raw):
        return SimpleStats(BinaryRow(raw.min_values, []), BinaryRow(raw.max_values, []), raw.null_counts)

    created = value.creation_time
    file = DataFileMeta(
        value.file_name, value.file_size, value.row_count,
        split_serializer._decode_key(value.min_key, key_fields),
        split_serializer._decode_key(value.max_key, key_fields),
        stats(value.key_stats), stats(value.value_stats), value.min_sequence_number,
        value.max_sequence_number, value.schema_id, value.level, value.extra_files,
        creation_time=None if created is None else Timestamp(round(created.timestamp() * 1000)),
        delete_row_count=value.delete_row_count, embedded_index=value.embedded_index,
        file_source=value.file_source, value_stats_cols=value.value_stats_cols,
        external_path=value.external_path, first_row_id=value.first_row_id,
        write_cols=value.write_cols, write_cols_sequences=value.column_max_sequence_numbers)
    if file.external_path:
        file.file_path = file.physical_path()
    elif bucket_path is not None:
        file.file_path = to_file_io_path(bucket_path.rstrip('/') + '/' + file.file_name)
    return file


class _DataSplit(DataSplit):
    """Only materialize file metadata when a Python caller inspects it."""

    def __init__(self, table, split):
        from pypaimon.table.source.deletion_file import DeletionFile
        self._source = split
        self._key_fields = table.trimmed_primary_keys_fields
        self._partition = GenericRowDeserializer.from_bytes(split.partition_bytes(), table.partition_keys_fields)
        self._bucket = split.bucket()
        self.raw_convertible = split.raw_convertible()
        self.snapshot_id = split.snapshot_id()
        self.is_streaming = split.is_streaming()
        self.bucket_path = split.bucket_path()
        self.total_buckets = split.total_buckets()
        deletions = split.deletion_files()
        self.data_deletion_files = None if deletions is None else [
            None if d is None else DeletionFile(to_file_io_path(d[0]), *d[1:]) for d in deletions]

    @cached_property
    def _files(self):
        return [data_file(f, self._key_fields, self.bucket_path) for f in self._source.data_files()]


def from_native_split(table, native):
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.globalindex.indexed_split import IndexedSplit
    from pypaimon.read.query_auth_split import QueryAuthSplit
    from pypaimon.utils.range import Range

    split = _DataSplit(table, native)
    ranges = native.row_ranges()
    if ranges is not None:
        split = IndexedSplit(split, [Range(*r) for r in ranges], native.scores())
    auth = native.authorization()
    if auth is not None:
        split = QueryAuthSplit(split, TableQueryAuthResult(*auth))
    split._native_split = native
    return split


def _native_read_split(split, ranges_use_row_ids):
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
        base = _native_read_split(split.split, ranges_use_row_ids)
        return split if base is split.split else QueryAuthSplit(base, split.auth_result)
    if isinstance(split, IndexedSplit):
        base = _native_read_split(split.data_split(), ranges_use_row_ids)
        return split if base is split.data_split() else select_rows(base, split.row_ranges())
    if not isinstance(split, SlicedSplit):
        return split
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
    return select_rows(_native_read_split(split.data_split(), ranges_use_row_ids), ranges)


def native_split_from_python(split, *, ranges_use_row_ids=None):
    """Convert a Python-planned split for the Rust reader.

    Vector scores intentionally stay on the Python IndexedSplit. Rust needs
    only its row ranges to perform the physical read. File slices need the
    reader's tracking mode to map their local offsets to those ranges.
    """
    from pypaimon.table.format.format_data_split import FormatDataSplit
    from pypaimon.table.object.object_split import ObjectSplit
    if isinstance(split, (FormatDataSplit, ObjectSplit)):
        raise ValueError("Native reads require splits planned by the native table")
    data = split_serializer.serialize_split_v1(_native_read_split(split, ranges_use_row_ids), include_scores=False)
    from pypaimon_rust.datafusion import Split as NativeSplit
    return NativeSplit.deserialize(data)
