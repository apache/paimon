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

"""Adapt Rust file metadata to the public Python value types."""

from pypaimon.common.data_file_meta_serializer import decode_key
from pypaimon.utils.path import to_file_io_path


def partition_row(data, fields):
    from pypaimon.schema.data_types import DataField
    from pypaimon.execution.common.generic_row_codec import GenericRowDeserializer

    return GenericRowDeserializer.from_bytes(data, [DataField.from_dict(field) for field in fields])


def data_file(value, *, bucket_path=None, file_path=None, drop_stats=False):
    from pypaimon.data.timestamp import Timestamp
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    from pypaimon.manifest.schema.simple_stats import SimpleStats
    from pypaimon.table.row.binary_row import BinaryRow

    def stats(raw):
        from pypaimon.schema.data_types import DataField
        fields = [DataField.from_dict(field) for field in raw.fields or ()]
        low, high = BinaryRow(raw.min_values, fields), BinaryRow(raw.max_values, fields)
        nulls = raw.null_counts
        return SimpleStats(low, high, None if fields and len(low) and not nulls else nulls)

    key_stats = stats(value.key_stats)
    key_fields = key_stats.min_values.fields
    value_stats = SimpleStats.empty_stats() if drop_stats else stats(value.value_stats)
    created = value.creation_time
    file = DataFileMeta(
        value.file_name, value.file_size, value.row_count,
        decode_key(value.min_key, key_fields),
        decode_key(value.max_key, key_fields),
        key_stats, value_stats, value.min_sequence_number,
        value.max_sequence_number, value.schema_id, value.level, value.extra_files,
        creation_time=None if created is None else Timestamp(round(created.timestamp() * 1000)),
        delete_row_count=value.delete_row_count, embedded_index=value.embedded_index,
        file_source=value.file_source, value_stats_cols=value.value_stats_cols,
        external_path=value.external_path, first_row_id=value.first_row_id,
        write_cols=value.write_cols, write_cols_sequences=value.column_max_sequence_numbers,
        physical_columns=value.physical_columns)
    if file_path is not None:
        file.logical_path = file_path
        file.file_path = to_file_io_path(file_path)
    elif file.external_path:
        file.file_path = file.physical_path()
    elif bucket_path is not None:
        file.file_path = to_file_io_path(bucket_path.rstrip('/') + '/' + file.file_name)
    return file


def index_file(value):
    from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
    from pypaimon.index.deletion_vector_meta import DeletionVectorMeta
    from pypaimon.index.index_file_meta import IndexFileMeta

    ranges = value.deletion_vectors_ranges()
    if ranges is not None:
        ranges = {name: DeletionVectorMeta(name, dv.offset, dv.length, dv.cardinality)
                  for name, dv in ranges.items()}
    meta = value.global_index_meta()
    if meta is not None:
        meta = GlobalIndexMeta(meta.row_range_start, meta.row_range_end, meta.index_field_id,
                               meta.extra_field_ids, meta.index_meta, meta.source_meta)
    return IndexFileMeta(value.index_type(), value.file_name(), value.file_size(), value.row_count(),
                         ranges, value.external_path(), meta)


class SplitMetadata:
    """Lazy property access for split diagnostics and explicit Python selections."""

    __slots__ = ('_split',)

    def __init__(self, split):
        self._split = split

    @property
    def partition(self):
        return partition_row(self._split.partition_bytes(), self._split.partition_fields())

    @property
    def files(self):
        bucket = self._split.bucket_path()
        return [data_file(file, bucket_path=bucket) for file in self._split.data_files()]

    @property
    def file_paths(self):
        return [to_file_io_path(file.path) for file in self._split.files()]

    @property
    def data_deletion_files(self):
        from pypaimon.table.source.deletion_file import DeletionFile
        files = self._split.deletion_files()
        return files and [DeletionFile(*file) if file else None for file in files]

    @property
    def file_size(self):
        return self._split.total_size()

    @property
    def row_count(self):
        return self._split.row_count()

    @property
    def bucket(self):
        return self._split.bucket()

    @property
    def is_streaming(self):
        return self._split.is_streaming()

    @property
    def snapshot_id(self):
        return self._split.snapshot_id()

    @property
    def raw_convertible(self):
        return self._split.raw_convertible()

    def merged_row_count(self):
        return self._split.merged_row_count()
