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

"""Read and write the cross-language ``SplitSerializer`` v1 binary format.

This is the stable bridge between Java, PyPaimon and ``pypaimon_rust``. It
supports DataSplit, IndexedSplit (including scores on the Python side),
QueryAuthSplit with the captured rules, and
the current DataSplit v9/DataFileMeta v21 layout. The reader remains compatible
with DataSplit v8.
"""

from typing import List, Optional

from pypaimon.common.binary_io import BinaryReader, BinaryWriter
from pypaimon.common.data_file_meta_serializer import (
    DATA_FILE_ARITY, deserialize_data_file_meta, serialize_data_file_meta, serialize_row)
from pypaimon.globalindex.indexed_split import IndexedSplit
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.read.query_auth_split import QueryAuthSplit
from pypaimon.read.split import DataSplit, Split
from pypaimon.schema.data_types import DataField
from pypaimon.table.row.generic_row import GenericRowDeserializer
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.utils.path import to_file_io_path
from pypaimon.utils.range import Range

# Frame magics/versions, mirroring the Rust/Java constants.
_SPLIT_SER_MAGIC = 0x53504C49545F5631  # "SPLIT_V1"
_SPLIT_SER_VERSION = 1
_TYPE_DATA_SPLIT = 1
_TYPE_INDEXED_SPLIT = 3
_TYPE_QUERY_AUTH_SPLIT = 5
_INDEXED_SPLIT_MAGIC = -938472394838495695
_INDEXED_SPLIT_VERSION = 1
_SPLIT_MAGIC = -2394839472490812314
_DFM_ARITY_BY_VERSION = {8: 20, 9: 21}
_SPLIT_VERSION = 9

assert DATA_FILE_ARITY == max(_DFM_ARITY_BY_VERSION.values())


def serialize_split_v1(split: Split, include_scores: bool = True) -> bytes:
    """Serialize a Python DataSplit/IndexedSplit as SplitSerializer v1.

    ``include_scores=False`` is used by the Rust read bridge because native
    DataSplit models row ranges but not vector scores. Scores stay attached to
    the original Python IndexedSplit and are never needed to select rows.
    """
    writer = BinaryWriter()
    writer.i64(_SPLIT_SER_MAGIC)
    writer.i32(_SPLIT_SER_VERSION)
    if isinstance(split, QueryAuthSplit):
        writer.i32(_TYPE_QUERY_AUTH_SPLIT)
        writer.take(serialize_split_v1(split.split, include_scores))
        _write_auth_result(writer, split.auth_result)
    elif isinstance(split, IndexedSplit):
        data_split = split.data_split()
        if not isinstance(data_split, DataSplit):
            raise TypeError(
                "IndexedSplit must directly wrap a DataSplit for native serialization")
        writer.i32(_TYPE_INDEXED_SPLIT)
        writer.i64(_INDEXED_SPLIT_MAGIC)
        writer.i32(_INDEXED_SPLIT_VERSION)
        _write_datasplit_body(writer, data_split)
        ranges = split.row_ranges()
        writer.i32(len(ranges))
        for row_range in ranges:
            if row_range.from_ > row_range.to:
                raise ValueError(
                    "row range from %d exceeds to %d"
                    % (row_range.from_, row_range.to))
            writer.i64(row_range.from_)
            writer.i64(row_range.to)
        scores = split.scores()
        if include_scores and scores is not None:
            writer.u8(1)
            writer.i32(len(scores))
            for score in scores:
                writer.f32(score)
        else:
            writer.u8(0)
    elif isinstance(split, DataSplit):
        writer.i32(_TYPE_DATA_SPLIT)
        _write_datasplit_body(writer, split)
    else:
        raise TypeError(
            "SplitSerializer v1 supports DataSplit and IndexedSplit, got %s"
            % type(split).__name__)
    return writer.finish()


def _write_auth_result(writer, result):
    writer.u8(result is not None)
    if result is None:
        return

    def string(value):
        if value is None:
            writer.i32(-1)
        else:
            encoded = value.encode('utf-8')
            writer.i32(len(encoded))
            writer.take(encoded)

    writer.u8(result.filter is not None)
    if result.filter is not None:
        writer.i32(len(result.filter))
        for rule in result.filter:
            string(rule)
    writer.u8(result.column_masking is not None)
    if result.column_masking is not None:
        writer.i32(len(result.column_masking))
        for column in sorted(result.column_masking, key=lambda name: name.encode('utf-16-be')):
            string(column)
            string(result.column_masking[column])


def _write_datasplit_body(writer: BinaryWriter, split: DataSplit):
    files = list(split.files)
    bucket_path = (
        split.bucket_path
        if split.bucket_path is not None else _common_bucket_path(files))
    writer.i64(_SPLIT_MAGIC)
    writer.i32(_SPLIT_VERSION)
    writer.i64(-1 if split.snapshot_id is None else split.snapshot_id)
    partition = serialize_row(split.partition)
    writer.i32(len(partition))
    writer.take(partition)
    writer.i32(split.bucket)
    writer.java_utf(bucket_path)
    if split.total_buckets is None:
        writer.u8(0)
    else:
        writer.u8(1)
        writer.i32(split.total_buckets)
    writer.i32(0)  # deprecated beforeFiles
    writer.u8(0)  # beforeDeletionFiles = null
    writer.i32(len(files))
    for data_file in files:
        row = serialize_data_file_meta(data_file, bucket_path)
        writer.i32(len(row))
        writer.take(row)
    _write_deletion_list(writer, split.data_deletion_files, len(files))
    writer.u8(1 if split.is_streaming else 0)
    writer.u8(1 if split.raw_convertible else 0)


def _common_bucket_path(files: List[DataFileMeta]) -> str:
    """Find a shared path only when every file path is unambiguous.

    When Python planning has produced files from different directories, each
    exact path is written as DataFileMeta.external_path instead.
    """
    if not files:
        return ''
    parents = []
    for data_file in files:
        if data_file.external_path:
            return ''
        file_path = data_file.file_path
        suffix = '/' + data_file.file_name
        if not file_path or not file_path.endswith(suffix):
            return ''
        parents.append(file_path[:-len(suffix)])
    first = parents[0]
    return first if all(path == first for path in parents) else ''


def _write_deletion_list(writer: BinaryWriter, deletion_files, file_count: int):
    if deletion_files is None:
        writer.u8(0)
        return
    if len(deletion_files) != file_count:
        raise ValueError(
            "deletion-file count %d does not match data-file count %d"
            % (len(deletion_files), file_count))
    writer.u8(1)
    writer.i32(len(deletion_files))
    for deletion_file in deletion_files:
        if deletion_file is None:
            writer.u8(0)
            continue
        writer.u8(1)
        writer.java_utf(deletion_file.dv_index_path)
        writer.i64(deletion_file.offset)
        writer.i64(deletion_file.length)
        writer.i64(
            -1 if deletion_file.cardinality is None
            else deletion_file.cardinality)


def deserialize_split_v1(data: bytes, partition_fields: List[DataField],
                         key_fields: Optional[List[DataField]] = None) -> Split:
    """Rebuild a pypaimon ``DataSplit`` (or ``IndexedSplit``) from ``Split.serialize()`` bytes.

    ``key_fields`` (trimmed primary keys) decode per-file min/max keys for PK
    merge-on-read; None for append tables.
    """
    r = BinaryReader(data)
    split = _read_split_frame(r, partition_fields, key_fields)
    r.finish()
    return split


def _read_split_frame(r, partition_fields, key_fields, depth=0):
    if depth >= 32:
        raise ValueError('QueryAuthSplit nesting exceeds 32')
    magic = r.i64()
    if magic != _SPLIT_SER_MAGIC:
        raise ValueError("bad SplitSerializer magic %d" % magic)
    version = r.i32()
    if version != _SPLIT_SER_VERSION:
        raise ValueError(
            "unsupported SplitSerializer version %d (expected %d)" % (version, _SPLIT_SER_VERSION))
    type_id = r.i32()
    if type_id == _TYPE_QUERY_AUTH_SPLIT:
        split = QueryAuthSplit(
            _read_split_frame(r, partition_fields, key_fields, depth + 1),
            _read_auth_result(r))
    elif type_id == _TYPE_DATA_SPLIT:
        split = _read_datasplit_body(r, partition_fields, key_fields)
    elif type_id == _TYPE_INDEXED_SPLIT:
        imagic = r.i64()
        if imagic != _INDEXED_SPLIT_MAGIC:
            raise ValueError("bad IndexedSplit magic %d" % imagic)
        iversion = r.i32()
        if iversion != _INDEXED_SPLIT_VERSION:
            raise ValueError(
                "unsupported IndexedSplit version %d (expected %d)" % (iversion, _INDEXED_SPLIT_VERSION))
        data_split = _read_datasplit_body(r, partition_fields, key_fields)
        # row_ranges select which global row ids to read -- must be preserved,
        # else the reader scans the whole file instead of the ANN/row-id result.
        range_count = r.i32()
        if range_count < 0:
            raise ValueError("negative IndexedSplit row-range count")
        row_ranges = []
        for _ in range(range_count):
            from_, to = r.i64(), r.i64()
            if from_ > to:
                raise ValueError(
                    "row range from %d exceeds to %d" % (from_, to))
            row_ranges.append(Range(from_, to))
        scores = _read_scores(r)
        split = IndexedSplit(data_split, row_ranges, scores)
    else:
        raise ValueError("unsupported split type id %d" % type_id)
    return split


def _read_auth_result(reader):
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult

    if reader.u8() == 0:
        return None

    def count(multiplier):
        size = reader.i32()
        if size < 0 or size > reader.remaining // (4 * multiplier):
            raise ValueError('invalid QueryAuthSplit rule count')
        return size

    def string():
        size = reader.i32()
        if size < 0:
            raise ValueError('NULL authorization rule in QueryAuthSplit')
        return reader.take(size).decode('utf-8')

    filters = [string() for _ in range(count(1))] if reader.u8() else None
    masks = None
    if reader.u8():
        masks = {}
        for _ in range(count(2)):
            # Python 3.6/3.7 dict comprehensions evaluate values before keys.
            column = string()
            masks[column] = string()
    return TableQueryAuthResult(filters, masks)


def _read_scores(r: BinaryReader) -> Optional[List[float]]:
    if r.u8() == 0:
        return None
    count = r.i32()
    if count < 0:
        raise ValueError("negative IndexedSplit score count")
    return [r.f32() for _ in range(count)]


def _read_datasplit_body(r: BinaryReader, partition_fields: List[DataField],
                         key_fields: Optional[List[DataField]] = None) -> DataSplit:
    if r.i64() != _SPLIT_MAGIC:
        raise ValueError("bad DataSplit magic")
    version = r.i32()
    if version not in _DFM_ARITY_BY_VERSION:
        raise ValueError(
            "unsupported DataSplit version %d (expected 8 or 9)" % version)
    snapshot_id = r.i64()   # scanned snapshot; row-id conflict detection needs it
    partition = GenericRowDeserializer.from_bytes(r.take(r.i32()), partition_fields)
    bucket = r.i32()
    bucket_path = r.java_utf()
    total_buckets = r.i32() if r.u8() != 0 else None
    if r.i32() != 0:                      # deprecated beforeFiles; Java rejects non-empty
        raise ValueError("cannot deserialize a split with before files")
    if r.u8() != 0:                       # beforeDeletionFiles must be null
        raise ValueError("cannot deserialize a split with before deletion files")
    file_count = r.i32()
    if file_count < 0:
        raise ValueError("negative DataSplit file count")
    arity = _DFM_ARITY_BY_VERSION[version]
    files = [deserialize_data_file_meta(r.take(r.i32()), key_fields, bucket_path=bucket_path, arity=arity)
             for _ in range(file_count)]
    data_deletion_files = _read_deletion_list(r)
    is_streaming = r.u8() != 0
    raw_convertible = r.u8() != 0
    return DataSplit(
        files=files,
        partition=partition,
        bucket=bucket,
        raw_convertible=raw_convertible,
        is_streaming=is_streaming,
        data_deletion_files=data_deletion_files,
        snapshot_id=snapshot_id,
        bucket_path=bucket_path,
        total_buckets=total_buckets,
    )


def _read_deletion_list(r: BinaryReader) -> Optional[List[Optional[DeletionFile]]]:
    if r.u8() == 0:
        return None
    result: List[Optional[DeletionFile]] = []
    count = r.i32()
    if count < 0:
        raise ValueError("negative deletion-file count")
    for _ in range(count):
        if r.u8() == 0:
            result.append(None)
            continue
        path = r.java_utf()
        offset, length, cardinality = r.i64(), r.i64(), r.i64()
        result.append(DeletionFile(
            dv_index_path=to_file_io_path(path),
            offset=offset,
            length=length,
            cardinality=None if cardinality == -1 else cardinality,
        ))
    return result
