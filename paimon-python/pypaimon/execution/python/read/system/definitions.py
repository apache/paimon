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

"""Logical schemas of the Python metadata readers."""

from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, RowType


BRANCHES = RowType(False, [
    DataField(0, "branch_name", AtomicType("STRING", nullable=False)),
    DataField(1, "create_time", AtomicType("TIMESTAMP(3)", nullable=False)),
])

BUCKETS = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(3, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(4, "file_count", AtomicType("BIGINT", nullable=False)),
    DataField(5, "last_update_time", AtomicType("TIMESTAMP(3)", nullable=True)),
])

CONSUMERS = RowType(False, [
    DataField(0, "consumer_id", AtomicType("STRING", nullable=False)),
    DataField(1, "next_snapshot_id", AtomicType("BIGINT", nullable=False)),
])

FILE_INDEXES = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(4, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(5, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(6, "column_name", AtomicType("STRING", nullable=False)),
    DataField(7, "index_type", AtomicType("STRING", nullable=False)),
    DataField(8, "storage_type", AtomicType("STRING", nullable=False)),
    DataField(9, "index_file_path", AtomicType("STRING", nullable=True)),
    DataField(10, "index_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(11, "index_container_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(12, "is_empty", AtomicType("BOOLEAN", nullable=False)),
])

FILE_KEY_RANGES = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_format", AtomicType("STRING", nullable=False)),
    DataField(4, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(5, "level", AtomicType("INT", nullable=False)),
    DataField(6, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(7, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(8, "min_key", AtomicType("STRING", nullable=True)),
    DataField(9, "max_key", AtomicType("STRING", nullable=True)),
    DataField(10, "first_row_id", AtomicType("BIGINT", nullable=True)),
])

FILES = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_format", AtomicType("STRING", nullable=False)),
    DataField(4, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(5, "level", AtomicType("INT", nullable=False)),
    DataField(6, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(7, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(8, "min_key", AtomicType("STRING", nullable=True)),
    DataField(9, "max_key", AtomicType("STRING", nullable=True)),
    DataField(10, "null_value_counts", AtomicType("STRING", nullable=False)),
    DataField(11, "min_value_stats", AtomicType("STRING", nullable=False)),
    DataField(12, "max_value_stats", AtomicType("STRING", nullable=False)),
    DataField(13, "min_sequence_number", AtomicType("BIGINT", nullable=True)),
    DataField(14, "max_sequence_number", AtomicType("BIGINT", nullable=True)),
    DataField(15, "creation_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    # ``deleteRowCount`` is intentionally camelCase to keep the on-wire
    # column name stable.
    DataField(16, "deleteRowCount", AtomicType("BIGINT", nullable=True)),
    DataField(17, "file_source", AtomicType("STRING", nullable=True)),
    DataField(18, "first_row_id", AtomicType("BIGINT", nullable=True)),
    DataField(
        19,
        "write_cols",
        ArrayType(nullable=True,
                  element_type=AtomicType("STRING", nullable=True))),
])

MANIFESTS = RowType(False, [
    DataField(0, "file_name", AtomicType("STRING", nullable=False)),
    DataField(1, "file_size", AtomicType("BIGINT", nullable=False)),
    DataField(2, "num_added_files", AtomicType("BIGINT", nullable=False)),
    DataField(3, "num_deleted_files", AtomicType("BIGINT", nullable=False)),
    DataField(4, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(5, "min_partition_stats", AtomicType("STRING", nullable=True)),
    DataField(6, "max_partition_stats", AtomicType("STRING", nullable=True)),
    DataField(7, "min_row_id", AtomicType("BIGINT", nullable=True)),
    DataField(8, "max_row_id", AtomicType("BIGINT", nullable=True)),
])

OPTIONS = RowType(False, [
    DataField(0, "key", AtomicType("STRING", nullable=False)),
    DataField(1, "value", AtomicType("STRING", nullable=False)),
])

PARTITIONS = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(2, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(3, "file_count", AtomicType("BIGINT", nullable=False)),
    DataField(4, "last_update_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(5, "created_at", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(6, "created_by", AtomicType("STRING", nullable=True)),
    DataField(7, "updated_by", AtomicType("STRING", nullable=True)),
    DataField(8, "options", AtomicType("STRING", nullable=True)),
    DataField(9, "total_buckets", AtomicType("INT", nullable=False)),
    DataField(10, "done", AtomicType("BOOLEAN", nullable=False)),
    DataField(11, "deleted_record_count", AtomicType("BIGINT", nullable=True)),
])

ROW_RANGES = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=False)),
    DataField(1, "start_row_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "end_row_id", AtomicType("BIGINT", nullable=False)),
    DataField(3, "file_count", AtomicType("BIGINT", nullable=False)),
    DataField(4, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(5, "snapshot_id", AtomicType("BIGINT", nullable=False)),
])

SCHEMAS = RowType(False, [
    DataField(0, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(1, "fields", AtomicType("STRING", nullable=False)),
    DataField(2, "partition_keys", AtomicType("STRING", nullable=False)),
    DataField(3, "primary_keys", AtomicType("STRING", nullable=False)),
    DataField(4, "options", AtomicType("STRING", nullable=False)),
    DataField(5, "comment", AtomicType("STRING", nullable=True)),
    DataField(6, "update_time", AtomicType("TIMESTAMP(3)", nullable=False)),
])

SNAPSHOTS = RowType(False, [
    DataField(0, "snapshot_id", AtomicType("BIGINT", nullable=False)),
    DataField(1, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "commit_user", AtomicType("STRING", nullable=False)),
    DataField(3, "commit_identifier", AtomicType("BIGINT", nullable=False)),
    DataField(4, "commit_kind", AtomicType("STRING", nullable=False)),
    DataField(5, "commit_time", AtomicType("TIMESTAMP(3)", nullable=False)),
    DataField(6, "base_manifest_list", AtomicType("STRING", nullable=False)),
    DataField(7, "delta_manifest_list", AtomicType("STRING", nullable=False)),
    DataField(8, "changelog_manifest_list", AtomicType("STRING", nullable=True)),
    DataField(9, "total_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(10, "delta_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(11, "changelog_record_count", AtomicType("BIGINT", nullable=True)),
    DataField(12, "watermark", AtomicType("BIGINT", nullable=True)),
    DataField(13, "next_row_id", AtomicType("BIGINT", nullable=True)),
    DataField(14, "operation", AtomicType("STRING", nullable=True)),
    DataField(15, "writer_version", AtomicType("STRING", nullable=True)),
])

_DV_RANGE_ROW_TYPE = RowType(True, [
    DataField(0, "f0", AtomicType("STRING", nullable=False)),
    DataField(1, "f1", AtomicType("INT", nullable=False)),
    DataField(2, "f2", AtomicType("INT", nullable=False)),
    DataField(3, "_CARDINALITY", AtomicType("BIGINT", nullable=True)),
])


TABLE_INDEXES = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "index_type", AtomicType("STRING", nullable=False)),
    DataField(3, "file_name", AtomicType("STRING", nullable=False)),
    DataField(4, "file_size", AtomicType("BIGINT", nullable=False)),
    DataField(5, "row_count", AtomicType("BIGINT", nullable=False)),
    DataField(
        6,
        "dv_ranges",
        ArrayType(nullable=True,
                  element_type=_DV_RANGE_ROW_TYPE)),
    DataField(7, "row_range_start", AtomicType("BIGINT", nullable=True)),
    DataField(8, "row_range_end", AtomicType("BIGINT", nullable=True)),
    DataField(9, "index_field_id", AtomicType("INT", nullable=True)),
    DataField(10, "index_field_name", AtomicType("STRING", nullable=True)),
    DataField(11, "scan_snapshot_id", AtomicType("BIGINT", nullable=True)),
])

TAGS = RowType(False, [
    DataField(0, "tag_name", AtomicType("STRING", nullable=False)),
    DataField(1, "snapshot_id", AtomicType("BIGINT", nullable=False)),
    DataField(2, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(3, "commit_time", AtomicType("TIMESTAMP(3)", nullable=False)),
    DataField(4, "record_count", AtomicType("BIGINT", nullable=True)),
    DataField(5, "create_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    DataField(6, "time_retained", AtomicType("STRING", nullable=True)),
])

SYSTEM_SCHEMAS = {
    "branches": BRANCHES,
    "buckets": BUCKETS,
    "consumers": CONSUMERS,
    "file_indexes": FILE_INDEXES,
    "file_key_ranges": FILE_KEY_RANGES,
    "files": FILES,
    "manifests": MANIFESTS,
    "options": OPTIONS,
    "partitions": PARTITIONS,
    "row_ranges": ROW_RANGES,
    "schemas": SCHEMAS,
    "snapshots": SNAPSHOTS,
    "table_indexes": TABLE_INDEXES,
    "tags": TAGS,
}
