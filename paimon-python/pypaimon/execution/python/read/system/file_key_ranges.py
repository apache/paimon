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

import pyarrow

from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.table_paths import manifest_data_file_path
from pypaimon.execution.python.read.system.files import (
    _render_key,
    _render_partition,
)
from pypaimon.utils.path import format_identifier


def build_rows(table, predicate) -> pyarrow.Table:
    snapshot = table.resolve_snapshot()
    if snapshot is None:
        return _empty_table()

    entries = ManifestFileManager(table).read_snapshot(snapshot, drop_stats=False)

    rows = {
        "partition": [],
        "bucket": [],
        "file_path": [],
        "file_format": [],
        "schema_id": [],
        "level": [],
        "record_count": [],
        "file_size_in_bytes": [],
        "min_key": [],
        "max_key": [],
        "first_row_id": [],
    }

    paths = table.path_factory()
    for entry in entries:
        meta = entry.file
        rows["partition"].append(_render_partition(entry.partition))
        rows["bucket"].append(int(entry.bucket))
        rows["file_path"].append(manifest_data_file_path(paths, entry))
        rows["file_format"].append(format_identifier(meta.file_name))
        rows["schema_id"].append(int(meta.schema_id))
        rows["level"].append(int(meta.level))
        rows["record_count"].append(int(meta.row_count))
        rows["file_size_in_bytes"].append(int(meta.file_size))
        rows["min_key"].append(_render_key(meta.min_key))
        rows["max_key"].append(_render_key(meta.max_key))
        rows["first_row_id"].append(
            None if meta.first_row_id is None
            else int(meta.first_row_id))

    return pyarrow.table({
        "partition": pyarrow.array(
            rows["partition"], type=pyarrow.string()),
        "bucket": pyarrow.array(rows["bucket"], type=pyarrow.int32()),
        "file_path": pyarrow.array(
            rows["file_path"], type=pyarrow.string()),
        "file_format": pyarrow.array(
            rows["file_format"], type=pyarrow.string()),
        "schema_id": pyarrow.array(
            rows["schema_id"], type=pyarrow.int64()),
        "level": pyarrow.array(rows["level"], type=pyarrow.int32()),
        "record_count": pyarrow.array(
            rows["record_count"], type=pyarrow.int64()),
        "file_size_in_bytes": pyarrow.array(
            rows["file_size_in_bytes"], type=pyarrow.int64()),
        "min_key": pyarrow.array(rows["min_key"], type=pyarrow.string()),
        "max_key": pyarrow.array(rows["max_key"], type=pyarrow.string()),
        "first_row_id": pyarrow.array(
            rows["first_row_id"], type=pyarrow.int64()),
    })


def _empty_table() -> pyarrow.Table:
    return pyarrow.table({
        "partition": pyarrow.array([], type=pyarrow.string()),
        "bucket": pyarrow.array([], type=pyarrow.int32()),
        "file_path": pyarrow.array([], type=pyarrow.string()),
        "file_format": pyarrow.array([], type=pyarrow.string()),
        "schema_id": pyarrow.array([], type=pyarrow.int64()),
        "level": pyarrow.array([], type=pyarrow.int32()),
        "record_count": pyarrow.array([], type=pyarrow.int64()),
        "file_size_in_bytes": pyarrow.array([], type=pyarrow.int64()),
        "min_key": pyarrow.array([], type=pyarrow.string()),
        "max_key": pyarrow.array([], type=pyarrow.string()),
        "first_row_id": pyarrow.array([], type=pyarrow.int64()),
    })
