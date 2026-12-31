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

from typing import List, Optional

import pyarrow

from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.utils.row_to_string import cast_row_to_string


def build_rows(table, predicate) -> pyarrow.Table:
    snapshot = table.resolve_snapshot()
    if snapshot is None:
        return _empty_table()

    manifests = ManifestListManager(table).read_all(snapshot)

    file_names: List[str] = []
    file_sizes: List[int] = []
    num_added: List[int] = []
    num_deleted: List[int] = []
    schema_ids: List[int] = []
    min_partition_stats: List[Optional[str]] = []
    max_partition_stats: List[Optional[str]] = []
    min_row_ids: List[Optional[int]] = []
    max_row_ids: List[Optional[int]] = []

    for meta in manifests:
        file_names.append(meta.file_name)
        file_sizes.append(int(meta.file_size))
        num_added.append(int(meta.num_added_files))
        num_deleted.append(int(meta.num_deleted_files))
        schema_ids.append(int(meta.schema_id))
        min_partition_stats.append(
            cast_row_to_string(meta.partition_stats.min_values))
        max_partition_stats.append(
            cast_row_to_string(meta.partition_stats.max_values))
        min_row_ids.append(
            None if meta.min_row_id is None else int(meta.min_row_id))
        max_row_ids.append(
            None if meta.max_row_id is None else int(meta.max_row_id))

    return pyarrow.table({
        "file_name": pyarrow.array(file_names, type=pyarrow.string()),
        "file_size": pyarrow.array(file_sizes, type=pyarrow.int64()),
        "num_added_files": pyarrow.array(num_added, type=pyarrow.int64()),
        "num_deleted_files": pyarrow.array(num_deleted, type=pyarrow.int64()),
        "schema_id": pyarrow.array(schema_ids, type=pyarrow.int64()),
        "min_partition_stats": pyarrow.array(
            min_partition_stats, type=pyarrow.string()),
        "max_partition_stats": pyarrow.array(
            max_partition_stats, type=pyarrow.string()),
        "min_row_id": pyarrow.array(min_row_ids, type=pyarrow.int64()),
        "max_row_id": pyarrow.array(max_row_ids, type=pyarrow.int64()),
    })


def _empty_table() -> pyarrow.Table:
    return pyarrow.table({
        "file_name": pyarrow.array([], type=pyarrow.string()),
        "file_size": pyarrow.array([], type=pyarrow.int64()),
        "num_added_files": pyarrow.array([], type=pyarrow.int64()),
        "num_deleted_files": pyarrow.array([], type=pyarrow.int64()),
        "schema_id": pyarrow.array([], type=pyarrow.int64()),
        "min_partition_stats": pyarrow.array([], type=pyarrow.string()),
        "max_partition_stats": pyarrow.array([], type=pyarrow.string()),
        "min_row_id": pyarrow.array([], type=pyarrow.int64()),
        "max_row_id": pyarrow.array([], type=pyarrow.int64()),
    })
