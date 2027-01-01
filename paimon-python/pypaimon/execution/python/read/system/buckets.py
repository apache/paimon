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

from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.read.system.files import _render_partition


_TIMESTAMP_TYPE = pyarrow.timestamp("ms")


def build_rows(table, predicate) -> pyarrow.Table:
    snapshot = table.resolve_snapshot()
    if snapshot is None:
        return _empty_table()

    entries = ManifestFileManager(table).read_snapshot(snapshot)

    _NULL = object()

    bucket_map: dict = {}
    for entry in entries:
        raw_key = tuple(
            (field.name, _NULL if value is None else value)
            for field, value in zip(
                entry.partition.fields, entry.partition.values))
        bucket_id = int(entry.bucket)
        key = (raw_key, bucket_id)

        stats = bucket_map.get(key)
        if stats is None:
            stats = {
                "partition": _render_partition(entry.partition),
                "bucket": bucket_id,
                "record_count": 0,
                "file_size_in_bytes": 0,
                "file_count": 0,
                "last_update_time": None,
            }
            bucket_map[key] = stats

        stats["record_count"] += int(entry.file.row_count)
        stats["file_size_in_bytes"] += int(entry.file.file_size)
        stats["file_count"] += 1
        ct_ms = None if entry.file.creation_time is None else entry.file.creation_time.get_millisecond()
        if ct_ms is not None:
            if (stats["last_update_time"] is None
                    or ct_ms > stats["last_update_time"]):
                stats["last_update_time"] = ct_ms

    sorted_keys = sorted(
        bucket_map.keys(),
        key=lambda k: (
            bucket_map[k]["partition"] or "",
            k[1]))

    partition_strings: List[Optional[str]] = []
    buckets: List[int] = []
    record_counts: List[int] = []
    file_sizes: List[int] = []
    file_counts: List[int] = []
    last_update_times: List[Optional[int]] = []

    for key in sorted_keys:
        stats = bucket_map[key]
        partition_strings.append(stats["partition"])
        buckets.append(stats["bucket"])
        record_counts.append(stats["record_count"])
        file_sizes.append(stats["file_size_in_bytes"])
        file_counts.append(stats["file_count"])
        last_update_times.append(stats["last_update_time"])

    return pyarrow.table({
        "partition": pyarrow.array(
            partition_strings, type=pyarrow.string()),
        "bucket": pyarrow.array(buckets, type=pyarrow.int32()),
        "record_count": pyarrow.array(
            record_counts, type=pyarrow.int64()),
        "file_size_in_bytes": pyarrow.array(
            file_sizes, type=pyarrow.int64()),
        "file_count": pyarrow.array(file_counts, type=pyarrow.int64()),
        "last_update_time": pyarrow.array(
            last_update_times, type=_TIMESTAMP_TYPE),
    })


def _empty_table() -> pyarrow.Table:
    return pyarrow.table({
        "partition": pyarrow.array([], type=pyarrow.string()),
        "bucket": pyarrow.array([], type=pyarrow.int32()),
        "record_count": pyarrow.array([], type=pyarrow.int64()),
        "file_size_in_bytes": pyarrow.array([], type=pyarrow.int64()),
        "file_count": pyarrow.array([], type=pyarrow.int64()),
        "last_update_time": pyarrow.array([], type=_TIMESTAMP_TYPE),
    })
