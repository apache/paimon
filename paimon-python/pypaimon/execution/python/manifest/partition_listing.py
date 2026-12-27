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

from pypaimon.api.api_response import Partition
from pypaimon.table.row.generic_row import GenericRowSerializer


def list_partitions(table):
    snapshot = table.resolve_snapshot()
    if snapshot is None:
        return []

    entries = table.manifest_file_reader().read_snapshot(snapshot)
    metadata = table.metadata_reader()

    partition_map = {}  # serialized partition row -> aggregated stats
    for entry in entries:
        partition_key = GenericRowSerializer.to_bytes(entry.partition)

        if partition_key not in partition_map:
            partition_map[partition_key] = {
                'spec': metadata.partition_spec(entry.partition),
                'record_count': 0,
                'file_size_in_bytes': 0,
                'file_count': 0,
                'last_file_creation_time': 0,
                'buckets': set(),
            }
        stats = partition_map[partition_key]
        stats['record_count'] += entry.file.row_count
        stats['file_size_in_bytes'] += entry.file.file_size
        stats['file_count'] += 1
        if entry.file.creation_time is not None:
            ct = entry.file.creation_time.get_millisecond()
            if ct > stats['last_file_creation_time']:
                stats['last_file_creation_time'] = ct
        stats['buckets'].add(entry.bucket)

    return [
        Partition(
            spec=stats['spec'],
            record_count=stats['record_count'],
            file_size_in_bytes=stats['file_size_in_bytes'],
            file_count=stats['file_count'],
            last_file_creation_time=stats['last_file_creation_time'],
            total_buckets=len(stats['buckets']),
        )
        for stats in partition_map.values()
    ]
