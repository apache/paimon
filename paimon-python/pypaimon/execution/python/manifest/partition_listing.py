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

from dataclasses import dataclass
from typing import Dict

from pypaimon.execution.python.read.system.timestamps import metadata_epoch_millis
from pypaimon.table.row.generic_row import GenericRowSerializer


@dataclass
class PartitionEntry:
    """Serialized partition row, named values and physical file statistics."""
    partition: bytes
    spec: Dict[str, str]
    record_count: int = 0
    file_size_in_bytes: int = 0
    file_count: int = 0
    last_file_creation_time: int = 0
    total_buckets: int = 0


def partition_entries(table, files):
    metadata = table.metadata_reader()
    partitions = {}
    for entry in files:
        key = bytes(GenericRowSerializer.to_bytes(entry.partition))
        stats = partitions.get(key)
        if stats is None:
            stats = PartitionEntry(key, metadata.partition_spec(entry.partition))
            partitions[key] = stats
        stats.record_count += entry.file.row_count
        stats.file_size_in_bytes += entry.file.file_size
        stats.file_count += 1
        if entry.file.creation_time is not None:
            millis = metadata_epoch_millis(entry.file.creation_time.get_millisecond())
            stats.last_file_creation_time = max(stats.last_file_creation_time, millis)
        stats.total_buckets = entry.total_buckets
    return list(partitions.values())
