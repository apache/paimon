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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Lossless metadata adaptation for Core file scans."""

from pypaimon.manifest.schema.manifest_entry import ManifestEntry
from pypaimon.utils.path import to_file_io_path
from pypaimon.execution.native.file_metadata import data_file
from pypaimon.table.row.generic_row import GenericRowDeserializer


def manifest_entries(table, entries, *, native=None, drop_stats=False):
    if native is None:
        native = table._native_table()
    keys = table.trimmed_primary_keys_fields
    fields = table.partition_keys_fields
    result = []
    for entry in entries:
        partition = GenericRowDeserializer.from_bytes(entry.partition, fields)
        file = data_file(entry.file, keys, drop_stats=drop_stats)
        if not file.external_path:
            file.file_path = to_file_io_path(native.data_file_path(entry))
        result.append(ManifestEntry(entry.kind, partition, entry.bucket, entry.total_buckets, file))
    return result


def from_native_file_plan(table, plan):
    return manifest_entries(table, plan.files()), plan.snapshot_id()
