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


"""Physical metadata readers backed by the table's native FileIO."""

from pypaimon.execution.native.metadata import _native_snapshot
from pypaimon.execution.native.read.file_scan import manifest_entries
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.manifest.reader import IndexManifestFileReader, ManifestFileReader, ManifestListReader
from pypaimon.manifest.schema.manifest_file_meta import ManifestFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.table.row.binary_row import BinaryRow
from pypaimon.execution.common.generic_row_codec import GenericRowDeserializer
from pypaimon.execution.native.file_metadata import index_file


class ManifestLists(ManifestListReader):
    def __init__(self, table):
        self.table = table

    def read(self, manifest_list_name, file_size=None):
        fields = self.table.partition_keys_fields
        metas = []
        for meta in self.table._native_table().read_manifest_list(manifest_list_name, file_size):
            low, high, nulls = meta.partition_stats
            stats = SimpleStats(BinaryRow(low, fields), BinaryRow(high, fields), nulls)
            metas.append(ManifestFileMeta(
                meta.file_name, meta.file_size, meta.num_added_files, meta.num_deleted_files, stats,
                meta.schema_id, meta.min_row_id, meta.max_row_id, meta.extra_files, meta.min_bucket,
                meta.max_bucket, meta.min_level, meta.max_level, meta.total_buckets))
        return metas

    def read_all(self, snapshot):
        if snapshot is None:
            return []
        return (self.read(snapshot.base_manifest_list, snapshot.base_manifest_list_size)
                + self.read(snapshot.delta_manifest_list, snapshot.delta_manifest_list_size))


class Manifests(ManifestFileReader):
    def __init__(self, table):
        self.table = table
        self.manifest_path = table.table_path.rstrip('/') + '/manifest'

    def read(self, manifest_file_name, *, drop_stats=True):
        native = self.table._native_table()
        values = native.read_manifest(manifest_file_name, drop_stats=drop_stats)
        return manifest_entries(self.table, values, native=native, drop_stats=drop_stats)

    def read_snapshot(self, snapshot, *, drop_stats=True):
        if snapshot is None:
            return []
        native = self.table._native_table()
        entries = native.read_snapshot_entries(_native_snapshot(snapshot), drop_stats=drop_stats)
        return manifest_entries(self.table, entries, native=native, drop_stats=drop_stats)


class IndexManifests(IndexManifestFileReader):
    def __init__(self, table):
        self.table = table

    def read(self, index_manifest_name):
        try:
            entries = self.table._native_table().read_index_manifest(index_manifest_name)
        except Exception as exc:
            raise RuntimeError(f"Failed to read index manifest {index_manifest_name}: {exc}") from exc
        return [IndexManifestEntry(kind, GenericRowDeserializer.from_bytes(partition, self.table.partition_keys_fields),
                                   bucket, index_file(file))
                for kind, partition, bucket, file in entries]
