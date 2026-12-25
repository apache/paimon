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
from pypaimon.execution.native.read.file_scan import manifest_entry
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.manifest.reader import IndexManifestFileReader, ManifestFileReader, ManifestListReader
from pypaimon.manifest.schema.manifest_file_meta import ManifestFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.table.row.binary_row import BinaryRow
from pypaimon.table.row.generic_row import GenericRowDeserializer
from pypaimon.write.commit_message_serializer import _index_from_row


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


def bind_stats(file, schema):
    fields = schema.data_file_fields(file.write_cols)
    if file.value_stats_cols is not None:
        fields_by_name = {field.name: field for field in schema.data_file_fields(None) + schema.fields}
        fields = [fields_by_name[name] for name in file.value_stats_cols]
    by_name = {field.name: field for field in schema.fields}
    keys = [by_name[name] for name in schema.primary_keys if name not in schema.partition_keys]
    for stats, columns in ((file.key_stats, keys),
                           (file.value_stats, fields)):
        stats.min_values.fields = stats.max_values.fields = columns
        if columns and len(stats.min_values) and not stats.null_counts:
            stats.null_counts = None


class Manifests(ManifestFileReader):
    def __init__(self, table):
        self.table = table
        self.manifest_path = table.table_path.rstrip('/') + '/manifest'

    def read(self, manifest_file_name, *, drop_stats=True):
        return self._entries(self.table._native_table().read_manifest(manifest_file_name), drop_stats)

    def read_snapshot(self, snapshot, *, drop_stats=True):
        if snapshot is None:
            return []
        entries = self.table._native_table().read_snapshot_entries(_native_snapshot(snapshot))
        return self._entries(entries, drop_stats)

    def _entries(self, values, drop_stats):
        entries = [manifest_entry(self.table, value) for value in values]
        if drop_stats:
            return [entry.copy_without_stats() for entry in entries]
        schemas = {self.table.schema().id: self.table.schema()}
        for entry in entries:
            schema_id = entry.file.schema_id
            if schema_id not in schemas:
                schemas[schema_id] = self.table.metadata_reader().schema(schema_id)
            bind_stats(entry.file, schemas[schema_id])
        return entries


class IndexManifests(IndexManifestFileReader):
    def __init__(self, table):
        self.table = table

    def read(self, index_manifest_name):
        try:
            entries = self.table._native_table().read_index_manifest(index_manifest_name)
        except Exception as exc:
            raise RuntimeError(f"Failed to read index manifest {index_manifest_name}: {exc}") from exc
        return [IndexManifestEntry(kind, GenericRowDeserializer.from_bytes(partition, self.table.partition_keys_fields),
                                   bucket, _index_from_row(file._serialize()))
                for kind, partition, bucket, file in entries]
