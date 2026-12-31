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


"""Read index manifests through the table's native FileIO."""

from pypaimon.execution.native.file_metadata import index_file
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.manifest.reader import IndexManifestFileReader
from pypaimon.table.row.generic_row import GenericRowDeserializer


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
