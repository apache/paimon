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

"""Python global index deletion message preparation."""

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.globalindex.index_file_utils import index_field_ids
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.execution.python.write.global_index_update_checker import build_index_delete_msgs
from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry


def build_global_index_drop(self, partition_filter):
    snapshot = self._table.snapshot_manager().get_latest_snapshot()
    if snapshot is None:
        return []

    target_field_ids = tuple(self._table.field_dict[column].id for column in self._index_columns)

    def should_delete(entry: IndexManifestEntry) -> bool:
        index_file = entry.index_file
        global_meta = index_file.global_index_meta
        if index_file.index_type.lower().strip() != self._index_type or global_meta is None:
            return False
        if index_field_ids(global_meta) != target_field_ids:
            return False
        return partition_filter is None or evaluate(partition_filter, entry.partition)

    entries = IndexManifestFile(self._table).read_snapshot(snapshot, should_delete)
    return build_index_delete_msgs(entries)
