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


"""Access to versioned and physical metadata without exposing storage managers."""

from typing import List, Optional, TYPE_CHECKING


if TYPE_CHECKING:
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.table import Table
    from pypaimon.utils.file_store_path_factory import FileStorePathFactory


class TableMetadataReader:
    def __init__(self, table: "Table"):
        self._table = table
        self.options = table.options
        self._paths = None

    def schema(self, schema_id: int) -> Optional["TableSchema"]:
        return self._table.schema_manager.get_schema(schema_id)

    def latest_schema(self) -> Optional["TableSchema"]:
        return self._table.schema_manager.latest()

    def list_schemas(self, limit: Optional[int] = None) -> List["TableSchema"]:
        return self._table.schema_manager.list_all(limit)

    def snapshot_manager(self):
        raise NotImplementedError

    def tag_manager(self):
        raise NotImplementedError

    def consumer_manager(self):
        raise NotImplementedError

    def changelog_manager(self):
        raise NotImplementedError

    def snapshot(self, snapshot_id: int) -> Optional["Snapshot"]:
        """Look up a retained snapshot, returning None if it has expired."""
        return self.snapshot_manager().get_snapshot_by_id(snapshot_id)

    def list_snapshots(self, limit: Optional[int] = None) -> List["Snapshot"]:
        return self.snapshot_manager().list_snapshots(limit)

    def consumers(self):
        return self.consumer_manager().consumers()

    def snapshot_view(self, snapshot_id: Optional[int]):
        """An explicit version selects historical fields. Pinning alone keeps the table schema."""
        table = self._table
        snapshot = table.latest_snapshot() if snapshot_id is None else table.snapshot(snapshot_id)
        if snapshot_id is not None and snapshot.schema_id != table.schema().id:
            if snapshot.schema_id is None:
                raise ValueError(f"Snapshot {snapshot.id} does not contain a schema ID.")
            from pypaimon.snapshot.time_travel_util import full_snapshot_options
            table = table.copy(full_snapshot_options(table.schema().options, snapshot))
            if table.schema().id != snapshot.schema_id:
                raise ValueError(f"Schema {snapshot.schema_id} not found for snapshot {snapshot_id}.")
        return snapshot, table._copy_with_snapshot(snapshot)

    def load_system_table(self, name):
        return None

    def new_snapshot_commit(self):
        raise NotImplementedError

    def path_factory(self) -> 'FileStorePathFactory':
        from pypaimon.utils.file_store_path_factory import FileStorePathFactory

        if self._paths is None:
            self._paths = FileStorePathFactory.from_table(self._table)
        return self._paths

    def _create_external_paths(self) -> List[str]:
        from pypaimon.utils.file_store_path_factory import FileStorePathFactory
        return FileStorePathFactory.external_paths_for(self.options)

    def check_manifest_exists(self, name: str) -> None:
        self._table.file_io.get_file_status(f"{self.path_factory().manifest_path()}/{name}")

    def partition_spec(self, partition) -> dict:
        values = self.path_factory()._canonical_partition(tuple(partition.values))
        return dict(zip(self._table.partition_keys, values))

    def data_file_path(self, entry) -> str:
        if entry.file.external_path is not None:
            return entry.file.external_path
        # Display the logical bucket path before filesystem URI conversions.
        from pypaimon.utils.path import resolve_path
        relative = self.path_factory().relative_bucket_path(
            tuple(entry.partition.values), int(entry.bucket), canonical_partition=True)
        bucket = resolve_path(self._table.location(), relative)
        return bucket.rstrip('/') + '/' + entry.file.file_name
