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

from typing import Callable, List, Optional, TYPE_CHECKING, cast


if TYPE_CHECKING:
    from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.table import Table
    from pypaimon.table.paths import TablePaths


_SNAPSHOT_UNSET = cast(Optional["Snapshot"], object())


class TableMetadataReader:
    def __init__(self, table: "Table"):
        self._table = table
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

    def index_entries(
            self, snapshot: Optional["Snapshot"] = _SNAPSHOT_UNSET,
            entry_filter: Optional[Callable[["IndexManifestEntry"], bool]] = None) -> List["IndexManifestEntry"]:
        """Omit snapshot for the branch head. An explicit None selects an empty view."""
        if snapshot is _SNAPSHOT_UNSET:
            snapshot = self._table.latest_snapshot()
        if snapshot is None:
            return []
        entries = self._table.index_manifest_file_reader().read_snapshot(snapshot)
        return entries if entry_filter is None else [entry for entry in entries if entry_filter(entry)]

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

    def path_factory(self) -> 'TablePaths':
        if self._paths is None:
            self._paths = self._table.path_factory()
        return self._paths

    def check_manifest_exists(self, name: str) -> None:
        self._table.file_io.get_file_status(f"{self.path_factory().manifest_path()}/{name}")

    def partition_spec(self, partition) -> dict:
        raise NotImplementedError

    def data_file_path(self, entry) -> str:
        raise NotImplementedError
