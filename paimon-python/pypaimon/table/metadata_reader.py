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

from dataclasses import dataclass
from typing import List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.table import Table


@dataclass(frozen=True)
class _PinnedReadView:
    """Resolved metadata for a worker, independent of its local catalog and FileIO."""

    schema: "TableSchema"
    snapshot: Optional["Snapshot"]
    branch: str
    full_scan: bool = False
    dynamic_option_keys: tuple = ()

    def restore(self, table: "Table") -> "Table":
        if table.current_branch() != self.branch:
            table = table.copy_without_time_travel({"branch": self.branch})
        view = table._with_schema(self.schema)
        view._applied_dynamic_options = {key: self.schema.options.get(key) for key in self.dynamic_option_keys}
        view._read_snapshot = self.snapshot
        if self.full_scan:
            view._read_full_scan = True
        return view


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

    def snapshot(self, snapshot_id: int) -> Optional["Snapshot"]:
        """Look up a retained snapshot, returning None if it has expired."""
        return self._table.snapshot_manager().get_snapshot_by_id(snapshot_id)

    def list_snapshots(self, limit: Optional[int] = None) -> List["Snapshot"]:
        return self._table.snapshot_manager().list_snapshots(limit)

    def pinned_view(self) -> _PinnedReadView:
        """Capture a fixed snapshot, including an explicitly empty read."""
        table = self._table
        if not table.is_snapshot_pinned():
            raise ValueError("The table has no pinned read view")
        return _PinnedReadView(table.schema(), table.resolve_snapshot(), table.current_branch(),
                               getattr(table, '_read_full_scan', False),
                               tuple(getattr(table, '_applied_dynamic_options', ())))

    def consumers(self):
        return self._table.consumer_manager().consumers()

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

    def _path_factory(self):
        if self._paths is None:
            self._paths = self._table.path_factory()
        return self._paths

    def check_manifest_exists(self, name: str) -> None:
        self._table.file_io.get_file_status(f"{self._path_factory().manifest_path()}/{name}")

    def partition_spec(self, partition) -> dict:
        values = self._path_factory()._canonical_partition(tuple(partition.values))
        return dict(zip(self._table.partition_keys, values))

    def data_file_path(self, entry) -> str:
        if entry.file.external_path is not None:
            return entry.file.external_path
        # Display the logical bucket path before filesystem URI conversions.
        from pypaimon.utils.path import resolve_path
        relative = self._path_factory().relative_bucket_path(
            tuple(entry.partition.values), int(entry.bucket), canonical_partition=True)
        bucket = resolve_path(self._table.location(), relative)
        return bucket.rstrip('/') + '/' + entry.file.file_name
