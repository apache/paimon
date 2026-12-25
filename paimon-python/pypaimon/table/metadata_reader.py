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

from pypaimon.common.options.core_options import CoreOptions

if TYPE_CHECKING:
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.table import Table
    from pypaimon.utils.file_store_path_factory import FileStorePathFactory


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
        self.options = table.options
        self._paths = None

    def schema(self, schema_id: int) -> Optional["TableSchema"]:
        raise NotImplementedError

    def latest_schema(self) -> Optional["TableSchema"]:
        raise NotImplementedError

    def list_schemas(self, limit: Optional[int] = None) -> List["TableSchema"]:
        raise NotImplementedError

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

    def pinned_view(self) -> _PinnedReadView:
        """Capture a fixed snapshot, including an explicitly empty read."""
        table = self._table
        if not table.is_snapshot_pinned():
            raise ValueError("The table has no pinned read view")
        return _PinnedReadView(table.schema(), table.resolve_snapshot(), table.current_branch(),
                               getattr(table, '_read_full_scan', False),
                               tuple(getattr(table, '_applied_dynamic_options', ())))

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

    def new_snapshot_commit(self):
        """Create a new SnapshotCommit instance using the catalog environment."""
        return self._table.catalog_environment.snapshot_commit(self.snapshot_manager())

    def path_factory(self) -> 'FileStorePathFactory':
        from pypaimon.utils.file_store_path_factory import FileStorePathFactory

        if self._paths is not None:
            return self._paths
        self._paths = FileStorePathFactory(
            root=str(self._table.table_path),
            partition_keys=self._table.partition_keys,
            partition_types=[field.type for field in self._table.partition_keys_fields],
            default_part_value=self.options.options.get(
                CoreOptions.PARTITION_DEFAULT_NAME, "__DEFAULT_PARTITION__"),
            format_identifier=self.options.file_format(),
            data_file_prefix="data-",
            changelog_file_prefix="changelog-",
            legacy_partition_name=self.options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME),
            file_suffix_include_compression=False,
            file_compression=self.options.file_compression(),
            data_file_path_directory=self.options.data_file_path_directory(),
            external_paths=self._create_external_paths(),
            external_path_strategy=self.options.data_file_external_paths_strategy(),
            external_path_weights=self.options.data_file_external_paths_weights(),
            index_file_in_data_file_dir=self.options.index_file_in_data_file_dir(),
            global_index_external_paths=self.options.global_index_external_paths(),
        )
        return self._paths

    def _create_external_paths(self) -> List[str]:
        from urllib.parse import urlparse

        from pypaimon.common.options.core_options import ExternalPathStrategy

        external_paths_str = self.options.data_file_external_paths()
        if not external_paths_str:
            return []

        strategy = self.options.data_file_external_paths_strategy()
        if strategy == ExternalPathStrategy.NONE:
            return []

        specific_fs = self.options.data_file_external_paths_specific_fs()

        paths = []
        for path_string in external_paths_str:
            if not path_string:
                continue

            # Parse and validate path
            parsed = urlparse(path_string)
            scheme = parsed.scheme
            if not scheme:
                raise ValueError(
                    f"External path must have a scheme (e.g., oss://, s3://, file://): {path_string}"
                )

            # Filter by specific filesystem if strategy is specific-fs
            if strategy == ExternalPathStrategy.SPECIFIC_FS:
                if not specific_fs:
                    raise ValueError(
                        f"data-file.external-paths.specific-fs must be set when "
                        f"strategy is {ExternalPathStrategy.SPECIFIC_FS}"
                    )
                if scheme.lower() != specific_fs.lower():
                    continue  # Skip paths that don't match the specific filesystem

            paths.append(path_string)

        if not paths:
            raise ValueError("No valid external paths found after filtering")

        return paths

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
