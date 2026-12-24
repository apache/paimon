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

from typing import List, Optional

from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.options.options import Options
from pypaimon.read.read_builder import ReadBuilder
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table import table_view
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.table import Table
from pypaimon.write.write_builder import BatchWriteBuilder


class FileStoreTable(Table):
    is_file_store_table = True

    def __init__(self, file_io: FileIO, identifier: Identifier, table_path: str,
                 table_schema: TableSchema, catalog_environment: Optional[CatalogEnvironment] = None):
        table_view.initialize(self, file_io, identifier, table_path, table_schema, catalog_environment, native=False)

    @classmethod
    def from_path(cls, table_path: str, file_io_options: Optional[dict] = None) -> 'FileStoreTable':
        """
        Create a FileStoreTable from a table path.
        This is useful for reading tables created by Java without going through a catalog.
        ``file_io_options`` configures storage access; use ``copy`` for table read options.
        """
        table_path = str(table_path).rstrip("/")
        file_io = FileIO.get(table_path, Options(file_io_options or {}))
        schema_manager = SchemaManager(file_io, table_path)
        table_schema = schema_manager.latest()

        if table_schema is None:
            raise ValueError(f"No schema found at path: {table_path}")

        return cls(file_io, table_view.path_identifier(table_path), table_path, table_schema)

    def location(self) -> str:
        return self.table_path

    def uuid(self) -> str:
        if self.catalog_environment.uuid:
            return self.catalog_environment.uuid
        return f"{self.full_name()}.{self.schema_manager.earliest_creation_time()}"

    def schema(self) -> TableSchema:
        """Get the table schema."""
        return self.table_schema

    def current_branch(self) -> str:
        """Get the current branch name from the identifier."""
        return self.identifier.get_branch_name_or_default()

    def comment(self) -> Optional[str]:
        """Get the table comment."""
        return self.table_schema.comment

    def latest_snapshot(self):
        return self.snapshot_manager().get_latest_snapshot()

    def resolve_snapshot(self):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        return TimeTravelUtil.resolve_snapshot(self)

    def metadata_reader(self):
        from pypaimon.table.metadata_reader import TableMetadataReader
        return TableMetadataReader(self)

    def branch_manager(self):
        """Get the branch manager for this table."""
        # If catalog environment has a catalog loader, use CatalogBranchManager
        catalog_loader = self.catalog_environment.catalog_loader
        if catalog_loader is not None and self.catalog_environment.supports_version_management:
            from pypaimon.branch.catalog_branch_manager import \
                CatalogBranchManager
            return CatalogBranchManager(
                catalog_loader,
                self.identifier
            )
        # Otherwise, use FileSystemBranchManager
        from pypaimon.branch.filesystem_branch_manager import \
            FileSystemBranchManager
        current_branch = self.current_branch() or "main"
        return FileSystemBranchManager(
            self.file_io,
            self.table_path,
            self.snapshot_manager(),
            self.tag_manager(),
            self.schema_manager,
            current_branch
        )

    def create_tag(
            self,
            tag_name: str,
            snapshot_id: Optional[int] = None,
            ignore_if_exists: bool = False,
            time_retained: Optional[str] = None
    ) -> None:
        """
        Create a tag for a snapshot.

        Args:
            tag_name: Name for the tag
            snapshot_id: ID of the snapshot to tag. If None, uses the latest snapshot.
            ignore_if_exists: If True, don't raise error if tag already exists
            time_retained: Optional retention (e.g. ``"1d"``); when set, the tag
                carries a create-time and TTL.

        Raises:
            ValueError: If no snapshot exists or tag already exists (when ignore_if_exists=False)
        """

        if snapshot_id is not None:
            snapshot = self.snapshot_manager().get_snapshot_by_id(snapshot_id)
            if snapshot is None:
                raise ValueError(f"Snapshot with id {snapshot_id} doesn't exist.")
        else:
            snapshot = self.latest_snapshot()
            if snapshot is None:
                raise ValueError("No snapshot exists in this table.")

        tag_mgr = self.tag_manager()
        tag_mgr.create_tag(snapshot, tag_name, ignore_if_exists, time_retained)

    def delete_tag(self, tag_name: str) -> bool:
        """
        Delete a tag.

        Args:
            tag_name: Name of the tag to delete

        Returns:
            True if tag was deleted, False if tag didn't exist
        """
        tag_mgr = self.tag_manager()
        return tag_mgr.delete_tag(tag_name)

    def get_tag(self, tag_name: str):
        return self.tag_manager().get(tag_name)

    def list_tags(self) -> List[str]:
        """
        List all tags.

        Returns:
            List of name of tag
        """
        tag_mgr = self.tag_manager()
        return tag_mgr.list_tags()

    def rollback_to(self, target):
        """Rollback table to the given snapshot ID (int) or tag name (str).

        Dispatches based on argument type:
        - int: rollback to the snapshot with that ID
        - str: rollback to the tag with that name

        Catalogs that provide rollback handle the entire operation. Tables
        without catalog rollback clean up their filesystem metadata directly.

        Args:
            target: Snapshot ID (int) or tag name (str).

        Raises:
            ValueError: If the target doesn't exist or type is unsupported.
        """
        from pypaimon.table.instant import Instant

        if not isinstance(target, (int, str)):
            raise ValueError("Unsupported rollback target type: {}".format(type(target)))

        table_rollback = self.catalog_environment.catalog_table_rollback()
        if table_rollback is not None:
            instant = Instant.snapshot(target) if isinstance(target, int) else Instant.tag(target)
            table_rollback.rollback_to(instant)
            return

        if isinstance(target, int):
            self._rollback_to_snapshot(target)
        else:
            tag = self.tag_manager().get_or_throw(target)
            self._rollback_to_tagged_snapshot(tag.trim_to_snapshot())

    def _rollback_to_snapshot(self, snapshot_id):
        snapshot = self.snapshot_manager().get_snapshot_by_id(snapshot_id)
        if snapshot is not None:
            self.rollback_helper().clean_larger_than(snapshot)
            return

        tag_mgr = self.tag_manager()
        for tag_name in tag_mgr.list_tags():
            tag = tag_mgr.get(tag_name)
            if tag is not None and tag.id == snapshot_id:
                self._rollback_to_tagged_snapshot(tag.trim_to_snapshot())
                return

        raise ValueError(
            "Rollback snapshot '{}' doesn't exist.".format(snapshot_id))

    def _rollback_to_tagged_snapshot(self, tagged_snapshot):
        helper = self.rollback_helper()
        helper.clean_larger_than(tagged_snapshot)
        helper.create_snapshot_file_if_needed(tagged_snapshot)

    def rollback_helper(self):
        """Create a RollbackHelper instance for this table."""
        from pypaimon.table.rollback_helper import RollbackHelper
        return RollbackHelper(
            self.snapshot_manager(), self.changelog_manager(), self.tag_manager(), self.file_io)

    def rollback_to_timestamp(self, timestamp_millis: int) -> None:
        """Rollback table to the latest snapshot with commit time <= the given timestamp.

        Args:
            timestamp_millis: The timestamp in milliseconds to rollback to.

        Raises:
            ValueError: If no snapshot exists at or before the given timestamp.
        """
        snapshot_mgr = self.snapshot_manager()
        snapshot = snapshot_mgr.earlier_or_equal_time_mills(timestamp_millis)
        if snapshot is None:
            raise ValueError(
                f"No snapshot found with timestamp earlier than or equal to {timestamp_millis}ms."
            )
        self.rollback_to(snapshot.id)

    def rename_tag(self, old_name: str, new_name: str) -> None:
        """
        Rename a tag.

        Args:
            old_name: Current name of the tag
            new_name: New name for the tag

        Raises:
            ValueError: If old_name or new_name is blank, old_name doesn't exist,
                       or new_name already exists
        """
        tag_mgr = self.tag_manager()
        tag_mgr.rename_tag(old_name, new_name)

    def replace_tag(
            self,
            tag_name: str,
            snapshot_id: int = None,
            time_retained: Optional[str] = None
    ) -> None:
        """
        Replace an existing tag with a new snapshot.

        Args:
            tag_name: Name of the tag to replace
            snapshot_id: The snapshot id to associate with the tag.
                        If None, uses the latest snapshot.
            time_retained: Optional retention (e.g. ``"1d"``); when set, the
                replaced tag carries a create-time and TTL.

        Raises:
            ValueError: If tag doesn't exist, or snapshot doesn't exist
        """
        if snapshot_id is None:
            snapshot = self.latest_snapshot()
            if snapshot is None:
                raise ValueError("Cannot replace tag because latest snapshot doesn't exist.")
        else:
            snapshot = self.snapshot_manager().get_snapshot_by_id(snapshot_id)
            if snapshot is None:
                raise ValueError(f"Snapshot id '{snapshot_id}' doesn't exist.")
        self.tag_manager().replace_tag(snapshot, tag_name, time_retained)

    def path_factory(self) -> 'FileStorePathFactory':
        return table_view.path_factory(self)

    def bucket_mode(self) -> BucketMode:
        return BucketMode.from_table(self)

    def new_read_builder(self) -> 'ReadBuilder':
        return ReadBuilder(self)

    def new_batch_write_builder(self) -> BatchWriteBuilder:
        return BatchWriteBuilder(self)

    def copy(self, options: dict) -> 'FileStoreTable':
        return table_view.copy_table(self, options)

    def copy_without_time_travel(self, options: dict) -> 'FileStoreTable':
        return table_view.copy_without_time_travel(self, options)

    def _copy_read_state(self, view):
        view._read_snapshot = self._read_snapshot

    def copy_with_snapshot(self, snapshot) -> 'FileStoreTable':
        """Pin the snapshot without widening delta or file-filtered scans to full reads."""
        from pypaimon.read.scan_config import validate_scan_options
        # Validate the user's selectors before a snapshot id replaces them.
        validate_scan_options(self)
        if snapshot is None:
            return self._copy_with_snapshot(None)
        mode = self.options.startup_mode()
        if mode == StartupMode.FROM_CREATION_TIMESTAMP:
            from pypaimon.snapshot.time_travel_util import resolve_creation_timestamp_snapshot
            cutoff = self.options.scan_creation_time_millis()
            start = resolve_creation_timestamp_snapshot(self.snapshot_manager(), cutoff)
            if start is None or start.id > snapshot.id:
                # The timestamp fell outside the retained snapshots. Freeze the
                # fallback file filter even if a later commit changes that range.
                return self.copy_without_time_travel({
                    CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
                    CoreOptions.SCAN_CREATION_TIME_MILLIS.key(): None,
                    CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(): str(cutoff),
                }).copy_with_snapshot(snapshot)
        if mode in (StartupMode.FROM_FILE_CREATION_TIME, StartupMode.LATEST_DELTA, StartupMode.INCREMENTAL):
            table = self.copy_without_time_travel({})
            table._read_snapshot = snapshot
            return table
        return self._copy_with_snapshot(snapshot)

    def _copy_with_snapshot(self, snapshot):
        """Keep one resolved read view, including tag metadata and empty tables."""
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        selectors = SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS
        options = {key: None for key in selectors if key in self.table_schema.options}
        options[CoreOptions.SCAN_MODE.key()] = "from-snapshot" if snapshot is not None else "default"
        if snapshot is not None:
            options[CoreOptions.SCAN_SNAPSHOT_ID.key()] = str(snapshot.id)
        table = self.copy_without_time_travel(options)
        table._read_snapshot = snapshot
        return table

    def _travel_to_snapshot(self, options: Options):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        return TimeTravelUtil.try_travel_to_snapshot(options, self.tag_manager(), self.snapshot_manager())

    def _create_external_paths(self) -> List[str]:
        return table_view.external_paths(self)
