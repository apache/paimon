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

from typing import List, Optional, Set

from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH, Identifier, UNKNOWN_DATABASE
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.options.options import Options
from pypaimon.read.read_builder import ReadBuilder
from pypaimon.read.stream_read_builder import StreamReadBuilder
from pypaimon.schema.data_types import contains_decimal256
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.table import Table, TableOptions
from pypaimon.write.write_builder import BatchWriteBuilder, StreamWriteBuilder


class FileStoreTable(Table):
    def __init__(self, file_io: FileIO, identifier: Identifier, table_path: str,
                 table_schema: TableSchema, catalog_environment: Optional[CatalogEnvironment] = None):
        self.file_io = file_io
        self.identifier = identifier
        self.table_path = table_path
        self.catalog_environment = catalog_environment or CatalogEnvironment.empty()

        self.table_schema = table_schema
        self.fields = table_schema.fields
        self.field_names = [field.name for field in table_schema.fields]
        self.field_dict = {field.name: field for field in self.fields}
        self.primary_keys = table_schema.primary_keys
        self.primary_keys_fields = [self.field_dict[name] for name in self.primary_keys]
        self.partition_keys = table_schema.partition_keys
        self.partition_keys_fields = [self.field_dict[name] for name in self.partition_keys]
        self.trimmed_primary_keys = [pk for pk in self.primary_keys if pk not in self.partition_keys]
        self.trimmed_primary_keys_fields = [self.field_dict[name] for name in self.trimmed_primary_keys]

        # Native planning, reads and writes currently represent all decimals as Decimal128.
        # Keep the choice local to this schema, including when copying a historical table.
        from pypaimon.table.table_factory import is_rust_table
        self.options = TableOptions(
            Options(table_schema.options), native_execution=is_rust_table(self),
            native_supported=not any(contains_decimal256(f.type) for f in self.fields))
        self.cross_partition_update = self.table_schema.cross_partition_update()
        self.is_primary_key_table = bool(self.primary_keys)
        self.total_buckets = self.options.bucket()

        self.schema_manager = SchemaManager(
            file_io, table_path, branch=self.current_branch())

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

        return cls(file_io, cls._path_identifier(table_path), table_path, table_schema)

    @staticmethod
    def _path_identifier(table_path: str) -> Identifier:
        parent, _, name = table_path.rpartition("/")
        directory = parent.rsplit("/", 1)[-1]
        database = directory[:-3] if directory.endswith(".db") else UNKNOWN_DATABASE
        # A directory component is a literal table name, even if it contains '$branch_'.
        return Identifier(database, name, branch=DEFAULT_MAIN_BRANCH)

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

    def snapshot(self, snapshot_id: int):
        snapshot = self.metadata_reader().snapshot(snapshot_id)
        if snapshot is None:
            raise ValueError(f"Snapshot {snapshot_id} not found for table '{self.full_name()}'.")
        return snapshot

    def resolve_snapshot(self):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        return TimeTravelUtil.resolve_snapshot(self)

    def metadata_reader(self):
        from pypaimon.table.metadata_reader import TableMetadataReader
        return TableMetadataReader(self)

    def manifest_list_reader(self):
        from pypaimon.manifest.manifest_list_manager import ManifestListManager
        return ManifestListManager(self)

    def manifest_file_reader(self):
        from pypaimon.manifest.manifest_file_manager import ManifestFileManager
        return ManifestFileManager(self)

    def index_manifest_file_reader(self):
        from pypaimon.manifest.index_manifest_file import IndexManifestFile
        return IndexManifestFile(self)

    def consumer_manager(self):
        """Get the consumer manager for this table."""
        from pypaimon.consumer.consumer_manager import ConsumerManager
        return ConsumerManager(self.file_io, self.table_path, self.current_branch())

    def snapshot_manager(self):
        """Get the snapshot manager for this table."""
        from pypaimon.snapshot.snapshot_manager import SnapshotManager
        return SnapshotManager(
            self.file_io,
            self.table_path,
            self.current_branch(),
            self.catalog_environment.snapshot_loader(),
        )

    def tag_manager(self):
        """Get the tag manager for this table."""
        from pypaimon import TagManager
        return TagManager(self.file_io, self.table_path, self.current_branch())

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

    def changelog_manager(self):
        """Get the changelog manager for this table."""
        from pypaimon.changelog.changelog_manager import ChangelogManager
        return ChangelogManager(self.file_io, self.table_path, self.current_branch())

    def create_branch(self, branch_name: str, tag_name: Optional[str] = None,
                      ignore_if_exists: bool = False) -> None:
        self.branch_manager().create_branch(branch_name, tag_name, ignore_if_exists)

    def delete_branch(self, branch_name: str) -> None:
        self.branch_manager().drop_branch(branch_name)

    def list_branches(self) -> List[str]:
        return self.branch_manager().branches()

    def fast_forward(self, branch_name: str) -> None:
        self.branch_manager().fast_forward(branch_name)

    def rename_branch(self, from_branch: str, to_branch: str) -> None:
        """
        Rename a branch.

        Args:
            from_branch: Current name of the branch
            to_branch: New name for the branch

        Raises:
            ValueError: If from_branch or to_branch is blank, from_branch doesn't exist,
                       or to_branch already exists
        """
        branch_mgr = self.branch_manager()
        branch_mgr.rename_branch(from_branch, to_branch)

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
        from pypaimon.utils.file_store_path_factory import FileStorePathFactory

        # Get external paths
        external_paths = self._create_external_paths()

        # Get format identifier
        format_identifier = self.options.file_format()

        file_compression = self.options.file_compression()

        return FileStorePathFactory(
            root=str(self.table_path),
            partition_keys=self.partition_keys,
            partition_types=[field.type for field in self.partition_keys_fields],
            default_part_value=self.options.options.get(
                CoreOptions.PARTITION_DEFAULT_NAME, "__DEFAULT_PARTITION__"),
            format_identifier=format_identifier,
            data_file_prefix="data-",
            changelog_file_prefix="changelog-",
            legacy_partition_name=self.options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME),
            file_suffix_include_compression=False,
            file_compression=file_compression,
            data_file_path_directory=self.options.data_file_path_directory(),
            external_paths=external_paths,
            external_path_strategy=self.options.data_file_external_paths_strategy(),
            external_path_weights=self.options.data_file_external_paths_weights(),
            index_file_in_data_file_dir=self.options.index_file_in_data_file_dir(),
            global_index_external_paths=self.options.global_index_external_paths(),
        )

    def new_snapshot_commit(self):
        """Create a new SnapshotCommit instance using the catalog environment."""
        return self.catalog_environment.snapshot_commit(self.snapshot_manager())

    def bucket_mode(self) -> BucketMode:
        return BucketMode.from_table(self)

    def new_read_builder(self) -> 'ReadBuilder':
        return ReadBuilder(self)

    def new_stream_read_builder(self) -> 'StreamReadBuilder':
        return StreamReadBuilder(self)

    def new_batch_write_builder(self) -> BatchWriteBuilder:
        return BatchWriteBuilder(self)

    def new_postpone_fixed_bucket_write_builder(self):
        from pypaimon.write.postpone_batch_table_write import (
            PostponeFixedBucketWriteBuilder,
        )
        return PostponeFixedBucketWriteBuilder(self)

    def new_stream_write_builder(self) -> StreamWriteBuilder:
        return StreamWriteBuilder(self)

    def new_full_text_search_builder(self) -> 'FullTextSearchBuilder':
        from pypaimon.table.source.full_text_search_builder import \
            FullTextSearchBuilderImpl
        return FullTextSearchBuilderImpl(self)

    def new_vector_search_builder(self) -> 'VectorSearchBuilder':
        from pypaimon.table.source.vector_search_builder import \
            VectorSearchBuilderImpl
        return VectorSearchBuilderImpl(self)

    def new_hybrid_search_builder(self) -> 'HybridSearchBuilder':
        from pypaimon.table.source.hybrid_search_builder import \
            HybridSearchBuilderImpl
        return HybridSearchBuilderImpl(self)

    def new_batch_vector_search_builder(self) -> 'BatchVectorSearchBuilder':
        from pypaimon.table.source.batch_vector_search_builder import \
            BatchVectorSearchBuilderImpl
        return BatchVectorSearchBuilderImpl(self)

    def create_global_index(self, index_column, index_type: str = "btree",
                            partition_filter=None, partitions=None,
                            options: Optional[dict] = None, *, extra_fields=None, execution="local",
                            concurrency=None, ray_remote_args=None) -> int:
        from pypaimon.globalindex.create_global_index import \
            create_global_index
        return create_global_index(
            self,
            index_column,
            index_type=index_type,
            partition_filter=partition_filter,
            partitions=partitions,
            options=options,
            extra_fields=extra_fields,
            execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args,
        )

    def drop_global_index(self, index_column, index_type: str = "btree",
                          partition_filter=None, partitions=None,
                          dry_run: bool = False) -> int:
        from pypaimon.globalindex.drop_global_index import drop_global_index
        return drop_global_index(
            self,
            index_column,
            index_type=index_type,
            partition_filter=partition_filter,
            partitions=partitions,
            dry_run=dry_run,
        )

    def copy(self, options: dict) -> 'FileStoreTable':
        table = self._copy(options, resolve_time_travel=True)
        if table.identifier == self.identifier:
            return table

        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        if any(key in table.table_schema.options for key in SCAN_KEYS):
            return table

        env = table.catalog_environment
        if env.rest_table_response is not None:
            from pypaimon.api.api_response import ErrorResponse
            from pypaimon.catalog.catalog_exception import TableNotExistException

            loader = env.catalog_loader
            if loader is None:
                from pypaimon.catalog.rest.rest_catalog_loader import RESTCatalogLoader
                loader = RESTCatalogLoader(env.catalog_context())
            try:
                schema = loader.load().load_table_metadata(table.identifier).schema
            except TableNotExistException as exc:
                if getattr(exc.__cause__, 'resource_type', None) != ErrorResponse.RESOURCE_TYPE_BRANCH:
                    raise
                # The copy can carry a branch identifier before that branch exists.
                return table
            location = schema.options.get(CoreOptions.PATH.key())
            if location != table.table_path:
                from pypaimon.common.file_io import _is_local_path
                from pypaimon.filesystem.local_file_io import LocalFileIO

                if not (location and _is_local_path(location) and _is_local_path(table.table_path)
                        and LocalFileIO._to_file(location) == LocalFileIO._to_file(table.table_path)):
                    raise ValueError("REST resolved a different table location. Reopen the table.")
        else:
            schema = table.metadata_reader().latest_schema()
            if schema is None:
                return table

        # Refresh the schema while retaining the copy's FileIO and catalog binding.
        target = type(self)(table.file_io, table.identifier, table.table_path, schema, env)
        return target._copy(table._applied_dynamic_options, resolve_time_travel=True)

    def copy_without_time_travel(self, options: dict) -> 'FileStoreTable':
        """Copy this table while preserving its already resolved schema."""
        return self._copy(options, resolve_time_travel=False)

    def copy_with_latest_schema(self) -> 'FileStoreTable':
        """Refresh the write schema without changing the branch or effective options."""
        schema = self.metadata_reader().latest_schema()
        if schema is None:
            raise RuntimeError('Cannot load the current schema for table %s' % self.full_name())
        if schema.id == self.table_schema.id:
            return self
        options = self._exclude_current_schema_field_options(
            schema, self.options.options, set(getattr(self, '_applied_dynamic_options', {})))
        view = self._with_schema(schema.copy(new_options=options))
        if self.is_snapshot_pinned():
            view._read_snapshot = self._read_snapshot
            if hasattr(self, "_read_incremental_range"):
                view._read_incremental_range = self._read_incremental_range
        return view

    def _with_schema(self, schema: TableSchema) -> 'FileStoreTable':
        view = type(self)(self.file_io, self.identifier, self.location(), schema, self.catalog_environment)
        view._applied_dynamic_options = dict(getattr(self, '_applied_dynamic_options', {}))
        return view

    def _with_snapshot_schema(self, snapshot, *, use_snapshot_layout: bool) -> 'FileStoreTable':
        dynamic_options = getattr(self, '_applied_dynamic_options', {})
        layout_keys = {'partition.default-name', 'partition.legacy-name', 'data-file.path-directory'}
        if (snapshot.schema_id == self.table_schema.id
                and (not use_snapshot_layout or layout_keys.isdisjoint(dynamic_options))):
            return self
        if snapshot.schema_id is None:
            raise ValueError(f"Snapshot {snapshot.id} does not contain a schema ID.")

        schema = self.metadata_reader().schema(snapshot.schema_id)
        if schema is None:
            raise ValueError(f"Schema {snapshot.schema_id} not found for snapshot {snapshot.id}.")
        options = self._exclude_current_schema_field_options(schema, self.options.options, set(dynamic_options))
        if use_snapshot_layout:
            for key in layout_keys:
                if key in schema.options:
                    options[key] = schema.options[key]
                else:
                    options.pop(key, None)
        return self._with_schema(schema.copy(new_options=options))

    def is_snapshot_pinned(self) -> bool:
        return hasattr(self, "_read_snapshot")

    def pin_read_view(self) -> 'FileStoreTable':
        """Follow moving tags and newer commits, preserving schema-only ALTERs and pinned views."""
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        snapshot = self.resolve_snapshot()
        view = self
        if (snapshot is not None and not self.is_snapshot_pinned()
                and (any(key in self.table_schema.options for key in SCAN_KEYS)
                     or snapshot.schema_id is None or snapshot.schema_id > self.table_schema.id)):
            view = self._with_snapshot_schema(snapshot, use_snapshot_layout=False)
        return view.copy_with_snapshot(snapshot)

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
            if mode == StartupMode.INCREMENTAL:
                from pypaimon.read.scan_config import resolve_incremental_snapshot_range
                bounds = (self._read_incremental_range if self.is_snapshot_pinned()
                          else resolve_incremental_snapshot_range(self))
                table._read_incremental_range = None
                if bounds is not None and bounds[0] < snapshot.id:
                    table._read_incremental_range = bounds[0], min(snapshot.id, bounds[1])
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

    def _copy(self, options: dict, resolve_time_travel: bool) -> 'FileStoreTable':
        query_auth_key = CoreOptions.QUERY_AUTH_ENABLED.key()
        if query_auth_key in options and CoreOptions.from_dict(self.table_schema.options).query_auth_enabled:
            try:
                enabled = CoreOptions.from_dict(options).query_auth_enabled
            except ValueError:
                enabled = False
            if not enabled:
                raise ValueError(f"Option '{query_auth_key}' is not allowed to be disabled dynamically")
        video_key = CoreOptions.VIDEO_FRAME_FIELD.key()
        if video_key in options and options[video_key] != self.table_schema.options.get(video_key):
            raise ValueError("Cannot change immutable option " + video_key)
        directory_key = CoreOptions.DATA_FILE_PATH_DIRECTORY.key()
        if directory_key in options and options[directory_key] != self.options.data_file_path_directory():
            raise ValueError('Cannot change immutable option ' + directory_key)
        if CoreOptions.BUCKET.key() in options and int(options.get(CoreOptions.BUCKET.key())) != self.options.bucket():
            raise ValueError("Cannot change bucket number")
        # Every reader and writer must agree on it, otherwise -D records written by one job make
        # the merge of the others fail. Mirrors Java AbstractFileStoreTable#checkImmutability.
        remove_key = "partial-update.remove-record-on-delete"
        if remove_key in options and _parse_boolean(options[remove_key]) != _parse_boolean(
                self.table_schema.options.get(remove_key)):
            raise ValueError(
                f"Option '{remove_key}' cannot be changed by dynamic options, please use ALTER TABLE instead.")
        new_options = CoreOptions.copy(self.options).options.to_map()
        for k, v in options.items():
            if v is None:
                new_options.pop(k, None)
            else:
                new_options[k] = v

        new_table_schema = self.table_schema.copy(new_options=new_options)

        # Cumulative copy() overrides (removals kept as None) vs the on-disk schema.
        applied_options = {**getattr(self, '_applied_dynamic_options', {}), **options}

        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        preserve_snapshot = hasattr(self, "_read_snapshot") and not any(
            key in options for key in SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS + [
                CoreOptions.SCAN_MODE.key(), CoreOptions.BRANCH.key()])

        # Re-encode the branch into the identifier when the option changes, so
        # current_branch() and any catalog-routed snapshot commit see the
        # branched object name without an extra side channel.
        new_identifier = self.identifier
        catalog_env = self.catalog_environment
        branch_key = CoreOptions.BRANCH.key()
        if branch_key in options:
            new_branch = options[branch_key]
            new_identifier = Identifier.create(
                self.identifier.get_database_name(),
                self.identifier.get_table_name(),
                branch=new_branch,
            )
            catalog_env = self.catalog_environment.copy(new_identifier)

        new_table = type(self)(self.file_io, new_identifier, self.table_path,
                               new_table_schema, catalog_env)
        if resolve_time_travel and not preserve_snapshot and any(key in new_options for key in SCAN_KEYS):
            # Resolve snapshots, tags and schemas in the target branch.
            time_travel_schema = new_table._try_time_travel(Options(new_options), set(applied_options))
            if time_travel_schema is not None:
                new_table = type(self)(self.file_io, new_identifier, self.table_path,
                                       time_travel_schema, catalog_env)

        new_table._applied_dynamic_options = applied_options
        if preserve_snapshot:
            new_table._read_snapshot = self._read_snapshot
            if hasattr(self, "_read_incremental_range"):
                new_table._read_incremental_range = self._read_incremental_range
            # Copies of one pinned view share lazily allocated backend
            # resources. Copying a Python table must not initialize a backend.
            new_table._pinned_read_resources = vars(self).setdefault('_pinned_read_resources', {})
        return new_table

    def _travel_to_snapshot(self, options: Options):
        from pypaimon.snapshot.time_travel_util import TimeTravelUtil
        return TimeTravelUtil.try_travel_to_snapshot(options, self.tag_manager(), self.snapshot_manager())

    def _try_time_travel(self, options: Options, dynamic_option_keys: Set[str]) -> Optional[TableSchema]:
        """
        Try to resolve time travel options and return the corresponding schema.

        Supports the following time travel options:
        - scan.tag-name: Travel to a specific tag
        - scan.snapshot-id: Travel to a specific snapshot id

        Returns:
            The TableSchema at the time travel point, or None if no time travel option is set.
        """

        try:
            snapshot = self._travel_to_snapshot(options)
            if snapshot is None:
                return None
            historical_schema = self.metadata_reader().schema(snapshot.schema_id)
            return historical_schema.copy(new_options=self._exclude_current_schema_field_options(
                historical_schema, options, dynamic_option_keys))
        except Exception:
            return None

    @staticmethod
    def _exclude_current_schema_field_options(
            historical_schema: TableSchema, options: Options, dynamic_option_keys: Set[str]) -> dict:
        # Keep scan and runtime options, but restore column declarations to match historical fields.
        historical_options = dict(options.to_map())
        # Bind merge semantics to the same schema as the columns. A renamed
        # sequence field can otherwise silently refer to a newly added column.
        merge_keys = {'bucket', 'bucket-key', 'merge-engine', 'sequence.field', 'sequence.field.sort-order',
                      'ignore-delete', 'changelog-producer', 'deletion-vectors.enabled',
                      'deletion-vectors.merge-on-read'}
        prefixes = ('fields.', 'aggregation.', 'partial-update.', 'deduplicate.', 'first-row.')
        merge_keys.update(key for key in historical_options.keys() | historical_schema.options.keys()
                          if key.startswith(prefixes))
        for key in merge_keys - dynamic_option_keys:
            if key in historical_schema.options:
                historical_options[key] = historical_schema.options[key]
            else:
                historical_options.pop(key, None)
        for keys in (
                (CoreOptions.VECTOR_FIELD.key(),),
                (CoreOptions.BLOB_FIELD.key(),),
                (CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), 'blob.stored-descriptor-fields'),
                (CoreOptions.BLOB_VIEW_FIELD.key(),),
                (CoreOptions.VIDEO_FRAME_FIELD.key(),)):
            if any(key in dynamic_option_keys for key in keys):
                # Preserve explicit overrides and removals, including those from earlier copies.
                continue
            for key in keys:
                if key in historical_schema.options:
                    historical_options[key] = historical_schema.options[key]
                else:
                    historical_options.pop(key, None)
        return historical_options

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


def _parse_boolean(value) -> bool:
    # Same as Java Boolean.parseBoolean, unset means false.
    return value is not None and str(value).lower() == "true"
