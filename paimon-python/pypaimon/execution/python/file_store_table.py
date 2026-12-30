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

from pypaimon.utils import path_options
from pypaimon.snapshot import time_travel_util
from pypaimon.execution.python.read.row_id_index import PythonRowIdReadIndex
from pypaimon.execution.python.read.scan_distribution import normalize_file_slices
from pypaimon.execution.python.catalog_branch_manager import CatalogBranchManager
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.catalog.catalog_environment import CatalogEnvironment
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.options.options import Options
from pypaimon.read.read_builder import ReadBuilder
from pypaimon.execution.python.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.metadata_reader import TableMetadataReader
from pypaimon.table.table import Table
from pypaimon.write.write_builder import BatchWriteBuilder


class PythonReadBuilder(ReadBuilder):
    row_id_index = PythonRowIdReadIndex

    @staticmethod
    def selected_row_count(table, split):
        use_ids = (table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
                   or table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED))
        return normalize_file_slices(split, use_ids).merged_row_count()

    @staticmethod
    def prepare_blob_read(query, names, parallelism):
        from pypaimon.multimodal.blob_read import fetch_blob_bodies
        builder, scalar, blobs = query._blob_read_builder(names, as_descriptor=True)
        maps, arrays = query._nested_blob_columns()
        table = builder.table

        def materialize(batch):
            data = {name: batch.column(index) for name, index in blobs.items()}
            bodies = fetch_blob_bodies(
                table.file_io, data, names, parallelism, maps, arrays,
                descriptor_cols=table.options.blob_descriptor_fields())
            return batch.select(scalar), bodies

        return builder, materialize, None

    def plan_for_merge(self):
        return self.new_scan().plan()

    new_merge_read = ReadBuilder.new_read

    @staticmethod
    def indexed_lookup():
        from pypaimon.execution.python.read import indexed_lookup
        return indexed_lookup

    @staticmethod
    def system_table_type(table):
        return table._schema

    @staticmethod
    def read_system_table(read, splits):
        from pypaimon.execution.python.read.system.reader import read_system_table
        return read_system_table(read, splits)

    @staticmethod
    def frame_locator(table, snapshot, splits):
        from pypaimon.execution.python.read.lerobot import _FrameLocator
        return _FrameLocator(table, snapshot, splits)

    @staticmethod
    def episode_reader():
        from pypaimon.execution.python.read.episode_reader import EpisodeReader
        return EpisodeReader

    @staticmethod
    def prepare_read(read):
        from pypaimon.execution.python.read.table_read import PythonReadState
        return PythonReadState(read)

    @staticmethod
    def _partition_selector(table, selector):
        if isinstance(selector, dict):
            from pypaimon.execution.python.partition_spec import partition_spec_filter
            return partition_spec_filter(table, selector)
        return ReadBuilder._partition_selector(table, selector)

    @staticmethod
    def create_scan(scan):
        from pypaimon.execution.python.read.auth_support import table_query_auth
        from pypaimon.execution.python.read.scan_config import validate_scan_options
        from pypaimon.execution.python.read.table_scan import PythonTableScan
        validate_scan_options(scan.table)
        # A shared ReadBuilder or a direct TableScan can supply a raw spec.
        if isinstance(scan.partition_predicate, dict):
            scan.partition_predicate = PythonReadBuilder._partition_selector(scan.table, scan.partition_predicate)
        return PythonTableScan(scan, table_query_auth(scan.table))

    @staticmethod
    def stream_scan(scan, poll_interval_ms, prefetch_enabled, diff_threshold):
        from pypaimon.execution.python.read.streaming_table_scan import AsyncStreamingTableScan
        if scan.table.options.get(CoreOptions.SCAN_MODE) == StartupMode.LATEST_DELTA:
            raise ValueError("scan.mode 'latest-delta' is only supported for batch reads.")
        execution = AsyncStreamingTableScan(
            table=scan.table,
            predicate=scan.predicate,
            poll_interval_ms=poll_interval_ms,
            bucket_filter=scan._bucket_filter,
            prefetch_enabled=prefetch_enabled,
            diff_threshold=diff_threshold,
            consumer_id=scan._consumer_id
        )
        execution._read_type = scan._read_type
        return execution


class FileStoreTable(Table):
    def _blob_ref(self, descriptor, ref=None):
        from pypaimon.multimodal.blob_store import _resolve_blob_ref
        return ref if ref is not None else _resolve_blob_ref(self.file_io, self.table_path, descriptor)

    def _require_file_store(self, operation):
        """File-store operations are available on this table."""

    def __init__(self, file_io: FileIO, identifier: Identifier, table_path: str,
                 table_schema: TableSchema, catalog_environment: Optional[CatalogEnvironment] = None):
        self.catalog_environment = catalog_environment or CatalogEnvironment.empty()
        self._init_from_schema(file_io, identifier, table_path, table_schema)
        self.schema_manager = SchemaManager(file_io, table_path, branch=self.current_branch())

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

    def location(self) -> str:
        return self.table_path

    @property
    def catalog_loader(self):
        return self.catalog_environment.catalog_loader

    def catalog_context(self):
        return self.catalog_environment.catalog_context()

    def uuid(self) -> str:
        if self.catalog_environment.uuid:
            return self.catalog_environment.uuid
        return f"{self.full_name()}.{self.schema_manager.earliest_creation_time()}"

    def schema(self) -> TableSchema:
        """Get the table schema."""
        return self.table_schema

    def comment(self) -> Optional[str]:
        """Get the table comment."""
        return self.table_schema.comment

    def latest_snapshot(self):
        return self.snapshot_manager().get_latest_snapshot()

    def resolve_snapshot(self):
        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
        return TimeTravelUtil.resolve_snapshot(self)

    def metadata_reader(self):
        return FileStoreTableMetadata(self)

    def manifest_list_reader(self):
        from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
        return ManifestListManager(self)

    def manifest_file_reader(self):
        from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
        return ManifestFileManager(self)

    def index_manifest_file_reader(self):
        from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
        return IndexManifestFile(self)

    def branch_manager(self):
        loader = self.catalog_environment.catalog_loader
        if loader is not None and self.catalog_environment.supports_version_management:
            return CatalogBranchManager(loader, self.identifier)

        from pypaimon.execution.python.filesystem_branch_manager import FileSystemBranchManager
        return FileSystemBranchManager(
            self.file_io,
            self.table_path,
            self.snapshot_manager(),
            self.tag_manager(),
            self.schema_manager,
            self.current_branch()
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
                carries a create-time and TTL. If None, uses the table option
                ``tag.default-time-retained``.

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

        if time_retained is None:
            # Like Java, a tag created without a retention uses the table default.
            time_retained = self.options.get(py_options.TAG_DEFAULT_TIME_RETAINED)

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
        from pypaimon.execution.python.table.rollback_helper import RollbackHelper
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

    def bucket_mode(self) -> BucketMode:
        return BucketMode.from_table(self)

    _read_builder_type = PythonReadBuilder

    def _row_id_index(self, splits):
        return self._read_builder_type.row_id_index(splits)

    def new_read_builder(self) -> 'ReadBuilder':
        return self._read_builder_type(self)

    @property
    def _search(self):
        if self.options.query_auth_enabled:
            raise ValueError(
                "Search is not supported on a query-auth table: the index ranks raw values, "
                "which a column mask invalidates.")
        from pypaimon.execution.python.read.search import factories
        return factories

    @property
    def _search_result(self):
        from pypaimon.execution.python.read.search import result
        return result

    @property
    def _temporal(self):
        from pypaimon.execution.python.read import temporal
        return temporal

    @property
    def _write(self):
        from pypaimon.execution.python.write import builder
        return builder

    def new_batch_write_builder(self) -> BatchWriteBuilder:
        return BatchWriteBuilder(self)

    def copy(self, options: dict) -> 'FileStoreTable':
        table = self._copy(options, resolve_time_travel=True)
        if table.identifier == self.identifier:
            return table

        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        if any(key in table.table_schema.options for key in SCAN_KEYS):
            return table

        env = table.catalog_environment
        if env.rest_table_response is not None:
            from pypaimon.execution.python.rest.api_response import ErrorResponse
            from pypaimon.catalog.catalog_exception import TableNotExistException

            loader = env.catalog_loader
            if loader is None:
                from pypaimon.execution.python.rest.rest_catalog_loader import RESTCatalogLoader
                loader = RESTCatalogLoader(env.catalog_context())
            try:
                schema = loader.load().load_table_metadata(table.identifier).schema
            except TableNotExistException as exc:
                if getattr(exc.__cause__, 'resource_type', None) != ErrorResponse.RESOURCE_TYPE_BRANCH:
                    raise
                # The copy can carry a branch identifier before that branch exists.
                return table
            location = schema.options.get(py_options.PATH.key())
            if location != table.table_path:
                from pypaimon.common.file_io import _is_local_path
                from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO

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

    def _copy_read_state(self, view):
        view._read_snapshot = self._read_snapshot
        view._pinned_manifest_cache = getattr(self, '_pinned_manifest_cache', None)

    def copy_with_snapshot(self, snapshot) -> 'FileStoreTable':
        """Pin the snapshot without widening delta or file-filtered scans to full reads."""
        from pypaimon.execution.python.read.scan_config import validate_scan_options
        # Validate the user's selectors before a snapshot id replaces them.
        validate_scan_options(self)
        if snapshot is None:
            return self._copy_with_snapshot(None)
        mode = py_options.startup_mode(self.options)
        if mode == StartupMode.FROM_CREATION_TIMESTAMP:
            from pypaimon.execution.python.snapshot.time_travel_util import resolve_creation_timestamp_snapshot
            cutoff = self.options.get(py_options.SCAN_CREATION_TIME_MILLIS)
            start = resolve_creation_timestamp_snapshot(self.snapshot_manager(), cutoff)
            if start is None or start.id > snapshot.id:
                # The timestamp fell outside the retained snapshots. Freeze the
                # fallback file filter even if a later commit changes that range.
                return self.copy_without_time_travel({
                    CoreOptions.SCAN_MODE.key(): StartupMode.FROM_FILE_CREATION_TIME.value,
                    py_options.SCAN_CREATION_TIME_MILLIS.key(): None,
                    py_options.SCAN_FILE_CREATION_TIME_MILLIS.key(): str(cutoff),
                }).copy_with_snapshot(snapshot)
        if mode in (StartupMode.FROM_FILE_CREATION_TIME, StartupMode.LATEST_DELTA, StartupMode.INCREMENTAL):
            table = self.copy_without_time_travel({})
            table._read_snapshot = snapshot
            return table
        return self._copy_with_snapshot(snapshot)

    def _copy_with_snapshot(self, snapshot):
        """Keep one resolved read view, including tag metadata and empty tables."""
        from pypaimon.snapshot.time_travel_util import full_snapshot_options
        table = self.copy_without_time_travel(full_snapshot_options(self.table_schema.options, snapshot))
        table._read_snapshot = snapshot
        # A new view owns its cache even when pinning the same snapshot again.
        table._pinned_manifest_cache = None
        if (snapshot is not None and table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
                and not table.options.query_auth_enabled):
            from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
            from pypaimon.execution.python.manifest.manifest_input import PinnedManifestCache
            # Do not bypass custom wrappers or duplicate a configured block cache.
            if type(table.file_io) is OssFileIO:
                table._pinned_manifest_cache = PinnedManifestCache(table.file_io)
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
        directory_key = path_options.DATA_FILE_PATH_DIRECTORY.key()
        if (directory_key in options
                and options[directory_key] != self.options.get(path_options.DATA_FILE_PATH_DIRECTORY)):
            raise ValueError('Cannot change immutable option ' + directory_key)
        if (CoreOptions.BUCKET.key() in options
                and int(options[CoreOptions.BUCKET.key()]) != self.options.get(CoreOptions.BUCKET)):
            raise ValueError("Cannot change bucket number")
        # Every reader and writer must agree on it, otherwise -D records written by one job make
        # the merge of the others fail. Mirrors Java AbstractFileStoreTable#checkImmutability.
        remove_key = "partial-update.remove-record-on-delete"
        if remove_key in options and _parse_boolean(options[remove_key]) != _parse_boolean(
                self.table_schema.options.get(remove_key)):
            raise ValueError(
                f"Option '{remove_key}' cannot be changed by dynamic options, please use ALTER TABLE instead.")
        new_options = dict(self.options.to_map())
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
            key in options for key in SCAN_KEYS + time_travel_util.INCREMENTAL_SCAN_KEYS + [
                CoreOptions.SCAN_MODE.key(), py_options.BRANCH.key()])

        # Re-encode the branch into the identifier when the option changes, so
        # current_branch() and any catalog-routed snapshot commit see the
        # branched object name without an extra side channel.
        new_identifier = self.identifier
        catalog_env = self.catalog_environment
        branch_key = py_options.BRANCH.key()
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
            self._copy_read_state(new_table)
        return new_table

    def _travel_to_snapshot(self, options: Options):
        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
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

    def _with_schema(self, schema: "TableSchema") -> "Table":
        view = type(self)(self.file_io, self.identifier, self.location(), schema, self.catalog_environment)
        view._applied_dynamic_options = {
            key: schema.options.get(key) for key in getattr(self, '_applied_dynamic_options', ())}
        return view

    def copy_with_latest_schema(self) -> Table:
        latest = self.metadata_reader().latest_schema()
        if latest is None:
            return self
        options = {**latest.options, **self.table_schema.options}
        if latest.id == self.table_schema.id and options == self.table_schema.options:
            return self
        view = self._with_schema(latest.copy(new_options=options))
        if self.is_snapshot_pinned():
            self._copy_read_state(view)
        return view

    @staticmethod
    def _exclude_current_schema_field_options(
            historical_schema: TableSchema, options: Options, dynamic_option_keys: Set[str]) -> dict:
        historical_options = options.to_map()
        # Sequence column names follow renames. Runtime options such as sort order stay current.
        for keys in (
                (py_options.SEQUENCE_FIELD.key(),),
                (py_options.VECTOR_FIELD.key(),),
                (py_options.BLOB_FIELD.key(),),
                (CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), 'blob.stored-descriptor-fields'),
                (CoreOptions.BLOB_VIEW_FIELD.key(),),
                (CoreOptions.VIDEO_FRAME_FIELD.key(),)):
            if dynamic_option_keys.intersection(keys):
                continue
            for key in keys:
                if key in historical_schema.options:
                    historical_options[key] = historical_schema.options[key]
                else:
                    historical_options.pop(key, None)
        return historical_options


class FileStoreTableMetadata(TableMetadataReader):
    def _new_path_factory(self):
        from pypaimon.execution.python.utils.file_store_path_factory import FileStorePathFactory
        return FileStorePathFactory.from_table(self._table)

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

    def new_snapshot_commit(self):
        return self._table.catalog_environment.snapshot_commit(self.snapshot_manager())

    def bind_split_stats(self, splits, snapshot_id):
        """Return additional file statistics from the same snapshot as the scan."""
        import logging
        try:
            snapshot = self._table.snapshot(snapshot_id)
            entries = self._table.manifest_file_reader().read_snapshot(snapshot, drop_stats=False)
        except Exception as error:
            logging.getLogger(__name__).warning("Manifest stats unavailable (%s)", error)
            return ()
        return (entry.file for entry in entries)

    def consumer_manager(self):
        from pypaimon.execution.python.consumer_manager import PythonConsumerManager
        return PythonConsumerManager(self._table.file_io, self._table.table_path, self._table.current_branch())

    def snapshot_manager(self):
        """Get the snapshot manager for this table."""
        from pypaimon.execution.python.snapshot_manager import SnapshotManager
        return SnapshotManager(
            self._table.file_io,
            self._table.table_path,
            self._table.current_branch(),
            self._table.catalog_environment.snapshot_loader(),
        )

    def tag_manager(self):
        """Get the tag manager for this table."""
        from pypaimon.execution.python.tag_manager import PythonTagManager
        return PythonTagManager(self._table.file_io, self._table.table_path, self._table.current_branch())

    def changelog_manager(self):
        """Get the changelog manager for this table."""
        from pypaimon.execution.python.changelog_manager import PythonChangelogManager
        return PythonChangelogManager(self._table.file_io, self._table.table_path, self._table.current_branch())


def _parse_boolean(value) -> bool:
    # Same as Java Boolean.parseBoolean, unset means false.
    return value is not None and str(value).lower() == "true"
