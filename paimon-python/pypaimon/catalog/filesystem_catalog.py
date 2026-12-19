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

from typing import Dict, List, Optional, Union

from pypaimon.api.api_response import GetTagResponse, PagedList, Partition
from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_utils import check_not_branch, check_not_system_database, check_not_system_table
from pypaimon.catalog.catalog_exception import (BranchAlreadyExistException,
                                                BranchNotExistException,
                                                DatabaseAlreadyExistException,
                                                DatabaseNotExistException,
                                                TableAlreadyExistException,
                                                TableNotExistException,
                                                TagAlreadyExistException,
                                                TagNotExistException)
from pypaimon.catalog.database import Database
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.common.time_utils import (duration_to_iso8601,
                                        local_datetime_to_system_zone_millis)
from pypaimon.catalog.native_catalog import (
    filesystem_call, filesystem_catalog, identifier_pair, json_array, partition_rows,
    native_filesystem_path, relative_local_path, schema_json, validate_tag_retention,
)
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_commit import PartitionStatistics
from pypaimon.snapshot.table_snapshot import TableSnapshot
from pypaimon.table.file_store_table import FileStoreTable
from pypaimon.table.table import Table


class FileSystemCatalog(Catalog):
    def __init__(self, catalog_options: Options,
                 catalog_context: Optional[CatalogContext] = None):
        if not catalog_options.contains(CatalogOptions.WAREHOUSE):
            raise ValueError(f"Paimon '{CatalogOptions.WAREHOUSE.key()}' path must be set")
        self.warehouse = catalog_options.get(CatalogOptions.WAREHOUSE)
        self.catalog_options = catalog_options
        self.catalog_context = (
            catalog_context
            if catalog_context is not None
            else CatalogContext.create_from_options(catalog_options)
        )
        self._cache_manager = CachingFileIO.create_cache_manager(self.catalog_options)
        self.file_io = CachingFileIO.wrap_with_caching_if_needed(
            FileIO.get(self.warehouse, self.catalog_options), self.catalog_options,
            self._cache_manager)

    def list_databases(self) -> List[str]:
        native = self._native_catalog()
        if native is not None:
            return sorted(native.list_databases())
        statuses = self.file_io.list_status(self.warehouse)
        database_names = []
        for status in statuses:
            import pyarrow.fs as pafs
            is_directory = hasattr(status, 'type') and status.type == pafs.FileType.Directory
            name = status.base_name if hasattr(status, 'base_name') else ""
            if is_directory and name and name.endswith(Catalog.DB_SUFFIX):
                database_names.append(name[:-len(Catalog.DB_SUFFIX)])
        return sorted(database_names)

    def get_database(self, name: str) -> Database:
        native = self._native_catalog()
        if native is not None:
            return Database(name, filesystem_call(native.get_database, name))
        if self.file_io.exists(self.get_database_path(name)):
            return Database(name, {})
        else:
            raise DatabaseNotExistException(name)

    def create_database(self, name: str, ignore_if_exists: bool,
                        properties: Optional[Dict[str, str]] = None) -> None:
        check_not_system_database(name)
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.create_database, name, ignore_if_exists, properties)
        try:
            self.get_database(name)
            if not ignore_if_exists:
                raise DatabaseAlreadyExistException(name)
        except DatabaseNotExistException:
            if properties and Catalog.DB_LOCATION_PROP in properties:
                raise ValueError("Cannot specify location for a database when using fileSystem catalog.")
            path = self.get_database_path(name)
            self.file_io.mkdirs(path)

    def drop_database(self, name: str, ignore_if_not_exists: bool = False, cascade: bool = False) -> None:
        check_not_system_database(name)
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.drop_database, name, ignore_if_not_exists, cascade)
        try:
            self.get_database(name)
        except DatabaseNotExistException:
            if not ignore_if_not_exists:
                raise
            return

        db_path = self.get_database_path(name)

        if cascade:
            for table_name in self.list_tables(name):
                table_path = f"{db_path}/{table_name}"
                self.file_io.delete(table_path, True)

        # Check if database still has tables
        remaining_tables = self.list_tables(name)
        if remaining_tables:
            if cascade:
                raise OSError(f"Database {name} changed during drop; "
                              f"remaining tables: {remaining_tables}")
            raise ValueError(
                f"Database {name} is not empty. "
                f"Use cascade=True to drop all tables first."
            )

        self.file_io.delete(db_path, True)

    def list_tables(self, database_name: str) -> List[str]:
        native = self._native_catalog()
        if native is not None:
            return sorted(name for name in filesystem_call(native.list_tables, database_name)
                          if not name.startswith('.'))
        try:
            self.get_database(database_name)
        except DatabaseNotExistException:
            raise

        db_path = self.get_database_path(database_name)
        statuses = self.file_io.list_status(db_path)
        table_names = []
        for status in statuses:
            import pyarrow.fs as pafs
            is_directory = hasattr(status, 'type') and status.type == pafs.FileType.Directory
            name = status.base_name if hasattr(status, 'base_name') else ""
            if is_directory and name and not name.startswith("."):
                table_names.append(name)
        return sorted(table_names)

    def catalog_loader(self):
        from pypaimon.catalog.filesystem_catalog_loader import FileSystemCatalogLoader
        return FileSystemCatalogLoader(self.catalog_context)

    def _native_catalog(self):
        if type(self) is not FileSystemCatalog:
            return None
        return filesystem_catalog(self.catalog_context, self.file_io)

    def get_table(self, identifier: Union[str, Identifier]) -> Table:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        if identifier.is_system_table():
            return self._load_system_table(identifier)
        return self._load_data_table(identifier)

    def _load_data_table(self, identifier: Identifier) -> Table:
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        table_path = self.get_table_path(identifier)
        native = self._native_catalog()
        if native is not None:
            native_table = filesystem_call(native.load_table, identifier=identifier)
            table_schema = TableSchema.from_json(native_table.schema_json())
            if relative_local_path(native_filesystem_path(self.warehouse)):
                # Workers may restore this table in a different working directory.
                table_path = native_table.location()
        else:
            table_schema = self.get_table_schema(identifier)

        catalog_environment = CatalogEnvironment(
            identifier=identifier,
            uuid=None,
            catalog_loader=self.catalog_loader(),
            supports_version_management=False
        )

        table_type = table_schema.options.get(CoreOptions.TYPE.key(), '').strip().lower()
        if table_type == 'object-table':
            from pypaimon.table.object.object_table import ObjectTable
            location = (native_table.location() if native is not None
                        else table_schema.options.get(CoreOptions.PATH.key()) or table_path)
            table = ObjectTable(self.file_io, identifier, table_schema, location, comment=table_schema.comment)
            table.catalog_environment = catalog_environment
            if native is not None:
                from pypaimon.execution.native.object_table import native_object_table
                native_object_table(table, native, native_table)
            return table
        if table_type == 'format-table':
            from pypaimon.table.format.format_table import Format, FormatTable
            location = table_schema.options.get(CoreOptions.PATH.key()) or table_path
            fmt = Format.parse(table_schema.options.get(CoreOptions.FILE_FORMAT.key()))
            table = FormatTable(self.file_io, identifier, table_schema, location, fmt, comment=table_schema.comment)
            table.catalog_environment = catalog_environment
        else:
            table = FileStoreTable(self.file_io, identifier, table_path, table_schema, catalog_environment)
        if native is not None:
            from pypaimon.execution.native.table import _retain_filesystem_table
            _retain_filesystem_table(table, native, native_table)
        return table

    def _load_system_table(self, identifier: Identifier) -> Table:
        from pypaimon.table.system import system_table_loader

        base_identifier = Identifier.create(
            identifier.get_database_name(),
            identifier.get_table_name(),
            branch=identifier.get_branch_name(),
        )
        base_table = self._load_data_table(base_identifier)
        sys_table = system_table_loader.load(
            identifier.get_system_table_name(), base_table
        )
        if sys_table is None:
            raise TableNotExistException(identifier)
        return sys_table

    def create_table(self, identifier: Union[str, Identifier], schema: Schema, ignore_if_exists: bool) -> None:
        auto_create = schema.options.get(CoreOptions.AUTO_CREATE.key()) if schema.options else None
        if auto_create is not None and OptionsUtils.convert_to_boolean(auto_create):
            raise ValueError(f"The value of {CoreOptions.AUTO_CREATE.key()} property should be False.")

        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_branch(identifier, "create_table")
        check_not_system_table(identifier, "create_table")
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.create_table, schema_json(schema), ignore_if_exists,
                                   identifier=identifier)
        self.get_database(identifier.get_database_name())
        try:
            self.get_table(identifier)
            if not ignore_if_exists:
                raise TableAlreadyExistException(identifier)
        except TableNotExistException:
            if schema.options and CoreOptions.TYPE.key() in schema.options and schema.options.get(
                    CoreOptions.TYPE.key()) != "table":
                raise NotImplementedError(f"Unknown table type: {schema.options.get(CoreOptions.TYPE.key())}")
            table_path = self.get_table_path(identifier)
            schema_manager = SchemaManager(self.file_io, table_path)
            schema_manager.create_table(schema)

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        if self._native_catalog() is not None:
            return self.get_table(identifier).table_schema
        table_path = self.get_table_path(identifier)
        table_schema = SchemaManager(
            self.file_io,
            table_path,
            branch=identifier.get_branch_name_or_default(),
        ).latest()
        if table_schema is None:
            raise TableNotExistException(identifier)
        return table_schema

    def get_database_path(self, name) -> str:
        warehouse = self.warehouse.rstrip('/')
        return f"{warehouse}/{name}{Catalog.DB_SUFFIX}"

    def get_table_path(self, identifier: Identifier) -> str:
        db_path = self.get_database_path(identifier.get_database_name())
        return f"{db_path}/{identifier.get_table_name()}"

    def alter_table(
        self,
        identifier: Union[str, Identifier],
        changes: List[SchemaChange],
        ignore_if_not_exists: bool = False
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_system_table(identifier, "alter_table")
        native = self._native_catalog()
        if native is not None:
            try:
                return filesystem_call(native.alter_table, json_array(changes), ignore_if_not_exists,
                                       identifier=identifier)
            except TableNotExistException:
                if not ignore_if_not_exists:
                    raise
                return
            except ValueError as e:
                raise RuntimeError(f"Failed to alter table {identifier.get_full_name()}: {e}") from e
        try:
            self.get_table(identifier)
        except TableNotExistException:
            if not ignore_if_not_exists:
                raise
            return

        table_path = self.get_table_path(identifier)
        schema_manager = SchemaManager(
            self.file_io,
            table_path,
            branch=identifier.get_branch_name_or_default(),
        )
        try:
            schema_manager.commit_changes(changes)
        except Exception as e:
            raise RuntimeError(f"Failed to alter table {identifier.get_full_name()}: {e}") from e

    def rename_table(self, source_identifier: Union[str, Identifier],
                     target_identifier: Union[str, Identifier]) -> None:
        if not isinstance(source_identifier, Identifier):
            source_identifier = Identifier.from_string(source_identifier)
        if not isinstance(target_identifier, Identifier):
            target_identifier = Identifier.from_string(target_identifier)
        check_not_branch(source_identifier, "rename_table")
        check_not_branch(target_identifier, "rename_table")
        check_not_system_table(source_identifier, "rename_table")
        check_not_system_table(target_identifier, "rename_table")
        native = self._native_catalog()
        if native is not None:
            self.get_database(target_identifier.get_database_name())
            return filesystem_call(native.rename_table, identifier_pair(target_identifier),
                                   identifier=source_identifier, target=target_identifier)

        # Verify source table exists
        try:
            self.get_table(source_identifier)
        except TableNotExistException:
            raise

        # Verify target database exists
        self.get_database(target_identifier.get_database_name())

        # Verify target table does not exist
        try:
            self.get_table(target_identifier)
            raise TableAlreadyExistException(target_identifier)
        except TableNotExistException:
            pass

        source_path = self.get_table_path(source_identifier)
        target_path = self.get_table_path(target_identifier)
        if not self.file_io.rename(source_path, target_path):
            raise RuntimeError(
                f"Failed to rename table '{source_identifier.get_full_name()}' "
                f"to '{target_identifier.get_full_name()}'")

    def drop_table(self, identifier: Union[str, Identifier], ignore_if_not_exists: bool = False) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_branch(identifier, "drop_table")
        check_not_system_table(identifier, "drop_table")
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.drop_table, ignore_if_not_exists, identifier=identifier)

        # Check if table exists
        try:
            self.get_table(identifier)
        except TableNotExistException:
            if not ignore_if_not_exists:
                raise
            return

        # Delete the table directory
        table_path = self.get_table_path(identifier)
        self.file_io.delete(table_path, True)

    def commit_snapshot(
            self,
            identifier: Identifier,
            table_uuid: Optional[str],
            base_snapshot_uuid: Optional[str],
            snapshot: Snapshot,
            statistics: List[PartitionStatistics]
    ) -> bool:
        raise NotImplementedError("This catalog does not support commit catalog")

    def load_snapshot(self, identifier: Identifier) -> Optional[TableSnapshot]:
        raise NotImplementedError("Filesystem catalog does not support load_snapshot")

    def list_partitions_paged(
            self,
            identifier: Union[str, Identifier],
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            partition_name_pattern: Optional[str] = None,
    ) -> PagedList[Partition]:
        from pypaimon.catalog.catalog_utils import _page_partitions, list_partitions_from_file_system

        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)

        native = self._native_catalog()
        if native is not None:
            # Filesystem catalogs return all manifest partitions in a single page.
            rows, _ = filesystem_call(native.list_partitions_paged, identifier=identifier)
            partitions = partition_rows(rows)
            if partitions and len(partitions[0].spec) > 1:
                keys = self.get_table_schema(identifier).partition_keys
                for part in partitions:
                    part.spec = {key: part.spec[key] for key in keys}
            # Preserve the binary-key order for colliding display names.
            partitions.sort(key=lambda part: ','.join(f'{k}={v}' for k, v in sorted(part.spec.items())))
            return _page_partitions(partitions, max_results, page_token, partition_name_pattern)

        table = self.get_table(identifier)
        return list_partitions_from_file_system(
            table, max_results, page_token, partition_name_pattern)

    def drop_partitions(
            self,
            identifier: Union[str, Identifier],
            partitions: List[Dict[str, str]],
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        table = self.get_table(identifier)
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.truncate_partitions(partitions)
        finally:
            commit.close()

    # ===================== Tag CRUD =====================

    def create_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
            snapshot_id: Optional[int] = None,
            time_retained: Optional[str] = None,
            ignore_if_exists: bool = False,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            validate_tag_retention(time_retained)
            return filesystem_call(native.create_tag, tag_name, snapshot_id, time_retained,
                                   ignore_if_exists, identifier=identifier)
        table = self.get_table(identifier)
        try:
            # Keyword args: FileStoreTable.create_tag orders time_retained after
            # ignore_if_exists (Catalog orders it before), so pass by name.
            table.create_tag(
                tag_name,
                snapshot_id,
                ignore_if_exists=ignore_if_exists,
                time_retained=time_retained,
            )
        except ValueError as e:
            # ``table.create_tag`` honors ``ignore_if_exists`` internally, so
            # any "already exists" message that bubbles up here means the
            # caller asked us to fail on conflict.
            if "already exists" in str(e):
                raise TagAlreadyExistException(tag_name) from e
            raise

    def delete_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.delete_tag, tag_name, identifier=identifier)
        table = self.get_table(identifier)
        # ``table.delete_tag`` returns False (no exception) when the tag is
        # missing — surface that as a typed catalog exception to match the
        # RESTCatalog behavior.
        if not table.delete_tag(tag_name):
            raise TagNotExistException(tag_name)

    def get_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
    ) -> GetTagResponse:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            response = filesystem_call(native.get_tag, tag_name, identifier=identifier)
            return JSON.from_json(response.to_json(), GetTagResponse)
        table = self.get_table(identifier)
        tag = table.tag_manager().get(tag_name)
        if tag is None:
            raise TagNotExistException(tag_name)
        # Surface tag_create_time as epoch millis and tag_time_retained as an
        # ISO-8601 duration string (types match the Java REST GetTagResponse
        # Long / String). The create-time is converted with the host's system
        # default time zone, mirroring the Java REST path
        # (RESTFileSystemCatalog#getTag uses
        # tagCreateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()).
        # This intentionally differs from the ``$tags`` system table, which is a
        # zone-less Timestamp; both follow their respective Java conversions.
        # Both fields are None for tags created without a retention
        # (plain-snapshot tag files).
        return GetTagResponse(
            tag_name=tag_name,
            snapshot=tag.trim_to_snapshot(),
            tag_create_time=(
                None if tag.tag_create_time is None
                else local_datetime_to_system_zone_millis(tag.tag_create_time)
            ),
            tag_time_retained=(
                None if tag.tag_time_retained is None
                else duration_to_iso8601(tag.tag_time_retained)
            ),
        )

    def list_tags_paged(
            self,
            identifier: Union[str, Identifier],
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            tag_name_prefix: Optional[str] = None,
    ) -> PagedList:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            return PagedList(*filesystem_call(native.list_tags_paged, max_results, page_token, tag_name_prefix,
                                              identifier=identifier))
        table = self.get_table(identifier)

        # TagManager.list_tags() returns the full list with no built-in
        # pagination, so we filter + paginate client-side. Sort
        # lexicographically so ``page_token`` (the previous page's last
        # entry) gives a stable continuation cursor.
        tags = sorted(table.list_tags())
        if tag_name_prefix:
            tags = [t for t in tags if t.startswith(tag_name_prefix)]
        if page_token:
            tags = [t for t in tags if t > page_token]
        if max_results is not None and max_results > 0 and len(tags) > max_results:
            page = tags[:max_results]
            next_token = page[-1]
        else:
            page = tags
            next_token = None
        return PagedList(elements=page, next_page_token=next_token)

    def rename_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
            target_tag_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        table = self.get_table(identifier)
        try:
            table.rename_tag(tag_name, target_tag_name)
        except ValueError as e:
            _reraise_tag_value_error(
                e, missing_tag=tag_name, conflict_tag=target_tag_name)

    def replace_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
            snapshot_id: Optional[int] = None,
            time_retained: Optional[str] = None,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        table = self.get_table(identifier)
        try:
            table.replace_tag(
                tag_name,
                snapshot_id=snapshot_id,
                time_retained=time_retained,
            )
        except ValueError as e:
            _reraise_tag_value_error(e, missing_tag=tag_name)

    # ===================== Branch CRUD =====================

    def create_branch(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
            tag_name: Optional[str] = None,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            if identifier.get_branch_name() is not None:
                source = filesystem_call(native.get_table, identifier=identifier)
                return filesystem_call(source.create_branch, branch_name, tag_name)
            return filesystem_call(native.create_branch, branch_name, tag_name, identifier=identifier)
        table = self.get_table(identifier)
        try:
            table.branch_manager().create_branch(branch_name, tag_name)
        except ValueError as e:
            msg = str(e)
            # ``tag_manager.get_or_throw`` raises ValueError("Tag '...' doesn't exist.")
            if tag_name is not None and "Tag" in msg and "doesn't exist" in msg:
                raise TagNotExistException(tag_name) from e
            # ``_validate_branch`` raises ValueError("Branch name '...' already exists.")
            if "already exists" in msg:
                raise BranchAlreadyExistException(branch_name) from e
            raise

    def drop_branch(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.drop_branch, branch_name, identifier=identifier)
        table = self.get_table(identifier)
        try:
            table.branch_manager().drop_branch(branch_name)
        except ValueError as e:
            # FileSystemBranchManager.drop_branch raises
            # ValueError("Branch name '...' doesn't exist.") when missing.
            if "doesn't exist" in str(e):
                raise BranchNotExistException(branch_name) from e
            raise

    def rename_branch(
            self,
            identifier: Union[str, Identifier],
            from_branch: str,
            to_branch: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        table = self.get_table(identifier)
        try:
            table.rename_branch(from_branch, to_branch)
        except ValueError as e:
            msg = str(e)
            if "doesn't exist" in msg:
                raise BranchNotExistException(from_branch) from e
            if "already exists" in msg:
                raise BranchAlreadyExistException(to_branch) from e
            # Other ValueErrors (rename-main rejection, blank/invalid names)
            # propagate as-is — they are user-facing argument errors that
            # the catalog API does not have a typed equivalent for.
            raise

    def fast_forward(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
    ) -> None:
        from pypaimon.branch.filesystem_branch_manager import FileSystemBranchManager
        from pypaimon.snapshot.snapshot_manager import SnapshotManager
        from pypaimon.tag.tag_manager import TagManager

        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_system_table(identifier, "fast_forward")
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        native = self._native_catalog()
        if native is not None:
            FileSystemBranchManager.invalidate_fast_forward_cache(
                self.file_io, self.get_table_path(identifier), identifier)
            return filesystem_call(native.fast_forward, branch_name, identifier=identifier)

        table_path = self.get_table_path(identifier)
        current_branch = identifier.get_branch_name_or_default()
        schema_manager = SchemaManager(self.file_io, table_path, current_branch)
        # A failed copy can leave a partial schema. Retry must not load it first.
        if not schema_manager._list_versioned_files():
            raise TableNotExistException(identifier)
        branch_manager = FileSystemBranchManager(
            self.file_io,
            table_path,
            SnapshotManager(self.file_io, table_path, current_branch),
            TagManager(self.file_io, table_path, current_branch),
            schema_manager,
            current_branch,
        )
        try:
            branch_manager.fast_forward(branch_name)
        except ValueError as e:
            if "doesn't exist" in str(e):
                raise BranchNotExistException(branch_name) from e
            raise

    def list_branches(
            self,
            identifier: Union[str, Identifier],
    ) -> List[str]:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        native = self._native_catalog()
        if native is not None:
            return filesystem_call(native.list_branches, identifier=identifier)
        table = self.get_table(identifier)
        return table.branch_manager().branches()


def _reraise_tag_value_error(exc, missing_tag, conflict_tag=None):
    """Map TagManager ValueError text onto catalog exceptions.

    Snapshot-missing and blank-name errors stay ValueError. Only a missing
    or conflicting tag name is translated. The ``Tag `` prefix keeps a
    snapshot error such as ``Snapshot id '999' doesn't exist.`` as ValueError.
    """
    message = str(exc)
    if message.lower().startswith("tag ") and ("doesn't exist" in message or "does not exist" in message):
        raise TagNotExistException(missing_tag) from exc
    if conflict_tag is not None and "already exists" in message:
        raise TagAlreadyExistException(conflict_tag) from exc
    raise
