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

from pypaimon.catalog.catalog import _responses
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_exception import BranchAlreadyExistException, BranchNotExistException
from pypaimon.catalog.catalog_utils import check_not_branch, check_not_system_database, check_not_system_table
from pypaimon.catalog.database import Database
from pypaimon.catalog.filesystem_catalog import FileSystemCatalog
from pypaimon.catalog.native_catalog import (
    filesystem_call, identifier_pair, native_filesystem_path, partition_rows,
    relative_local_path, validate_tag_retention,
)
from pypaimon.catalog.rust_catalog import RustCatalog
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.rust_table import RustTable


class RustFileSystemCatalog(RustCatalog, FileSystemCatalog):
    """Use the Rust filesystem catalog with PyPaimon's public table and exception types."""

    def __init__(self, loader):
        RustCatalog.__init__(self, loader)
        FileSystemCatalog.__init__(self, self.context.options, self.context)

    def list_databases(self) -> List[str]:
        return sorted(self._native.list_databases())

    def get_database(self, name: str) -> Database:
        return Database(name, filesystem_call(self._native.get_database, name))

    def create_database(self, name: str, ignore_if_exists: bool,
                        properties: Optional[Dict[str, str]] = None) -> None:
        check_not_system_database(name)
        return filesystem_call(self._native.create_database, name, ignore_if_exists, properties)

    def drop_database(self, name: str, ignore_if_not_exists: bool = False, cascade: bool = False) -> None:
        check_not_system_database(name)
        return filesystem_call(self._native.drop_database, name, ignore_if_not_exists, cascade)

    def list_tables(self, database_name: str) -> List[str]:
        return sorted(name for name in filesystem_call(self._native.list_tables, database_name)
                      if not name.startswith('.'))

    def _load_data_table(self, identifier: Identifier) -> RustTable:
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        table_path = self.get_table_path(identifier)
        native_table = filesystem_call(self._native.get_table, identifier=identifier)
        table_schema = TableSchema.from_json(native_table.schema_json())
        if relative_local_path(native_filesystem_path(self.warehouse)):
            # Workers may restore this table in a different working directory.
            table_path = native_table.location()

        from pypaimon.execution.native.table import _retain_filesystem_table
        environment = CatalogEnvironment(identifier=identifier, catalog_loader=self.catalog_loader())
        table = RustTable(self.file_io, identifier, table_path, table_schema, environment)
        _retain_filesystem_table(table, self._native, native_table)
        return table

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        return TableSchema.from_json(filesystem_call(self._native.get_table, identifier=identifier).schema_json())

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
        self.get_database(target_identifier.get_database_name())
        return filesystem_call(self._native.rename_table, identifier_pair(target_identifier),
                               identifier=source_identifier, target=target_identifier)

    def drop_table(self, identifier: Union[str, Identifier], ignore_if_not_exists: bool = False) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_branch(identifier, "drop_table")
        check_not_system_table(identifier, "drop_table")
        return filesystem_call(self._native.drop_table, ignore_if_not_exists, identifier=identifier)

    def list_partitions_paged(
            self,
            identifier: Union[str, Identifier],
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            partition_name_pattern: Optional[str] = None,
    ) -> '_responses.PagedList[_responses.Partition]':
        from pypaimon.catalog.catalog_utils import _page_partitions

        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)

        # Filesystem catalogs return all manifest partitions in a single page.
        rows, _ = filesystem_call(self._native.list_partitions_paged, identifier=identifier)
        partitions = partition_rows(rows)
        if partitions and len(partitions[0].spec) > 1:
            keys = self.get_table_schema(identifier).partition_keys
            for part in partitions:
                part.spec = {key: part.spec[key] for key in keys}
        # Preserve the binary-key order for colliding display names.
        partitions.sort(key=lambda part: ','.join(f'{k}={v}' for k, v in sorted(part.spec.items())))
        return _page_partitions(partitions, max_results, page_token, partition_name_pattern)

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
        validate_tag_retention(time_retained)
        return filesystem_call(self._native.create_tag, tag_name, snapshot_id, time_retained,
                               ignore_if_exists, identifier=identifier)

    def delete_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        return filesystem_call(self._native.delete_tag, tag_name, identifier=identifier)

    def get_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
    ) -> '_responses.GetTagResponse':
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        response = filesystem_call(self._native.get_tag, tag_name, identifier=identifier)
        return JSON.from_json(response.to_json(), _responses.GetTagResponse)

    def list_tags_paged(
            self,
            identifier: Union[str, Identifier],
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            tag_name_prefix: Optional[str] = None,
    ) -> '_responses.PagedList':
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        return _responses.PagedList(*filesystem_call(
            self._native.list_tags_paged, max_results, page_token, tag_name_prefix, identifier=identifier))

    def rename_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
            target_tag_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        table = filesystem_call(self._native.get_table, identifier=identifier)
        return filesystem_call(table.rename_tag, tag_name, target_tag_name)

    def replace_tag(
            self,
            identifier: Union[str, Identifier],
            tag_name: str,
            snapshot_id: Optional[int] = None,
            time_retained: Optional[str] = None,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        validate_tag_retention(time_retained)
        table = filesystem_call(self._native.get_table, identifier=identifier)
        return filesystem_call(table.replace_tag, tag_name, snapshot_id, time_retained)

    def create_branch(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
            tag_name: Optional[str] = None,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        if identifier.get_branch_name() is not None:
            source = filesystem_call(self._native.get_table, identifier=identifier)
            return filesystem_call(source.create_branch, branch_name, tag_name)
        return filesystem_call(self._native.create_branch, branch_name, tag_name, identifier=identifier)

    def drop_branch(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        return filesystem_call(self._native.drop_branch, branch_name, identifier=identifier)

    def rename_branch(
            self,
            identifier: Union[str, Identifier],
            from_branch: str,
            to_branch: str,
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        table = filesystem_call(self._native.get_table, identifier=identifier)
        try:
            return filesystem_call(table.rename_branch, from_branch, to_branch)
        except ValueError as e:
            if "doesn't exist" in str(e):
                raise BranchNotExistException(from_branch) from e
            if "already exists" in str(e):
                raise BranchAlreadyExistException(to_branch) from e
            raise

    def fast_forward(
            self,
            identifier: Union[str, Identifier],
            branch_name: str,
    ) -> None:
        from pypaimon.branch.filesystem_branch_manager import FileSystemBranchManager

        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_system_table(identifier, "fast_forward")
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        FileSystemBranchManager.invalidate_fast_forward_cache(
            self.file_io, self.get_table_path(identifier), identifier)
        return filesystem_call(self._native.fast_forward, branch_name, identifier=identifier)

    def list_branches(
            self,
            identifier: Union[str, Identifier],
    ) -> List[str]:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        return filesystem_call(self._native.list_branches, identifier=identifier)
