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

"""Rust catalogs selected once by CatalogFactory and shared by table loaders."""

import json
import os
from threading import Lock
from types import SimpleNamespace
from typing import Dict, List, Optional, Union
from urllib.parse import urlsplit

from pypaimon.catalog.catalog import Catalog, _responses
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_exception import BranchAlreadyExistException, BranchNotExistException
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.catalog.catalog_utils import check_not_branch, check_not_system_database, check_not_system_table
from pypaimon.catalog.database import Database
from pypaimon.catalog.filesystem_catalog import FileSystemCatalog
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.table_schema import TableSchema


class _ProcessLocalHandles:
    """Keep clients for one binding and its storage variants within a process."""

    def __init__(self):
        self._states = {}

    def __getstate__(self):
        return {}

    def __setstate__(self, state):
        self.__init__()

    def get_or_create(self, key, create, *, variant=None):
        # Do not acquire an inherited lock or serialize native clients to workers.
        pid = os.getpid()
        states = self._states
        state = states.get(pid)
        if state is None:
            state = states.setdefault(pid, SimpleNamespace(lock=Lock(), key=None, handles={}))
            self._states = {pid: state}
        with state.lock:
            if state.key != key:
                state.handles.clear()
                state.key = key
            if variant not in state.handles:
                state.handles[variant] = create()
            return state.handles[variant]


class RustCatalogLoader(CatalogLoader):
    """Carry resolved catalog options to workers without serializing clients or locks."""

    def __init__(self, context, config_required):
        self.metastore = context.options.get(CatalogOptions.METASTORE)
        self._context = context
        self._handles = _ProcessLocalHandles()
        if self.metastore == 'rest' and config_required:
            from pypaimon_rust.datafusion import PaimonCatalog
            catalog = PaimonCatalog(self._options(), config_required=True)
            self._context = context.with_options(Options(catalog.rest_options()))
            options = self._options()
            self._handles.get_or_create(options, lambda: catalog, variant=tuple(sorted(options.items())))

    def context(self):
        return self._context

    def _options(self):
        options = _options_to_native(self._context.options.to_map())
        options['metastore'] = self.metastore
        return options

    def native_catalog(self, options=None):
        properties = self._options()
        effective = dict(properties if options is None else options, metastore=self.metastore)
        if self.metastore == 'filesystem':
            effective['warehouse'] = native_filesystem_path(effective['warehouse'])

        def create():
            from pypaimon_rust.datafusion import PaimonCatalog
            return PaimonCatalog(effective, config_required=False)

        # Read-only and writable OSS implementations need distinct clients.
        return self._handles.get_or_create(properties, create, variant=tuple(sorted(effective.items())))

    def load(self):
        if self.metastore == 'rest':
            from pypaimon.execution.native.rest_catalog import RustRESTCatalog
            return RustRESTCatalog(self)
        return _FileSystem(self)


class RustCatalog(Catalog):
    """Common lifetime for the filesystem and REST bindings of PaimonCatalog."""

    def __init__(self, loader):
        self._loader = loader
        self.context = loader.context()
        loader.native_catalog()

    @property
    def _native(self):
        return self._loader.native_catalog()

    @staticmethod
    def create(context, config_required=True):
        from pypaimon.common.native_support import unsupported_native
        from pypaimon.execution.native.runtime import native_runtime_available
        if context.options.get(CatalogOptions.METASTORE) == 'filesystem':
            warehouse = context.options.get(CatalogOptions.WAREHOUSE)
            if not warehouse:
                raise ValueError("Filesystem catalog requires a warehouse")
            if not native_filesystem_supported(warehouse):
                unsupported_native('filesystem scheme for warehouse')
        if not native_runtime_available():
            unsupported_native('pypaimon-rust is unavailable')
        return RustCatalogLoader(context, config_required).load()

    def catalog_loader(self):
        return self._loader

    def __reduce__(self):
        return self._loader.load, ()


class _FileSystem(RustCatalog, FileSystemCatalog):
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

    def _load_data_table(self, identifier: Identifier):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.table import retain_storage_table
        from pypaimon.table.rust_table import RustTable

        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        table_path = self.get_table_path(identifier)
        native_table = filesystem_call(self._native.get_table, identifier=identifier)
        table_schema = TableSchema.from_json(native_table.schema_json())
        table_type = native_table.table_type()
        # Directory tables may use an external path. Workers also need a
        # resolved location when the warehouse is relative.
        if (relative_local_path(native_filesystem_path(self.warehouse))
                or table_type in (TableType.FORMAT_TABLE, TableType.OBJECT_TABLE)):
            table_path = native_table.location()

        environment = CatalogEnvironment(identifier=identifier, catalog_loader=self.catalog_loader())
        table = RustTable(self.file_io, identifier, table_path, table_schema, environment, table_type=table_type)
        retain_storage_table(table, native_table, catalog=self._native)
        return table

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        return TableSchema.from_json(filesystem_call(self._native.get_table, identifier=identifier).schema_json())

    def create_table(self, identifier: Union[str, Identifier], schema: Schema, ignore_if_exists: bool) -> None:
        auto_create = schema.options.get(CoreOptions.AUTO_CREATE.key()) if schema.options else None
        if auto_create is not None and OptionsUtils.convert_to_boolean(auto_create):
            raise ValueError(f"The value of {CoreOptions.AUTO_CREATE.key()} property should be False.")
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_branch(identifier, "create_table")
        check_not_system_table(identifier, "create_table")
        return filesystem_call(self._native.create_table, schema_json(schema), ignore_if_exists, identifier=identifier)

    def alter_table(self, identifier: Union[str, Identifier], changes: List[SchemaChange],
                    ignore_if_not_exists: bool = False) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_system_table(identifier, "alter_table")
        try:
            return filesystem_call(self._native.alter_table, json_array(changes), ignore_if_not_exists,
                                   identifier=identifier)
        except ValueError as e:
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
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        check_not_system_table(identifier, "fast_forward")
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        return filesystem_call(self._native.fast_forward, branch_name, identifier=identifier)

    def list_branches(
            self,
            identifier: Union[str, Identifier],
    ) -> List[str]:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        return filesystem_call(self._native.list_branches, identifier=identifier)


def _option_value_to_string(value, key='') -> str:
    """Stringify an option value for the Rust catalog.

    Python bools stringify to ``'True'``/``'False'``; Rust parses booleans
    case-sensitively, so emit lowercase ``'true'``/``'false'`` instead.
    """
    if isinstance(value, (bool, float)) and key == CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM.key():
        # Encode typed integers before table copies lose their Python type.
        try:
            return str(int(value))
        except (ValueError, OverflowError):
            # Rust validates the effective value after applying build overrides.
            pass
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, list) and key.startswith('full-text.'):
        from pypaimon.globalindex.full_text_options import _option_value as full_text_option_value
        return full_text_option_value(value)
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value)
    return OptionsUtils.convert_to_string(value)


def _options_to_native(options) -> dict:
    """Encode all effective options for Rust; None represents an unset option."""
    return {str(key): _option_value_to_string(value, str(key))
            for key, value in options.items() if value is not None}


def native_filesystem_supported(path):
    return os.path.isabs(path) or urlsplit(path).scheme in (
        '', 'file', 'oss', 's3', 's3a', 'gs', 'az', 'abfs', 'abfss')


def native_filesystem_path(path):
    # Python accepts encoded file URIs as warehouse/table roots. Rust FileIO
    # treats '%' literally to preserve partition values such as pt=a%2Fb.
    if path.startswith('file:') and ('%' in path or not path.startswith('file:/')):
        from pypaimon.filesystem.local_file_io import LocalFileIO
        return str(LocalFileIO._to_file(path))
    return path


def relative_local_path(path):
    return not os.path.isabs(path) and not urlsplit(path).scheme


def native_file_io_supported(file_io):
    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.local_file_io import LocalFileIO
    from pypaimon.filesystem.oss_file_io import OssFileIO
    from pypaimon.filesystem.pyarrow_file_io import PyArrowFileIO
    from pypaimon.filesystem.resolving_file_io import ResolvingFileIO

    # Respect Python FileIO extensions and per-instance hooks, including
    # overrides on the cache itself as well as its delegate.
    hooks = ('exists', 'list_status', 'rename', 'delete', 'delete_quietly', 'read_file_utf8',
             'overwrite_file_utf8', 'new_input_stream', 'new_output_stream', 'try_to_write_atomic', 'mkdirs')
    if type(file_io) is CachingFileIO:
        if any(name in vars(file_io) for name in hooks):
            return False
        file_io = file_io._delegate
    return (type(file_io) in (LocalFileIO, PyArrowFileIO, ResolvingFileIO, OssFileIO)
            and not any(name in vars(file_io) for name in hooks))


def identifier_pair(identifier):
    return identifier.get_database_name(), identifier.get_object_name()


def schema_json(schema):
    data = json.loads(JSON.to_json(schema))
    data['options'] = _options_to_native(schema.options)
    return json.dumps(data)


def json_array(records):
    return '[' + ','.join(JSON.to_json(record) for record in records) + ']'


def partition_rows(rows):
    from pypaimon.api.api_response import Partition
    return [JSON.from_json(json.dumps(row), Partition) for row in json.loads(rows)]


def validate_tag_retention(retention):
    if retention is not None:
        from pypaimon.common.time_utils import parse_duration_nanos
        if parse_duration_nanos(retention) % 1000:
            raise ValueError("PyPaimon cannot represent sub-microsecond tag retention")


def filesystem_call(method, *args, identifier=None, target=None):
    from pypaimon_rust.datafusion import CatalogError
    from pypaimon.catalog.catalog_exception import (
        BranchAlreadyExistException, BranchNotExistException,
        DatabaseAlreadyExistException, DatabaseNotExistException, TableAlreadyExistException,
        TableNotExistException, TagAlreadyExistException, TagNotExistException,
    )
    try:
        if identifier is not None:
            return method(identifier_pair(identifier), *args)
        return method(*args)
    except CatalogError as err:
        if err.code == 400:
            if method.__name__ in ('get_table', 'load_table'):
                raise RuntimeError(err.message) from err
            raise ValueError(err.message) from err
        if err.resource_type == 'TABLE':
            if err.code == 404:
                raise TableNotExistException(identifier) from err
            if err.code == 409:
                raise TableAlreadyExistException(target or identifier) from err
        if err.resource_type == 'DATABASE':
            if err.code == 404:
                raise DatabaseNotExistException(err.resource_name) from err
            if err.code == 409:
                raise DatabaseAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'SNAPSHOT' and err.code == 404:
            raise ValueError(f"Snapshot id '{err.resource_name}' doesn't exist.") from err
        if err.resource_type == 'BRANCH':
            if err.code == 404:
                raise BranchNotExistException(err.resource_name) from err
            if err.code == 409:
                raise BranchAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'TAG':
            if err.code == 404:
                raise TagNotExistException(err.resource_name) from err
            if err.code == 409:
                raise TagAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'DATABASE_NOT_EMPTY':
            raise ValueError("Database {} is not empty. Use cascade=True to drop all tables first."
                             .format(err.resource_name)) from err
        raise
