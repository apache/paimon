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

from pypaimon.catalog import catalog_exception as errors
from pypaimon.catalog.catalog import Catalog, _responses
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.catalog.catalog_utils import (
    check_function_name, check_not_branch, check_not_system_database, check_not_system_table,
    is_valid_function_name, load_table,
)
from pypaimon.catalog.database import Database
from pypaimon.catalog.rest.property_change import PropertyChange
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions, FuseOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.table_snapshot import TableSnapshot
from pypaimon.table.instant import SnapshotInstant, TagInstant


def _identifier(value):
    return value if isinstance(value, Identifier) else Identifier.from_string(value)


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
            catalog = PaimonCatalog(self.native_options(), config_required=True)
            self._context = context.with_options(Options(catalog.rest_options()))
            options = self.native_options()
            self._handles.get_or_create(options, lambda: catalog, variant=tuple(sorted(options.items())))

    def context(self):
        return self._context

    def native_options(self):
        properties = self._context.options
        options = _options_to_native(properties.to_map())
        for flag in (FuseOptions.FUSE_ENABLED, CatalogOptions.DATA_TOKEN_ENABLED):
            if flag.key() in options:
                options[flag.key()] = _option_value_to_string(properties.get(flag))
        options['metastore'] = self.metastore
        return options

    def native_catalog(self, options=None):
        properties = self.native_options()
        effective = dict(properties if options is None else options, metastore=self.metastore)
        if self.metastore == 'filesystem':
            effective['warehouse'] = native_filesystem_path(effective['warehouse'])

        def create():
            from pypaimon_rust.datafusion import PaimonCatalog
            return PaimonCatalog(effective, config_required=False)

        # Read-only and writable OSS implementations need distinct clients.
        return self._handles.get_or_create(properties, create, variant=tuple(sorted(effective.items())))

    def load_table_token(self, identifier):
        response = _call(self.native_catalog().load_table_token, identifier=identifier)
        return JSON.from_json(response, _responses.GetTableTokenResponse)

    def load(self):
        return RustCatalog(self)


class RustCatalog(Catalog):
    """Common lifetime for the filesystem and REST bindings of PaimonCatalog."""

    def __init__(self, loader):
        self._loader = loader
        self.context = loader.context()
        loader.native_catalog()
        self._rest = loader.metastore == 'rest'
        self.catalog_options = self.context.options
        self.warehouse = self.catalog_options.get(CatalogOptions.WAREHOUSE)
        self._cache_manager = CachingFileIO.create_cache_manager(self.catalog_options)
        if self._rest:
            self.data_token_enabled = self.catalog_options.get(CatalogOptions.DATA_TOKEN_ENABLED)
            self._fuse_resolver = None
            if self.catalog_options.get(FuseOptions.FUSE_ENABLED):
                from pypaimon.catalog.rest.fuse_support import FusePathResolver
                self._fuse_resolver = FusePathResolver(self.catalog_options, self)
        else:
            self.catalog_context = self.context
            self.file_io = self.file_io_from_options(self.warehouse)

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

    def supports_version_management(self):
        return self._rest

    def list_databases(self):
        names = self._native.list_databases()
        return names if self._rest else sorted(names)

    def list_databases_paged(self, max_results=None, page_token=None, database_name_pattern=None):
        return _responses.PagedList(*self._native.list_databases_paged(max_results, page_token, database_name_pattern))

    def get_database(self, name):
        return Database(name, _call(self._native.get_database, name))

    def create_database(self, name: str, ignore_if_exists: bool,
                        properties: Optional[Dict[str, str]] = None) -> None:
        check_not_system_database(name)
        return _call(self._native.create_database, name, ignore_if_exists, properties)

    def drop_database(self, name: str, ignore_if_not_exists: bool = False, cascade: bool = False) -> None:
        check_not_system_database(name)
        return _call(self._native.drop_database, name, ignore_if_not_exists, cascade)

    def alter_database(self, name, changes):
        check_not_system_database(name)
        if not self._rest:
            return super().alter_database(name, changes)
        updates, removals = PropertyChange.get_set_properties_to_remove_keys(changes)
        _call(self._native.alter_database, name, list(removals), updates)

    def list_tables(self, database_name):
        names = _call(self._native.list_tables, database_name)
        return names if self._rest else sorted(name for name in names if not name.startswith('.'))

    def list_tables_paged(self, database_name, max_results=None, page_token=None,
                          table_name_pattern=None, table_type=None):
        return _responses.PagedList(*_call(self._native.list_tables_paged, database_name, max_results,
                                           page_token, table_name_pattern, table_type))

    def get_database_path(self, name) -> str:
        warehouse = self.warehouse.rstrip('/')
        return f"{warehouse}/{name}{Catalog.DB_SUFFIX}"

    def get_table_path(self, identifier: Identifier) -> str:
        db_path = self.get_database_path(identifier.get_database_name())
        return f"{db_path}/{identifier.get_table_name()}"

    def get_table(self, identifier):
        return load_table(identifier, self._load_data_table)

    def get_table_by_id(self, table_id):
        if not self._rest:
            return super().get_table_by_id(table_id)
        native, response = self._native.load_rest_table_by_id(table_id)
        return self._rest_table(native, response)

    def _load_data_table(self, identifier):
        if self._rest:
            native, response = _call(self._native.load_rest_table, identifier=identifier)
            return self._rest_table(native, response, identifier)
        return self._filesystem_table(identifier)

    def _filesystem_table(self, identifier: Identifier):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.table import retain_storage_table
        from pypaimon.execution.native.rust_table import RustTable

        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        table_path = self.get_table_path(identifier)
        native_table = _call(self._native.get_table, identifier=identifier)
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

    def _rest_table(self, native, response, identifier=None):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.rust_table import RustTable
        from pypaimon.execution.native.table import retain_rest_table

        metadata = JSON.from_json(response, _responses.GetTableResponse)
        if identifier is None:
            identifier = Identifier.create(metadata.get_database(), metadata.get_name())
        path = metadata.get_path()
        if native is None:
            # Iceberg and Lance are metadata-only without their own table engine.
            schema = TableSchema.from_schema(metadata.schema_id, metadata.get_schema())
            kind = TableType(schema.options['type'])
        else:
            schema = TableSchema.from_json(native.schema_json())
            kind = native.table_type()
        schema.options[CoreOptions.PATH.key()] = path
        metadata.put_audit_options_to(schema.options)
        external = metadata.get_is_external()
        standalone = external and kind not in (TableType.FORMAT_TABLE, TableType.OBJECT_TABLE)
        environment = CatalogEnvironment(
            identifier, metadata.get_id(), None if standalone else self.catalog_loader(),
            supports_version_management=True, rest_table_response=response, catalog_context=self.context)
        file_io = self.file_io_from_options(path) if external else self.file_io_for_data(path, identifier)
        table = RustTable(file_io, identifier, path, schema, environment, table_type=kind)
        if native is not None:
            retain_rest_table(table, native, self._native)
        return table

    def file_io_from_options(self, table_path: str) -> FileIO:
        return CachingFileIO.wrap_with_caching_if_needed(
            FileIO.get(table_path, self.context.options), self.context.options,
            self._cache_manager)

    def file_io_for_data(self, table_path: str, identifier: Identifier):
        from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
        if self._fuse_resolver is not None:
            file_io = self._fuse_resolver.get_file_io(
                table_path, identifier, self.data_token_enabled,
                rest_token_file_io_factory=lambda: RESTTokenFileIO(
                    identifier, table_path, self.context.options, catalog_loader=self._loader),
                default_file_io_factory=lambda: self.file_io_from_options(table_path),
            )
        elif self.data_token_enabled:
            file_io = RESTTokenFileIO(
                identifier, table_path, self.context.options, catalog_loader=self._loader)
        else:
            file_io = self.file_io_from_options(table_path)
        return CachingFileIO.wrap_with_caching_if_needed(
            file_io, self.context.options, self._cache_manager)

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        return TableSchema.from_json(_call(self._native.get_table, identifier=identifier).schema_json())

    def create_table(self, identifier: Union[str, Identifier], schema: Schema, ignore_if_exists: bool) -> None:
        if schema is None:
            raise ValueError("Schema cannot be None")
        auto_create = schema.options.get(CoreOptions.AUTO_CREATE.key()) if schema.options else None
        if not self._rest and auto_create is not None and OptionsUtils.convert_to_boolean(auto_create):
            raise ValueError(f"The value of {CoreOptions.AUTO_CREATE.key()} property should be False.")
        identifier = _identifier(identifier)
        check_not_branch(identifier, "create_table")
        check_not_system_table(identifier, "create_table")
        return _call(self._native.create_table, schema_json(schema), ignore_if_exists, identifier=identifier)

    def alter_table(self, identifier: Union[str, Identifier], changes: List[SchemaChange],
                    ignore_if_not_exists: bool = False) -> None:
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "alter_table")
        return _call(self._native.alter_table, json_array(changes), ignore_if_not_exists, identifier=identifier)

    def rename_table(self, source_identifier: Union[str, Identifier],
                     target_identifier: Union[str, Identifier]) -> None:
        source_identifier = _identifier(source_identifier)
        target_identifier = _identifier(target_identifier)
        check_not_branch(source_identifier, "rename_table")
        check_not_branch(target_identifier, "rename_table")
        check_not_system_table(source_identifier, "rename_table")
        check_not_system_table(target_identifier, "rename_table")
        if not self._rest:
            self.get_database(target_identifier.get_database_name())
        return _call(self._native.rename_table, identifier_pair(target_identifier),
                     identifier=source_identifier, target=target_identifier)

    def drop_table(self, identifier: Union[str, Identifier], ignore_if_not_exists: bool = False) -> None:
        identifier = _identifier(identifier)
        check_not_branch(identifier, "drop_table")
        check_not_system_table(identifier, "drop_table")
        return _call(self._native.drop_table, ignore_if_not_exists, identifier=identifier)

    def create_partitions(self, identifier, partitions, ignore_if_exists=True):
        _call(self._native.create_partitions, partitions, ignore_if_exists, identifier=identifier)

    def drop_partitions(self, identifier, partitions):
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        _call(self._native.drop_partitions, partitions, identifier=identifier)

    def list_partitions_paged(self, identifier, max_results=None, page_token=None, partition_name_pattern=None):
        identifier = _identifier(identifier)
        if not self._rest:
            if partition_name_pattern is not None:
                raise NotImplementedError("Filesystem catalog does not support partition name patterns.")
            max_results = page_token = None
        rows, token = _call(self._native.list_partitions_paged, max_results, page_token,
                            partition_name_pattern, identifier=identifier)
        partitions = partition_rows(rows)
        if not self._rest and partitions and len(partitions[0].spec) > 1:
            keys = self.get_table_schema(identifier).partition_keys
            for part in partitions:
                part.spec = {key: part.spec[key] for key in keys}
        return _responses.PagedList(partitions, token)

    def load_snapshot(self, identifier):
        if not self._rest:
            raise NotImplementedError("Filesystem catalog does not support load_snapshot")
        result = _call(self._native.load_snapshot, identifier=identifier)
        return JSON.from_json(result.to_json(), TableSnapshot) if result is not None else None

    def commit_snapshot(self, identifier, table_uuid, base_snapshot_uuid, snapshot, statistics):
        if not self._rest:
            raise NotImplementedError("This catalog does not support commit catalog")
        if snapshot is None or statistics is None:
            raise ValueError("Snapshot and statistics cannot be None")
        return _call(self._native.commit_snapshot, table_uuid, base_snapshot_uuid, JSON.to_json(snapshot),
                     json_array(statistics), identifier=identifier)

    def rollback_to(self, identifier, instant, from_snapshot=None, *, table_uuid=None):
        from pypaimon_rust.datafusion import Instant
        if isinstance(instant, SnapshotInstant):
            target = Instant.snapshot(instant.snapshot_id)
        elif isinstance(instant, TagInstant):
            target = Instant.tag(instant.tag_name)
        else:
            raise ValueError(f"Unknown instant type: {type(instant).__name__}")
        return self._native.rollback_to(identifier_pair(identifier), target, from_snapshot, table_uuid=table_uuid)

    def create_tag(self, identifier, tag_name, snapshot_id=None, time_retained=None, ignore_if_exists=False):
        validate_tag_retention(time_retained)
        return _call(self._native.create_tag, tag_name, snapshot_id, time_retained,
                     ignore_if_exists, identifier=identifier)

    def delete_tag(self, identifier, tag_name):
        return _call(self._native.delete_tag, tag_name, identifier=identifier)

    def get_tag(self, identifier, tag_name):
        response = _call(self._native.get_tag, tag_name, identifier=identifier)
        return JSON.from_json(response.to_json(), _responses.GetTagResponse)

    def list_tags_paged(self, identifier, max_results=None, page_token=None, tag_name_prefix=None):
        return _responses.PagedList(*_call(
            self._native.list_tags_paged, max_results, page_token, tag_name_prefix, identifier=identifier))

    def rename_tag(self, identifier, tag_name, target_tag_name):
        if self._rest:
            raise NotImplementedError("REST catalog does not support rename_tag.")
        table = _call(self._native.get_table, identifier=identifier)
        return _call(table.rename_tag, tag_name, target_tag_name)

    def replace_tag(self, identifier, tag_name, snapshot_id=None, time_retained=None):
        if self._rest:
            raise NotImplementedError("REST catalog does not support replace_tag.")
        validate_tag_retention(time_retained)
        table = _call(self._native.get_table, identifier=identifier)
        return _call(table.replace_tag, tag_name, snapshot_id, time_retained)

    def create_branch(self, identifier, branch_name, tag_name=None):
        identifier = _identifier(identifier)
        if not self._rest and identifier.get_branch_name() is not None:
            source = _call(self._native.get_table, identifier=identifier)
            return _call(source.create_branch, branch_name, tag_name)
        return _call(self._native.create_branch, branch_name, tag_name, identifier=identifier)

    def drop_branch(self, identifier, branch_name):
        return _call(self._native.drop_branch, branch_name, identifier=identifier)

    def rename_branch(self, identifier, from_branch, to_branch):
        if self._rest:
            raise NotImplementedError('REST branch rename is not supported, matching Java RESTCatalog.')
        table = _call(self._native.get_table, identifier=identifier)
        try:
            return _call(table.rename_branch, from_branch, to_branch)
        except ValueError as e:
            if "doesn't exist" in str(e):
                raise errors.BranchNotExistException(from_branch) from e
            if "already exists" in str(e):
                raise errors.BranchAlreadyExistException(to_branch) from e
            raise

    def fast_forward(self, identifier, branch_name):
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "fast_forward")
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        return _call(self._native.fast_forward, branch_name, identifier=identifier)

    def list_branches(self, identifier):
        return _call(self._native.list_branches, identifier=identifier)

    def auth_table_query(self, identifier, select=None):
        payload = self._native.auth_table_query(identifier_pair(identifier), select)
        response = JSON.from_json(payload, _responses.AuthTableQueryResponse)
        return TableQueryAuthResult(response.filter, response.column_masking)

    def list_functions(self, database_name):
        return _call(self._native.list_functions, database_name)

    def get_function(self, identifier):
        identifier = _identifier(identifier)
        if not is_valid_function_name(identifier.get_object_name()):
            raise errors.FunctionNotExistException(identifier)
        raw = _call(self._native.get_function, identifier=identifier)
        return JSON.from_json(raw, _responses.GetFunctionResponse).to_function(identifier)

    def create_function(self, identifier, function, ignore_if_exists=False):
        from pypaimon.api.api_request import CreateFunctionRequest
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        request = CreateFunctionRequest(
            name=function.name(), input_params=function.input_params(), return_params=function.return_params(),
            deterministic=function.is_deterministic(), definitions=function.definitions(),
            comment=function.comment(), options=function.options())
        _call(self._native.create_function, JSON.to_json(request), ignore_if_exists, identifier=identifier)

    def drop_function(self, identifier, ignore_if_not_exists=False):
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        _call(self._native.drop_function, ignore_if_not_exists, identifier=identifier)

    def alter_function(self, identifier, changes, ignore_if_not_exists=False):
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        try:
            _call(self._native.alter_function, json_array(changes), identifier=identifier)
        except errors.FunctionNotExistException:
            if not ignore_if_not_exists:
                raise

    def list_functions_paged(self, database_name, max_results=None, page_token=None, function_name_pattern=None):
        return _responses.PagedList(*_call(self._native.list_functions_paged, database_name, max_results,
                                           page_token, function_name_pattern))

    def list_functions_paged_globally(self, database_name_pattern=None, function_name_pattern=None,
                                      max_results=None, page_token=None):
        raw, token = self._native.list_functions_paged_globally(
            database_name_pattern, function_name_pattern, max_results, page_token)
        names = [Identifier.create(item['database'], item['object']) for item in json.loads(raw)]
        return _responses.PagedList(names, token)

    def list_function_details_paged(self, database_name, max_results=None, page_token=None, function_name_pattern=None):
        raw, token = _call(self._native.list_function_details_paged, database_name, max_results,
                           page_token, function_name_pattern)
        return _responses.PagedList([_responses.GetFunctionResponse.from_dict(item).to_function(
            Identifier.create(database_name, item['name'])) for item in json.loads(raw)], token)

    def create_model(self, identifier, definition, comment=None, ignore_if_exists=False):
        from pypaimon.api.model import CreateModelRequest, GetModelResponse
        identifier = _identifier(identifier)
        request = CreateModelRequest(name=identifier.get_object_name(), definition=definition, comment=comment)
        try:
            raw = _call(self._native.create_model, JSON.to_json(request), identifier=identifier)
        except errors.ModelAlreadyExistException:
            if ignore_if_exists:
                return self.get_model(identifier)
            raise
        return JSON.from_json(raw, GetModelResponse).to_model(identifier.get_database_name())

    def get_model(self, identifier):
        from pypaimon.api.model import GetModelResponse
        identifier = _identifier(identifier)
        raw = _call(self._native.get_model, identifier=identifier)
        return JSON.from_json(raw, GetModelResponse).to_model(identifier.get_database_name())

    def list_models(self, database_name):
        from pypaimon.api.model import GetModelResponse
        raw = _call(self._native.list_models, database_name)
        return [GetModelResponse.from_dict(item).to_model(database_name) for item in json.loads(raw)]

    def drop_model(self, identifier, ignore_if_not_exists=False):
        try:
            _call(self._native.drop_model, identifier=identifier)
        except errors.ModelNotExistException:
            if not ignore_if_not_exists:
                raise

    def upsert_semantic_view(self, identifier, definition):
        from pypaimon.api.semantic_view import UpsertSemanticViewRequest
        request = UpsertSemanticViewRequest(definition)
        raw = self._native.upsert_semantic_view(identifier_pair(identifier), JSON.to_json(request.definition))
        return JSON.from_json(raw, _responses.GetSemanticViewResponse)

    def get_semantic_view(self, identifier):
        raw = self._native.get_semantic_view(identifier_pair(identifier))
        return JSON.from_json(raw, _responses.GetSemanticViewResponse)

    def list_semantic_views_paged(self, database_name, max_results=None, page_token=None):
        if max_results is not None and (isinstance(max_results, bool) or not isinstance(max_results, int)):
            raise ValueError("max_results must be an integer between 1 and 1000")
        return _responses.PagedList(*self._native.list_semantic_views_paged(database_name, max_results, page_token))

    def delete_semantic_view(self, identifier):
        self._native.delete_semantic_view(identifier_pair(identifier))

    def permission_management(self):
        from pypaimon.api.rest_permission_management import RESTPermissionManagement
        return RESTPermissionManagement(self)

    def policy_management(self):
        from pypaimon.api.rest_policy_management import RESTPolicyManagement
        return RESTPolicyManagement(self)

    def list_permissions(self, request):
        rows, token = self._native.list_permissions(
            JSON.to_json(request.resource()), request.get_principal(),
            request.get_access(), request.get_max_results(), request.get_page_token())
        return _responses.ListPermissionsResponse.from_dict({'permissions': json.loads(rows), 'nextPageToken': token})

    def grant_permission(self, assignment):
        return self._native.grant_permission(JSON.to_json(assignment))

    def revoke_permission(self, resource, access, principal):
        return self._native.revoke_permission(JSON.to_json(resource), access, principal)

    def list_policies(self, request):
        kind = request.get_type()
        rows, token = self._native.list_policies(
            JSON.to_json(request.get_resource()), kind.name if kind else None,
            request.get_principal(), request.get_column(), request.get_max_results(), request.get_page_token())
        return _responses.ListPoliciesResponse.from_dict({'policies': json.loads(rows), 'nextPageToken': token})

    def create_policy(self, policy):
        return self._native.create_policy(JSON.to_json(policy))

    def drop_policy(self, resource, policy_type, principal, column, ignore_if_not_exists):
        return self._native.drop_policy(JSON.to_json(resource), policy_type.name,
                                        principal, column, ignore_if_not_exists)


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
    identifier = _identifier(identifier)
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


# The CLI, branch manager and catalog clients use these exceptions for control flow.
_RESOURCE_ERRORS = {
    'DATABASE': (errors.DatabaseNotExistException, errors.DatabaseAlreadyExistException),
    'TABLE': (errors.TableNotExistException, errors.TableAlreadyExistException),
    'BRANCH': (errors.BranchNotExistException, errors.BranchAlreadyExistException),
    'TAG': (errors.TagNotExistException, errors.TagAlreadyExistException),
    'FUNCTION': (errors.FunctionNotExistException, errors.FunctionAlreadyExistException),
    'MODEL': (errors.ModelNotExistException, errors.ModelAlreadyExistException),
}


def _call(method, *args, identifier=None, target=None):
    from pypaimon_rust.datafusion import CatalogError
    try:
        if identifier is not None:
            return method(identifier_pair(identifier), *args)
        return method(*args)
    except CatalogError as err:
        exceptions = _RESOURCE_ERRORS.get(err.resource_type)
        if not exceptions or err.code not in (404, 409):
            raise
        name = err.resource_name
        if identifier is not None:
            identifier = _identifier(identifier)
        if err.resource_type in ('TABLE', 'FUNCTION', 'MODEL'):
            if identifier is None:
                raise
            name = target if target is not None and err.code == 409 else identifier
        elif err.resource_type == 'DATABASE' and not name:
            name = identifier.get_database_name() if identifier is not None else args[0]
        missing, already_exists = exceptions
        if err.code == 404:
            raise missing(name) from err
        raise already_exists(name) from err
