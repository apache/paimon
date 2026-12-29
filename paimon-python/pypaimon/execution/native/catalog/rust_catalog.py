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

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.metadata import GetTagResponse, PagedList, Partition
from pypaimon.management.permission_management import PermissionManagement
from pypaimon.management.policy_management import PolicyManagement
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.catalog.catalog_utils import (
    check_function_name, check_not_branch, check_not_system_database, check_not_system_table,
    is_valid_function_name, load_table,
)
from pypaimon.catalog.database import Database
from pypaimon.catalog.property_change import PropertyChange
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.execution.native.catalog import records
from pypaimon.execution.native.catalog.records import native_identifier
from pypaimon.execution.native.file_io import RustFileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions, FuseOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils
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

    def get_or_create(self, key, create, *, variant=None, options=()):
        # Do not acquire an inherited lock or serialize native clients to workers.
        pid = os.getpid()
        states = self._states
        state = states.get(pid)
        if state is None:
            state = states.setdefault(pid, SimpleNamespace(lock=Lock(), key=None, options=(), handles={}))
            self._states = {pid: state}
        with state.lock:
            if state.key != key or state.options != options:
                state.handles.clear()
                state.key = key
                # Capture mutable maps only when the binding changes.
                state.options = tuple(values.copy() for values in options)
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
            self._bind(catalog)

    def _bind(self, catalog):
        self._handles.get_or_create(None, lambda: catalog, options=(self._context.options.to_map(),))

    def __getstate__(self):
        # Pickle shares the catalog with its tables, including across copies.
        return self._context, self.native_catalog()

    def __setstate__(self, state):
        context, catalog = state
        self.__init__(context, config_required=False)
        self._bind(catalog)

    def context(self):
        return self._context

    def native_options(self):
        # Table-specific storage overrides must never mutate the shared catalog options.
        return self._handles.get_or_create(
            None, self._translate_options, variant='options', options=(self._context.options.to_map(),)).copy()

    def _translate_options(self):
        properties = self._context.options
        options = _options_to_native(properties.to_map())
        for flag in (FuseOptions.FUSE_ENABLED, CatalogOptions.DATA_TOKEN_ENABLED):
            if flag.key() in options:
                options[flag.key()] = _option_value_to_string(properties.get(flag))
        options['metastore'] = self.metastore
        return options

    def native_catalog(self, options=None):
        properties = self._context.options.to_map()
        # Different OSS clients are needed only for explicit table overrides.
        variant = None
        if options is not None and options != self.native_options():
            variant = tuple(sorted(options.items()))

        def create():
            from pypaimon_rust.datafusion import PaimonCatalog
            effective = self._translate_options() if options is None else dict(options, metastore=self.metastore)
            if self.metastore == 'filesystem':
                effective['warehouse'] = native_filesystem_path(effective['warehouse'])
            return PaimonCatalog(effective, config_required=False)

        return self._handles.get_or_create(None, create, variant=variant, options=(properties,))

    def load(self):
        return RustCatalog(self)


class RustCatalog(Catalog, PermissionManagement, PolicyManagement):
    """Shared Python facade for PaimonCatalog."""

    def __init__(self, loader):
        self._loader = loader
        self.context = loader.context()
        loader.native_catalog()
        self._filesystem = loader.metastore == 'filesystem'
        self._rest = loader.metastore == 'rest'
        self.catalog_options = self.context.options
        self.warehouse = self.catalog_options.get(CatalogOptions.WAREHOUSE)
        if self._filesystem:
            self.catalog_context = self.context
            self.file_io = RustFileIO(self._native, self.catalog_options)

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
            if context.options.get(CatalogOptions.METASTORE) == 'hive':
                raise ImportError("Hive catalog requires a Hive-enabled pypaimon-rust wheel.")
            unsupported_native('pypaimon-rust is unavailable')
        return RustCatalogLoader(context, config_required).load()

    def catalog_loader(self):
        return self._loader

    def __reduce__(self):
        return self._loader.load, ()

    def supports_version_management(self):
        return self._rest

    def list_databases(self):
        return self._native.list_databases()

    def list_databases_paged(self, max_results=None, page_token=None, database_name_pattern=None):
        return PagedList(*self._native.list_databases_paged(max_results, page_token, database_name_pattern))

    def get_database(self, name):
        return Database(name, self._native.get_database(name))

    def create_database(self, name: str, ignore_if_exists: bool,
                        properties: Optional[Dict[str, str]] = None) -> None:
        check_not_system_database(name)
        return self._native.create_database(name, ignore_if_exists, properties)

    def drop_database(self, name: str, ignore_if_not_exists: bool = False, cascade: bool = False) -> None:
        check_not_system_database(name)
        return self._native.drop_database(name, ignore_if_not_exists, cascade)

    def alter_database(self, name, changes):
        check_not_system_database(name)
        if not self._rest:
            return super().alter_database(name, changes)
        updates, removals = PropertyChange.get_set_properties_to_remove_keys(changes)
        self._native.alter_database(name, list(removals), updates)

    def list_tables(self, database_name):
        return self._native.list_tables(database_name)

    def list_tables_paged(self, database_name, max_results=None, page_token=None,
                          table_name_pattern=None, table_type=None):
        return PagedList(*self._native.list_tables_paged(
            database_name, max_results, page_token, table_name_pattern, table_type))

    def get_database_path(self, name) -> str:
        if self._loader.metastore == 'hive':
            location = self.get_database(name).location
            if location:
                return location
        warehouse = self.warehouse.rstrip('/')
        return f"{warehouse}/{name}{Catalog.DB_SUFFIX}"

    def get_table_path(self, identifier: Identifier) -> str:
        if self._loader.metastore == 'hive':
            return self._native.get_table(native_identifier(identifier)).location()
        db_path = self.get_database_path(identifier.get_database_name())
        return f"{db_path}/{identifier.get_table_name()}"

    def get_table(self, identifier):
        return load_table(identifier, self._load_data_table)

    def get_table_by_id(self, table_id):
        if not self._rest:
            return super().get_table_by_id(table_id)
        return self._wrap_table(self._native.get_table_by_id(table_id))

    def _load_data_table(self, identifier):
        if self._filesystem and self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        return self._wrap_table(self._native.get_table(native_identifier(identifier)), identifier)

    def _wrap_table(self, native, identifier=None):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.rust_table import RustTable

        identifier = identifier or Identifier.create(*native.identifier_parts())
        schema = TableSchema.from_json(native.schema_json())
        kind = native.table_type()
        path = native.location()
        if self._rest:
            external = native.is_external()
            standalone = external and kind not in (TableType.FORMAT_TABLE, TableType.OBJECT_TABLE)
            environment = CatalogEnvironment(
                identifier, native.uuid(), None if standalone else self._loader,
                supports_version_management=True, catalog_context=self.context)
        else:
            # Retain the warehouse URI for local paths, including the file: scheme.
            if (self._filesystem and not relative_local_path(native_filesystem_path(self.warehouse))
                    and kind not in (TableType.FORMAT_TABLE, TableType.OBJECT_TABLE)):
                path = self.get_table_path(identifier)
            environment = CatalogEnvironment(identifier=identifier, catalog_loader=self._loader)
        return RustTable(RustFileIO(native, self.catalog_options), identifier, path, schema, environment,
                         table_type=kind, native=native)

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        return TableSchema.from_json(self._native.get_table(native_identifier(identifier)).schema_json())

    def _validate_table_schema(self, schema: Schema) -> None:
        from pypaimon_rust import SchemaManager
        SchemaManager.validate_schema(schema_json(schema))

    def create_table(self, identifier: Union[str, Identifier], schema: Schema, ignore_if_exists: bool) -> None:
        if schema is None:
            raise ValueError("Schema cannot be None")
        auto_create = schema.options.get(CoreOptions.AUTO_CREATE.key()) if schema.options else None
        if self._filesystem and auto_create is not None and OptionsUtils.convert_to_boolean(auto_create):
            raise ValueError(f"The value of {CoreOptions.AUTO_CREATE.key()} property should be False.")
        identifier = _identifier(identifier)
        check_not_branch(identifier, "create_table")
        check_not_system_table(identifier, "create_table")
        return self._native.create_table(native_identifier(identifier), schema_json(schema), ignore_if_exists)

    def alter_table(self, identifier: Union[str, Identifier], changes: List[SchemaChange],
                    ignore_if_not_exists: bool = False) -> None:
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "alter_table")
        return self._native.alter_table(native_identifier(identifier), json_array(changes), ignore_if_not_exists)

    def rename_table(self, source_identifier: Union[str, Identifier],
                     target_identifier: Union[str, Identifier]) -> None:
        source_identifier = _identifier(source_identifier)
        target_identifier = _identifier(target_identifier)
        check_not_branch(source_identifier, "rename_table")
        check_not_branch(target_identifier, "rename_table")
        check_not_system_table(source_identifier, "rename_table")
        check_not_system_table(target_identifier, "rename_table")
        if self._filesystem:
            self.get_database(target_identifier.get_database_name())
        return self._native.rename_table(native_identifier(source_identifier), native_identifier(target_identifier))

    def drop_table(self, identifier: Union[str, Identifier], ignore_if_not_exists: bool = False) -> None:
        identifier = _identifier(identifier)
        check_not_branch(identifier, "drop_table")
        check_not_system_table(identifier, "drop_table")
        return self._native.drop_table(native_identifier(identifier), ignore_if_not_exists)

    def create_partitions(self, identifier, partitions, ignore_if_exists=True):
        self._native.create_partitions(native_identifier(identifier), partitions, ignore_if_exists)

    def drop_partitions(self, identifier, partitions):
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        self._native.drop_partitions(native_identifier(identifier), partitions)

    def list_partitions_paged(self, identifier, max_results=None, page_token=None, partition_name_pattern=None):
        identifier = _identifier(identifier)
        if self._filesystem:
            if partition_name_pattern is not None:
                raise NotImplementedError("Filesystem catalog does not support partition name patterns.")
            max_results = page_token = None
        rows, token = self._native.list_partitions_paged(
            native_identifier(identifier), max_results, page_token, partition_name_pattern)
        return PagedList([
            Partition(p.spec, p.record_count, p.file_size_in_bytes, p.file_count, p.last_file_creation_time,
                      p.total_buckets, p.done, p.created_at, p.created_by, p.updated_at, p.updated_by, p.options)
            for p in rows], token)

    def load_snapshot(self, identifier):
        if not self._rest:
            raise NotImplementedError("Filesystem catalog does not support load_snapshot")
        result = self._native.load_snapshot(native_identifier(identifier))
        return JSON.from_json(result.to_json(), TableSnapshot) if result is not None else None

    def commit_snapshot(self, identifier, table_uuid, base_snapshot_uuid, snapshot, statistics):
        if not self._rest:
            raise NotImplementedError("This catalog does not support commit catalog")
        if snapshot is None or statistics is None:
            raise ValueError("Snapshot and statistics cannot be None")
        return self._native.commit_snapshot(
            native_identifier(identifier), table_uuid, base_snapshot_uuid, JSON.to_json(snapshot),
            json_array(statistics))

    def rollback_to(self, identifier, instant, from_snapshot=None, *, table_uuid=None):
        from pypaimon_rust.datafusion import Instant
        if isinstance(instant, SnapshotInstant):
            target = Instant.snapshot(instant.snapshot_id)
        elif isinstance(instant, TagInstant):
            target = Instant.tag(instant.tag_name)
        else:
            raise ValueError(f"Unknown instant type: {type(instant).__name__}")
        return self._native.rollback_to(native_identifier(identifier), target, from_snapshot, table_uuid=table_uuid)

    def create_tag(self, identifier, tag_name, snapshot_id=None, time_retained=None, ignore_if_exists=False):
        validate_tag_retention(time_retained)
        return self._native.create_tag(
            native_identifier(identifier), tag_name, snapshot_id, time_retained, ignore_if_exists)

    def delete_tag(self, identifier, tag_name):
        return self._native.delete_tag(native_identifier(identifier), tag_name)

    def get_tag(self, identifier, tag_name):
        response = self._native.get_tag(native_identifier(identifier), tag_name)
        return JSON.from_json(response.to_json(), GetTagResponse)

    def list_tags_paged(self, identifier, max_results=None, page_token=None, tag_name_prefix=None):
        return PagedList(*self._native.list_tags_paged(
            native_identifier(identifier), max_results, page_token, tag_name_prefix))

    def rename_tag(self, identifier, tag_name, target_tag_name):
        if not self._filesystem:
            raise NotImplementedError("Only the filesystem catalog supports rename_tag.")
        table = self._native.get_table(native_identifier(identifier))
        return table.rename_tag(tag_name, target_tag_name)

    def replace_tag(self, identifier, tag_name, snapshot_id=None, time_retained=None):
        if not self._filesystem:
            raise NotImplementedError("Only the filesystem catalog supports replace_tag.")
        validate_tag_retention(time_retained)
        table = self._native.get_table(native_identifier(identifier))
        return table.replace_tag(tag_name, snapshot_id, time_retained)

    def create_branch(self, identifier, branch_name, tag_name=None):
        identifier = _identifier(identifier)
        if self._filesystem and identifier.get_branch_name() is not None:
            source = self._native.get_table(native_identifier(identifier))
            return source.create_branch(branch_name, tag_name)
        return self._native.create_branch(native_identifier(identifier), branch_name, tag_name)

    def drop_branch(self, identifier, branch_name):
        return self._native.drop_branch(native_identifier(identifier), branch_name)

    def rename_branch(self, identifier, from_branch, to_branch):
        if not self._filesystem:
            raise NotImplementedError("Only the filesystem catalog supports rename_branch.")
        table = self._native.get_table(native_identifier(identifier))
        return table.rename_branch(from_branch, to_branch)

    def fast_forward(self, identifier, branch_name):
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "fast_forward")
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
        return self._native.fast_forward(native_identifier(identifier), branch_name)

    def list_branches(self, identifier):
        return self._native.list_branches(native_identifier(identifier))

    def auth_table_query(self, identifier, select=None):
        auth = self._native.auth_table_query(native_identifier(identifier), select)
        return TableQueryAuthResult(auth.filter, auth.column_masking)

    def list_functions(self, database_name):
        return self._native.list_functions(database_name)

    def get_function(self, identifier):
        identifier = _identifier(identifier)
        if not is_valid_function_name(identifier.get_object_name()):
            from pypaimon.catalog.catalog_exception import FunctionNotExistException
            raise FunctionNotExistException(identifier)
        return records.function(self._native.get_function(native_identifier(identifier)))

    def create_function(self, identifier, function, ignore_if_exists=False):
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        self._native.create_function(
            records.native_function(identifier.get_database_name(), function), ignore_if_exists)

    def drop_function(self, identifier, ignore_if_not_exists=False):
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        self._native.drop_function(native_identifier(identifier), ignore_if_not_exists)

    def alter_function(self, identifier, changes, ignore_if_not_exists=False):
        identifier = _identifier(identifier)
        check_function_name(identifier.get_object_name())
        self._native.alter_function(
            native_identifier(identifier), [records.native_change(c) for c in changes], ignore_if_not_exists)

    def list_functions_paged(self, database_name, max_results=None, page_token=None, function_name_pattern=None):
        return PagedList(*self._native.list_functions_paged(
            database_name, max_results, page_token, function_name_pattern))

    def list_functions_paged_globally(self, database_name_pattern=None, function_name_pattern=None,
                                      max_results=None, page_token=None):
        names, token = self._native.list_functions_paged_globally(
            database_name_pattern, function_name_pattern, max_results, page_token)
        return PagedList([records.identifier(name) for name in names], token)

    def list_function_details_paged(self, database_name, max_results=None, page_token=None, function_name_pattern=None):
        functions, token = self._native.list_function_details_paged(
            database_name, max_results, page_token, function_name_pattern)
        return PagedList([records.function(f) for f in functions], token)

    def create_model(self, identifier, definition, comment=None, ignore_if_exists=False):
        from pypaimon.catalog.model import Model
        model = records.native_model(Model(identifier, definition, comment))
        return records.model(self._native.create_model(model.identifier, model, ignore_if_exists))

    def get_model(self, identifier):
        return records.model(self._native.get_model(native_identifier(identifier)))

    def list_models(self, database_name):
        return [records.model(m) for m in self._native.list_models(database_name)]

    def drop_model(self, identifier, ignore_if_not_exists=False):
        self._native.drop_model(native_identifier(identifier), ignore_if_not_exists)

    def upsert_semantic_view(self, identifier, definition):
        from pypaimon_rust import SemanticViewDefinition
        view = SemanticViewDefinition(definition.format, definition.content)
        return records.semantic_view(self._native.upsert_semantic_view(native_identifier(identifier), view))

    def get_semantic_view(self, identifier):
        return records.semantic_view(self._native.get_semantic_view(native_identifier(identifier)))

    def list_semantic_views_paged(self, database_name, max_results=None, page_token=None):
        if max_results is not None and (isinstance(max_results, bool) or not isinstance(max_results, int)):
            raise ValueError("max_results must be an integer between 1 and 1000")
        return PagedList(*self._native.list_semantic_views_paged(database_name, max_results, page_token))

    def delete_semantic_view(self, identifier):
        self._native.delete_semantic_view(native_identifier(identifier))

    def permission_management(self):
        return self

    def policy_management(self):
        return self

    def list_permissions(self, request):
        from pypaimon_rust import ListPermissionsRequest
        query = ListPermissionsRequest(
            records.native_resource(request.resource()), request.get_principal(),
            request.get_access(), request.get_max_results(), request.get_page_token())
        rows, token = self._native.list_permissions(query)
        return PagedList([records.assignment(row) for row in rows], token)

    def grant_permission(self, assignment):
        self._native.grant_permission(records.native_assignment(assignment))

    def revoke_permission(self, resource, access, principal):
        self._native.revoke_permission(records.native_resource(resource), access, principal)

    def list_policies(self, request):
        from pypaimon_rust import ListPoliciesRequest, PolicyType
        kind = request.get_type()
        query = ListPoliciesRequest(
            records.native_resource(request.get_resource()), PolicyType(kind.name) if kind else None,
            request.get_principal(), request.get_column(), request.get_max_results(), request.get_page_token())
        rows, token = self._native.list_policies(query)
        return PagedList([records.policy(row) for row in rows], token)

    def create_policy(self, policy):
        self._native.create_policy(records.native_policy(policy))

    def drop_policy(self, resource, policy_type, principal, column, ignore_if_not_exists):
        from pypaimon_rust import PolicyType
        self._native.drop_policy(records.native_resource(resource), PolicyType(policy_type.name),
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


def native_file_io_supported(file_io, *, rest=False):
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
    types = (RustFileIO, LocalFileIO, PyArrowFileIO, ResolvingFileIO, OssFileIO)
    if rest:
        from pypaimon.filesystem.local_file_io import FuseLocalFileIO
        types += (FuseLocalFileIO,)
    return type(file_io) in types and not any(name in vars(file_io) for name in hooks)


def schema_json(schema):
    data = json.loads(JSON.to_json(schema))
    data['options'] = _options_to_native(schema.options)
    return json.dumps(data)


def json_array(records):
    return '[' + ','.join(JSON.to_json(record) for record in records) + ']'


def validate_tag_retention(retention):
    if retention is not None:
        from pypaimon.common.time_utils import parse_duration_nanos
        if parse_duration_nanos(retention) % 1000:
            raise ValueError("PyPaimon cannot represent sub-microsecond tag retention")
