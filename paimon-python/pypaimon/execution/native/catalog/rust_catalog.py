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
from typing import Dict, List, Optional, Union

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.metadata import GetTagResponse, PagedList, Partition
from pypaimon.management.permission_management import PermissionManagement
from pypaimon.management.policy_management import PolicyManagement
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.catalog.catalog_utils import (
    check_function_name, check_not_branch, check_not_system_database, check_not_system_table,
    is_valid_function_name,
)
from pypaimon.catalog.database import Database
from pypaimon.catalog.property_change import PropertyChange
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.execution.common.catalog import load_table
from pypaimon.execution.native.catalog import records
from pypaimon.execution.native.catalog.records import native_identifier
from pypaimon.execution.native.file_io import RustFileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.table_snapshot import TableSnapshot
from pypaimon.table.instant import SnapshotInstant, TagInstant


def _identifier(value):
    return value if isinstance(value, Identifier) else Identifier.from_string(value)


def _main_table(value, operation):
    identifier = _identifier(value)
    check_not_branch(identifier, operation)
    check_not_system_table(identifier, operation)
    return native_identifier(identifier)


class RustCatalogLoader(CatalogLoader):
    """Share one PaimonCatalog across the catalog facade and its tables."""

    def __init__(self, catalog):
        self._catalog = catalog

    def context(self):
        return CatalogContext(self._catalog.options())

    def native_catalog(self):
        return self._catalog

    def load(self):
        return RustCatalog(self)


class RustCatalog(Catalog, PermissionManagement, PolicyManagement):
    """Shared Python facade for PaimonCatalog."""

    @staticmethod
    def _source_file_io(options):
        from pypaimon.execution.native.file_io import RustSourceFileIO
        return RustSourceFileIO(_options_to_native(options))

    def __init__(self, loader):
        self._loader = loader
        self._native = loader.native_catalog()
        self.context = self.catalog_context = loader.context()
        self.catalog_options = self.context.options
        self.warehouse = self.catalog_options.get(CatalogOptions.WAREHOUSE)
        self.file_io = RustFileIO(self._native, self.catalog_options)

    @staticmethod
    def create(options):
        from pypaimon.execution.native.runtime import require_native_runtime
        require_native_runtime()

        from pypaimon_rust.datafusion import PaimonCatalog
        native = PaimonCatalog(_options_to_native(options.to_map()))
        return RustCatalogLoader(native).load()

    def catalog_loader(self):
        return self._loader

    def __reduce__(self):
        return self._loader.load, ()

    def supports_version_management(self):
        return self._native.supports_version_management()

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
        updates, removals = PropertyChange.get_set_properties_to_remove_keys(changes)
        self._native.alter_database(name, list(removals), updates)

    def list_tables(self, database_name):
        return self._native.list_tables(database_name)

    def list_tables_paged(self, database_name, max_results=None, page_token=None,
                          table_name_pattern=None, table_type=None):
        return PagedList(*self._native.list_tables_paged(
            database_name, max_results, page_token, table_name_pattern, table_type))

    def get_database_path(self, name) -> str:
        return self._native.get_database_path(name)

    def get_table_path(self, identifier: Identifier) -> str:
        return self._native.get_table_path(native_identifier(identifier))

    def get_table(self, identifier):
        return load_table(identifier, self._load_data_table)

    def get_table_by_id(self, table_id):
        return self._wrap_table(self._native.get_table_by_id(table_id))

    def _load_data_table(self, identifier):
        return self._wrap_table(self._native.get_table(native_identifier(identifier)), identifier)

    def _wrap_table(self, native, identifier=None):
        from pypaimon.execution.native.rust_table import RustTable

        identifier = identifier or Identifier.create(*native.identifier_parts())
        return RustTable(RustFileIO(native, self.catalog_options), identifier, native.location(),
                         TableSchema.from_json(native.schema_json()), catalog_loader=self._loader,
                         table_type=native.table_type(), native=native)

    def get_table_schema(self, identifier: Identifier) -> TableSchema:
        return TableSchema.from_json(self._native.get_table(native_identifier(identifier)).schema_json())

    def _validate_table_schema(self, schema: Schema) -> None:
        from pypaimon_rust import SchemaManager
        SchemaManager.validate_schema(schema_json(schema))

    def create_table(self, identifier: Union[str, Identifier], schema: Schema, ignore_if_exists: bool) -> None:
        if schema is None:
            raise ValueError("Schema cannot be None")
        return self._native.create_table(_main_table(identifier, "create_table"), schema_json(schema), ignore_if_exists)

    def alter_table(self, identifier: Union[str, Identifier], changes: List[SchemaChange],
                    ignore_if_not_exists: bool = False) -> None:
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "alter_table")
        return self._native.alter_table(native_identifier(identifier), json_array(changes), ignore_if_not_exists)

    def rename_table(self, source_identifier: Union[str, Identifier],
                     target_identifier: Union[str, Identifier]) -> None:
        return self._native.rename_table(
            _main_table(source_identifier, "rename_table"), _main_table(target_identifier, "rename_table"))

    def drop_table(self, identifier: Union[str, Identifier], ignore_if_not_exists: bool = False) -> None:
        return self._native.drop_table(_main_table(identifier, "drop_table"), ignore_if_not_exists)

    def create_partitions(self, identifier, partitions, ignore_if_exists=True):
        self._native.create_partitions(native_identifier(identifier), partitions, ignore_if_exists)

    def drop_partitions(self, identifier, partitions):
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        self._native.drop_partitions(native_identifier(identifier), partitions)

    def list_partitions_paged(self, identifier, max_results=None, page_token=None, partition_name_pattern=None):
        rows, token = self._native.list_partitions_paged(
            native_identifier(identifier), max_results, page_token, partition_name_pattern)
        return PagedList([
            Partition(p.spec, p.record_count, p.file_size_in_bytes, p.file_count, p.last_file_creation_time,
                      p.total_buckets, p.done, p.created_at, p.created_by, p.updated_at, p.updated_by, p.options)
            for p in rows], token)

    def load_snapshot(self, identifier):
        result = self._native.load_snapshot(native_identifier(identifier))
        return JSON.from_json(result.to_json(), TableSnapshot) if result is not None else None

    def commit_snapshot(self, identifier, table_uuid, base_snapshot_uuid, snapshot, statistics):
        from pypaimon.execution.native.metadata import _native_snapshot

        if snapshot is None or statistics is None:
            raise ValueError("Snapshot and statistics cannot be None")
        return self._native.commit_snapshot(
            native_identifier(identifier), table_uuid, base_snapshot_uuid, _native_snapshot(snapshot),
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
        return self._native.rename_tag(native_identifier(identifier), tag_name, target_tag_name)

    def replace_tag(self, identifier, tag_name, snapshot_id=None, time_retained=None):
        validate_tag_retention(time_retained)
        return self._native.replace_tag(native_identifier(identifier), tag_name, snapshot_id, time_retained)

    def create_branch(self, identifier, branch_name, tag_name=None):
        return self._native.create_branch(native_identifier(identifier), branch_name, tag_name)

    def drop_branch(self, identifier, branch_name):
        return self._native.drop_branch(native_identifier(identifier), branch_name)

    def rename_branch(self, identifier, from_branch, to_branch):
        return self._native.rename_branch(native_identifier(identifier), from_branch, to_branch)

    def fast_forward(self, identifier, branch_name):
        identifier = _identifier(identifier)
        check_not_system_table(identifier, "fast_forward")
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
        if not isinstance(request, ListPermissionsRequest):
            request = ListPermissionsRequest(
                records.native_resource(request._resource), request.get_principal(),
                request._access, request.get_max_results(), request.get_page_token())
        rows, token = self._native.list_permissions(request)
        return PagedList([records.assignment(row) for row in rows], token)

    def grant_permission(self, assignment):
        self._native.grant_permission(records.native_assignment(assignment))

    def revoke_permission(self, resource, access, principal):
        self._native.revoke_permission(records.native_resource(resource), access, principal)

    def list_policies(self, request):
        from pypaimon_rust import ListPoliciesRequest, PolicyType
        if not isinstance(request, ListPoliciesRequest):
            kind = request.get_type()
            request = ListPoliciesRequest(
                records.native_resource(request.get_resource()), PolicyType(kind.name) if kind else None,
                request.get_principal(), request.get_column(), request.get_max_results(), request.get_page_token())
        rows, token = self._native.list_policies(request)
        return PagedList([records.policy(row) for row in rows], token)

    def create_policy(self, policy):
        self._native.create_policy(records.native_policy(policy))

    def drop_policy(self, resource, policy_type, principal, column, ignore_if_not_exists):
        from pypaimon_rust import PolicyType
        if not isinstance(policy_type, PolicyType):
            policy_type = PolicyType(policy_type.name)
        self._native.drop_policy(records.native_resource(resource), policy_type,
                                 principal, column, ignore_if_not_exists)


_BOOLEAN_OPTIONS = {
    CatalogOptions.FUSE_ENABLED_KEY, CatalogOptions.DATA_TOKEN_ENABLED_KEY, CoreOptions.AUTO_CREATE_KEY,
}


def _option_value_to_string(value, key='') -> str:
    """Stringify an option value for the Rust catalog.

    Python bools stringify to ``'True'``/``'False'``; Rust parses booleans
    case-sensitively, so emit lowercase ``'true'``/``'false'`` instead.
    """
    if isinstance(value, (bool, float)) and key == CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM_KEY:
        # Encode typed integers before table copies lose their Python type.
        try:
            return str(int(value))
        except (ValueError, OverflowError):
            # Rust validates the effective value after applying build overrides.
            pass
    if key in _BOOLEAN_OPTIONS:
        value = OptionsUtils.convert_to_boolean(value)
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, list) and key.startswith('full-text.'):
        from pypaimon.execution.common.full_text_options import full_text_option_value
        return full_text_option_value(value)
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value)
    return OptionsUtils.convert_to_string(value)


def _options_to_native(options, *, overrides=False) -> dict:
    """Preserve explicit removals only when applying dynamic options."""
    result = {str(key): None if value is None else _option_value_to_string(value, str(key))
              for key, value in options.items() if overrides or value is not None}
    if overrides and result.get('query-auth.enabled') is not None:
        from pypaimon.schema.schema_manager import _option_bool
        result['query-auth.enabled'] = _option_value_to_string(_option_bool(options['query-auth.enabled']))
    return result


def schema_json(schema):
    data = JSON.to_dict(schema)
    options = _options_to_native(schema.options)
    if isinstance(schema, TableSchema) and 'query-auth.enabled' in options:
        options['query-auth.enabled'] = _option_value_to_string(
            OptionsUtils.convert_to_boolean(schema.options['query-auth.enabled']))
    data['options'] = options
    return json.dumps(data, ensure_ascii=False)


def json_array(records):
    return '[' + ','.join(JSON.to_json(record) for record in records) + ']'


def validate_tag_retention(retention):
    if retention is not None:
        from pypaimon.common.time_utils import parse_duration_nanos
        if parse_duration_nanos(retention) % 1000:
            raise ValueError("PyPaimon cannot represent sub-microsecond tag retention")
