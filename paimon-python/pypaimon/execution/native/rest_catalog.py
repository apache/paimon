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

"""Adapt a retained Rust PaimonCatalog to PyPaimon's REST response types."""

import json

from pypaimon.api.api_request import CreateFunctionRequest
from pypaimon.api.api_response import (
    AuthTableQueryResponse, GetDatabaseResponse, GetFunctionResponse, GetSemanticViewResponse,
    GetTableResponse, GetTableTokenResponse, GetTagResponse, ListPermissionsResponse, ListPoliciesResponse,
    PagedList,
)
from pypaimon.api.model import GetModelResponse
from pypaimon.api.rest_api import RESTApi
from pypaimon.api.rest_exception import (
    AlreadyExistsException, BadRequestException, ForbiddenException, NoSuchResourceException,
    NotAuthorizedException, NotImplementedException, RESTException, ServiceFailureException,
    ServiceUnavailableException,
)
from pypaimon.api.semantic_view import UpsertSemanticViewRequest
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_exception import IllegalArgumentError, TableNotExistException, TableNoPermissionException
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.config import CatalogOptions, FuseOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.common.json_util import JSON
from pypaimon.catalog.rust_catalog import (
    RustCatalog, identifier_pair, json_array, partition_rows, schema_json)
from pypaimon.snapshot.table_snapshot import TableSnapshot
from pypaimon.table.instant import SnapshotInstant, TagInstant


_HTTP_ERRORS = {
    400: BadRequestException, 401: NotAuthorizedException, 403: ForbiddenException,
    500: ServiceFailureException, 501: NotImplementedException, 503: ServiceUnavailableException,
}


class NativeRESTApi:
    """Adapt the Python REST API to the process-local Rust catalog."""

    def __init__(self, loader):
        self._loader = loader
        self._lock_api = None

    @property
    def catalog(self):
        return self._loader.native_catalog()

    def _commit_lock_api(self):
        # The Python commit protocol needs standalone lease operations. Rust
        # handles leases inside its own committer.
        if self._lock_api is None:
            self._lock_api = RESTApi(self._loader.context().options, config_required=False)
        return self._lock_api

    def acquire_commit_lock(self, *args, **kwargs):
        return self._commit_lock_api().acquire_commit_lock(*args, **kwargs)

    def release_commit_lock(self, *args, **kwargs):
        return self._commit_lock_api().release_commit_lock(*args, **kwargs)

    @staticmethod
    def _call(method, *args, **kwargs):
        from pypaimon_rust.datafusion import CatalogError
        try:
            return method(*args, **kwargs)
        except CatalogError as error:
            if error.code in (404, 409):
                exception = NoSuchResourceException if error.code == 404 else AlreadyExistsException
                kind = error.resource_type.upper() if error.resource_type else None
                raise exception(kind, error.resource_name, error.message) from error
            raise _HTTP_ERRORS.get(error.code, RESTException)(error.message) from error

    def list_databases(self):
        return self._call(self.catalog.list_databases)

    def list_databases_paged(self, *args):
        return PagedList(*self._call(self.catalog.list_databases_paged, *args))

    def create_database(self, name, properties):
        return self._call(self.catalog.create_database, name, False, properties)

    def get_database(self, name):
        options = self._call(self.catalog.get_database, name)
        return GetDatabaseResponse(name=name, location=options.get('location'), options=options)

    def drop_database(self, name):
        # The public catalog has already performed its non-cascade check.
        return self._call(self.catalog.drop_database, name, False, True)

    def alter_database(self, *args):
        return self._call(self.catalog.alter_database, *args)

    def list_tables(self, database):
        return self._call(self.catalog.list_tables, database)

    def list_tables_paged(self, *args):
        return PagedList(*self._call(self.catalog.list_tables_paged, *args))

    def get_table(self, identifier):
        response = self._call(self.catalog.get_table_response, identifier_pair(identifier))
        return JSON.from_json(response, GetTableResponse)

    def get_table_by_id(self, table_id):
        return JSON.from_json(self._call(self.catalog.get_table_by_id, table_id), GetTableResponse)

    def create_table(self, identifier, schema):
        if schema is None:
            raise ValueError("Schema cannot be None")
        return self._call(self.catalog.create_table, identifier_pair(identifier), schema_json(schema))

    def drop_table(self, identifier):
        return self._call(self.catalog.drop_table, identifier_pair(identifier))

    def rename_table(self, source, target):
        return self._call(self.catalog.rename_table, identifier_pair(source), identifier_pair(target))

    def alter_table(self, identifier, changes):
        return self._call(self.catalog.alter_table, identifier_pair(identifier), json_array(changes))

    def load_table_token(self, identifier):
        return JSON.from_json(self._call(self.catalog.load_table_token, identifier_pair(identifier)),
                              GetTableTokenResponse)

    def load_snapshot(self, identifier):
        result = self._call(self.catalog.load_snapshot, identifier_pair(identifier))
        return JSON.from_json(result.to_json(), TableSnapshot) if result is not None else None

    def commit_snapshot(self, identifier, table_uuid, base_snapshot_uuid, snapshot, statistics):
        if snapshot is None:
            raise ValueError("Snapshot cannot be None")
        if statistics is None:
            raise ValueError("Statistics cannot be None")
        return self._call(self.catalog.commit_snapshot, identifier_pair(identifier), table_uuid,
                          base_snapshot_uuid, JSON.to_json(snapshot), json_array(statistics))

    def rollback_to(self, identifier, instant, from_snapshot=None, *, table_uuid=None):
        from pypaimon_rust.datafusion import Instant
        if isinstance(instant, SnapshotInstant):
            target = Instant.snapshot(instant.snapshot_id)
        elif isinstance(instant, TagInstant):
            target = Instant.tag(instant.tag_name)
        else:
            raise ValueError(f"Unknown instant type: {type(instant).__name__}")
        return self._call(self.catalog.rollback_to, identifier_pair(identifier), target,
                          from_snapshot, table_uuid=table_uuid)

    def create_partitions(self, identifier, partitions, ignore_if_exists):
        return self._call(self.catalog.create_partitions, identifier_pair(identifier), partitions, ignore_if_exists)

    def drop_partitions(self, identifier, partitions):
        return self._call(self.catalog.drop_partitions, identifier_pair(identifier), partitions)

    def list_partitions_paged(self, identifier, *args):
        rows, token = self._call(self.catalog.list_partitions_paged, identifier_pair(identifier), *args)
        return PagedList(partition_rows(rows), token)

    def create_branch(self, identifier, branch, tag):
        return self._call(self.catalog.create_branch, identifier_pair(identifier), branch, tag)

    def drop_branch(self, identifier, branch):
        return self._call(self.catalog.drop_branch, identifier_pair(identifier), branch)

    def fast_forward(self, identifier, branch):
        return self._call(self.catalog.fast_forward, identifier_pair(identifier), branch)

    def list_branches(self, identifier):
        return self._call(self.catalog.list_branches, identifier_pair(identifier))

    def create_tag(self, identifier, name, snapshot_id, retention):
        return self._call(self.catalog.create_tag, identifier_pair(identifier), name, snapshot_id, retention)

    def get_tag(self, identifier, name):
        result = self._call(self.catalog.get_tag, identifier_pair(identifier), name)
        return JSON.from_json(result.to_json(), GetTagResponse)

    def list_tags_paged(self, identifier, *args):
        return PagedList(*self._call(self.catalog.list_tags_paged, identifier_pair(identifier), *args))

    def delete_tag(self, identifier, name):
        return self._call(self.catalog.delete_tag, identifier_pair(identifier), name)

    def auth_table_query(self, identifier, select):
        payload = self._call(self.catalog.auth_table_query, identifier_pair(identifier), select)
        return JSON.from_json(payload, AuthTableQueryResponse)

    def upsert_semantic_view(self, identifier, definition):
        request = UpsertSemanticViewRequest(definition)
        result = self._call(self.catalog.upsert_semantic_view, identifier_pair(identifier),
                            JSON.to_json(request.definition))
        return JSON.from_json(result, GetSemanticViewResponse)

    def get_semantic_view(self, identifier):
        result = self._call(self.catalog.get_semantic_view, identifier_pair(identifier))
        return JSON.from_json(result, GetSemanticViewResponse)

    def list_semantic_views_paged(self, database, max_results, page_token):
        if max_results is not None and (isinstance(max_results, bool) or not isinstance(max_results, int)):
            raise ValueError("max_results must be an integer between 1 and 1000")
        return PagedList(*self._call(self.catalog.list_semantic_views_paged, database, max_results, page_token))

    def delete_semantic_view(self, identifier):
        self._call(self.catalog.delete_semantic_view, identifier_pair(identifier))

    def create_model(self, identifier, request):
        result = self._call(self.catalog.create_model, identifier_pair(identifier), JSON.to_json(request))
        return JSON.from_json(result, GetModelResponse)

    def get_model(self, identifier):
        return JSON.from_json(self._call(self.catalog.get_model, identifier_pair(identifier)), GetModelResponse)

    def list_models(self, database):
        return [GetModelResponse.from_dict(item) for item in json.loads(self._call(self.catalog.list_models, database))]

    def drop_model(self, identifier):
        self._call(self.catalog.drop_model, identifier_pair(identifier))

    def list_functions(self, database):
        return self._call(self.catalog.list_functions, database)

    def list_functions_paged(self, *args):
        return PagedList(*self._call(self.catalog.list_functions_paged, *args))

    def list_functions_paged_globally(self, *args):
        items, token = self._call(self.catalog.list_functions_paged_globally, *args)
        return PagedList([Identifier.create(item['database'], item['object']) for item in json.loads(items)], token)

    def list_function_details_paged(self, *args):
        items, token = self._call(self.catalog.list_function_details_paged, *args)
        return PagedList([GetFunctionResponse.from_dict(item) for item in json.loads(items)], token)

    def alter_function(self, identifier, changes):
        RESTApi.check_function_name(identifier.get_object_name())
        self._call(self.catalog.alter_function, identifier_pair(identifier), json_array(changes))

    def get_function(self, identifier):
        if not RESTApi.is_valid_function_name(identifier.get_object_name()):
            raise NoSuchResourceException("FUNCTION", identifier.get_object_name(), "Invalid function name")
        return JSON.from_json(self._call(self.catalog.get_function, identifier_pair(identifier)), GetFunctionResponse)

    def create_function(self, identifier, function):
        RESTApi.check_function_name(identifier.get_object_name())
        request = CreateFunctionRequest(
            name=function.name(), input_params=function.input_params(), return_params=function.return_params(),
            deterministic=function.is_deterministic(), definitions=function.definitions(),
            comment=function.comment(), options=function.options())
        return self._call(self.catalog.create_function, identifier_pair(identifier), JSON.to_json(request))

    def drop_function(self, identifier):
        RESTApi.check_function_name(identifier.get_object_name())
        return self._call(self.catalog.drop_function, identifier_pair(identifier))

    def list_permissions(self, request):
        rows, token = self._call(
            self.catalog.list_permissions, JSON.to_json(request.resource()), request.get_principal(),
            request.get_access(), request.get_max_results(), request.get_page_token())
        return ListPermissionsResponse.from_dict({'permissions': json.loads(rows), 'nextPageToken': token})

    def grant_permission(self, assignment):
        return self._call(self.catalog.grant_permission, JSON.to_json(assignment))

    def revoke_permission(self, resource, access, principal):
        return self._call(self.catalog.revoke_permission, JSON.to_json(resource), access, principal)

    def list_policies(self, request):
        kind = request.get_type()
        rows, token = self._call(
            self.catalog.list_policies, JSON.to_json(request.get_resource()), kind.name if kind else None,
            request.get_principal(), request.get_column(), request.get_max_results(), request.get_page_token())
        return ListPoliciesResponse.from_dict({'policies': json.loads(rows), 'nextPageToken': token})

    def create_policy(self, policy):
        return self._call(self.catalog.create_policy, JSON.to_json(policy))

    def drop_policy(self, resource, policy_type, principal, column, ignore_if_not_exists):
        return self._call(self.catalog.drop_policy, JSON.to_json(resource), policy_type.name,
                          principal, column, ignore_if_not_exists)


class RustRESTCatalog(RustCatalog, RESTCatalog):
    """Reuse RESTCatalog's response conversions with the Rust transport."""

    def __init__(self, loader):
        RustCatalog.__init__(self, loader)
        self.rest_api = NativeRESTApi(loader)
        self.warehouse = self.context.options.get(CatalogOptions.WAREHOUSE)
        self.data_token_enabled = self.context.options.get(CatalogOptions.DATA_TOKEN_ENABLED)
        self._cache_manager = CachingFileIO.create_cache_manager(self.context.options)
        self.fuse_enabled = self.context.options.get(FuseOptions.FUSE_ENABLED, False)
        self._fuse_resolver = None
        if self.fuse_enabled:
            from pypaimon.catalog.rest.fuse_support import FusePathResolver
            self._fuse_resolver = FusePathResolver(self.context.options, self.rest_api)

    @staticmethod
    def create(file_io, table_path, table_schema, catalog_environment, *, table_type=None):
        from pypaimon.table.rust_table import RustTable
        return RustTable(file_io, catalog_environment.identifier, table_path, table_schema, catalog_environment,
                         table_type=table_type)

    def load_table(self, identifier, internal_file_io, external_file_io, metadata_loader):
        from pypaimon_rust import TableType
        metadata = metadata_loader(identifier)
        options = metadata.schema.options
        table_type = TableType(options.get(CoreOptions.TYPE.key(), TableType.TABLE))
        path = options[CoreOptions.PATH.key()]
        file_io = external_file_io if metadata.is_external else internal_file_io
        # External file-store tables bind their own storage. Format and object
        # tables use the REST response to restore the native table on workers.
        standalone = metadata.is_external and table_type not in (TableType.FORMAT_TABLE, TableType.OBJECT_TABLE)
        environment = CatalogEnvironment(
            identifier, metadata.uuid, None if standalone else self.catalog_loader(),
            supports_version_management=True, rest_table_response=metadata.rest_table_response,
            catalog_context=self.context)
        return self.create(file_io(path), path, metadata.schema, environment, table_type=table_type)

    def file_io_for_data(self, table_path: str, identifier: Identifier):
        """
        Get FileIO for data access, supporting FUSE local path mapping.
        """
        if self._fuse_resolver is not None:
            file_io = self._fuse_resolver.get_file_io(
                table_path, identifier, self.data_token_enabled,
                rest_token_file_io_factory=lambda: RESTTokenFileIO(
                    identifier, table_path, self.context.options, catalog_loader=self.catalog_loader()),
                default_file_io_factory=lambda: self.file_io_from_options(table_path),
            )
        elif self.data_token_enabled:
            file_io = RESTTokenFileIO(identifier, table_path, self.context.options, catalog_loader=self._loader)
        else:
            file_io = self.file_io_from_options(table_path)
        return CachingFileIO.wrap_with_caching_if_needed(
            file_io, self.context.options, self._cache_manager)

    def list_partitions_paged(self, identifier, max_results=None, page_token=None, partition_name_pattern=None):
        # Rust already handles servers without a partition listing endpoint.
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        try:
            return self.rest_api.list_partitions_paged(identifier, max_results, page_token, partition_name_pattern)
        except NoSuchResourceException as e:
            raise TableNotExistException(identifier) from e
        except ForbiddenException as e:
            raise TableNoPermissionException(identifier) from e

    def drop_partitions(self, identifier, partitions):
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        table = self.get_table(identifier)
        from pypaimon_rust import TableType
        if (table.table_type is TableType.FORMAT_TABLE
                and table.options().get('metastore.partitioned-table', '').lower() == 'true'):
            try:
                return self.rest_api.drop_partitions(identifier, partitions)
            except NoSuchResourceException as e:
                raise TableNotExistException(identifier) from e
            except ForbiddenException as e:
                raise TableNoPermissionException(identifier) from e
            except BadRequestException as e:
                raise IllegalArgumentError(str(e)) from e
        if table.table_type not in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
            name = table.table_type.name.title().replace('_', '')
            raise ValueError(f"drop_partitions is not supported for table type '{name}'.")
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.truncate_partitions(partitions)
        finally:
            commit.close()
