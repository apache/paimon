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

import logging
from typing import Callable, Dict, List, Optional, Union


from pypaimon.api.api_request import (AlterDatabaseRequest, AlterFunctionRequest,
                                      AlterTableRequest, CommitLockRequest,
                                      CommitTableRequest,
                                      CreateBranchRequest, CreateDatabaseRequest,
                                      CreateFunctionRequest, CreatePartitionsRequest,
                                      CreateTableRequest, CreateTagRequest,
                                      DropPolicyRequest, ForwardBranchRequest,
                                      GrantPermissionRequest, PolicyRequest,
                                      RenameTableRequest,
                                      RevokePermissionRequest,
                                      RollbackTableRequest, CreateResourceRequest,
                                      AlterResourceRequest)
from pypaimon.api.api_response import (CommitLockResponse,
                                       CommitTableResponse, ConfigResponse,
                                       ErrorResponse,
                                       GetDatabaseResponse, GetFunctionResponse,
                                       GetSemanticViewResponse,
                                       GetTableResponse,
                                       GetTableTokenResponse, GetTagResponse,
                                       ListBranchesResponse,
                                       ListDatabasesResponse,
                                       ListFunctionDetailsResponse,
                                       ListFunctionsGloballyResponse,
                                       ListFunctionsResponse,
                                       ListPermissionsResponse,
                                       ListPoliciesResponse,
                                       ListSemanticViewsResponse,
                                       CreatePartitionsResponse,
                                       ListPartitionsResponse,
                                       ListTablesResponse, ListTagsResponse,
                                       PagedList,
                                       PagedResponse, GetTableSnapshotResponse,
                                       Partition, GetResourceResponse,
                                       ListResourcesResponse,
                                       ListResourceDetailsResponse,
                                       ListResourcesGloballyResponse,
                                       AuthTableQueryRequest,
                                       AuthTableQueryResponse,
                                       SemanticViewDefinition)
from pypaimon.api.auth import AuthProviderFactory, RESTAuthFunction
from pypaimon.api.client import HttpClient
from pypaimon.api.model import CreateModelRequest, GetModelResponse, ListModelsResponse
from pypaimon.api.resource_paths import ResourcePaths
from pypaimon.api.rest_exception import NoSuchResourceException, RESTException
from pypaimon.api.rest_util import RESTUtil
from pypaimon.api.semantic_view import UpsertSemanticViewRequest
from pypaimon.api.typedef import T
from pypaimon.common import user_agent
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.identifier import Identifier
from pypaimon.management.data_policy import DataPolicy
from pypaimon.management.list_permissions_request import \
    ListPermissionsRequest
from pypaimon.management.list_policies_request import ListPoliciesRequest
from pypaimon.management.permission_assignment import PermissionAssignment
from pypaimon.management.permission_resource import PermissionResource
from pypaimon.management.policy_type import PolicyType
from pypaimon.schema.schema import Schema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_commit import PartitionStatistics

from pypaimon.api.api_request import (
    CreateResourceVersionRequest, UpdateResourceVersionRequest, SetResourceVersionAliasRequest)
from pypaimon.resource.resource_type import ResourceType
from pypaimon.resource.resource_version import ResourceFileSpec
from pypaimon.api.api_response import GetResourceVersionResponse, ListResourceVersionsResponse


class RESTApi:
    HEADER_PREFIX = "header."
    READ_VIA_HEADER = "X-Paimon-Read-Via"
    MAX_RESULTS = "maxResults"
    PAGE_TOKEN = "pageToken"
    DATABASE_NAME_PATTERN = "databaseNamePattern"
    TABLE_NAME_PATTERN = "tableNamePattern"
    TABLE_TYPE = "tableType"
    FUNCTION_NAME_PATTERN = "functionNamePattern"
    RESOURCE_NAME_PATTERN = "resourceNamePattern"
    MODEL_NAME_PATTERN = "modelNamePattern"
    PARTITION_NAME_PATTERN = "partitionNamePattern"
    TAG_NAME_PREFIX = "tagNamePrefix"
    TOKEN_EXPIRATION_SAFE_TIME_MILLIS = 3_600_000

    # Function name validation pattern
    _FUNCTION_NAME_PATTERN = RESTUtil.FUNCTION_RESOURCE_NAME_PATTERN

    def __init__(self, options: Union[Options, Dict[str, str]], config_required: bool = True):
        if isinstance(options, dict):
            options = Options(options)
        if not options:
            raise ValueError("Options cannot be None or empty")

        uri = options.get(CatalogOptions.URI)
        if not uri or not uri.strip():
            raise ValueError("URI cannot be empty")

        self.logger = logging.getLogger(self.__class__.__name__)
        self.client = HttpClient(uri, user_agent.rest_user_agent(options))
        auth_provider = AuthProviderFactory.create_auth_provider(options)
        base_headers = RESTUtil.extract_prefix_map(options, self.HEADER_PREFIX)

        if config_required:
            warehouse = options.get(CatalogOptions.WAREHOUSE)
            if not warehouse or not warehouse.strip():
                raise ValueError("Warehouse name cannot be empty")

            query_params = {
                CatalogOptions.WAREHOUSE.key(): warehouse
            }

            config_response = self.client.get_with_params(
                ResourcePaths.config(),
                query_params,
                ConfigResponse,
                RESTAuthFunction(base_headers, auth_provider),
            )
            options = config_response.merge(options)
            self.client.set_user_agent(user_agent.rest_user_agent(options))
            base_headers.update(
                RESTUtil.extract_prefix_map(options, self.HEADER_PREFIX)
            )

        self.rest_auth_function = RESTAuthFunction(base_headers, auth_provider)
        self.options = options
        self.resource_paths = ResourcePaths.for_catalog_properties(options)

    def __build_paged_query_params(
            self,
            max_results: Optional[int],
            page_token: Optional[str],
            name_patterns: Dict[str, str],
    ) -> Dict[str, str]:
        query_params = {}
        if max_results is not None and max_results > 0:
            query_params[RESTApi.MAX_RESULTS] = str(max_results)

        if page_token is not None:
            query_params[RESTApi.PAGE_TOKEN] = page_token

        for key, value in name_patterns.items():
            if key and value:
                query_params[key] = value

        return query_params

    def __list_data_from_page_api(
            self, page_api: Callable[[Dict[str, str]], PagedResponse[T]]
    ) -> List[T]:
        results = []
        query_params = {}
        page_token = None

        while True:
            if page_token:
                query_params[RESTApi.PAGE_TOKEN] = page_token
            elif RESTApi.PAGE_TOKEN in query_params:
                del query_params[RESTApi.PAGE_TOKEN]

            response = page_api(query_params)

            if response.data:
                results.extend(response.data())

            page_token = response.next_page_token

            if not page_token:
                break

        return results

    def _build_resource_paged_query_params(
            self,
            max_results: Optional[int],
            page_token: Optional[str],
            name_patterns: Dict[str, str],
    ) -> Dict[str, str]:
        query_params = {}
        if max_results is not None and max_results > 0:
            query_params[RESTApi.MAX_RESULTS] = str(max_results)

        if page_token:
            query_params[RESTApi.PAGE_TOKEN] = page_token

        for key, value in name_patterns.items():
            if key and value and key.strip() and value.strip():
                query_params[key] = value

        return query_params

    def _list_resource_data_from_page_api(
            self, page_api: Callable[[Dict[str, str]], PagedResponse[T]]
    ) -> List[T]:
        results = []
        query_params = {}
        page_token = None

        while True:
            if page_token:
                query_params[RESTApi.PAGE_TOKEN] = page_token
            elif RESTApi.PAGE_TOKEN in query_params:
                del query_params[RESTApi.PAGE_TOKEN]

            response = page_api(query_params)

            data = response.data()
            if data:
                results.extend(data)

            page_token = response.next_page_token

            if not page_token:
                break

        return results

    def get_options(self) -> Options:
        return self.options

    def list_databases(self) -> List[str]:
        return self.__list_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.databases(),
                query_params,
                ListDatabasesResponse,
                self.rest_auth_function,
            )
        )

    def list_databases_paged(
            self,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            database_name_pattern: Optional[str] = None,
    ) -> PagedList[str]:

        response = self.client.get_with_params(
            self.resource_paths.databases(),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {self.DATABASE_NAME_PATTERN: database_name_pattern},
            ),
            ListDatabasesResponse,
            self.rest_auth_function,
        )

        databases = response.data() or []
        return PagedList(databases, response.get_next_page_token())

    def create_database(self, name: str, properties: Optional[Dict[str, str]]) -> None:
        if not name or not name.strip():
            raise ValueError("Database name cannot be empty")

        request = CreateDatabaseRequest(name, properties)
        self.client.post(
            self.resource_paths.databases(), request, self.rest_auth_function
        )

    def get_database(self, name: str) -> GetDatabaseResponse:
        if not name or not name.strip():
            raise ValueError("Database name cannot be empty")

        return self.client.get(
            self.resource_paths.database(name),
            GetDatabaseResponse,
            self.rest_auth_function,
        )

    def drop_database(self, name: str) -> None:
        if not name or not name.strip():
            raise ValueError("Database name cannot be empty")

        self.client.delete(
            self.resource_paths.database(name),
            self.rest_auth_function)

    def alter_database(
            self,
            name: str,
            removals: Optional[List[str]] = None,
            updates: Optional[Dict[str, str]] = None,
    ):
        if not name or not name.strip():
            raise ValueError("Database name cannot be empty")
        removals = removals or []
        updates = updates or {}
        request = AlterDatabaseRequest(removals, updates)

        return self.client.post(
            self.resource_paths.database(name),
            request,
            self.rest_auth_function)

    def list_tables(self, database_name: str) -> List[str]:
        if not database_name or not database_name.strip():
            raise ValueError("Database name cannot be empty")

        return self.__list_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.tables(database_name),
                query_params,
                ListTablesResponse,
                self.rest_auth_function,
            )
        )

    def list_tables_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            table_name_pattern: Optional[str] = None,
            table_type: Optional[str] = None,
    ) -> PagedList[str]:
        if not database_name or not database_name.strip():
            raise ValueError("Database name cannot be empty")

        response = self.client.get_with_params(
            self.resource_paths.tables(database_name),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {
                    self.TABLE_NAME_PATTERN: table_name_pattern,
                    self.TABLE_TYPE: table_type,
                },
            ),
            ListTablesResponse,
            self.rest_auth_function,
        )

        tables = response.data() or []
        return PagedList(tables, response.get_next_page_token())

    def create_table(self, identifier: Identifier, schema: Schema) -> None:
        database_name, _ = self.__validate_identifier(identifier)
        if not schema:
            raise ValueError("Schema cannot be None")

        request = CreateTableRequest(identifier, schema)
        return self.client.post(
            self.resource_paths.tables(database_name),
            request,
            self.rest_auth_function)

    def get_table(self, identifier: Identifier) -> GetTableResponse:
        database_name, table_name = self.__validate_identifier(identifier)

        return self.client.get(
            self.resource_paths.table(
                database_name,
                table_name),
            GetTableResponse,
            self.rest_auth_function,
        )

    def get_table_by_id(self, table_id: str) -> GetTableResponse:
        if not table_id or not table_id.strip():
            raise ValueError("Table id cannot be empty")

        return self.client.get(
            self.resource_paths.table_by_id(table_id),
            GetTableResponse,
            self.rest_auth_function,
        )

    def drop_table(self, identifier: Identifier) -> GetTableResponse:
        database_name, table_name = self.__validate_identifier(identifier)

        return self.client.delete(
            self.resource_paths.table(
                database_name,
                table_name),
            self.rest_auth_function,
        )

    def rename_table(self, source_identifier: Identifier, target_identifier: Identifier) -> None:
        if not source_identifier:
            raise ValueError("Source identifier cannot be None")
        if not target_identifier:
            raise ValueError("Target identifier cannot be None")
        self.__validate_identifier(source_identifier)
        self.__validate_identifier(target_identifier)

        request = RenameTableRequest(source_identifier, target_identifier)
        return self.client.post(
            self.resource_paths.rename_table(),
            request,
            self.rest_auth_function)

    def alter_table(self, identifier: Identifier, changes: List):
        database_name, table_name = self.__validate_identifier(identifier)
        if not changes:
            raise ValueError("Changes cannot be empty")

        request = AlterTableRequest(changes)
        return self.client.post(
            self.resource_paths.table(database_name, table_name),
            request,
            self.rest_auth_function)

    def load_table_token(self, identifier: Identifier) -> GetTableTokenResponse:
        database_name, table_name = self.__validate_identifier(identifier)

        return self.client.get(
            self.resource_paths.table_token(
                database_name,
                table_name),
            GetTableTokenResponse,
            self.rest_auth_function,
        )

    def load_resource_token(self, identifier: Identifier) -> GetTableTokenResponse:
        # Reuse the existing token endpoint with Resource path-segment encoding.
        return self.client.get(
            self.resource_paths.resource_token(identifier.get_database_name(), identifier.get_object_name()),
            GetTableTokenResponse, self.rest_auth_function)

    def acquire_commit_lock(self, identifier: Identifier, table_uuid: str,
                            commit_user: str, *, renew: bool = False,
                            deadline: Optional[float] = None) -> CommitLockResponse:
        path = self.resource_paths.table(*self.__validate_identifier(identifier)) + "/commit-lock"
        return self.client.post_with_response_type(
            path + "/renew" if renew else path, CommitLockRequest(table_uuid, commit_user),
            CommitLockResponse, self.rest_auth_function, deadline=deadline)

    def release_commit_lock(self, identifier: Identifier, table_uuid: str, commit_user: str,
                            *, deadline: Optional[float] = None):
        path = self.resource_paths.table(*self.__validate_identifier(identifier)) + "/commit-lock/release"
        self.client.post_with_response_type(
            path, CommitLockRequest(table_uuid, commit_user), None, self.rest_auth_function, deadline=deadline)

    def commit_snapshot(
            self,
            identifier: Identifier,
            table_uuid: Optional[str],
            base_snapshot_uuid: Optional[str],
            snapshot: Snapshot,
            statistics: List[PartitionStatistics]
    ) -> bool:
        """
        Commit snapshot for table.

        Args:
            identifier: Database name and table name
            table_uuid: UUID of the table to avoid wrong commit
            base_snapshot_uuid: UUID of the snapshot on which the commit is based
            snapshot: Snapshot for committing
            statistics: Statistics for this snapshot incremental

        Returns:
            True if commit success

        Raises:
            NoSuchResourceException: Exception thrown on HTTP 404 means the table not exists
            ForbiddenException: Exception thrown on HTTP 403 means don't have the permission for this table
        """
        database_name, table_name = self.__validate_identifier(identifier)
        if not snapshot:
            raise ValueError("Snapshot cannot be None")
        if statistics is None:
            raise ValueError("Statistics cannot be None")

        request = CommitTableRequest(
            table_id=table_uuid,
            snapshot=snapshot,
            statistics=statistics,
            base_snapshot_uuid=base_snapshot_uuid,
        )
        response = self.client.post_with_response_type(
            self.resource_paths.commit_table(
                database_name, table_name),
            request,
            CommitTableResponse,
            self.rest_auth_function
        )
        return response.is_success()

    def rollback_to(self, identifier, instant, from_snapshot=None, *, table_uuid=None):
        """Rollback table to the given instant.

        Args:
            identifier: The table identifier.
            instant: The Instant (SnapshotInstant or TagInstant) to rollback to.
            from_snapshot: Optional snapshot ID. Success only occurs when the
                latest snapshot is this snapshot.
            table_uuid: Expected table or branch UUID from the loaded table view.

        Raises:
            NoSuchResourceException: If the table, snapshot or tag does not exist.
            ForbiddenException: If no permission to access this table.
        """
        database_name, table_name = self._validate_resource_path(identifier)
        request = RollbackTableRequest(
            instant=instant, from_snapshot=from_snapshot, table_id=table_uuid)
        self.client.post(
            self.resource_paths.rollback_table(database_name, table_name),
            request,
            self.rest_auth_function
        )

    def load_snapshot(self, identifier: Identifier) -> Optional['TableSnapshot']:
        """Load latest snapshot for table.

        Args:
            identifier: Database name and table name.

        Returns:
            TableSnapshot instance or None if snapshot not found.
        """
        database_name, table_name = self._validate_resource_path(identifier)
        response = self.client.get(
            self.resource_paths.table_snapshot(database_name, table_name),
            GetTableSnapshotResponse,
            self.rest_auth_function
        )
        if response is None:
            return None
        return response.get_snapshot()

    def list_partitions_paged(
            self,
            identifier: Identifier,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            partition_name_pattern: Optional[str] = None,
    ) -> PagedList[Partition]:
        database_name, table_name = self.__validate_identifier(identifier)

        response = self.client.get_with_params(
            self.resource_paths.partitions(database_name, table_name),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {self.PARTITION_NAME_PATTERN: partition_name_pattern},
            ),
            ListPartitionsResponse,
            self.rest_auth_function,
        )

        partitions = response.data() or []
        return PagedList(partitions, response.get_next_page_token())

    def create_partitions(
            self,
            identifier: Identifier,
            partitions: List[Dict[str, str]],
            ignore_if_exists: bool = True,
    ) -> CreatePartitionsResponse:
        database_name, table_name = self.__validate_identifier(identifier)
        request = CreatePartitionsRequest(
            partition_specs=partitions,
            ignore_if_exists=ignore_if_exists,
        )
        return self.client.post_with_response_type(
            self.resource_paths.partitions(database_name, table_name),
            request,
            CreatePartitionsResponse,
            self.rest_auth_function,
        )

    # Tag CRUD wrappers — mirror Java RESTApi tag methods.
    def create_tag(
            self,
            identifier: Identifier,
            tag_name: str,
            snapshot_id: Optional[int] = None,
            time_retained: Optional[str] = None,
    ) -> None:
        database_name, table_name = self._validate_resource_path(identifier)
        request = CreateTagRequest(
            tag_name=tag_name,
            snapshot_id=snapshot_id,
            time_retained=time_retained,
        )
        self.client.post(
            self.resource_paths.tags(database_name, table_name),
            request,
            self.rest_auth_function,
        )

    def get_tag(self, identifier: Identifier, tag_name: str) -> GetTagResponse:
        database_name, table_name = self._validate_resource_path(identifier, tag_name)
        return self.client.get(
            self.resource_paths.tag(database_name, table_name, tag_name),
            GetTagResponse,
            self.rest_auth_function,
        )

    def list_tags_paged(
            self,
            identifier: Identifier,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            tag_name_prefix: Optional[str] = None,
    ) -> PagedList[str]:
        database_name, table_name = self._validate_resource_path(identifier)
        response = self.client.get_with_params(
            self.resource_paths.tags(database_name, table_name),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {self.TAG_NAME_PREFIX: tag_name_prefix},
            ),
            ListTagsResponse,
            self.rest_auth_function,
        )
        tags = response.data()
        return PagedList([], None) if tags is None else PagedList(tags, response.get_next_page_token())

    def delete_tag(self, identifier: Identifier, tag_name: str) -> None:
        database_name, table_name = self._validate_resource_path(identifier, tag_name)
        self.client.delete(
            self.resource_paths.tag(database_name, table_name, tag_name),
            self.rest_auth_function,
        )

    # Branch CRUD wrappers — mirror Java RESTApi branch methods.
    @staticmethod
    def _validate_resource_path(identifier, resource_name=None):
        database_name, table_name = RESTApi.__validate_identifier(identifier)
        components = [(database_name, 'Database name'), (table_name, 'Table name')]
        if resource_name is not None:
            components.append((resource_name, 'Resource name'))
        for value, label in components:
            RESTApi._validate_resource_path_component(value, label)
        return database_name, table_name

    @staticmethod
    def _validate_resource_path_component(value, label):
        if not value or not value.strip() or value in ('.', '..'):
            raise ValueError('{} must be a non-empty resource path component'.format(label))

    def create_branch(
            self,
            identifier: Identifier,
            branch_name: str,
            tag_name: Optional[str] = None,
    ) -> None:
        database_name, table_name = self._validate_resource_path(identifier)
        if not branch_name or not branch_name.strip():
            raise ValueError("Branch name cannot be empty")
        request = CreateBranchRequest(branch=branch_name, from_tag=tag_name)
        self.client.post(
            self.resource_paths.branches(database_name, table_name),
            request,
            self.rest_auth_function,
        )

    def drop_branch(self, identifier: Identifier, branch_name: str) -> None:
        database_name, table_name = self._validate_resource_path(identifier, branch_name)
        self.client.delete(
            self.resource_paths.branch(database_name, table_name, branch_name),
            self.rest_auth_function,
        )

    def fast_forward(self, identifier: Identifier, branch_name: str) -> None:
        database_name, table_name = self._validate_resource_path(identifier, branch_name)
        self.client.post(
            self.resource_paths.forward_branch(database_name, table_name, branch_name),
            ForwardBranchRequest(),
            self.rest_auth_function,
        )

    def list_branches(self, identifier: Identifier) -> List[str]:
        database_name, table_name = self._validate_resource_path(identifier)
        response = self.client.get(
            self.resource_paths.branches(database_name, table_name),
            ListBranchesResponse,
            self.rest_auth_function,
        )
        return response.branches or []

    @staticmethod
    def is_valid_function_name(name: str) -> bool:
        if not name:
            return False
        return RESTApi._FUNCTION_NAME_PATTERN.match(name) is not None

    @staticmethod
    def check_function_name(name: str) -> None:
        if not RESTApi.is_valid_function_name(name):
            raise IllegalArgumentError("Invalid function name: " + str(name))

    def list_functions(self, database_name: str) -> List[str]:
        return self.__list_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.functions(database_name),
                query_params,
                ListFunctionsResponse,
                self.rest_auth_function,
            )
        )

    def list_functions_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            function_name_pattern: Optional[str] = None,
    ) -> PagedList[str]:
        response = self.client.get_with_params(
            self.resource_paths.functions(database_name),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {self.FUNCTION_NAME_PATTERN: function_name_pattern},
            ),
            ListFunctionsResponse,
            self.rest_auth_function,
        )
        functions = response.functions if response.functions else []
        return PagedList(functions, response.get_next_page_token())

    def list_function_details_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            function_name_pattern: Optional[str] = None,
    ) -> PagedList[GetFunctionResponse]:
        response = self.client.get_with_params(
            self.resource_paths.function_details(database_name),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {self.FUNCTION_NAME_PATTERN: function_name_pattern},
            ),
            ListFunctionDetailsResponse,
            self.rest_auth_function,
        )
        function_details = response.data() if response.data() else []
        return PagedList(function_details, response.get_next_page_token())

    def list_functions_paged_globally(
            self,
            database_name_pattern: Optional[str] = None,
            function_name_pattern: Optional[str] = None,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
    ) -> PagedList:
        response = self.client.get_with_params(
            self.resource_paths.functions(),
            self.__build_paged_query_params(
                max_results,
                page_token,
                {
                    self.DATABASE_NAME_PATTERN: database_name_pattern,
                    self.FUNCTION_NAME_PATTERN: function_name_pattern,
                },
            ),
            ListFunctionsGloballyResponse,
            self.rest_auth_function,
        )
        functions = response.data() if response.data() else []
        return PagedList(functions, response.get_next_page_token())

    def get_function(self, identifier: Identifier) -> GetFunctionResponse:
        from pypaimon.api.rest_exception import NoSuchResourceException
        if not self.is_valid_function_name(identifier.get_object_name()):
            raise NoSuchResourceException(
                "FUNCTION",
                identifier.get_object_name(),
                "Invalid function name: " + identifier.get_object_name(),
            )
        return self.client.get(
            self.resource_paths.function(
                identifier.get_database_name(), identifier.get_object_name()),
            GetFunctionResponse,
            self.rest_auth_function,
        )

    def create_function(self, identifier: Identifier, function) -> None:
        self.check_function_name(identifier.get_object_name())
        request = CreateFunctionRequest(
            name=function.name(),
            input_params=function.input_params(),
            return_params=function.return_params(),
            deterministic=function.is_deterministic(),
            definitions=function.definitions(),
            comment=function.comment(),
            options=function.options(),
        )
        self.client.post(
            self.resource_paths.functions(identifier.get_database_name()),
            request,
            self.rest_auth_function,
        )

    def drop_function(self, identifier: Identifier) -> None:
        self.check_function_name(identifier.get_object_name())
        self.client.delete(
            self.resource_paths.function(
                identifier.get_database_name(), identifier.get_object_name()),
            self.rest_auth_function,
        )

    def alter_function(self, identifier: Identifier, changes: List) -> None:
        self.check_function_name(identifier.get_object_name())
        request = AlterFunctionRequest(changes=changes)
        self.client.post(
            self.resource_paths.function(
                identifier.get_database_name(), identifier.get_object_name()),
            request,
            self.rest_auth_function,
        )

    # ==================== Resources ==========================

    def list_resources(self, database_name: str) -> List[str]:
        return self._list_resource_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.resources(database_name),
                query_params,
                ListResourcesResponse,
                self.rest_auth_function,
            )
        )

    def list_resources_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            resource_name_pattern: Optional[str] = None,
    ) -> PagedList[str]:
        response = self.client.get_with_params(
            self.resource_paths.resources(database_name),
            self._build_resource_paged_query_params(
                max_results,
                page_token,
                {self.RESOURCE_NAME_PATTERN: resource_name_pattern},
            ),
            ListResourcesResponse,
            self.rest_auth_function,
        )
        resources = response.resources if response.resources else []
        return PagedList(resources, response.get_next_page_token())

    def list_resource_details_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            resource_name_pattern: Optional[str] = None,
    ) -> PagedList[GetResourceResponse]:
        response = self.client.get_with_params(
            self.resource_paths.resource_details(database_name),
            self._build_resource_paged_query_params(
                max_results,
                page_token,
                {self.RESOURCE_NAME_PATTERN: resource_name_pattern},
            ),
            ListResourceDetailsResponse,
            self.rest_auth_function,
        )
        resource_details = response.data() if response.data() else []
        return PagedList(resource_details, response.get_next_page_token())

    def list_resources_paged_globally(
            self,
            database_name_pattern: Optional[str] = None,
            resource_name_pattern: Optional[str] = None,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
    ) -> PagedList:
        response = self.client.get_with_params(
            self.resource_paths.resources_globally(),
            self._build_resource_paged_query_params(
                max_results,
                page_token,
                {
                    self.DATABASE_NAME_PATTERN: database_name_pattern,
                    self.RESOURCE_NAME_PATTERN: resource_name_pattern,
                },
            ),
            ListResourcesGloballyResponse,
            self.rest_auth_function,
        )
        resources = response.data() if response.data() else []
        return PagedList(resources, response.get_next_page_token())

    def get_resource(self, identifier: Identifier) -> GetResourceResponse:
        return self.client.get(
            self.resource_paths.resource(
                identifier.get_database_name(), identifier.get_object_name()),
            GetResourceResponse,
            self.rest_auth_function,
        )

    def create_resource(
            self,
            identifier: Identifier,
            comment: Optional[str],
            resource_type: ResourceType,
    ) -> None:
        if identifier is None:
            raise ValueError("Resource identifier must not be None")
        RESTUtil.validate_resource_name(identifier.get_object_name())
        if not isinstance(resource_type, ResourceType):
            raise TypeError("resource_type must be a ResourceType")
        resource_type.validate_name(identifier.get_object_name())
        if comment is not None and not isinstance(comment, str):
            raise TypeError("comment must be a string or None")
        request = CreateResourceRequest(
            name=identifier.get_object_name(),
            comment=comment,
            resource_type=resource_type.get_value(),
        )
        self.client.post_without_retry(
            self.resource_paths.resources(identifier.get_database_name()),
            request,
            self.rest_auth_function,
        )

    def create_resource_version(self, identifier, file_spec: ResourceFileSpec, alias=None):
        if not isinstance(file_spec, ResourceFileSpec):
            raise TypeError("file_spec must be a ResourceFileSpec")
        request = CreateResourceVersionRequest(
            uri=file_spec.uri, size=file_spec.size, last_modified_time=file_spec.last_modified_time,
            alias=alias)
        path = self.resource_paths.resource_versions(
            identifier.get_database_name(), identifier.get_object_name())
        self.client.post_without_retry(path, request, self.rest_auth_function)

    def get_resource_version(self, identifier, version):
        path = self.resource_paths.resource_version(
            identifier.get_database_name(), identifier.get_object_name(), version)
        return self.client.get(path, GetResourceVersionResponse, self.rest_auth_function)

    def get_resource_version_by_alias(self, identifier, alias):
        path = self.resource_paths.resource_version_by_alias(
            identifier.get_database_name(), identifier.get_object_name(), alias)
        return self.client.get(path, GetResourceVersionResponse, self.rest_auth_function)

    def list_resource_versions_paged(self, identifier, max_results=None, page_token=None):
        response = self.client.get_with_params(
            self.resource_paths.resource_versions(identifier.get_database_name(), identifier.get_object_name()),
            self._build_resource_paged_query_params(max_results, page_token, {}),
            ListResourceVersionsResponse, self.rest_auth_function)
        return PagedList(response.data() or [], response.get_next_page_token())

    def list_resource_versions(self, identifier):
        return self._list_resource_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.resource_versions(identifier.get_database_name(), identifier.get_object_name()),
                query_params, ListResourceVersionsResponse, self.rest_auth_function))

    def update_resource_version(self, identifier, version, spec: ResourceFileSpec):
        if not isinstance(spec, ResourceFileSpec):
            raise TypeError("spec must be a ResourceFileSpec")
        path = self.resource_paths.resource_version_file(
            identifier.get_database_name(), identifier.get_object_name(), version)
        request = UpdateResourceVersionRequest(spec.uri, spec.size, spec.last_modified_time)
        return self.client.post_without_retry(
            path, request, self.rest_auth_function, GetResourceVersionResponse)

    def set_resource_version_alias(self, identifier, version, alias):
        path = self.resource_paths.resource_version_alias(
            identifier.get_database_name(), identifier.get_object_name(), version)
        self.client.post_without_retry(path, SetResourceVersionAliasRequest(alias), self.rest_auth_function)

    def delete_resource_version_alias(self, identifier, alias):
        path = self.resource_paths.resource_version_by_alias(
            identifier.get_database_name(), identifier.get_object_name(), alias)
        self.client.delete_without_retry(path, self.rest_auth_function)

    def delete_resource_version(self, identifier, version):
        path = self.resource_paths.resource_version(
            identifier.get_database_name(), identifier.get_object_name(), version)
        self.client.delete_without_retry(path, self.rest_auth_function)

    def drop_resource(self, identifier: Identifier) -> None:
        self.client.delete_without_retry(
            self.resource_paths.resource(
                identifier.get_database_name(), identifier.get_object_name()),
            self.rest_auth_function,
        )

    def alter_resource(self, identifier: Identifier, changes: List) -> None:
        request = AlterResourceRequest(changes=changes)
        self.client.post_without_retry(
            self.resource_paths.resource(
                identifier.get_database_name(), identifier.get_object_name()),
            request,
            self.rest_auth_function,
        )

    def _semantic_view_path(self, identifier: Identifier) -> str:
        if identifier is None:
            raise ValueError("Identifier cannot be None")
        return self.resource_paths.semantic_view(identifier.get_database_name(), identifier.get_object_name())

    def upsert_semantic_view(
            self, identifier: Identifier, definition: SemanticViewDefinition,
    ) -> GetSemanticViewResponse:
        response = self.client.post_with_response_type(
            self._semantic_view_path(identifier),
            UpsertSemanticViewRequest(definition),
            GetSemanticViewResponse,
            self.rest_auth_function,
            preserve_encoded_dots=True,
            expected_status=200,
        )
        if response is None:
            raise RESTException("Semantic view response must not be null")
        return response

    def get_semantic_view(self, identifier: Identifier) -> GetSemanticViewResponse:
        response = self.client.get_with_params(
            self._semantic_view_path(identifier),
            {},
            GetSemanticViewResponse,
            self.rest_auth_function,
            preserve_encoded_dots=True,
        )
        if response is None:
            raise RESTException("Semantic view response must not be null")
        return response

    def list_semantic_views_paged(
            self,
            database_name: str,
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
    ) -> PagedList[str]:
        if max_results is not None and (
                isinstance(max_results, bool) or not isinstance(max_results, int) or not 1 <= max_results <= 1000):
            raise ValueError("max_results must be an integer between 1 and 1000")
        response = self.client.get_with_params(
            self.resource_paths.semantic_views(database_name),
            self.__build_paged_query_params(max_results, page_token, {}),
            ListSemanticViewsResponse,
            self.rest_auth_function,
            preserve_encoded_dots=True,
        )
        if response is None:
            raise RESTException("Semantic view list response must not be null")
        return PagedList(response.data(), response.get_next_page_token())

    def delete_semantic_view(self, identifier: Identifier) -> None:
        self.client.delete(
            self._semantic_view_path(identifier),
            self.rest_auth_function,
            preserve_encoded_dots=True,
            expected_status=200,
        )

    def list_models(self, database_name: str) -> List[GetModelResponse]:
        self._validate_resource_path_component(database_name, "Database name")
        return self.__list_data_from_page_api(
            lambda query_params: self.client.get_with_params(
                self.resource_paths.models(database_name),
                query_params,
                ListModelsResponse,
                self.rest_auth_function,
            )
        )

    def get_model(self, identifier: Identifier) -> GetModelResponse:
        database_name, model_name = self._validate_resource_path(identifier)
        return self.client.get(
            self.resource_paths.model(database_name, model_name),
            GetModelResponse,
            self.rest_auth_function,
        )

    def create_model(
            self, identifier: Identifier, request: CreateModelRequest
    ) -> GetModelResponse:
        database_name, model_name = self._validate_resource_path(identifier)
        if request.name != model_name:
            raise ValueError("Model request name must match the identifier")
        return self.client.post_with_response_type(
            self.resource_paths.models(database_name),
            request,
            GetModelResponse,
            self.rest_auth_function,
        )

    def drop_model(self, identifier: Identifier) -> None:
        database_name, model_name = self._validate_resource_path(identifier)
        self.client.delete(
            self.resource_paths.model(database_name, model_name),
            self.rest_auth_function,
        )

    def auth_table_query(self, identifier: Identifier, select: Optional[List[str]]) -> AuthTableQueryResponse:
        database_name, table_name = self.__validate_identifier(identifier)
        request = AuthTableQueryRequest(select=select)
        return self.client.post_with_response_type(
            self.resource_paths.auth_table(database_name, table_name),
            request,
            AuthTableQueryResponse,
            self.rest_auth_function,
        )

    def list_permissions(self, request: ListPermissionsRequest) -> ListPermissionsResponse:
        query_params = {}
        RESTApi._put_query_parameter(query_params, "resourceType", request.get_resource_type().name)
        RESTApi._put_query_parameter(query_params, "database", request.get_database())
        RESTApi._put_query_parameter(query_params, "table", request.get_table())
        RESTApi._put_query_parameter(query_params, "function", request.get_function())
        RESTApi._put_query_parameter(query_params, "view", request.get_view())
        RESTApi._put_query_parameter(query_params, "principal", request.get_principal())
        RESTApi._put_query_parameter(query_params, "access", request.get_access())
        if request.get_max_results() is not None:
            query_params[RESTApi.MAX_RESULTS] = str(request.get_max_results())
        RESTApi._put_query_parameter(query_params, RESTApi.PAGE_TOKEN, request.get_page_token())
        return self.client.get_with_params(
            self.resource_paths.permissions(),
            query_params,
            ListPermissionsResponse,
            self.rest_auth_function,
        )

    def grant_permission(self, assignment: PermissionAssignment) -> None:
        self.client.post(
            self.resource_paths.grant_permission(),
            GrantPermissionRequest(assignment),
            self.rest_auth_function,
        )

    def revoke_permission(self, resource: PermissionResource, access: str, principal: str) -> None:
        self.client.post(
            self.resource_paths.revoke_permission(),
            RevokePermissionRequest(resource, access, principal),
            self.rest_auth_function,
        )

    def list_policies(self, request: ListPoliciesRequest) -> ListPoliciesResponse:
        query_params = {}
        if request.get_type() is not None:
            RESTApi._put_query_parameter(query_params, "type", request.get_type().name)
        RESTApi._put_query_parameter(query_params, "principal", request.get_principal())
        RESTApi._put_query_parameter(query_params, "column", request.get_column())
        if request.get_max_results() is not None:
            query_params[RESTApi.MAX_RESULTS] = str(request.get_max_results())
        RESTApi._put_query_parameter(query_params, RESTApi.PAGE_TOKEN, request.get_page_token())
        return self.client.get_with_params(
            self.resource_paths.policies(request.get_resource()),
            query_params,
            ListPoliciesResponse,
            self.rest_auth_function,
        )

    def create_policy(self, policy: DataPolicy) -> None:
        self.client.post(
            self.resource_paths.policies(policy.get_resource()),
            PolicyRequest.from_policy(policy),
            self.rest_auth_function,
        )

    def drop_policy(self, resource: PermissionResource, policy_type: PolicyType, principal: str,
                    column: Optional[str], ignore_if_not_exists: bool) -> None:
        if resource is None:
            raise ValueError("resource cannot be null")
        resource.validate_policy_attachment()
        try:
            self.client.post(
                self.resource_paths.drop_policy(resource),
                DropPolicyRequest(policy_type, principal, column),
                self.rest_auth_function,
            )
        except NoSuchResourceException as e:
            if not ignore_if_not_exists or e.resource_type != ErrorResponse.RESOURCE_TYPE_POLICY:
                raise

    @staticmethod
    def _put_query_parameter(query_params: Dict[str, str], name: str, value: Optional[str]):
        # Java isNotEmpty: unlike __build_paged_query_params, a whitespace value is sent.
        if value:
            query_params[name] = value

    @staticmethod
    def __validate_identifier(identifier: Identifier):
        if not identifier:
            raise ValueError("Identifier cannot be None")

        database_name = identifier.get_database_name()
        if not database_name or not database_name.strip():
            raise ValueError("Database name cannot be empty")

        table_name = identifier.get_object_name()
        if not table_name or not table_name.strip():
            raise ValueError("Table name cannot be None")

        # Validation must not rename a resource, including a branch suffix.
        return database_name, table_name


from pypaimon.catalog.catalog_exception import IllegalArgumentError
