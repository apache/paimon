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

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Dict, Generic, List, Optional

from pypaimon.api.api_request import RESTRequest
from pypaimon.api.rest_util import RESTUtil
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import T, json_field, optional_json_field
from pypaimon.common.options import Options
from pypaimon.management.data_policy import DataPolicy
from pypaimon.management.java_string import is_blank
from pypaimon.management.permission_assignment import PermissionAssignment
from pypaimon.schema.data_types import DataField
from pypaimon.schema.schema import Schema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_commit import PartitionStatistics
from pypaimon.snapshot.table_snapshot import TableSnapshot


@dataclass
class PagedList(Generic[T]):
    elements: List[T]
    next_page_token: Optional[str] = None


class RESTResponse(ABC):
    """RESTResponse"""


@dataclass
class ErrorResponse(RESTResponse):
    """Error response"""
    RESOURCE_TYPE_RESOURCE = "RESOURCE"
    RESOURCE_TYPE_RESOURCE_VERSION = "RESOURCE_VERSION"
    RESOURCE_TYPE_RESOURCE_FILE = "RESOURCE_FILE"
    RESOURCE_TYPE_DATABASE = "DATABASE"
    RESOURCE_TYPE_TABLE = "TABLE"
    RESOURCE_TYPE_VIEW = "VIEW"
    RESOURCE_TYPE_FUNCTION = "FUNCTION"
    RESOURCE_TYPE_MODEL = "MODEL"
    RESOURCE_TYPE_COLUMN = "COLUMN"
    RESOURCE_TYPE_SNAPSHOT = "SNAPSHOT"
    RESOURCE_TYPE_TAG = "TAG"
    RESOURCE_TYPE_BRANCH = "BRANCH"
    RESOURCE_TYPE_DEFINITION = "DEFINITION"
    RESOURCE_TYPE_DIALECT = "DIALECT"
    RESOURCE_TYPE_POLICY = "POLICY"

    resource_type: Optional[str] = json_field("resourceType", default=None)
    resource_name: Optional[str] = json_field("resourceName", default=None)
    message: Optional[str] = json_field("message", default=None)
    code: Optional[int] = json_field("code", default=None)

    def __init__(
            self,
            resource_type: Optional[str] = None,
            resource_name: Optional[str] = None,
            message: Optional[str] = None,
            code: Optional[int] = None,
    ):
        self.resource_type = resource_type
        self.resource_name = resource_name
        self.message = message
        self.code = code


@dataclass
class AuditRESTResponse(RESTResponse):
    FIELD_OWNER = "owner"
    FIELD_CREATED_AT = "createdAt"
    FIELD_CREATED_BY = "createdBy"
    FIELD_UPDATED_AT = "updatedAt"
    FIELD_UPDATED_BY = "updatedBy"

    owner: Optional[str] = json_field(FIELD_OWNER, default=None)
    created_at: Optional[int] = json_field(FIELD_CREATED_AT, default=None)
    created_by: Optional[str] = json_field(FIELD_CREATED_BY, default=None)
    updated_at: Optional[int] = json_field(FIELD_UPDATED_AT, default=None)
    updated_by: Optional[str] = json_field(FIELD_UPDATED_BY, default=None)

    def get_owner(self) -> Optional[str]:
        return self.owner

    def get_created_at(self) -> Optional[int]:
        return self.created_at

    def get_created_by(self) -> Optional[str]:
        return self.created_by

    def get_updated_at(self) -> Optional[int]:
        return self.updated_at

    def get_updated_by(self) -> Optional[str]:
        return self.updated_by

    def put_audit_options_to(self, options: Dict[str, str]) -> None:
        """Puts audit-related options into the provided dictionary."""
        options[self.FIELD_OWNER] = self.get_owner()
        options[self.FIELD_CREATED_BY] = str(self.get_created_by())
        options[self.FIELD_CREATED_AT] = str(self.get_created_at())
        options[self.FIELD_UPDATED_BY] = str(self.get_updated_by())
        options[self.FIELD_UPDATED_AT] = str(self.get_updated_at())


class PagedResponse(RESTResponse, Generic[T]):
    FIELD_NEXT_PAGE_TOKEN = "nextPageToken"

    @abstractmethod
    def data(self) -> List[T]:
        """data"""

    @abstractmethod
    def get_next_page_token(self) -> str:
        """get_next_page_token"""


@dataclass
class ListDatabasesResponse(PagedResponse[str]):
    FIELD_DATABASES = "databases"

    databases: List[str] = json_field(FIELD_DATABASES)
    next_page_token: str = json_field(PagedResponse.FIELD_NEXT_PAGE_TOKEN)

    def data(self) -> List[str]:
        return self.databases

    def get_next_page_token(self) -> str:
        return self.next_page_token


@dataclass
class Partition(PartitionStatistics):
    """Partition data model matching Java org.apache.paimon.partition.Partition."""

    FIELD_DONE = "done"
    FIELD_OPTIONS = "options"

    done: bool = json_field(FIELD_DONE, default=False)
    created_at: Optional[int] = json_field("createdAt", default=None)
    created_by: Optional[str] = json_field("createdBy", default=None)
    updated_at: Optional[int] = json_field("updatedAt", default=None)
    updated_by: Optional[str] = json_field("updatedBy", default=None)
    options: Optional[Dict[str, str]] = json_field(FIELD_OPTIONS, default=None)


@dataclass
class ListPartitionsResponse(PagedResponse['Partition']):
    """Response for listing partitions."""
    FIELD_PARTITIONS = "partitions"

    partitions: Optional[List[Partition]] = json_field(FIELD_PARTITIONS)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN)

    def data(self) -> Optional[List[Partition]]:
        return self.partitions

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token


@dataclass
class CreatePartitionsResponse(RESTResponse):
    FIELD_CREATED = "created"
    FIELD_EXISTED = "existed"

    created: Optional[List[Dict[str, str]]] = json_field(FIELD_CREATED, default=None)
    existed: Optional[List[Dict[str, str]]] = json_field(FIELD_EXISTED, default=None)


@dataclass
class ListTablesResponse(PagedResponse[str]):
    FIELD_TABLES = "tables"

    tables: Optional[List[str]] = json_field(FIELD_TABLES)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN)

    def data(self) -> Optional[List[str]]:
        return self.tables

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token


@dataclass
class GetTagResponse(RESTResponse):
    """Response for getting a tag.

    Mirrors Java ``GetTagResponse`` (paimon-api/.../rest/responses/GetTagResponse.java).
    """
    FIELD_TAG_NAME = "tagName"
    FIELD_SNAPSHOT = "snapshot"
    FIELD_TAG_CREATE_TIME = "tagCreateTime"
    FIELD_TAG_TIME_RETAINED = "tagTimeRetained"

    tag_name: Optional[str] = json_field(FIELD_TAG_NAME, default=None)
    snapshot: Optional[Snapshot] = json_field(FIELD_SNAPSHOT, default=None)
    tag_create_time: Optional[int] = json_field(FIELD_TAG_CREATE_TIME, default=None)
    tag_time_retained: Optional[str] = json_field(FIELD_TAG_TIME_RETAINED, default=None)


@dataclass
class ListTagsResponse(PagedResponse[str]):
    """Paged response for listing tag names. Mirrors Java
    ``ListTagsResponse`` (paimon-api/.../rest/responses/ListTagsResponse.java)."""
    FIELD_TAGS = "tags"

    tags: Optional[List[str]] = json_field(FIELD_TAGS, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[str]]:
        return self.tags

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token


@dataclass
class ListBranchesResponse(RESTResponse):
    """Response for listing branches.

    Mirrors Java ``ListBranchesResponse`` — NOT a paged response (no
    ``nextPageToken``); Java's ``listBranches`` returns plain
    ``List<String>``.
    """
    FIELD_BRANCHES = "branches"

    branches: Optional[List[str]] = json_field(FIELD_BRANCHES, default=None)


@dataclass
class GetTableResponse(AuditRESTResponse):
    """Response for getting table"""

    # Field constants for JSON serialization
    FIELD_ID = "id"
    FIELD_DATABASE = "database"
    FIELD_NAME = "name"
    FIELD_PATH = "path"
    FIELD_IS_EXTERNAL = "isExternal"
    FIELD_SCHEMA_ID = "schemaId"
    FIELD_SCHEMA = "schema"

    id: Optional[str] = json_field(FIELD_ID, default=None)
    # Omitted when None: native readers compare it with the table's database
    database: Optional[str] = optional_json_field(FIELD_DATABASE, "non_null")
    name: Optional[str] = json_field(FIELD_NAME, default=None)
    path: Optional[str] = json_field(FIELD_PATH, default=None)
    is_external: Optional[bool] = json_field(FIELD_IS_EXTERNAL, default=None)
    schema_id: Optional[int] = json_field(FIELD_SCHEMA_ID, default=None)
    schema: Optional[Schema] = json_field(FIELD_SCHEMA, default=None)

    def __init__(
            self,
            id: str,
            name: str,
            path: str,
            is_external: bool,
            schema_id: int,
            schema: Schema,
            owner: Optional[str] = None,
            created_at: Optional[int] = None,
            created_by: Optional[str] = None,
            updated_at: Optional[int] = None,
            updated_by: Optional[str] = None,
            database: Optional[str] = None,
    ):
        super().__init__(owner, created_at, created_by, updated_at, updated_by)
        self.id = id
        self.database = database
        self.name = name
        self.path = path
        self.is_external = is_external
        self.schema_id = schema_id
        self.schema = schema

    def get_id(self) -> str:
        return self.id

    def get_database(self) -> Optional[str]:
        return self.database

    def get_name(self) -> str:
        return self.name

    def get_path(self) -> str:
        return self.path

    def get_is_external(self) -> bool:
        return self.is_external

    def get_schema_id(self) -> int:
        return self.schema_id

    def get_schema(self) -> Schema:
        return self.schema


@dataclass
class GetDatabaseResponse(AuditRESTResponse):
    FIELD_ID = "id"
    FIELD_NAME = "name"
    FIELD_LOCATION = "location"
    FIELD_OPTIONS = "options"

    id: Optional[str] = json_field(FIELD_ID, default=None)
    name: Optional[str] = json_field(FIELD_NAME, default=None)
    location: Optional[str] = json_field(FIELD_LOCATION, default=None)
    options: Optional[Dict[str, str]] = json_field(
        FIELD_OPTIONS, default_factory=Dict)

    def __init__(
            self,
            id: Optional[str] = None,
            name: Optional[str] = None,
            location: Optional[str] = None,
            options: Optional[Dict[str, str]] = None,
            owner: Optional[str] = None,
            created_at: Optional[int] = None,
            created_by: Optional[str] = None,
            updated_at: Optional[int] = None,
            updated_by: Optional[str] = None,
    ):
        super().__init__(owner, created_at, created_by, updated_at, updated_by)
        self.id = id
        self.name = name
        self.location = location
        self.options = options or {}

    def get_id(self) -> Optional[str]:
        return self.id

    def get_name(self) -> Optional[str]:
        return self.name

    def get_location(self) -> Optional[str]:
        return self.location

    def get_options(self) -> Dict[str, str]:
        return self.options or {}


@dataclass
class ConfigResponse(RESTResponse):
    FILED_DEFAULTS = "defaults"
    FIELD_OVERRIDES = "overrides"

    defaults: Dict[str, str] = json_field(FILED_DEFAULTS)
    overrides: Optional[Dict[str, str]] = optional_json_field(FIELD_OVERRIDES, "non_null")

    def merge(self, options: Options) -> Options:
        # Priority from low to high: server defaults, client options, server overrides.
        # Server defaults can be overridden by the client, while server overrides are
        # enforced and win over any client value (e.g. "data-token.enabled").
        merged = dict(self.defaults or {})
        merged.update(options.data)
        if self.overrides:
            merged.update(self.overrides)
        return Options({key: value for key, value in merged.items() if value is not None})


@dataclass
class GetTableTokenResponse(RESTResponse):
    FIELD_TOKEN = "token"
    FIELD_EXPIRES_AT_MILLIS = "expiresAtMillis"

    token: Dict[str, str] = json_field(FIELD_TOKEN, default=None)
    expires_at_millis: Optional[int] = json_field(FIELD_EXPIRES_AT_MILLIS, default=None)


@dataclass
class CommitLockResponse(RESTResponse):
    acquired: bool = json_field("acquired")
    commit_user: Optional[str] = json_field("commitUser", default=None)
    lease_millis: int = json_field("leaseMillis", default=0)


@dataclass
class CommitTableResponse(RESTResponse):
    FIELD_SUCCESS = "success"

    success: bool = json_field(FIELD_SUCCESS, default=False)

    def is_success(self) -> bool:
        return self.success


@dataclass
class GetTableSnapshotResponse(RESTResponse):
    """Response for getting table snapshot."""

    FIELD_SNAPSHOT = "snapshot"

    snapshot: Optional[TableSnapshot] = json_field(FIELD_SNAPSHOT, default=None)

    def __init__(self, snapshot: Optional[TableSnapshot] = None):
        self.snapshot = snapshot

    def get_snapshot(self) -> Optional[TableSnapshot]:
        return self.snapshot


@dataclass
class GetFunctionResponse(AuditRESTResponse):
    """Response for getting a function."""
    FIELD_UUID = "uuid"
    FIELD_NAME = "name"
    FIELD_INPUT_PARAMS = "inputParams"
    FIELD_RETURN_PARAMS = "returnParams"
    FIELD_DETERMINISTIC = "deterministic"
    FIELD_DEFINITIONS = "definitions"
    FIELD_COMMENT = "comment"
    FIELD_OPTIONS = "options"

    uuid: Optional[str] = json_field(FIELD_UUID, default=None)
    name: Optional[str] = json_field(FIELD_NAME, default=None)
    input_params: Optional[List[DataField]] = json_field(FIELD_INPUT_PARAMS, default=None)
    return_params: Optional[List[DataField]] = json_field(FIELD_RETURN_PARAMS, default=None)
    deterministic: bool = json_field(FIELD_DETERMINISTIC, default=False)
    definitions: Optional[Dict[str, 'FunctionDefinition']] = json_field(FIELD_DEFINITIONS, default=None)
    comment: Optional[str] = json_field(FIELD_COMMENT, default=None)
    options: Optional[Dict[str, str]] = json_field(FIELD_OPTIONS, default=None)

    def __init__(
        self,
        uuid: Optional[str] = None,
        name: Optional[str] = None,
        input_params: Optional[List[DataField]] = None,
        return_params: Optional[List[DataField]] = None,
        deterministic: bool = False,
        definitions: Optional[Dict[str, 'FunctionDefinition']] = None,
        comment: Optional[str] = None,
        options: Optional[Dict[str, str]] = None,
        owner: Optional[str] = None,
        created_at: Optional[int] = None,
        created_by: Optional[str] = None,
        updated_at: Optional[int] = None,
        updated_by: Optional[str] = None,
    ):
        super().__init__(owner, created_at, created_by, updated_at, updated_by)
        self.uuid = uuid
        self.name = name
        self.input_params = input_params
        self.return_params = return_params
        self.deterministic = deterministic
        self.definitions = definitions
        self.comment = comment
        self.options = options

    def to_function(self, identifier):
        from pypaimon.function.function import FunctionImpl
        return FunctionImpl(
            identifier=identifier,
            input_params=self.input_params,
            return_params=self.return_params,
            deterministic=self.deterministic,
            definitions=self.definitions or {},
            comment=self.comment,
            options=self.options or {},
        )

    @staticmethod
    def _parse_data_fields(raw: Optional[list]) -> Optional[List[DataField]]:
        if raw is None:
            return None
        return [DataField.from_dict(f) if isinstance(f, dict) else f for f in raw]

    @staticmethod
    def _parse_definitions(raw) -> Optional[Dict[str, 'FunctionDefinition']]:
        from pypaimon.function.function_definition import FunctionDefinition
        if raw is None:
            return None
        return {
            k: FunctionDefinition.from_dict(v) if isinstance(v, dict) else v
            for k, v in raw.items()
        }

    @classmethod
    def from_dict(cls, data: Dict) -> "GetFunctionResponse":
        return cls(
            uuid=data.get("uuid"),
            name=data.get("name"),
            input_params=cls._parse_data_fields(data.get("inputParams")),
            return_params=cls._parse_data_fields(data.get("returnParams")),
            deterministic=data.get("deterministic", False),
            definitions=cls._parse_definitions(data.get("definitions")),
            comment=data.get("comment"),
            options=data.get("options"),
            owner=data.get("owner"),
            created_at=data.get("createdAt"),
            created_by=data.get("createdBy"),
            updated_at=data.get("updatedAt"),
            updated_by=data.get("updatedBy"),
        )

    def to_dict(self) -> Dict:
        result = {}
        if self.uuid is not None:
            result["uuid"] = self.uuid
        result["name"] = self.name
        result["inputParams"] = (
            [p.to_dict() if hasattr(p, 'to_dict') else p for p in self.input_params]
            if self.input_params is not None else None
        )
        result["returnParams"] = (
            [p.to_dict() if hasattr(p, 'to_dict') else p for p in self.return_params]
            if self.return_params is not None else None
        )
        result["deterministic"] = self.deterministic
        if self.definitions is not None:
            result["definitions"] = {
                k: v.to_dict() if hasattr(v, 'to_dict') else v
                for k, v in self.definitions.items()
            }
        else:
            result["definitions"] = None
        result["comment"] = self.comment
        result["options"] = self.options
        if self.owner is not None:
            result["owner"] = self.owner
        if self.created_at is not None:
            result["createdAt"] = self.created_at
        if self.created_by is not None:
            result["createdBy"] = self.created_by
        if self.updated_at is not None:
            result["updatedAt"] = self.updated_at
        if self.updated_by is not None:
            result["updatedBy"] = self.updated_by
        return result


@dataclass
class ListFunctionsResponse(PagedResponse[str]):
    """Response for listing functions."""
    FIELD_FUNCTIONS = "functions"

    functions: Optional[List[str]] = json_field(FIELD_FUNCTIONS, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[str]]:
        return self.functions

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token


@dataclass
class ListFunctionDetailsResponse(PagedResponse['GetFunctionResponse']):
    """Response for listing function details."""
    FIELD_FUNCTION_DETAILS = "functionDetails"

    function_details: Optional[List[GetFunctionResponse]] = json_field(
        FIELD_FUNCTION_DETAILS, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[GetFunctionResponse]]:
        return self.function_details

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token

    @classmethod
    def from_dict(cls, data: Dict) -> "ListFunctionDetailsResponse":
        details = data.get("functionDetails")
        if details is not None:
            details = [GetFunctionResponse.from_dict(d) for d in details]
        return cls(
            function_details=details,
            next_page_token=data.get("nextPageToken"),
        )

    def to_dict(self) -> Dict:
        result = {}
        if self.function_details is not None:
            result["functionDetails"] = [d.to_dict() for d in self.function_details]
        else:
            result["functionDetails"] = None
        result["nextPageToken"] = self.next_page_token
        return result


@dataclass
class ListFunctionsGloballyResponse(PagedResponse[Identifier]):
    """Response for listing functions globally across databases."""
    FIELD_FUNCTIONS = "functions"

    functions: Optional[List[Identifier]] = json_field(FIELD_FUNCTIONS, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[Identifier]]:
        return self.functions

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token

    @classmethod
    def from_dict(cls, data: Dict) -> "ListFunctionsGloballyResponse":
        functions = data.get("functions")
        if functions is not None:
            functions = [
                Identifier.from_string(f) if isinstance(f, str) else
                Identifier.create(f.get("database"), f.get("object"))
                if isinstance(f, dict) else f
                for f in functions
            ]
        return cls(
            functions=functions,
            next_page_token=data.get("nextPageToken"),
        )

    def to_dict(self) -> Dict:
        result = {}
        if self.functions is not None:
            result["functions"] = [
                {"database": f.get_database_name(), "object": f.get_object_name()}
                for f in self.functions
            ]
        else:
            result["functions"] = None
        result["nextPageToken"] = self.next_page_token
        return result


@dataclass
class GetResourceResponse(AuditRESTResponse):
    """Response for getting a resource."""
    FIELD_NAME = "name"
    FIELD_COMMENT = "comment"
    FIELD_URI = "uri"
    FIELD_SIZE = "size"
    FIELD_LAST_MODIFIED_TIME = "lastModifiedTime"
    FIELD_RESOURCE_TYPE = "resourceType"

    name: Optional[str] = json_field(FIELD_NAME, default=None)
    comment: Optional[str] = json_field(FIELD_COMMENT, default=None)
    uri: Optional[str] = json_field(FIELD_URI, default=None)
    size: int = json_field(FIELD_SIZE, default=0)
    last_modified_time: int = json_field(FIELD_LAST_MODIFIED_TIME, default=0)
    resource_type: Optional[str] = json_field(FIELD_RESOURCE_TYPE, default=None)

    def __init__(
        self,
        name: Optional[str] = None,
        comment: Optional[str] = None,
        uri: Optional[str] = None,
        size: int = 0,
        last_modified_time: int = 0,
        resource_type: Optional[str] = None,
        owner: Optional[str] = None,
        created_at: Optional[int] = None,
        created_by: Optional[str] = None,
        updated_at: Optional[int] = None,
        updated_by: Optional[str] = None,
    ):
        super().__init__(owner, created_at, created_by, updated_at, updated_by)
        self.name = name
        self.comment = comment
        self.uri = uri
        self.size = size
        self.last_modified_time = last_modified_time
        self.resource_type = resource_type

    @classmethod
    def from_dict(cls, data: Dict) -> "GetResourceResponse":
        from pypaimon.resource.resource_type import ResourceType
        from pypaimon.resource.resource_version import ResourceFileSpec

        ResourceFileSpec(data.get("uri"), data.get("size"), data.get("lastModifiedTime"))
        name = data.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Resource response requires a name")
        RESTUtil.validate_resource_name(name)
        ResourceType.from_value(data.get("resourceType")).validate_name(name)
        return cls(
            name=data.get("name"),
            comment=data.get("comment"),
            uri=data.get("uri"),
            size=data["size"],
            last_modified_time=data["lastModifiedTime"],
            resource_type=data.get("resourceType"),
            owner=data.get("owner"),
            created_at=data.get("createdAt"),
            created_by=data.get("createdBy"),
            updated_at=data.get("updatedAt"),
            updated_by=data.get("updatedBy"),
        )

    def to_dict(self) -> Dict:
        result = {
            "name": self.name,
            "comment": self.comment,
            "uri": self.uri,
            "size": self.size,
            "lastModifiedTime": self.last_modified_time,
            "resourceType": self.resource_type,
        }
        if self.owner is not None:
            result["owner"] = self.owner
        if self.created_at is not None:
            result["createdAt"] = self.created_at
        if self.created_by is not None:
            result["createdBy"] = self.created_by
        if self.updated_at is not None:
            result["updatedAt"] = self.updated_at
        if self.updated_by is not None:
            result["updatedBy"] = self.updated_by
        return result


@dataclass
class ListResourcesResponse(PagedResponse[str]):
    """Response for listing resources."""
    FIELD_RESOURCES = "resources"

    resources: Optional[List[str]] = json_field(FIELD_RESOURCES, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[str]]:
        return self.resources

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token

    @classmethod
    def from_dict(cls, data: Dict) -> "ListResourcesResponse":
        if not isinstance(data, dict):
            raise ValueError("ListResourcesResponse must be a JSON object")
        resources = data.get("resources")
        if resources is not None:
            if not isinstance(resources, list):
                raise ValueError("Resource list field 'resources' must be a list")
            for item in resources:
                if not isinstance(item, str) or not item.strip():
                    raise ValueError("Resource list elements must be non-empty strings")
                RESTUtil.validate_resource_name(item)
        return cls(
            resources=resources,
            next_page_token=data.get("nextPageToken"),
        )


@dataclass
class ListResourceDetailsResponse(PagedResponse['GetResourceResponse']):
    """Response for listing resource details."""
    FIELD_RESOURCES = "resources"

    resources: Optional[List[GetResourceResponse]] = json_field(
        FIELD_RESOURCES, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[GetResourceResponse]]:
        return self.resources

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token

    @classmethod
    def from_dict(cls, data: Dict) -> "ListResourceDetailsResponse":
        if not isinstance(data, dict):
            raise ValueError("ListResourceDetailsResponse must be a JSON object")
        resources = data.get("resources")
        if resources is not None:
            if not isinstance(resources, list):
                raise ValueError("Resource details field 'resources' must be a list")
            parsed = []
            for item in resources:
                if not isinstance(item, dict):
                    raise ValueError("Resource detail elements must be JSON objects")
                parsed.append(GetResourceResponse.from_dict(item))
            resources = parsed
        return cls(
            resources=resources,
            next_page_token=data.get("nextPageToken"),
        )

    def to_dict(self) -> Dict:
        result = {}
        if self.resources is not None:
            result["resources"] = [d.to_dict() for d in self.resources]
        else:
            result["resources"] = None
        result["nextPageToken"] = self.next_page_token
        return result


@dataclass
class ListResourcesGloballyResponse(PagedResponse[Identifier]):
    """Response for listing resources globally across databases."""
    FIELD_RESOURCES = "resources"

    resources: Optional[List[Identifier]] = json_field(FIELD_RESOURCES, default=None)
    next_page_token: Optional[str] = json_field(
        PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> Optional[List[Identifier]]:
        return self.resources

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token

    @classmethod
    def from_dict(cls, data: Dict) -> "ListResourcesGloballyResponse":
        if not isinstance(data, dict):
            raise ValueError("ListResourcesGloballyResponse must be a JSON object")
        resources = data.get("resources")
        if resources is not None:
            if not isinstance(resources, list):
                raise ValueError("Global resource list field 'resources' must be a list")
            identifiers = []
            for resource in resources:
                if isinstance(resource, str):
                    identifier = Identifier.from_string(resource)
                elif isinstance(resource, dict):
                    database = resource.get("database")
                    obj = resource.get("object")
                    if not isinstance(database, str) or not isinstance(obj, str):
                        raise ValueError("Global resource identifier requires non-empty database and object")
                    identifier = Identifier.create(database, obj)
                elif isinstance(resource, Identifier):
                    identifier = resource
                else:
                    raise ValueError("Global resource identifier must be a string or object")
                database = identifier.get_database_name()
                obj = identifier.get_object_name()
                if (not isinstance(database, str) or not database.strip()
                        or not isinstance(obj, str) or not obj.strip()):
                    raise ValueError("Global resource identifier requires non-empty database and object")
                RESTUtil.validate_resource_name(obj)
                identifiers.append(identifier)
            resources = identifiers
        return cls(
            resources=resources,
            next_page_token=data.get("nextPageToken"),
        )

    def to_dict(self) -> Dict:
        result = {}
        if self.resources is not None:
            result["resources"] = [
                {"database": f.get_database_name(), "object": f.get_object_name()}
                for f in self.resources
            ]
        else:
            result["resources"] = None
        result["nextPageToken"] = self.next_page_token
        return result


@dataclass
class GetResourceVersionResponse(GetResourceResponse):
    version: int = json_field("version", default=0)
    alias: Optional[str] = json_field("alias", default=None)

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValueError("GetResourceVersionResponse must be a JSON object")
        version = data.get("version")
        if isinstance(version, bool) or not isinstance(version, int) or not 0 <= version <= 2**31 - 1:
            raise ValueError("Resource version must be a non-negative 32-bit integer")
        file = GetResourceResponse.from_dict(data)
        alias = data.get("alias")
        if alias is not None:
            if not isinstance(alias, str):
                raise ValueError("Resource version alias must be a string or None")
            RESTUtil.validate_resource_version_alias(alias)
        return cls(**vars(file), version=version, alias=alias)

    def to_dict(self):
        result = super().to_dict()
        result.update({"version": self.version, "alias": self.alias})
        return result


@dataclass
class ListResourceVersionsResponse(PagedResponse[GetResourceVersionResponse]):
    versions: List[GetResourceVersionResponse] = json_field("versions")
    next_page_token: Optional[str] = json_field("nextPageToken", default=None)

    def data(self):
        return self.versions

    def get_next_page_token(self):
        return self.next_page_token

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValueError("ListResourceVersionsResponse must be a JSON object")
        raw_versions = data.get("versions")
        if raw_versions is None:
            versions = []
        elif isinstance(raw_versions, list):
            versions = []
            for item in raw_versions:
                if not isinstance(item, dict):
                    raise ValueError("Resource version list elements must be JSON objects")
                versions.append(GetResourceVersionResponse.from_dict(item))
        else:
            raise ValueError("Resource versions response field 'versions' must be a list")
        return cls(versions, data.get("nextPageToken"))

    def to_dict(self):
        return {"versions": [v.to_dict() for v in self.versions],
                "nextPageToken": self.next_page_token}


@dataclass
class SemanticViewDefinition:
    format: str
    content: str

    def __post_init__(self):
        if not isinstance(self.format, str) or is_blank(self.format):
            raise ValueError("Semantic view format must not be blank")
        if not isinstance(self.content, str) or is_blank(self.content):
            raise ValueError("Semantic view content must not be blank")
        if len(self.content.encode('utf-8')) > 1024 * 1024:
            raise ValueError("Semantic view content must not exceed 1 MiB in UTF-8")


@dataclass
class GetSemanticViewResponse(RESTResponse):
    name: str
    definition: SemanticViewDefinition

    def __post_init__(self):
        if not isinstance(self.name, str) or is_blank(self.name):
            raise ValueError("Semantic view name must not be blank")
        if self.definition is None:
            raise ValueError("Semantic view definition must not be null")


@dataclass
class ListSemanticViewsResponse(PagedResponse[str]):
    semantic_views: Optional[List[str]] = json_field("semanticViews", default=None)
    next_page_token: Optional[str] = json_field(PagedResponse.FIELD_NEXT_PAGE_TOKEN, default=None)

    def data(self) -> List[str]:
        return self.semantic_views or []

    def get_next_page_token(self) -> Optional[str]:
        return self.next_page_token


@dataclass
class AuthTableQueryRequest(RESTRequest):
    select: Optional[List[str]] = json_field("select", default=None)


@dataclass
class AuthTableQueryResponse(RESTResponse):
    filter: Optional[List[str]] = json_field("filter", default=None)
    column_masking: Optional[Dict[str, str]] = json_field("columnMasking", default=None)


class ListPermissionsResponse(PagedResponse[PermissionAssignment]):

    FIELD_PERMISSIONS = "permissions"

    def __init__(self, permissions: Optional[List[PermissionAssignment]],
                 next_page_token: Optional[str] = None):
        self._permissions = permissions
        self._next_page_token = next_page_token

    def get_permissions(self) -> Optional[List[PermissionAssignment]]:
        return self._permissions

    def data(self) -> Optional[List[PermissionAssignment]]:
        return self._permissions

    def get_next_page_token(self) -> Optional[str]:
        return self._next_page_token

    def to_dict(self) -> dict:
        result = {self.FIELD_PERMISSIONS: None if self._permissions is None else [
            None if permission is None else permission.to_dict()
            for permission in self._permissions]}
        if self._next_page_token is not None:
            result[PagedResponse.FIELD_NEXT_PAGE_TOKEN] = self._next_page_token
        return result

    @classmethod
    def from_dict(cls, data: dict) -> "ListPermissionsResponse":
        permissions = data.get(cls.FIELD_PERMISSIONS)
        return cls(
            None if permissions is None else [
                None if permission is None else PermissionAssignment.from_dict(permission)
                for permission in permissions],
            data.get(PagedResponse.FIELD_NEXT_PAGE_TOKEN))


class ListPoliciesResponse(PagedResponse[DataPolicy]):
    FIELD_POLICIES = "policies"

    def __init__(self, policies: Optional[List[DataPolicy]], next_page_token: Optional[str] = None):
        self._policies = policies
        self._next_page_token = next_page_token

    def get_policies(self) -> Optional[List[DataPolicy]]:
        return self._policies

    def data(self) -> Optional[List[DataPolicy]]:
        return self._policies

    def get_next_page_token(self) -> Optional[str]:
        return self._next_page_token

    def to_dict(self) -> dict:
        result = {self.FIELD_POLICIES: None if self._policies is None else [
            None if policy is None else policy.to_dict() for policy in self._policies]}
        if self._next_page_token is not None:
            result[PagedResponse.FIELD_NEXT_PAGE_TOKEN] = self._next_page_token
        return result

    @classmethod
    def from_dict(cls, data: dict) -> "ListPoliciesResponse":
        policies = data.get(cls.FIELD_POLICIES)
        return cls(
            None if policies is None else [
                None if policy is None else DataPolicy.from_dict(policy) for policy in policies],
            data.get(PagedResponse.FIELD_NEXT_PAGE_TOKEN))
