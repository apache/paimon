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
from typing import Optional

from pypaimon.common.java_string import is_blank
from pypaimon.management.list_request import _ListRequest
from pypaimon.management.permission_access import PermissionAccess
from pypaimon.management.permission_resource import PermissionResource
from pypaimon.management.resource_type import ResourceType


class ListPermissionsRequest(_ListRequest):

    def __init__(self,
                 resource_type: ResourceType,
                 database: Optional[str] = None,
                 table: Optional[str] = None,
                 function: Optional[str] = None,
                 view: Optional[str] = None,
                 principal: Optional[str] = None,
                 access: Optional[str] = None,
                 page_token: Optional[str] = None,
                 max_results: Optional[int] = None):
        self._resource = _exact_resource(resource_type, database, table, function, view)
        super().__init__(principal, page_token, max_results)
        self._access = (None if is_blank(access)
                        else PermissionAccess.canonicalize_for(self._resource, access))

    def get_resource_type(self) -> ResourceType:
        return self._resource.get_type()

    def get_database(self) -> Optional[str]:
        return self._resource.get_database()

    def get_table(self) -> Optional[str]:
        return self._resource.get_table()

    def get_function(self) -> Optional[str]:
        return self._resource.get_function()

    def get_view(self) -> Optional[str]:
        return self._resource.get_view()

    def get_access(self) -> Optional[str]:
        return self._access

    def resource(self) -> PermissionResource:
        return self._resource

    def _resolve_target(self):
        # Subclasses can build the effective resource from the original getters.
        resource = self.resource()
        access = self.get_access()
        return resource, None if access is None else PermissionAccess.canonicalize_for(resource, access)


def _exact_resource(resource_type, database, table, function, view) -> PermissionResource:
    if resource_type is None:
        raise ValueError("resourceType cannot be null")
    try:
        return PermissionResource(resource_type, database, table, function, view)
    except ValueError as e:
        raise ValueError(
            "Permission listing requires an exact target resource: {}".format(e)) from e
