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
from typing import Any, Dict, Optional

from pypaimon.common.java_instant import parse_instant
from pypaimon.common.java_string import is_blank, java_length
from pypaimon.management.permission_access import PermissionAccess
from pypaimon.management.permission_columns import PermissionColumns
from pypaimon.management.permission_resource import PermissionResource
from pypaimon.management.resource_type import ResourceType


class PermissionAssignment:
    MAX_PRINCIPAL_LENGTH = 128

    def __init__(self,
                 resource: PermissionResource,
                 access: str,
                 principal: str,
                 columns: Optional[PermissionColumns] = None,
                 expire_time: Optional[str] = None):
        if resource is None:
            raise ValueError("resource cannot be null")
        self._resource = resource
        self._access = PermissionAccess.canonicalize_for(resource, access)
        self._principal = PermissionAssignment.validate_principal(principal)
        if resource.get_type() == ResourceType.COLUMN:
            if columns is None:
                raise ValueError("columns is required for COLUMN resource.")
        elif columns is not None:
            raise ValueError("columns is only valid for COLUMN resource.")
        if expire_time is not None:
            instant = parse_instant(expire_time)
            if instant is None:
                raise ValueError("expireTime must be an ISO-8601 UTC instant.")
            if instant[1] % 1_000_000 != 0:
                raise ValueError("expireTime must have at most millisecond precision.")
        self._columns = columns
        self._expire_time = expire_time

    @classmethod
    def _from_response_fields(cls, resource, access, principal, columns, expire_time):
        """Preserve listed grants, including expiry precision beyond new-grant limits."""
        if expire_time is not None and not isinstance(expire_time, str):
            raise TypeError("expireTime must be a string, got {!r}.".format(expire_time))
        assignment = cls.__new__(cls)
        assignment._resource = resource
        assignment._access = access
        assignment._principal = principal
        assignment._columns = columns
        assignment._expire_time = expire_time
        return assignment

    @staticmethod
    def validate_principal(principal: str) -> str:
        if is_blank(principal):
            raise ValueError("principal cannot be empty.")
        if java_length(principal) > PermissionAssignment.MAX_PRINCIPAL_LENGTH:
            raise ValueError("principal must contain at most {} characters.".format(
                PermissionAssignment.MAX_PRINCIPAL_LENGTH))
        return principal

    def get_resource(self) -> PermissionResource:
        return self._resource

    def get_access(self) -> str:
        return self._access

    def get_principal(self) -> str:
        return self._principal

    def get_columns(self) -> Optional[PermissionColumns]:
        return self._columns

    def get_expire_time(self) -> Optional[str]:
        return self._expire_time

    def to_dict(self) -> Dict[str, Any]:
        from pypaimon.execution.python.rest.management import permission_assignment_to_dict
        return permission_assignment_to_dict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PermissionAssignment":
        from pypaimon.execution.python.rest.management import permission_assignment_from_dict
        return permission_assignment_from_dict(cls, data)
