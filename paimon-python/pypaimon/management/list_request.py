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
from copy import copy
from typing import Optional, TypeVar

from pypaimon.common.java_string import is_blank
from pypaimon.management.permission_assignment import PermissionAssignment


_Request = TypeVar('_Request', bound='_ListRequest')


class _ListRequest:
    """Shared principal filter and pagination for permission and policy listings."""

    MAX_PAGE_SIZE = 1000

    def __init__(self, principal: Optional[str], page_token: Optional[str], max_results: Optional[int]):
        self._principal = None if is_blank(principal) else PermissionAssignment.validate_principal(principal)
        if max_results is not None:
            if isinstance(max_results, bool) or not isinstance(max_results, int):
                raise ValueError("maxResults must be an integer.")
            max_results = int(max_results)
            if max_results <= 0:
                raise ValueError("maxResults must be greater than 0.")
            if max_results > self.MAX_PAGE_SIZE:
                raise ValueError("maxResults must be at most {}.".format(self.MAX_PAGE_SIZE))
        self._page_token = page_token
        self._max_results = max_results

    def get_principal(self) -> Optional[str]:
        return self._principal

    def get_page_token(self) -> Optional[str]:
        return self._page_token

    def get_max_results(self) -> Optional[int]:
        return self._max_results

    def with_page_token(self: _Request, new_page_token: Optional[str]) -> _Request:
        request = copy(self)
        request._page_token = new_page_token
        return request
