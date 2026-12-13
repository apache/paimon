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

from dataclasses import dataclass
from typing import Optional

from pypaimon.common.identifier import Identifier
from pypaimon.resource.resource import Resource


@dataclass(frozen=True)
class ResourceFileSpec:
    """Current file metadata; -1 denotes an unknown size or modification time."""
    uri: str
    size: int
    last_modified_time: int

    def __post_init__(self):
        if not isinstance(self.uri, str) or not self.uri.strip():
            raise ValueError("Resource URI must not be empty")
        for value in (self.size, self.last_modified_time):
            if isinstance(value, bool) or not isinstance(value, int) or not -1 <= value <= 2**63 - 1:
                raise ValueError("Resource size and time must be 64-bit integers, non-negative or -1 (unknown)")

    def to_dict(self):
        return {"uri": self.uri, "size": self.size,
                "lastModifiedTime": self.last_modified_time}

    @classmethod
    def from_dict(cls, data) -> "ResourceFileSpec":
        if not isinstance(data, dict):
            raise ValueError("Resource file metadata must be a JSON object")
        return cls(data.get("uri"), data.get("size"), data.get("lastModifiedTime"))


class ResourceVersion(Resource):
    """A version with a current file.

    Version numbers are actual server-assigned non-negative integers, including zero.
    New versions are created using ResourceFileSpec and a separate alias.
    """

    def __init__(self, identifier: Identifier, version: int, alias: Optional[str], resource: Resource):
        if isinstance(version, bool) or not isinstance(version, int) or not 0 <= version <= 2**31 - 1:
            raise ValueError("Resource version must be a non-negative 32-bit integer")
        if resource is None:
            raise ValueError("Resource version requires an uploaded file")
        if (identifier.get_full_name() != resource.full_name()
                or identifier.get_object_name() != resource.name()):
            raise ValueError("Resource version file must belong to the same resource")
        self._identifier = identifier
        self._version = version
        self._alias = alias
        self._resource = resource

    def identifier(self):
        return self._identifier

    def version(self):
        return self._version

    def alias(self):
        return self._alias

    def name(self):
        return self._identifier.get_object_name()

    def full_name(self):
        return self._identifier.get_full_name()

    def comment(self):
        return self._resource.comment()

    def resource_type(self):
        return self._resource.resource_type()

    def uri(self):
        return self._resource.uri()

    def size(self):
        return self._resource.size()

    def last_modified_time(self):
        return self._resource.last_modified_time()

    def to_bytes(self):
        return self._resource.to_bytes()

    def new_input_stream(self):
        return self._resource.new_input_stream()

    def to_dict(self):
        """Export public metadata without the FileIO or its credentials."""
        return {"name": self.name(), "comment": self.comment(), "uri": self.uri(),
                "size": self.size(), "lastModifiedTime": self.last_modified_time(),
                "resourceType": self.resource_type().get_value(),
                "version": self.version(), "alias": self.alias()}
