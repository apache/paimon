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

from urllib.request import url2pathname

from pypaimon.common.identifier import Identifier
from pypaimon.filesystem.resolving_file_io import ResolvingFileIO
from pypaimon.resource.resource_type import ResourceType


class _ResourceFileIO(ResolvingFileIO):
    """Use a Resource URI to select read backends before local path normalization."""

    def __init__(self, uri, options):
        super().__init__(options)
        self._resource_uri = uri

    def new_input_stream(self, path):
        return self._get_fileio(self._resource_uri).new_input_stream(path)

    def get_file_status(self, path):
        return self._get_fileio(self._resource_uri).get_file_status(path)

    def get_file_size(self, path):
        return self._get_fileio(self._resource_uri).get_file_size(path)


class Resource:
    """A resource provides basic abstraction for external resources managed by
    Paimon, such as files, archives, JARs, and Python scripts.

    Mirrors Java ``org.apache.paimon.resource.Resource``.

    Replacing a file at the same URI does not invalidate content caches. Subsequent
    jobs must use a new or cleared content cache. Querying metadata again, or
    restarting a process while reusing its disk cache, does not refresh cached bytes.
    """

    def name(self) -> str:
        """A name to identify this resource."""
        raise NotImplementedError

    def full_name(self) -> str:
        """Full name of the resource, default is database.resourceName."""
        raise NotImplementedError

    def comment(self) -> Optional[str]:
        """Optional comment describing this resource."""
        raise NotImplementedError

    def uri(self) -> str:
        """The URI pointing to the location of this resource."""
        raise NotImplementedError

    def size(self) -> int:
        """The size of this resource in bytes."""
        raise NotImplementedError

    def last_modified_time(self) -> int:
        """The last modified time of this resource in milliseconds since epoch."""
        raise NotImplementedError

    def resource_type(self) -> ResourceType:
        """The type of this resource."""
        raise NotImplementedError

    def to_bytes(self) -> bytes:
        """Returns the contents of this resource as bytes."""
        raise NotImplementedError

    def new_input_stream(self):
        """Opens a new input stream for this resource."""
        raise NotImplementedError

    @staticmethod
    def to_resource(
            resource_type: ResourceType,
            identifier: Identifier,
            comment: Optional[str],
            uri: str,
            size: int,
            last_modified_time: int,
            file_io=None,
    ) -> "Resource":
        """Creates a ``Resource`` instance based on the given ``ResourceType``."""
        return ResourceImpl(resource_type, identifier, comment, uri, size, last_modified_time, file_io)


class ResourceImpl(Resource):
    """Default implementation of ``Resource`` for all resource types."""

    def __init__(
            self,
            resource_type: ResourceType,
            identifier: Identifier,
            comment: Optional[str],
            uri: str,
            size: int,
            last_modified_time: int,
            file_io=None,
    ):
        if not isinstance(resource_type, ResourceType):
            raise ValueError("Unknown resource type: {}".format(resource_type))
        if identifier is None:
            raise ValueError("Resource identifier must not be None")
        resource_type.validate_name(identifier.get_object_name())
        self._resource_type = resource_type
        self._identifier = identifier
        self._comment = comment
        self._uri = uri
        self._size = size
        self._last_modified_time = last_modified_time
        self._file_io = file_io

    def name(self) -> str:
        return self._identifier.get_object_name()

    def full_name(self) -> str:
        return self._identifier.get_full_name()

    def identifier(self) -> Identifier:
        return self._identifier

    def comment(self) -> Optional[str]:
        return self._comment

    def uri(self) -> str:
        return self._uri

    def size(self) -> int:
        return self._size

    def last_modified_time(self) -> int:
        return self._last_modified_time

    def resource_type(self) -> ResourceType:
        return self._resource_type

    def to_bytes(self) -> bytes:
        with self.new_input_stream() as stream:
            return stream.read()

    def new_input_stream(self):
        if self._file_io is None:
            raise RuntimeError("FileIO is not available for resource: {}".format(self.full_name()))
        # Resource metadata contains URIs; shared Table FileIO also accepts literal paths.
        from urllib.parse import unquote, urlparse
        parsed = urlparse(self._uri)
        path = self._uri
        if parsed.scheme == 'file':
            path = unquote(parsed.path)
            authority = parsed.netloc
            if len(authority) == 2 and 'a' <= authority[0].lower() <= 'z' and authority[1] == ':':
                path = authority + path
            elif authority and authority.lower() != 'localhost':
                raise ValueError('Unsupported authority in resource file URI: {}'.format(authority))
            else:
                path = url2pathname(parsed.path)
        return self._file_io.new_input_stream(path)

    def __eq__(self, other):
        if type(self) is not type(other):
            return False
        return (self._resource_type == other._resource_type
                and self._size == other._size
                and self._last_modified_time == other._last_modified_time
                and self._identifier == other._identifier
                and self._comment == other._comment
                and self._uri == other._uri)

    def __hash__(self):
        return hash((type(self), self._resource_type, self._identifier, self._comment, self._uri,
                     self._size, self._last_modified_time))
