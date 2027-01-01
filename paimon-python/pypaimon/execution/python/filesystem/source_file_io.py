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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from urllib.parse import unquote, urlparse

from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO


class SourceFileIO:
    """Resolve external source URIs without using target warehouse options."""

    def __init__(self, options):
        self._resolver = ResolvingFileIO(options)
        self._cache = None

    def _resolve(self, path):
        file_io = self._resolver._get_fileio(path)
        native_path = file_io.to_filesystem_path(path)
        if urlparse(path).scheme.lower() != "file":
            native_path = unquote(native_path)
        return file_io, native_path

    def get_file_status(self, path):
        file_io, native_path = self._resolve(path)
        return file_io.get_file_status(native_path)

    def list_status(self, path):
        file_io, native_path = self._resolve(path)
        return file_io.list_status(native_path)

    def new_input_stream(self, path):
        file_io, native_path = self._resolve(path)
        return file_io.new_input_stream(native_path)

    def to_filesystem_path(self, path):
        return self._resolve(path)[1]

    def new_cached_input_stream(self, path, file_size, capacity, block_size):
        from pypaimon.execution.python.filesystem.caching_file_io import CachingInputStream, LocalMemoryCacheManager
        if self._cache is None:
            self._cache = LocalMemoryCacheManager(capacity, block_size)
        return CachingInputStream(self, path, self._cache, file_size=file_size)

    def close(self):
        self._cache = None
        self._resolver.close()
