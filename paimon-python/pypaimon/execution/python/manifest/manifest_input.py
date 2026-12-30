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


"""Read fully materialized manifest files and lists for a Python scan."""

import os

from pypaimon.execution.python.filesystem.caching_file_io import (
    CachingInputStream, LocalMemoryCacheManager, _open_input_stream_with_known_size)

_MAX_BYTES = 2 * 1024 * 1024


class PinnedManifestCache(LocalMemoryCacheManager):
    """Keep complete immutable bytes for one pinned view, never decoded rows."""

    def __init__(self, file_io):
        super().__init__(_MAX_BYTES)
        self.file_io = file_io
        self.pid = os.getpid()

    def __reduce__(self):
        # Rebuild empty in workers instead of registering a cross-view cache.
        return type(self), (self.file_io,)


def read_manifest_bytes(table, file_io, path, file_size, kind):
    """Only reuse complete inputs. Partial sidecar reads bypass this helper."""
    cache = getattr(table, '_pinned_manifest_cache', None)
    if (cache is not None and cache.file_io is file_io and cache.pid == os.getpid()
            and not table.options.query_auth_enabled and file_size is not None and 0 < file_size <= _MAX_BYTES):
        data = cache.get_block(path, 0)
        if data is not None and len(data) == file_size:
            return data
    else:
        cache = None

    with _open_input_stream_with_known_size(file_io, path, file_size) as stream:
        data = stream.read()
        if (isinstance(stream, CachingInputStream) and file_size is not None
                and file_size > 0 and len(data) != file_size):
            raise EOFError('Truncated {} {}'.format(kind, path))
    if cache is not None and len(data) == file_size:
        cache.put_block(path, 0, data)
    return data
