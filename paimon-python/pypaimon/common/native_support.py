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


def unsupported_native(operation):
    """Explain how to select Python without changing the current table's backend."""
    raise NotImplementedError(
        "Unsupported Rust operation ({}). Set native.enabled=false when creating the catalog "
        "or opening the table with Table.from_path().".format(operation))


def require_native(result, operation):
    """Only None denotes an unsupported capability. Empty results are valid."""
    if result is None:
        unsupported_native(operation)
    return result


def is_native_catalog_error(error, code, *resources):
    """Match a specific SDK failure without importing Rust on the Python path."""
    import sys
    runtime = sys.modules.get('pypaimon_rust')
    return (runtime is not None and isinstance(error, runtime.CatalogError)
            and error.code == code and error.resource_type in resources)


def propagate_fork_safety_error(error):
    """Recognize an already-loaded SDK error without loading another backend."""
    import sys
    runtime = sys.modules.get('pypaimon_rust')
    error_type = getattr(runtime, 'ForkSafetyError', None)
    if error_type is None:
        return
    current, seen = error, set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, error_type):
            raise current
        current = current.__cause__ or current.__context__


# Older callers can pass an explicit Python FileIO to a native table. Inspect
# these inputs only at that boundary. Custom subclasses cannot be reconstructed
# from storage properties without losing their overrides.
def is_local_file_io(file_io):
    from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
    return type(file_io) is LocalFileIO


def supports_schema_file_io(file_io):
    from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO
    from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO
    return is_local_file_io(file_io) or type(file_io) in (PyArrowFileIO, ResolvingFileIO)


def uncached_file_io(file_io):
    from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
    return file_io._delegate if type(file_io) is CachingFileIO else file_io


def fuse_file_io(file_io):
    from pypaimon.execution.python.filesystem.local_file_io import FuseLocalFileIO
    file_io = uncached_file_io(file_io)
    if isinstance(file_io, FuseLocalFileIO):
        if type(file_io) is not FuseLocalFileIO:
            raise RuntimeError('Native reads cannot reconstruct custom FUSE FileIO')
        return file_io


def supports_catalog_file_io(file_io, *, rest):
    from pypaimon.execution.python.filesystem.local_file_io import FuseLocalFileIO
    from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
    return (supports_schema_file_io(file_io) or type(file_io) is OssFileIO
            or (rest and type(file_io) is FuseLocalFileIO))
