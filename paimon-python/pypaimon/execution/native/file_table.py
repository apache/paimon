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

from pypaimon.common.options.core_options import CoreOptions


def native_enabled(table, *, write=False):
    # A staged file must be published by the matching committer. Likewise a
    # native reader needs the actual splits returned by the Rust planner.
    options = CoreOptions.from_dict(table.options())
    if write:
        if not (options.native_write_enabled() and options.native_commit_enabled()):
            return False
    elif not (options.native_plan_enabled() and options.native_read_enabled()):
        return False

    from pypaimon.execution.native.runtime import native_runtime_available
    if not native_runtime_available():
        return False
    from pypaimon.execution.native.table import (
        _catalog_metastore, _resolved_rest_table_response, _resolved_schema_file_io_options,
    )
    if table.catalog_environment.catalog_loader is None:
        return _resolved_schema_file_io_options(table) is not None
    context = table.catalog_environment.catalog_context()
    if context is None or not context.native_catalog_enabled():
        return False
    from pypaimon.catalog.native_catalog import native_file_io_supported
    from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO
    io = table.file_io
    if _catalog_metastore(table.catalog_environment.catalog_loader) == 'filesystem':
        return native_file_io_supported(io)
    delegate = io._delegate if type(io) is CachingFileIO else io
    return (_resolved_rest_table_response(table) is not None
            and (native_file_io_supported(io) or type(delegate) in (RESTTokenFileIO, FuseLocalFileIO)))
