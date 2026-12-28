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


"""Construction of Paimon tables from catalog metadata or a filesystem path."""

import sys
from typing import Optional, TYPE_CHECKING

from pypaimon.table.table import Table

if TYPE_CHECKING:
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.common.file_io import FileIO
    from pypaimon.common.identifier import Identifier
    from pypaimon.schema.table_schema import TableSchema


def from_path(table_path: str, file_io_options: Optional[dict] = None) -> Table:
    from pypaimon.common.options import Options
    from pypaimon.common.options.config import CatalogOptions

    options = Options(file_io_options or {})
    if options.get(CatalogOptions.NATIVE_ENABLED):
        from pypaimon.common.native_support import unsupported_native
        from pypaimon.execution.native.catalog.rust_catalog import native_filesystem_supported
        from pypaimon.execution.native.runtime import native_runtime_available
        from pypaimon.execution.native.rust_table import RustTable
        if not native_filesystem_supported(str(table_path)):
            unsupported_native('filesystem scheme for table path')
        if not native_runtime_available():
            unsupported_native('pypaimon-rust is unavailable')
        return RustTable.from_path(table_path, file_io_options)
    from pypaimon.execution.python.file_store_table import FileStoreTable
    return FileStoreTable.from_path(table_path, file_io_options)


def create_table(file_io: "FileIO", identifier: "Identifier", table_path: str,
                 schema: "TableSchema", catalog_environment: "CatalogEnvironment") -> Table:
    from pypaimon.execution.python.file_store_table import FileStoreTable
    return FileStoreTable(file_io, identifier, table_path, schema, catalog_environment)


def _rust_table_class():
    # Any existing RustTable has already loaded its module. Python tables need not load it.
    module = sys.modules.get('pypaimon.execution.native.rust_table')
    return getattr(module, 'RustTable', None)


def is_rust_table(table: Table) -> bool:
    """Only a built-in RustTable owns a native execution context."""
    return type(table) is _rust_table_class()


def as_rust_table(source):
    """Keep subclass overrides when calling a table's own storage methods."""
    cls = _rust_table_class()
    return source if cls is not None and isinstance(source, cls) else None
