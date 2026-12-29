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

"""Bind a Python table view to its Rust handle in the current process."""

from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.common.native_support import python_file_io, unsupported_native
from pypaimon.execution.native.catalog.rust_catalog import (
    RustCatalogLoader, _options_to_native, native_file_io_supported, native_filesystem_path, schema_json,
)
from pypaimon.execution.native.file_io import RustFileIO
from pypaimon.table.table_factory import is_rust_table


def _catalog_metastore(loader):
    return loader.metastore if type(loader) is RustCatalogLoader else None


def validate_native_blob_view(table, read_names):
    """Only check whether Rust can reproduce the caller's Python catalog context."""
    if (table.options.blob_view_fields().isdisjoint(read_names)
            or not table.options.blob_view_resolve_enabled()):
        return
    env = table.catalog_environment
    if env.catalog_loader is None and env.catalog_context() is None:
        return
    kind = _catalog_metastore(env.catalog_loader)
    if kind != 'rest' and not (kind == 'filesystem' and native_file_io_supported(table.file_io)):
        unsupported_native("BLOB view resolution with this catalog or FileIO")


def _resolved_schema_json(table):
    return schema_json(table.table_schema)


def _native_table(table):
    if not is_rust_table(table):
        raise TypeError("Native execution requires a RustTable")
    env = table.catalog_environment
    if type(env) is not CatalogEnvironment or 'table_query_auth' in vars(env):
        unsupported_native('custom Python catalog environment')
    loader = env.catalog_loader
    if loader is not None and type(loader) is not RustCatalogLoader:
        unsupported_native('this catalog or FileIO')

    source, properties, storage = table.identifier, None, ()
    if type(table.file_io) is not RustFileIO:
        source, properties, storage = python_file_io(table.file_io).resolve(table)
    elif loader is None and table._native is None:
        properties = table.file_io.properties.to_map()
    schema, branch = table.table_schema, table.current_branch()

    def load():
        catalog = loader.native_catalog() if loader else None
        if table._native is not None:
            changed = table._native_schema != (schema, schema.options)
            return table._native._with_catalog(
                catalog, branch=branch, schema_json=_resolved_schema_json(table) if changed else None)
        encoded = _resolved_schema_json(table)
        if catalog is not None:
            path = native_filesystem_path(table.table_path) if loader.metastore == 'filesystem' else table.table_path
            return catalog.table_from_resolved_schema(
                (source.get_database_name(), source.get_object_name()), path, encoded, branch=branch)
        from pypaimon_rust.datafusion import Table
        # Paths without a catalog identity may contain a literal "$branch_".
        identity = env.identifier
        return Table.from_resolved_schema(
            table.table_path, encoded, branch=branch, database=identity and identity.get_database_name(),
            table=identity and identity.get_table_name(), options=_options_to_native(properties))

    options = loader.context().options.to_map() if loader else properties
    key = (table._native, loader, table.file_io, table.table_path, table.identifier, source, env.uuid, schema, storage)
    native = load() if storage is None else table._native_handle.get_or_create(
        key, load, options=(schema.options, options) if options is not None else (schema.options,))
    if branch != 'main' and native.branch() != branch:
        raise RuntimeError("Native table did not resolve the requested branch")
    return native
