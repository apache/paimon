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

"""Use the Rust table directly and resolve manually supplied views when needed."""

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

    native, branch = table._native, table.current_branch()
    source = table.identifier
    python_io = type(table.file_io) is not RustFileIO
    if python_io:
        binding = python_file_io(table.file_io)
        if loader is None:
            return binding.standalone_table(table, _standalone_table)
        source = binding.fuse_identifier(table, rest=loader.metastore == 'rest') or source

    if native is not None:
        changed = table._native_schema != (table.table_schema, table.table_schema.options)
        if not python_io and not changed and native.branch() == branch:
            return native
        catalog = loader.native_catalog() if python_io else None
        encoded = _resolved_schema_json(table) if changed else None
        native = native._with_catalog(catalog, branch=branch, schema_json=encoded)
    elif loader is None:
        return _standalone_table(table, table.file_io.properties.to_map())
    else:
        path = native_filesystem_path(table.table_path) if loader.metastore == 'filesystem' else table.table_path
        native = loader.native_catalog().table_from_resolved_schema(
            (source.get_database_name(), source.get_object_name()), path, _resolved_schema_json(table), branch=branch)
    if branch != 'main' and native.branch() != branch:
        raise RuntimeError("Native table did not resolve the requested branch")
    return native


def _standalone_table(table, properties):
    from pypaimon_rust.datafusion import Table
    # Paths without a catalog identity may contain a literal "$branch_".
    identity = table.catalog_environment.identifier
    return Table.from_resolved_schema(
        table.table_path, _resolved_schema_json(table), branch=table.current_branch(),
        database=identity and identity.get_database_name(), table=identity and identity.get_table_name(),
        options=_options_to_native(properties))
