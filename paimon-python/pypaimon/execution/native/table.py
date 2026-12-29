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

"""Bind a RustTable view to its catalog or filesystem in the current process."""

import json
from typing import Optional

from pypaimon.execution.native.catalog.rust_catalog import (
    _option_value_to_string, _options_to_native, native_filesystem_path,
)
from pypaimon.execution.native.file_io import RustFileIO
from pypaimon.common.native_support import python_file_io, unsupported_native
from pypaimon.common.options.options_utils import OptionsUtils


def validate_native_blob_view(table, read_names):
    """A BLOB view needs a catalog that Rust can reconstruct on the worker."""
    if (not (table.options.blob_view_fields() & set(read_names))
            or not table.options.blob_view_resolve_enabled()):
        return

    environment = getattr(table, 'catalog_environment', None)
    loader = getattr(environment, 'catalog_loader', None)
    if loader is None:
        # With no catalog context, both readers retain the view struct.
        context = getattr(environment, 'catalog_context', None)
        if callable(context) and context() is not None:
            unsupported_native("BLOB view resolution without a catalog loader")
        return
    metastore = _catalog_metastore(loader)
    if metastore == 'rest':
        return
    if metastore == 'filesystem':
        from pypaimon.execution.native.catalog.rust_catalog import native_file_io_supported
        if native_file_io_supported(table.file_io):
            return
    unsupported_native("BLOB view resolution with this catalog or FileIO")


def _catalog_metastore(loader) -> Optional[str]:
    """Return the Rust catalog kind for an exact built-in loader."""
    from pypaimon.execution.native.catalog.rust_catalog import RustCatalogLoader
    if type(loader) is RustCatalogLoader:
        return loader.metastore
    return None


def _native_option_changes(overrides):
    changes = {k: None if v is None else _option_value_to_string(v, k) for k, v in overrides.items()}
    if changes.get('query-auth.enabled') is not None:
        from pypaimon.schema.schema_manager import _option_bool
        changes['query-auth.enabled'] = _option_value_to_string(_option_bool(overrides['query-auth.enabled']))
    return changes


def copy_native_table(table, overrides, applied, *, resolve):
    """Apply overrides in Rust without reopening storage for a schema-only copy."""
    from pypaimon_rust import TableSchema as NativeSchema, TableType
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.time_travel_util import SCAN_KEYS

    if (table._native is None and table.table_type in (TableType.TABLE, TableType.MATERIALIZED_TABLE)
            and (not resolve or ('branch' not in overrides and
                                 (table.table_schema.options.keys() | overrides.keys()).isdisjoint(SCAN_KEYS)))):
        schema = NativeSchema.copy_with_options(_resolved_schema_json(table), _native_option_changes(overrides))
        return TableSchema.from_json(schema.to_json()), None
    base = _native_table(table)
    changes = _native_option_changes(applied if table._native is None else overrides)
    native = base.copy(changes) if resolve else base.copy_without_time_travel(changes)
    return TableSchema.from_json(native.schema_json()), native


def _resolved_schema_json(table) -> str:
    """Preserve all effective table options as strings for Rust."""
    from pypaimon.common.json_util import JSON
    options = _options_to_native(table.table_schema.options)
    if 'query-auth.enabled' in options:
        # Preserve Python's effective policy. Forwarding an enabled spelling
        # such as "on" unchanged would disable authorization in Rust.
        options['query-auth.enabled'] = _option_value_to_string(OptionsUtils.convert_to_boolean(
            table.table_schema.options['query-auth.enabled']))
    schema = JSON.to_dict(table.table_schema)
    schema['options'] = options
    return json.dumps(schema, ensure_ascii=False)


def _native_table(table):
    """Reads, writes and metadata operations use the same Rust table."""
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.table.table_factory import is_rust_table

    if not is_rust_table(table):
        raise TypeError("Native execution requires a RustTable")
    environment = table.catalog_environment
    if type(environment) is not CatalogEnvironment or 'table_query_auth' in vars(environment):
        unsupported_native('custom Python catalog environment')
    loader = environment.catalog_loader
    if loader is not None and _catalog_metastore(loader) is None:
        unsupported_native('this catalog or FileIO')

    identifier, properties, storage = table.identifier, None, ()
    if type(table.file_io) is not RustFileIO:
        identifier, properties, storage = python_file_io(table.file_io).resolve(table)
    elif loader is None and table._native is None:
        properties = table.file_io.properties.to_map()

    def load():
        return _bind_table(table, identifier, properties)

    if storage is None:
        native = load()
    else:
        schema = table.table_schema
        key = (table._native, loader, table.file_io, table.table_path, table.identifier, identifier,
               environment.uuid, schema, storage)
        options = loader.context().options.to_map() if loader is not None else properties
        native = table._native_handle.get_or_create(
            key, load, options=(schema.options, options) if options is not None else (schema.options,))
    if table.current_branch() != 'main' and native.branch() != table.current_branch():
        raise RuntimeError("Native table did not resolve the requested branch")
    return native


def _bind_table(table, identifier, properties):
    loader = table.catalog_environment.catalog_loader
    catalog = loader.native_catalog() if loader is not None else None
    base = table._native
    if base is not None:
        if catalog is not None:
            base = base._with_catalog(catalog)
    elif loader is not None and loader.metastore in ('rest', 'hive'):
        base = catalog.get_table((identifier.get_database_name(), identifier.get_object_name()))
        if base.location() != table.table_path:
            raise RuntimeError('Native catalog resolved a different table location')
    else:
        return _load_filesystem_table(table, catalog, properties)

    branch = table.current_branch()
    schema = table.table_schema
    if base.branch() != branch:
        base = base.copy({'branch': branch})
    elif table._native_schema == (schema, schema.options):
        auth = schema.options.get('query-auth.enabled', 'false')
        if auth in ('true', 'false'):
            return base
        return base.copy_without_time_travel({'query-auth.enabled': _option_value_to_string(
            OptionsUtils.convert_to_boolean(auth))})
    return base.copy_with_resolved_schema(_resolved_schema_json(table), branch=branch)


def _load_filesystem_table(table, catalog, options):
    """Construct the native handle for a manually resolved filesystem table."""
    identifier = table.identifier
    encoded = _resolved_schema_json(table)
    if catalog is not None:
        return catalog.table_from_resolved_schema(
            (identifier.get_database_name(), identifier.get_table_name()),
            native_filesystem_path(table.table_path), encoded, branch=table.current_branch())
    from pypaimon_rust.datafusion import Table
    # Table.from_path accepts literal directory names, including "$branch_".
    # Only catalog identifiers should be parsed as table and branch names.
    identity = table.catalog_environment.identifier
    names = {} if identity is None else {
        'database': identity.get_database_name(), 'table': identity.get_table_name()}
    return Table.from_resolved_schema(
        table.table_path, encoded, branch=table.current_branch(), options=_options_to_native(options), **names)
