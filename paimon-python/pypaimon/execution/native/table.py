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
import os
from typing import Optional
from urllib.parse import urlsplit

from pypaimon.execution.native.catalog.rust_catalog import (
    _ProcessLocalHandles, _option_value_to_string, _options_to_native, native_filesystem_path,
)
from pypaimon.common.options.config import FuseOptions, OssOptions
from pypaimon.common.options.options_utils import OptionsUtils


def validate_native_blob_view(table, read_names):
    """A BLOB view needs a catalog that Rust can reconstruct on the worker."""
    if (not (table.options.blob_view_fields() & set(read_names))
            or not table.options.blob_view_resolve_enabled()):
        return

    from pypaimon.common.native_support import unsupported_native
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


def _catalog_options(table) -> dict:
    """Catalog options that built this table, to reconstruct the Rust catalog."""
    loader = getattr(getattr(table, 'catalog_environment', None), 'catalog_loader', None)
    if loader is None:
        raise ValueError("native_plan requires a catalog-backed table (no catalog loader)")
    if _catalog_metastore(loader) is None:
        raise ValueError("native_plan requires an exact built-in catalog loader")
    normalized = loader.native_options()
    if str(getattr(table, 'table_path', '')).startswith('oss://'):
        from pypaimon.filesystem.jindo_file_system_handler import (
            JINDO_AVAILABLE,
        )
        impl = normalized.get(OssOptions.OSS_IMPL.key())
        if JINDO_AVAILABLE and (impl is None or impl.lower() == 'jindo'):
            normalized[OssOptions.OSS_IMPL.key()] = 'jindo'
    return normalized


def _native_write_options(table, options) -> dict:
    """Keep the Rust writer on OpenDAL's writable OSS backend."""
    key = OssOptions.OSS_IMPL.key()
    if (str(table.table_path).startswith('oss://')
            and (key not in options or options[key].lower() in ('jindo', 'cpp'))):
        # Both native SDK adapters are read-only. Make the writable backend
        # explicit even when the REST data token supplies the OSS settings.
        return {**options, key: 'legacy'}
    return options


def _resolved_schema_file_io_options(table) -> Optional[dict]:
    """FileIO properties for tables whose metadata needs no catalog resolution."""
    environment = table.catalog_environment
    loader = environment.catalog_loader
    if loader is None:
        from pypaimon.catalog.catalog_environment import CatalogEnvironment
        from pypaimon.filesystem.local_file_io import LocalFileIO
        from pypaimon.filesystem.pyarrow_file_io import PyArrowFileIO
        from pypaimon.filesystem.resolving_file_io import ResolvingFileIO
        # A custom environment or FileIO can supply metadata outside the path.
        if (type(environment) is not CatalogEnvironment
                or type(table.file_io) not in (LocalFileIO, PyArrowFileIO, ResolvingFileIO)):
            return None
        return _options_to_native(table.file_io.properties.to_map())
    if _catalog_metastore(loader) != 'filesystem':
        # REST tables must retain catalog snapshot loading and token refresh.
        return None
    context = loader.context()
    if context.options is None:
        return None
    return _catalog_options(table)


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

    # A different branch or snapshot can replace the schema. Replay earlier
    # overrides and removals only when the new copy can select another schema.
    selectors = table.table_schema.options.keys() | overrides.keys()
    select_schema = resolve and ('branch' in overrides or not selectors.isdisjoint(SCAN_KEYS))
    if select_schema:
        overrides = applied
    changes = _native_option_changes(overrides)
    if not select_schema and table.table_type in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
        schema = NativeSchema.copy_with_options(_resolved_schema_json(table), changes)
        return TableSchema.from_json(schema.to_json()), None
    native = _native_table(table).copy(changes)
    return TableSchema.from_json(native.schema_json()), native


_WRITE_BOOLEAN_OPTIONS = ('dynamic-partition-overwrite', 'snapshot.ignore-empty-commit',
                          'row-tracking.partition-group-on-commit', 'data-evolution.row-sidecar.enabled')


def _resolved_schema(table, *, for_write=False) -> dict:
    """Preserve all effective table options as strings for Rust."""
    from pypaimon.common.json_util import JSON
    options = _options_to_native(table.table_schema.options)
    if 'query-auth.enabled' in options:
        # Preserve Python's effective policy. Forwarding an enabled spelling
        # such as "on" unchanged would disable authorization in Rust.
        options['query-auth.enabled'] = _option_value_to_string(OptionsUtils.convert_to_boolean(
            table.table_schema.options['query-auth.enabled']))
    if for_write:
        for key in _WRITE_BOOLEAN_OPTIONS:
            if key in options:
                options[key] = _option_value_to_string(OptionsUtils.convert_to_boolean(table.table_schema.options[key]))
    schema = JSON.to_dict(table.table_schema)
    schema['options'] = options
    return schema


def _resolved_schema_json(table, *, for_write=False) -> str:
    return json.dumps(_resolved_schema(table, for_write=for_write), ensure_ascii=False)


def _resolved_rest_table_response(table, identifier=None):
    """Reuse REST metadata only when the standard loader can be reproduced."""
    from pypaimon.catalog.catalog_environment import CatalogEnvironment

    environment = table.catalog_environment
    identifier = table.identifier if identifier is None else identifier
    response = getattr(environment, 'rest_table_response', None)
    if (type(environment) is not CatalogEnvironment
            or _catalog_metastore(environment.catalog_loader) != 'rest'
            or not isinstance(response, str)):
        return None
    metadata = json.loads(response)
    if (metadata.get('path') != table.table_path
            or metadata.get('name') != identifier.get_object_name()
            or metadata.get('database') not in (None, identifier.get_database_name())):
        return None
    return response


class _NativeRestTableCache(_ProcessLocalHandles):
    """Reuse the unpinned table across views of one REST response."""

    def get(self, response, database, table, catalog, token_loader=None, *, resolved=None):
        def create():
            if resolved is not None:
                return resolved
            token = token_loader() if token_loader else None
            initial = None if token is None else (dict(token.token), token.expire_at_millis)
            return catalog.table_from_rest_response(
                (database, table), response, initial_data_token=initial)

        return self.get_or_create((catalog, response, database, table), create)


def retain_rest_table(table, native, catalog):
    """Share the opened table with copies of this REST response in this process."""
    environment = table.catalog_environment
    if environment.catalog_loader is None:
        # External file-store tables read snapshots and commit directly on storage.
        options = _resolved_schema_file_io_options(table)
        if options is not None:
            retain_storage_table(table, native, options=options)
        return
    cache = environment._native_rest_table_cache = _NativeRestTableCache()
    cache.get(environment.rest_table_response, table.identifier.get_database_name(),
              table.identifier.get_object_name(), catalog, resolved=native)


def _rest_data_token(table):
    """Reuse only an existing valid token bound to this exact table."""
    from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
    from pypaimon.filesystem.caching_file_io import CachingFileIO

    file_io = table.file_io
    if type(file_io) is CachingFileIO:
        file_io = file_io._delegate
    if (table.current_branch() != 'main'
            or type(file_io) is not RESTTokenFileIO
            or file_io.identifier != table.identifier
            or file_io.path != table.table_path):
        return None
    return file_io._existing_valid_token()


def _validate_native_fuse_binding(table):
    """Find the catalog table whose construction reproduces the bound FileIO."""
    from pypaimon.catalog.rest.fuse_support import FusePathResolver
    from pypaimon.common.identifier import Identifier
    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO, LocalFileIO

    file_io = table.file_io
    if type(file_io) is CachingFileIO:
        file_io = file_io._delegate
    if not isinstance(file_io, FuseLocalFileIO):
        return
    loader = table.catalog_environment.catalog_loader
    if type(file_io) is not FuseLocalFileIO or _catalog_metastore(loader) != 'rest':
        raise RuntimeError('Native reads cannot reconstruct custom FUSE FileIO')
    options = loader.context().options
    if not options.get(FuseOptions.FUSE_ENABLED):
        raise RuntimeError('Native catalog would disable the bound FUSE mount')
    if file_io.path.rstrip('/') != table.table_path.rstrip('/'):
        raise RuntimeError('The bound FUSE FileIO belongs to a different table path')
    candidates = []
    response = table.catalog_environment.rest_table_response
    if isinstance(response, str):
        metadata = json.loads(response)
        if (metadata.get('path') == table.table_path
                and metadata.get('database', table.identifier.get_database_name())
                == table.identifier.get_database_name() and isinstance(metadata.get('name'), str)):
            original = Identifier.create(table.identifier.get_database_name(), metadata['name'])
            if original.get_table_name() == table.identifier.get_table_name():
                candidates.append(original)
    candidates.append(table.identifier)
    # A manually resolved view can omit the original REST response. Its usual
    # main-table binding can still be reconstructed by the same catalog.
    candidates.append(Identifier.create(table.identifier.get_database_name(), table.identifier.get_table_name()))
    resolver = FusePathResolver(options, None)
    local = LocalFileIO()
    mounted = local._to_file(file_io.fuse_path).absolute()
    for identifier in candidates:
        expected = resolver.resolve_local_path(table.table_path, identifier)
        if mounted == local._to_file(expected).absolute():
            return identifier
    raise RuntimeError('Native catalog cannot reconstruct the bound FUSE FileIO')


def _native_table(table, *, for_write=False, resolved=None):
    """Bind the view once per process, retaining an already resolved Rust copy."""
    from pypaimon.table.table_factory import is_rust_table

    if not is_rust_table(table):
        raise TypeError("Native execution requires a RustTable")
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.common.native_support import unsupported_native
    environment = table.catalog_environment
    if type(environment) is not CatalogEnvironment or 'table_query_auth' in vars(environment):
        unsupported_native('custom Python catalog environment')
    identifier = _validate_native_fuse_binding(table) or table.identifier
    file_io_options = _resolved_schema_file_io_options(table)
    if file_io_options is None and _catalog_metastore(environment.catalog_loader) != 'rest':
        unsupported_native('this catalog or FileIO')
    options = _catalog_options(table) if file_io_options is None else file_io_options
    if for_write:
        options = _native_write_options(table, options)

    catalog = _table_catalog(table, options)
    storage = _storage_key(table, catalog, options)
    # Only noncanonical boolean spellings need a different schema for writing.
    schema = table.table_schema
    normalize = for_write and any(schema.options.get(k, 'false') not in ('true', 'false')
                                  for k in _WRITE_BOOLEAN_OPTIONS)

    def load():
        if resolved is not None:
            return resolved
        wire = _resolved_schema(table, for_write=normalize)
        if file_io_options is None:
            return _load_rest_table(table, identifier, catalog, json.dumps(wire))
        return _load_filesystem_table(table, catalog, options, wire, storage)

    if storage is None:
        native = load()
    else:
        # Options may be edited in place. Capture them independently of the schema object.
        key = (storage, identifier.get_full_name(), environment.uuid, environment.rest_table_response,
               schema, schema.options.copy())
        native = table._native_handle.get_or_create(key, load, variant=normalize)
    if table.current_branch() != 'main' and native.branch() != table.current_branch():
        raise RuntimeError("Native table did not resolve the requested branch")
    return native


def _storage_key(table, catalog, options):
    if catalog is None:
        binding = _resolved_table_cache_binding(table.table_path, options)
        if binding is None:
            return None
        catalog = tuple(sorted(options.items())), binding
    return catalog, table.table_path, table.identifier.get_full_name(), table.file_io


def _resolved_table_cache_binding(path, options):
    """Reuse only local storage or OSS with explicitly bound credentials.

    Other backends may resolve credentials from an implicit provider during
    construction. Keep constructing those handles so rotation is not hidden.
    """
    if os.path.isabs(path):
        return ()
    uri = urlsplit(path)
    if uri.scheme == 'file' and not uri.netloc and uri.path.startswith('/'):
        return ()
    if uri.scheme != 'oss' or not all(options.get(option.key()) for option in (
            OssOptions.OSS_ENDPOINT, OssOptions.OSS_ACCESS_KEY_ID, OssOptions.OSS_ACCESS_KEY_SECRET)):
        return None
    impl = options.get(OssOptions.OSS_IMPL.key(), 'legacy').lower()
    if impl not in ('legacy', 'cpp', 'jindo'):
        return None
    # These are the native Jindo loader's two environment overrides. Explicit
    # options (including securityToken and library paths) are already in the key.
    return ((os.environ.get('JINDOSDK_LIBRARY_PATH'), os.environ.get('JINDOSDK_HOME'))
            if impl == 'jindo' else ())


def _table_catalog(table, options):
    loader = table.catalog_environment.catalog_loader
    return loader.native_catalog(options) if loader is not None else None


def retain_storage_table(table, native, *, catalog=None, options=None):
    """Keep the opened FileIO across option copies, but never serialize it to workers."""
    storage = _storage_key(table, catalog, options)
    if storage is None:
        return
    cache = table.catalog_environment._native_storage = _ProcessLocalHandles()
    # A stored authorization option may need normalization before first use.
    schema = None if 'query-auth.enabled' in table.table_schema.options else _resolved_schema(table)
    cache.get_or_create(storage, lambda: (native, schema))


def _load_filesystem_table(table, catalog, options, schema, storage):
    """Use the captured schema on workers without looking up the latest version."""
    identifier = table.identifier

    def create():
        encoded = json.dumps(schema)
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
            table.table_path, encoded, branch=table.current_branch(), options=options, **names)

    cache = getattr(table.catalog_environment, '_native_storage', None)
    if cache is None or storage is None:
        return create()
    base, original_schema = cache.get_or_create(storage, lambda: (create(), schema))
    if original_schema == schema:
        return base
    return base.copy_with_resolved_schema(json.dumps(schema), branch=table.current_branch())


def _load_rest_table(table, identifier, catalog, schema):
    rest_response = _resolved_rest_table_response(table, identifier)
    if rest_response is not None:
        cache = table.catalog_environment.__dict__.setdefault(
            '_native_rest_table_cache', _NativeRestTableCache())
        rt = cache.get(rest_response, identifier.get_database_name(), identifier.get_object_name(),
                       catalog, token_loader=lambda: _rest_data_token(table))
    else:
        rt = catalog.get_table((identifier.get_database_name(), identifier.get_object_name()))
        if rt.location() != table.table_path:
            raise RuntimeError('Native catalog resolved a different table location')
    if identifier != table.identifier:
        # The original branch owns the bound FUSE mount.
        rt = rt.copy({'branch': table.current_branch()})
    return rt.copy_with_resolved_schema(schema, branch=table.current_branch())
