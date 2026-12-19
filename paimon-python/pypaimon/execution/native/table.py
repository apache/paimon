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

"""Adapt a resolved public table to the optional Native execution runtime."""

import json
import os
from threading import Lock
from types import SimpleNamespace
from typing import Optional
from urllib.parse import urlsplit

from pypaimon.catalog.native_catalog import _option_value_to_string, _options_to_native, native_filesystem_path
from pypaimon.common.options.config import CatalogOptions, FuseOptions, OssOptions
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils

NATIVE_READ_FILE_FORMATS = frozenset({
    CoreOptions.FILE_FORMAT_PARQUET, CoreOptions.FILE_FORMAT_ORC,
    CoreOptions.FILE_FORMAT_AVRO, CoreOptions.FILE_FORMAT_ROW,
    CoreOptions.FILE_FORMAT_MOSAIC, CoreOptions.FILE_FORMAT_VORTEX,
})


def _native_blob_view_supported(table, read_names) -> bool:
    """Resolve Blob views natively only when Python itself can resolve them."""
    if (not (table.options.blob_view_fields() & set(read_names))
            or not table.options.blob_view_resolve_enabled()):
        return True
    environment = getattr(table, 'catalog_environment', None)
    loader = getattr(environment, 'catalog_loader', None)
    if loader is not None:
        metastore = _catalog_metastore(loader)
        if metastore == 'filesystem':
            # Standalone resolved-schema handles lack an upstream catalog.
            return _table_catalog(table, None) is not None
        return metastore == 'rest'
    # A catalogless resolved table has no context to resolve views, so native and
    # Python both retain the view struct values. If a catalog context is retained
    # without a loader, Python can resolve through it but Rust from_resolved_schema
    # cannot, so fall back.
    catalog_context = getattr(environment, 'catalog_context', None)
    return catalog_context() is None if callable(catalog_context) else True


def _partition_fields(table):
    """Ordered partition DataFields, used to decode the split partition bytes."""
    schema = table.table_schema
    by_name = {f.name: f for f in schema.fields}
    return [by_name[name] for name in schema.partition_keys]


def _catalog_metastore(loader) -> Optional[str]:
    """Return the Rust catalog kind for an exact built-in loader."""
    from pypaimon.catalog.filesystem_catalog_loader import FileSystemCatalogLoader
    from pypaimon.catalog.rest.rest_catalog_loader import RESTCatalogLoader

    # Subclasses may override load() with routing or option semantics which
    # cannot be reproduced from context().options alone.
    if type(loader) is FileSystemCatalogLoader:
        return 'filesystem'
    if type(loader) is RESTCatalogLoader:
        return 'rest'
    return None


def _path_table_supported(table):
    """Only tables opened directly from storage can publish without a catalog."""
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.catalog.native_catalog import native_file_io_supported
    from pypaimon.execution.native.runtime import native_runtime_available
    from pypaimon.table.file_store_table import FileStoreTable

    return (type(table) is FileStoreTable and type(table.catalog_environment) is CatalogEnvironment
            and table.catalog_environment._native_path_table is not None
            and table.catalog_environment.catalog_loader is None
            and native_file_io_supported(table.file_io)
            and table.file_io.properties.get(CatalogOptions.NATIVE_ENABLED) and native_runtime_available())


def _open_path_table(cls, file_io, location):
    from pypaimon.catalog.native_catalog import native_file_io_supported, relative_local_path
    from pypaimon.common.identifier import Identifier
    from pypaimon.execution.native.runtime import native_runtime_available
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.table.file_store_table import FileStoreTable

    if (cls is not FileStoreTable or not native_file_io_supported(file_io)
            or not file_io.properties.get(CatalogOptions.NATIVE_ENABLED)
            or urlsplit(location).scheme not in ('', 'file', 'oss', 's3', 's3a', 'gs', 'az', 'abfs', 'abfss')
            or not native_runtime_available()):
        return None

    from pypaimon_rust.datafusion import Table
    path = native_filesystem_path(location)
    if relative_local_path(path):
        path = os.path.abspath(path)
    options = _options_to_native(file_io.properties.to_map())
    native = Table.from_path(path, options=options)
    table = cls(file_io, Identifier("default", "table"), path, TableSchema.from_json(native.schema_json()))
    table.catalog_environment._native_path_table = _NativeRestTableCache()
    _retain_path_table(table, options, native)
    return table


def _retain_path_table(table, options, native=None):
    """Share storage across path-table copies without reloading a newer schema on workers."""
    from pypaimon_rust.datafusion import Table

    def create():
        if native is not None:
            return native
        return Table.from_resolved_schema(table.table_path, _resolved_schema_json(table),
                                          branch=table.current_branch(), options=options)

    binding = _resolved_table_cache_binding(table.table_path, options)
    if binding is None:
        return create()
    key = (table.table_path, table.file_io, tuple(sorted(options.items())), binding)
    return table.catalog_environment._native_path_table.get_or_create(key, create)


def _filesystem_table_supported(table):
    """Include REST external tables, which use their own FileIO for snapshots and indexes."""
    from pypaimon.table.file_store_table import FileStoreTable

    if type(table) is not FileStoreTable:
        return False
    loader = table.catalog_environment.catalog_loader
    if loader is None:
        return _path_table_supported(table) or _rest_external_table_supported(table)
    return _catalog_metastore(loader) == 'filesystem' and _table_catalog(table, None) is not None


def _filesystem_vector_table_supported(table):
    return (_filesystem_table_supported(table) and not table.is_primary_key_table
            and table.options.row_tracking_enabled())


def _rest_external_table_supported(table):
    """An external REST registration reads and publishes snapshots in its own FileIO."""
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.table.file_store_table import FileStoreTable

    environment = table.catalog_environment
    if (type(table) is not FileStoreTable or type(environment) is not CatalogEnvironment
            or environment.catalog_loader is not None or not environment.supports_version_management
            or not environment.uuid or not isinstance(environment.rest_table_response, str)):
        return False
    context = environment.catalog_context()
    if (type(context) is not CatalogContext or not context.native_catalog_enabled()
            or urlsplit(table.table_path).scheme not in ('', 'file', 'oss', 's3', 's3a', 'gs', 'az', 'abfs', 'abfss')
            or _resolved_schema_file_io_options(table) is None):
        return False
    response = json.loads(environment.rest_table_response)
    return (response.get('isExternal') is True and response.get('id') == environment.uuid
            and response.get('path') == table.table_path
            and response.get('name') == table.identifier.get_object_name()
            and response.get('database', table.identifier.get_database_name()) == table.identifier.get_database_name())


def _catalog_options(table) -> dict:
    """Catalog options that built this table, to reconstruct the Rust catalog."""
    loader = getattr(getattr(table, 'catalog_environment', None), 'catalog_loader', None)
    if loader is None:
        raise ValueError("native_plan requires a catalog-backed table (no catalog loader)")
    metastore = _catalog_metastore(loader)
    if metastore is None:
        raise ValueError("native_plan requires an exact built-in catalog loader")
    normalized = _catalog_context_options(table)
    normalized[CatalogOptions.METASTORE.key()] = metastore
    return normalized


def _catalog_context_options(table) -> dict:
    """Normalize catalog storage properties without rebuilding the metastore."""
    loader = table.catalog_environment.catalog_loader
    context_options = loader.context().options
    normalized = _options_to_native(context_options.to_map())
    if FuseOptions.FUSE_ENABLED.key() in normalized:
        normalized[FuseOptions.FUSE_ENABLED.key()] = _option_value_to_string(
            context_options.get(FuseOptions.FUSE_ENABLED))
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
        from pypaimon.catalog.native_catalog import native_file_io_supported
        # A custom environment or FileIO can supply metadata outside the path.
        if type(environment) is not CatalogEnvironment or not native_file_io_supported(table.file_io):
            return None
        return _options_to_native(table.file_io.properties.to_map())
    from pypaimon.catalog.jdbc_catalog_loader import JdbcCatalogLoader
    if _catalog_metastore(loader) != 'filesystem' and type(loader) is not JdbcCatalogLoader:
        # REST tables must retain catalog snapshot loading and token refresh.
        return None
    context = loader.context()
    if context.options is None:
        return None
    # JDBC, like filesystem catalogs, uses on-disk snapshots. Its already
    # resolved table does not need another database connection during planning.
    return _catalog_context_options(table)


def _resolved_schema_json(table) -> str:
    """Preserve all effective table options as strings for Rust."""
    from pypaimon.common.json_util import JSON
    from pypaimon.table.format.format_table import FormatTable
    if isinstance(table, FormatTable):
        # Standalone format tables can specify the format and path separately
        # from their schema. Keep the original schema untouched.
        options = _options_to_native(table.options())
        options.update({'type': 'format-table', 'file.format': table.format().value, 'path': table.table_path})
    else:
        options = _options_to_native(table.table_schema.options)
    if 'query-auth.enabled' in options:
        # Preserve Python's effective policy. Forwarding an enabled spelling
        # such as "on" unchanged would disable authorization in Rust.
        options['query-auth.enabled'] = _option_value_to_string(OptionsUtils.convert_to_boolean(
            table.table_schema.options['query-auth.enabled']))
    return JSON.to_json(table.table_schema.copy(new_options=options))


def _resolved_rest_table_response(table, identifier=None):
    """Reuse REST metadata only when the standard loader can be reproduced."""
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.catalog.rest.rest_catalog_loader import RESTCatalogLoader

    environment = table.catalog_environment
    identifier = table.identifier if identifier is None else identifier
    response = getattr(environment, 'rest_table_response', None)
    if (type(environment) is not CatalogEnvironment
            or type(environment.catalog_loader) is not RESTCatalogLoader
            or not isinstance(response, str)):
        return None
    metadata = json.loads(response)
    if (metadata.get('path') != table.table_path
            or metadata.get('name') != identifier.get_object_name()
            or ('database' in metadata
                and metadata['database'] != identifier.get_database_name())):
        return None
    return response


class _NativeRestTableCache:
    """One process-local native table, discarded during worker serialization."""

    def __init__(self):
        self._states = {}

    def __getstate__(self):
        return {}

    def __setstate__(self, state):
        self.__init__()

    def get_or_create(self, key, create):
        pid = os.getpid()
        # Publish a complete state atomically; never touch an inherited lock.
        states = self._states
        state = states.get(pid)
        if state is None:
            state = states.setdefault(pid, SimpleNamespace(lock=Lock(), entry=None))
            self._states = {pid: state}
        with state.lock:
            if state.entry is None or state.entry[0] != key:
                state.entry = (key, create())
            return state.entry[1]

    def get(self, response, database, table, options, token_loader=None, catalog=None):
        from pypaimon_rust.datafusion import Table

        def create():
            token = token_loader() if token_loader else None
            if catalog is not None:
                initial = None if token is None else (dict(token.token), token.expire_at_millis)
                return catalog.table_from_rest_response(
                    (database, table), response, initial_data_token=initial)
            if token is None:
                return Table.from_rest_response(
                    response, database=database, table=table, rest_options=options)
            return Table.from_rest_response_with_token(
                response, database=database, table=table, rest_options=options,
                data_token=dict(token.token), expires_at_millis=token.expire_at_millis)

        key = (response, database, table, tuple(sorted(options.items())), catalog)
        return self.get_or_create(key, create)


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


def _native_table(table, *, for_write=False):
    """Transport the resolved schema, shared FileIO and captured read view."""
    identifier = _validate_native_fuse_binding(table) or table.identifier
    file_io_options = _resolved_schema_file_io_options(table)
    options = _catalog_options(table) if file_io_options is None else file_io_options
    if for_write:
        options = _native_write_options(table, options)

    catalog = _table_catalog(table, options)

    def load():
        return _load_native_table(table, identifier, options, use_catalog=file_io_options is None,
                                  catalog=catalog)

    if ('_read_snapshot' in vars(table)
            and _catalog_metastore(table.catalog_environment.catalog_loader) == 'rest'):
        from pypaimon.common.json_util import JSON
        environment = table.catalog_environment
        resources = vars(table).setdefault('_pinned_read_resources', {})
        cache = resources.setdefault('native_table', _NativeRestTableCache())
        key = (table.table_path, table.identifier.get_full_name(), table.file_io,
               environment.uuid, environment.rest_table_response,
               tuple(sorted(options.items())),
               JSON.to_json(table._read_snapshot) if table._read_snapshot is not None else None)
        # Keep core's verified snapshot alive for this captured view, including
        # ordinary read-option copies. Pickling/forking starts a fresh cache.
        native = cache.get_or_create(key, load)
        return _with_native_read_snapshot(table, _with_native_resolved_schema(table, native))
    if _path_table_supported(table):
        binding = _resolved_table_cache_binding(table.table_path, options)
        if binding is not None:
            key = (table.catalog_environment._native_path_table, tuple(sorted(options.items())), binding)
            return _table_handle(table, key, identifier, load)
    if catalog is not None:
        # Each FileStoreTable owns its view. Copies share only the unpinned base
        # through the environment and retain their own resolved options/schema.
        return _table_handle(table, catalog, identifier, load)
    return load()


def _table_handle(table, catalog, identifier, create):
    from pypaimon.common.json_util import JSON

    environment = table.catalog_environment
    key = (catalog, identifier.get_full_name(), table.identifier.get_full_name(),
           table.table_path, table.file_io, environment.uuid, environment.rest_table_response,
           _resolved_schema_json(table), '_read_snapshot' in vars(table),
           JSON.to_json(table._read_snapshot) if vars(table).get('_read_snapshot') is not None else None)
    handle = vars(table).setdefault('_native_handle', _NativeRestTableCache())
    return handle.get_or_create(key, create)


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
    from pypaimon.catalog.catalog_environment import CatalogEnvironment
    from pypaimon.catalog.catalog_context import CatalogContext
    environment = table.catalog_environment
    if type(environment) is not CatalogEnvironment:
        return None
    metastore = _catalog_metastore(environment.catalog_loader)
    if metastore is None:
        return None
    context = environment.catalog_context()
    if type(context) is not CatalogContext:
        return None
    if metastore == 'filesystem':
        from pypaimon.catalog.native_catalog import filesystem_catalog
        return filesystem_catalog(context, table.file_io, options)
    return context.native_catalog(metastore, options)


def _retain_filesystem_table(table, catalog, native=None):
    """Restore serialized views from their original schema, never the latest one."""
    cache = vars(table.catalog_environment).setdefault('_native_filesystem_table', _NativeRestTableCache())
    key = (catalog, table.table_path, table.identifier.get_full_name(), table.file_io)

    def create():
        if native is not None:
            return native
        return catalog.table_from_resolved_schema(
            (table.identifier.get_database_name(), table.identifier.get_table_name()),
            native_filesystem_path(table.table_path), _resolved_schema_json(table), branch=table.current_branch())
    base = cache.get_or_create(key, create)
    if native is not None and 'query-auth.enabled' not in table.table_schema.options:
        _table_handle(table, catalog, table.identifier, lambda: base)
    return base


def _load_native_table(table, identifier, options, *, use_catalog, catalog=None):
    rest_response = _resolved_rest_table_response(table, identifier)
    if rest_response is not None:
        cache = table.catalog_environment.__dict__.setdefault(
            '_native_rest_table_cache', _NativeRestTableCache())
        rt = cache.get(
            rest_response,
            database=identifier.get_database_name(),
            table=identifier.get_object_name(),
            options=options,
            token_loader=lambda: _rest_data_token(table), catalog=catalog)
    elif not use_catalog and _path_table_supported(table):
        rt = _with_native_resolved_schema(table, _retain_path_table(table, options))
    elif not use_catalog and catalog is not None:
        rt = _with_native_resolved_schema(table, _retain_filesystem_table(table, catalog))
    elif not use_catalog:
        from pypaimon_rust.datafusion import Table
        # A standalone FileIO cannot see a filesystem catalog's fast-forward.
        # Keep its cache local to this handle when metadata paths are reused.
        if _catalog_metastore(table.catalog_environment.catalog_loader) == 'filesystem':
            options.pop('local-cache.dir', None)
        resolved = _resolved_schema_json(table)

        def create():
            return Table.from_resolved_schema(
                table.table_path, resolved,
                database=table.identifier.get_database_name(),
                table=table.identifier.get_table_name(),
                branch=table.current_branch(), options=options)

        binding = _resolved_table_cache_binding(table.table_path, options)
        if binding is not None:
            # Ordinary read-option copies share this environment. Retain only
            # the unpinned table/FileIO; each scan still discovers its snapshot.
            cache = table.catalog_environment.__dict__.setdefault(
                '_native_resolved_table_cache', _NativeRestTableCache())
            key = (table.table_path, table.identifier.get_full_name(), table.current_branch(),
                   resolved, tuple(sorted(options.items())), table.file_io, binding)
            rt = cache.get_or_create(key, create)
        else:
            rt = create()
    else:
        from pypaimon_rust.datafusion import PaimonCatalog
        # The Python loader has already resolved /config, including typed
        # FUSE options. Match RESTCatalogLoader.load() and reuse that context.
        if catalog is None:
            catalog = PaimonCatalog(options, config_required=False)
        # REST may keep branch schemas in the catalog only. Load the base
        # environment, then attach the schema/branch already resolved here.
        rt = catalog.get_table((
            identifier.get_database_name(), identifier.get_object_name()))
        if rt.location() != table.table_path:
            raise RuntimeError('Native catalog resolved a different table location')
    if identifier != table.identifier:
        # Construct the originally bound table, then use the existing copy API.
        # Core retains its FileIO while resolving the branch's REST identity.
        rt = rt.copy({'branch': table.current_branch()})
    if use_catalog:
        rt = _with_native_resolved_schema(table, rt)
    if table.current_branch() != 'main':
        if rt.branch() != table.current_branch():
            raise RuntimeError("Native table did not resolve the requested branch")
    return _with_native_read_snapshot(table, rt)


def _with_native_resolved_schema(table, native_table):
    # Resolve time travel through core before replacing options. Caller-supplied
    # fields cannot acquire the catalog's authorization session.
    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    resolved = _resolved_schema_json(table)
    options = json.loads(resolved)['options']
    historical = (options.get('query-auth.enabled') == 'true'
                  and any(key in options for key in SCAN_KEYS))
    snapshot = vars(table).get('_read_snapshot')
    if historical and snapshot is not None:
        from pypaimon.common.json_util import JSON
        # A captured view can intentionally retain the current read schema
        # while its files were written under an older snapshot schema.
        native_table = native_table.copy_with_pinned_snapshot(
            JSON.to_json(snapshot), with_schema=snapshot.schema_id == table.table_schema.id)
    elif historical:
        native_table = native_table.copy(options)
    return native_table.copy_with_resolved_schema(resolved, branch=table.current_branch())


def _with_native_read_snapshot(table, native_table):
    """Attach a captured read view, including a fixed empty snapshot."""
    # Only explicitly stored state captures a view; None means a fixed empty view.
    table_state = vars(table)
    if '_read_snapshot' in table_state:
        from pypaimon.common.json_util import JSON
        snapshot = table_state['_read_snapshot']
        native_table = native_table.copy_with_pinned_snapshot(JSON.to_json(snapshot) if snapshot is not None else None)
    return native_table


def _native_query_auth_supported(table):
    """Only reproduce authorization owned by the standard REST environment."""
    from pypaimon.catalog.catalog_environment import CatalogEnvironment, _TableQueryAuthFn

    environment = table.catalog_environment
    auth = environment.table_query_auth(table.options, table.identifier)
    if auth is None:
        return True
    if (type(environment) is not CatalogEnvironment
            or type(auth) is not _TableQueryAuthFn
            or auth._catalog_loader is not environment.catalog_loader
            or auth._identifier != table.identifier
            or not table.options.query_auth_enabled
            or _catalog_metastore(environment.catalog_loader) != 'rest'):
        return False
    return True
