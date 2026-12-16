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

"""Process-local Rust catalogs and the metadata boundary shared by both catalogs."""

import json
import math
import os
from threading import Lock
from types import SimpleNamespace
from urllib.parse import urlsplit

from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options_utils import OptionsUtils


def _option_value_to_string(value) -> str:
    """Stringify an option value for the Rust catalog.

    Python bools stringify to ``'True'``/``'False'``; Rust parses booleans
    case-sensitively, so emit lowercase ``'true'``/``'false'`` instead.
    """
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value)
    return OptionsUtils.convert_to_string(value)


def _options_to_native(options) -> dict:
    """Encode all effective options for Rust; None represents an unset option."""
    encoded = {str(key): _option_value_to_string(value)
               for key, value in options.items() if value is not None}
    # Keep typed table defaults and build overrides identical across the string ABI.
    # An explicit override can still replace a non-finite default before use.
    key = CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM.key()
    value = options.get(key)
    if isinstance(value, (bool, float)) and math.isfinite(value):
        encoded[key] = str(int(value))
    return encoded


class _CatalogHandles:
    """Keep storage variants (e.g. read-only OSS and writable OSS) on one context."""

    def __init__(self):
        self._states = {}

    def __getstate__(self):
        return {}

    def __setstate__(self, state):
        self.__init__()

    def get(self, factory, properties, effective, initial=None):
        # Do not acquire an inherited lock or serialize native clients to workers.
        pid = os.getpid()
        states = self._states
        state = states.get(pid)
        if state is None:
            state = states.setdefault(pid, SimpleNamespace(lock=Lock(), properties=None, catalogs={}))
            self._states = {pid: state}
        with state.lock:
            if state.properties != properties:
                state.catalogs.clear()
                state.properties = properties
            key = tuple(sorted(effective.items()))
            if key not in state.catalogs:
                # A loader or worker receives the merged catalog properties.
                state.catalogs[key] = initial if initial is not None else factory(
                    effective, config_required=False)
            return state.catalogs[key]


def _catalog_class():
    try:
        from pypaimon_rust.datafusion import PaimonCatalog
    except ImportError:
        return None
    return PaimonCatalog


def configure_rest_catalog(context, config_required):
    """Let core merge the server's defaults and overrides once, on the driver."""
    from pypaimon.common.options import Options
    from pypaimon.common.options.config import CatalogOptions

    if not context.options.get(CatalogOptions.NATIVE_ENABLED):
        return None
    if not config_required:
        return context if context.native_catalog('rest') is not None else None
    factory = _catalog_class()
    if factory is None:
        return None
    properties = _options_to_native(context.options.to_map())
    catalog = factory(dict(properties, metastore='rest'), config_required=True)
    resolved = context.with_options(Options(catalog.rest_options()))
    properties = _options_to_native(resolved.options.to_map())
    handles = _CatalogHandles()
    handles.get(factory, properties, dict(properties, metastore='rest'), initial=catalog)
    resolved._native_catalog_handles = handles
    return resolved


def native_filesystem_path(path):
    # Python accepts encoded file URIs as warehouse/table roots. Rust FileIO
    # treats '%' literally to preserve partition values such as pt=a%2Fb.
    if path.startswith('file:') and '%' in path:
        from pypaimon.filesystem.local_file_io import LocalFileIO
        return str(LocalFileIO._to_file(path))
    return path


def native_catalog(context, metastore, options=None):
    if metastore not in ('filesystem', 'rest'):
        return None
    factory = _catalog_class()
    if factory is None:
        return None
    properties = _options_to_native(context.options.to_map())
    if metastore == 'filesystem':
        warehouse = properties.get('warehouse', '')
        if not os.path.isabs(warehouse) and urlsplit(warehouse).scheme not in (
                'file', 'oss', 's3', 's3a', 'gs', 'az', 'abfs', 'abfss'):
            return None
    effective = dict(properties if options is None else options, metastore=metastore)
    if metastore == 'filesystem' and 'warehouse' in effective:
        effective['warehouse'] = native_filesystem_path(effective['warehouse'])
    handles = vars(context).setdefault('_native_catalog_handles', _CatalogHandles())
    return handles.get(factory, properties, effective)


def filesystem_catalog(context, file_io, options=None):
    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.local_file_io import LocalFileIO
    from pypaimon.filesystem.oss_file_io import OssFileIO
    from pypaimon.filesystem.pyarrow_file_io import PyArrowFileIO
    from pypaimon.filesystem.resolving_file_io import ResolvingFileIO

    # Respect Python FileIO extensions and per-instance hooks.
    if type(file_io) is CachingFileIO:
        file_io = file_io._delegate
    if (type(file_io) not in (LocalFileIO, PyArrowFileIO, ResolvingFileIO, OssFileIO)
            or any(name in vars(file_io) for name in (
                'exists', 'list_status', 'rename', 'delete', 'read_file_utf8',
                'new_input_stream', 'try_to_write_atomic', 'mkdirs'))):
        return None
    return context.native_catalog('filesystem', options)


def identifier_pair(identifier):
    return identifier.get_database_name(), identifier.get_object_name()


def schema_json(schema):
    data = json.loads(JSON.to_json(schema))
    data['options'] = _options_to_native(schema.options)
    return json.dumps(data)


def json_array(records):
    return '[' + ','.join(JSON.to_json(record) for record in records) + ']'


def partition_rows(rows):
    from pypaimon.api.api_response import Partition
    return [JSON.from_json(json.dumps(row), Partition) for row in json.loads(rows)]


def native_changes(changes, *, load_schema=None):
    # REST forwards nested field paths to the server. The filesystem schema
    # editor in core currently implements only top-level changes.
    from pypaimon.schema.data_types import AtomicType, MapType, RowType
    from pypaimon.schema.schema_change import UpdateColumnComment, UpdateColumnDefaultValue, UpdateColumnType

    fields = None
    for change in changes:
        if isinstance(change, UpdateColumnDefaultValue) or (
                isinstance(change, UpdateColumnComment) and change.new_comment is None):
            return False
        if load_schema is None:
            continue
        if len(getattr(change, 'field_names', [])) > 1:
            return False
        # Only the Python reader currently implements Java's ROW/MAP string casts.
        if (isinstance(change, UpdateColumnType) and isinstance(change.new_data_type, AtomicType)
                and change.new_data_type.type == 'STRING'):
            if fields is None:
                fields = {field.name: field.type for field in load_schema().fields}
            if isinstance(fields.get(change.field_names[0]), (MapType, RowType)):
                return False
    return True


def validate_tag_retention(retention):
    if retention is not None:
        from pypaimon.common.time_utils import parse_duration_nanos
        if parse_duration_nanos(retention) % 1000:
            raise ValueError("PyPaimon cannot represent sub-microsecond tag retention")


def table_call(method, *args):
    from pypaimon_rust.datafusion import CatalogError
    try:
        return method(*args)
    except CatalogError as err:
        if err.resource_type == 'TAG':
            reason = "doesn't exist" if err.code == 404 else "already exists"
            raise ValueError(f"Tag '{err.resource_name}' {reason}.") from err
        if err.resource_type == 'SNAPSHOT':
            raise ValueError(f"Snapshot id '{err.resource_name}' doesn't exist.") from err
        if err.code == 400:
            raise ValueError(err.message) from err
        raise


def filesystem_call(method, *args, identifier=None, target=None):
    from pypaimon_rust.datafusion import CatalogError
    from pypaimon.catalog.catalog_exception import (
        BranchAlreadyExistException, BranchNotExistException,
        DatabaseAlreadyExistException, DatabaseNotExistException, TableAlreadyExistException,
        TableNotExistException, TagAlreadyExistException, TagNotExistException,
    )
    try:
        if identifier is not None:
            return method(identifier_pair(identifier), *args)
        return method(*args)
    except CatalogError as err:
        if err.code == 400:
            if method.__name__ == 'get_table':
                raise RuntimeError(err.message) from err
            raise ValueError(err.message) from err
        if err.resource_type == 'TABLE':
            if err.code == 404:
                raise TableNotExistException(identifier) from err
            if err.code == 409:
                raise TableAlreadyExistException(target or identifier) from err
        if err.resource_type == 'DATABASE':
            if err.code == 404:
                raise DatabaseNotExistException(err.resource_name) from err
            if err.code == 409:
                raise DatabaseAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'BRANCH':
            if err.code == 404:
                raise BranchNotExistException(err.resource_name) from err
            if err.code == 409:
                raise BranchAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'TAG':
            if err.code == 404:
                raise TagNotExistException(err.resource_name) from err
            if err.code == 409:
                raise TagAlreadyExistException(err.resource_name) from err
        if err.resource_type == 'DATABASE_NOT_EMPTY':
            raise ValueError("Database {} is not empty. Use cascade=True to drop all tables first."
                             .format(err.resource_name)) from err
        raise
