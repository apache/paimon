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

"""Materialize catalog metadata through the Rust core system reader."""

import pyarrow

from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.native.table import (_native_table)
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.execution.native.write.native_commit import _native_catalog_supported

_NATIVE_TABLES = frozenset((
    'snapshots', 'schemas', 'options', 'manifests', 'files', 'buckets',
    'tags', 'branches', 'file_key_ranges', 'table_indexes', 'consumers', 'partitions',
))


def try_read_native_system_table(system_table):
    base = system_table.base_table
    name = system_table.system_table_name()
    if (name not in _NATIVE_TABLES or not base.options.native_read_enabled()
            or not native_runtime_available()
            or not _native_catalog_supported(base)):
        return None
    # Capture the full result for the existing in-memory SystemSplit. Reading
    # or pickling that split never recreates REST credentials or file IO.
    native = _native_table(base)
    batch = native.new_system_read(name).read()
    table = pyarrow.Table.from_batches([batch])
    if name in ('files', 'file_key_ranges') and 'file_path' in table.column_names:
        table = _restore_file_uri(table, base, native)
    schema = PyarrowFieldParser.from_paimon_schema(system_table.row_type().fields)
    return table.cast(schema)


def _restore_file_uri(table, base, native):
    # Only the local table root was decoded for FileIO. Keep escaped partition
    # values and external paths intact and match the paths in $file_indexes.
    from pypaimon.utils.path import resolve_path

    root = str(base.table_path)
    if not root.startswith('file:'):
        return table
    physical = native.location().rstrip('/') + '/'
    logical = resolve_path(root, '.').rstrip('/') + '/'
    if physical.startswith('file:') or logical == physical:
        return table
    import pyarrow.compute as pc
    paths = table.column('file_path')
    paths = pc.if_else(pc.starts_with(paths, physical),
                       pc.replace_substring(paths, physical, logical, max_replacements=1), paths)
    return table.set_column(table.schema.get_field_index('file_path'), 'file_path', paths)
