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
    'snapshots', 'schemas', 'options', 'manifests', 'files', 'file_indexes', 'buckets',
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
    catalog_location = None
    if name in ('files', 'file_key_ranges', 'file_indexes'):
        # Use the catalog URI in output and predicates. Keep the decoded
        # physical root and literal partition escapes for FileIO.
        root = str(base.table_path)
        if root.startswith('file:') and not native.location().startswith('file:'):
            from pypaimon.utils.path import resolve_path
            catalog_location = resolve_path(root, '.')
    if catalog_location is None:
        read = native.new_system_read(name)
    else:
        read = native._new_system_read_with_catalog_location(name, catalog_location)
    if name == 'file_indexes' and system_table._file_filter is not None:
        from pypaimon.execution.native.read.builder import _predicate_to_native
        read.with_filter(_predicate_to_native(system_table._file_filter))
    table = pyarrow.Table.from_batches([read.read()])
    schema = PyarrowFieldParser.from_paimon_schema(system_table.row_type().fields)
    return table.cast(schema)
