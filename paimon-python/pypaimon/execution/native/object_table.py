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

import pyarrow as pa

from pypaimon.common.json_util import JSON
from pypaimon.execution.native.table import (
    _NativeRestTableCache, _catalog_options, _resolved_rest_table_response,
    _resolved_schema_file_io_options, _rest_data_token, _table_catalog,
    _validate_native_fuse_binding,
)
from pypaimon.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA


def native_object_table(table, catalog=None, native=None):
    """Keep the original catalog FileIO, rebuilding only the captured view on workers."""
    env = table.catalog_environment
    identifier = _validate_native_fuse_binding(table) or table.identifier
    if env.catalog_loader is None:
        options = _resolved_schema_file_io_options(table)
    else:
        options = _catalog_options(table)
        if catalog is None:
            catalog = _table_catalog(table, options)
    pair = (identifier.get_database_name(), identifier.get_object_name())
    response = _resolved_rest_table_response(table, identifier)

    def create():
        if native is not None:
            return native
        if response is not None:
            token = _rest_data_token(table)
            initial = None if token is None else (dict(token.token), token.expire_at_millis)
            return catalog.object_table_from_rest_response(pair, response, initial_data_token=initial)
        # A standalone table may supply its location separately from its schema.
        properties = dict(table.table_schema.options)
        properties.update({'type': 'object-table', 'path': table.table_path})
        schema = JSON.to_json(table.table_schema.copy(new_options=properties))
        if catalog is not None:
            return catalog.object_table_from_resolved_schema(pair, table.table_path, schema)
        from pypaimon_rust import ObjectTable
        return ObjectTable.from_resolved_schema(schema, options=options)

    cache = vars(env).setdefault('_native_object_table', _NativeRestTableCache())
    key = (catalog, pair, table.table_path, table.file_io, response, tuple(sorted(options.items())))
    return cache.get_or_create(key, create)


def to_arrow(read, splits):
    columns = [c for c in read.projection or [] if c in OBJECT_TABLE_ARROW_SCHEMA.names]
    schema = (pa.schema([OBJECT_TABLE_ARROW_SCHEMA.field(c) for c in columns])
              if columns else OBJECT_TABLE_ARROW_SCHEMA)
    remaining = read.limit
    batches = []
    for split in splits:
        if remaining is not None and remaining <= 0:
            break
        table = native_object_table(split._table or read.table)
        batch = table.read_arrow(projection=columns or None, limit=remaining)
        batches.append(batch)
        if remaining is not None:
            remaining -= batch.num_rows
    return pa.Table.from_batches(batches, schema=schema)
