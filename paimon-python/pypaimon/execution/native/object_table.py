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

from pypaimon.catalog.native_catalog import _options_to_native
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.table import (
    _NativeRestTableCache, _catalog_options, _resolved_rest_table_response,
    _resolved_schema_file_io_options, _rest_data_token, _table_catalog,
    _validate_native_fuse_binding,
)
from pypaimon.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA


def native_object_table(table, *, native=None):
    """Reuse the process-local table and restore its captured view on workers."""
    env = table.catalog_environment
    identifier = _validate_native_fuse_binding(table) or table.identifier
    if native is not None:
        # Key the driver handle by the options used to open it.
        properties = _options_to_native(env.catalog_context().options.to_map())
        options = dict(properties, metastore='filesystem')
    elif env.catalog_loader is None:
        options = _resolved_schema_file_io_options(table)
    else:
        options = _catalog_options(table)
    database = identifier.get_database_name()
    name = identifier.get_object_name()
    response = _resolved_rest_table_response(table, identifier)
    cache = vars(env).setdefault('_native_object_table', _NativeRestTableCache())
    if response is not None:
        return cache.get(
            response, database, name, options,
            token_loader=lambda: _rest_data_token(table), catalog=_table_catalog(table, options),
        )

    def create():
        if native is not None:
            return native
        # A standalone table may supply its location separately from its schema.
        properties = dict(table.table_schema.options)
        properties.update({'type': 'object-table', 'path': table.table_path})
        schema = JSON.to_json(table.table_schema.copy(new_options=properties))
        from pypaimon_rust import Table
        return Table.from_resolved_schema(table.table_path, schema, database=database, table=name, options=options)

    key = ((database, name), table.table_path, table.file_io, tuple(sorted(options.items())))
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
        builder = table.new_read_builder()
        if columns:
            builder.with_projection(columns)
        if remaining is not None:
            builder.with_limit(remaining)
        planned = builder.new_scan().plan().splits()
        split_batches = builder.new_read().read(planned, ordered=True)
        batches.extend(split_batches)
        if remaining is not None:
            remaining -= sum(batch.num_rows for batch in split_batches)
    return pa.Table.from_batches(batches, schema=schema)
