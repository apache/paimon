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

from copy import copy
from itertools import groupby

import pyarrow as pa

from pypaimon.catalog.native_catalog import _options_to_native
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.table import (
    _NativeRestTableCache, _catalog_options, _resolved_rest_table_response,
    _resolved_schema_file_io_options, _rest_data_token, _table_catalog,
    _validate_native_fuse_binding,
)
from pypaimon.read.plan import Plan
from pypaimon.table.object.object_split import ObjectSplit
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
        properties = _options_to_native(table.table_schema.options)
        properties.update({'type': 'object-table', 'path': table.table_path})
        schema = JSON.to_json(table.table_schema.copy(new_options=properties))
        catalog = _table_catalog(table, options)
        if catalog is not None:
            return catalog.table_from_resolved_schema((database, name), table.table_path, schema)
        from pypaimon_rust import Table
        return Table.from_resolved_schema(table.table_path, schema, database=database, table=name, options=options)

    key = ((database, name), table.table_path, table.file_io, tuple(sorted(options.items())))
    return cache.get_or_create(key, create)


def plan(table):
    native = native_object_table(table)
    splits = native.new_read_builder().new_scan().plan().splits()
    return Plan(_splits=[ObjectSplit(table.file_io, table.location(), table, split) for split in splits])


def to_arrow(read, splits):
    from pypaimon.execution.native.file_table import native_enabled

    def native_source(split):
        source = split._table or read.table
        if (split.file_io is source.file_io and split.location == source.location()
                and (source is read.table or native_enabled(source, require_plan=False))):
            return source
        return None

    columns = [c for c in read.projection or [] if c in OBJECT_TABLE_ARROW_SCHEMA.names]
    schema = (pa.schema([OBJECT_TABLE_ARROW_SCHEMA.field(c) for c in columns])
              if columns else OBJECT_TABLE_ARROW_SCHEMA)
    remaining = read.limit
    batches = []
    for source, group in groupby(splits, native_source):
        if remaining is not None and remaining <= 0:
            break
        if source is None:
            from pypaimon.execution.python.read.object_table_read import to_arrow as python_read
            reader = copy(read)
            reader.limit = remaining
            batch = python_read(reader, group)
            batches.extend(batch.to_batches())
            read_rows = batch.num_rows
        else:
            builder = native_object_table(source).new_read_builder()
            if columns:
                builder.with_projection(columns)
            if remaining is not None:
                builder.with_limit(remaining)
            native_splits = []
            planned = None
            for split in group:
                if split._native_split is not None:
                    native_splits.append(split._native_split)
                else:
                    # Publicly constructed splits can carry the same native
                    # directory and FileIO without having gone through plan().
                    if planned is None:
                        planned, = builder.new_scan().plan().splits()
                    native_splits.append(planned)
            split_batches = builder.new_read().read(native_splits, ordered=True)
            batches.extend(split_batches)
            read_rows = sum(batch.num_rows for batch in split_batches)
        if remaining is not None:
            remaining -= read_rows
    return pa.Table.from_batches(batches, schema=schema)
