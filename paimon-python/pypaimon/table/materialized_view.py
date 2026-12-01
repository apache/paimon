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

"""Single-process, explicitly refreshed projection materializations.

This experimental API has its own versioned definition; it does not implement
Spark SQL materialized-table metadata or incremental refresh. The caller must
serialize refreshes and reserve the destination for this API.
"""

import json
from contextlib import ExitStack, contextmanager

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.schema.schema import Schema


_DEFINITION = 'python.materialized-view.definition'
_SOURCE_SNAPSHOT = 'python.materialized-view.source-snapshot'


class MaterializedView:
    """A persisted single-source projection, rebuilt in bounded Arrow batches.

    ``projection`` has the same syntax as ``ReadBuilder.with_projection``.
    ``arrays`` optionally packs named projected columns into homogeneous ARRAY
    columns; the component columns are removed from the output. ``where`` is a
    Paimon reader predicate string. No Python callable is persisted or executed.

    Full refresh replaces all destination rows in one snapshot commit, together
    with the source snapshot ID. Readers keep seeing the previous result until
    that commit succeeds. There is no scheduler or concurrent-refresh protocol.
    """

    def __init__(self, catalog, identifier):
        self.catalog = catalog
        self.identifier = identifier

    @classmethod
    def create(cls, catalog, identifier, source, projection, *, where=None, arrays=None):
        """Create and populate a new materialization; never overwrite a table.

        A failed initial population can leave an empty table with its definition.
        Reopen it with ``MaterializedView(catalog, identifier)`` and refresh.
        """
        if not isinstance(source, str) or not isinstance(identifier, str):
            raise TypeError('source and identifier must be table name strings')
        if not isinstance(projection, dict) or not projection:
            raise ValueError('projection must be a nonempty mapping')
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in projection.items()):
            raise TypeError('projection names and expressions must be strings')
        if where is not None and not isinstance(where, str):
            raise TypeError('where must be a predicate string')
        arrays = {} if arrays is None else arrays
        if not isinstance(arrays, dict):
            raise TypeError('arrays must be a mapping')
        for name, components in arrays.items():
            if (not isinstance(name, str) or name in projection
                    or not isinstance(components, list) or not components
                    or any(not isinstance(c, str) or c not in projection for c in components)):
                raise ValueError('array names must be new and components must name projected columns')
        definition = dict(version=1, source=source, projection=projection,
                          where=where, arrays=arrays)
        # Round-trip to detach mutable caller-owned dictionaries and lists.
        encoded = json.dumps(definition)
        definition = json.loads(encoded)
        view = cls(catalog, identifier)
        with view._read_source(definition) as (reader, snapshot_id):
            schema = view._transform(pa.RecordBatch.from_arrays(
                [pa.array([], type=f.type) for f in reader.schema],
                schema=reader.schema), definition).schema
            catalog.create_table(identifier, Schema.from_pyarrow_schema(
                schema, options={'bucket': '-1', _DEFINITION: encoded}), False)
            view._populate(catalog.get_table(identifier), reader, snapshot_id, definition)
        return view

    def refresh(self):
        """Recompute from one source snapshot, keeping the old result on failure.

        Source schema changes that change the result schema are rejected. The
        source's retained snapshots must outlive the refresh. Do not mutate or
        drop/recreate source or destination tables while refreshing.
        """
        table = self.catalog.get_table(self.identifier)
        encoded = table.table_schema.options.get(_DEFINITION)
        if encoded is None:
            raise ValueError('Table is not a Python materialized view')
        definition = json.loads(encoded)
        if definition.get('version') != 1:
            raise ValueError('Unsupported materialized-view definition version')
        with self._read_source(definition) as (reader, snapshot_id):
            self._populate(table, reader, snapshot_id, definition)

    @contextmanager
    def _read_source(self, definition):
        source = self.catalog.get_table(definition['source'])
        if source.primary_keys:
            raise ValueError('Only append and Data Evolution sources are supported')
        snapshot = source.snapshot_manager().get_latest_snapshot()
        snapshot_id = snapshot.id if snapshot is not None else None
        if snapshot is not None:
            source = source.copy({'scan.snapshot-id': str(snapshot_id)})
        builder = source.new_read_builder().with_projection(definition['projection'])
        if definition['where'] is not None:
            builder.with_filter(definition['where'])
        # An empty source stays empty even if another writer commits now.
        splits = builder.new_scan().plan().splits() if snapshot is not None else []
        with builder.new_read()._to_managed_arrow_batch_reader(splits) as reader:
            yield reader, snapshot_id

    @staticmethod
    def _transform(batch, definition):
        arrays = definition['arrays']
        components = {c for columns in arrays.values() for c in columns}
        names = [name for name in batch.schema.names if name not in components]
        columns = [batch.column(batch.schema.get_field_index(name)) for name in names]
        for name, parts in arrays.items():
            values = [batch.column(batch.schema.get_field_index(part)) for part in parts]
            dtype = values[0].type
            if any(value.type != dtype for value in values):
                raise ValueError('Array components must have identical types')
            # Interleave columns in Arrow, preserving null elements and order.
            indices = pa.array((np.arange(batch.num_rows, dtype=np.int64)[:, None]
                                + batch.num_rows * np.arange(len(parts), dtype=np.int64)).ravel())
            flat = pc.take(pa.concat_arrays(values), indices)
            offsets = pa.array(range(0, (batch.num_rows + 1) * len(parts), len(parts)),
                               type=pa.int32())
            columns.append(pa.ListArray.from_arrays(offsets, flat))
            names.append(name)
        return pa.RecordBatch.from_arrays(columns, names=names)

    def _populate(self, table, reader, snapshot_id, definition):
        from pypaimon.schema.arrow_schema import read_arrow_schema
        expected = read_arrow_schema(table.fields)
        empty = pa.RecordBatch.from_arrays(
            [pa.array([], type=f.type) for f in reader.schema], schema=reader.schema)
        actual = self._transform(empty, definition).schema
        if not actual.equals(expected, check_metadata=False):
            raise ValueError('Materialized-view result schema changed; create a new view')
        builder = table.new_batch_write_builder().overwrite()
        with ExitStack() as resources:
            writer = builder.new_write()
            resources.callback(writer.close)
            commit = builder.new_commit()
            resources.callback(commit.close)
            for batch in reader:
                writer.write_arrow(self._transform(batch, definition))
            commit.commit(writer.prepare_commit(), snapshot_properties={
                _SOURCE_SNAPSHOT: str(snapshot_id) if snapshot_id is not None else 'empty'})
