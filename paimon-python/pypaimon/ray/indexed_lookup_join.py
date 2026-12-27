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

"""Batch index lookups driven by a Ray Dataset at one Paimon snapshot."""

from contextlib import closing

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.schema.data_types import PyarrowFieldParser


def _prepare_lookup(table, key):
    return table._read_builder_type.indexed_lookup().prepare_lookup(table, key)


def _contains_null_type(dtype):
    if pa.types.is_null(dtype):
        return True
    if pa.types.is_dictionary(dtype):
        return _contains_null_type(dtype.value_type)
    return any(_contains_null_type(dtype.field(index).type) for index in range(dtype.num_fields))


def _output_schema(source_schema, table, source_on, lookup_on, projection):
    if len(set(source_schema.names)) != len(source_schema.names):
        raise ValueError("Source column names must be unique")
    lookup_schema = PyarrowFieldParser.from_paimon_schema(table.fields)
    if source_on not in source_schema.names:
        raise ValueError("Source key {!r} is not a column".format(source_on))
    if source_schema.field(source_on).type != lookup_schema.field(lookup_on).type:
        raise ValueError("Source and lookup key types must match exactly")
    if any(_contains_null_type(field.type) for field in source_schema if field.name != source_on):
        raise ValueError("Source must declare concrete payload types; supply Arrow blocks with an explicit schema")
    if (not projection or len(set(projection)) != len(projection)
            or lookup_on not in projection or not set(projection).issubset(lookup_schema.names)):
        raise ValueError("lookup_projection must contain unique table columns including the lookup key")
    payload = [name for name in projection if name != lookup_on]
    if set(payload).intersection(source_schema.names):
        raise ValueError("Source and lookup non-key column names must not collide")
    return pa.schema(list(source_schema) + [lookup_schema.field(name) for name in payload])


class _LookupBatch:
    """One actor owns a fixed read view and its index metadata."""

    def __init__(self, table, source_schema, source_on, lookup_on, projection,
                 lookup_filter, output_batch_size):
        self.table = table
        self.source_schema = source_schema
        self.source_on = source_on
        self.lookup_on = lookup_on
        self.projection = projection
        self.lookup_filter = lookup_filter
        self.output_batch_size = output_batch_size
        self.output_schema = _output_schema(source_schema, table, source_on, lookup_on, projection)
        self.predicates = table.new_read_builder().new_predicate_builder()
        self.scanner = table._read_builder_type.indexed_lookup().LookupIndex(table, lookup_on)

    def __call__(self, batch):
        if batch.schema != self.source_schema:
            if (batch.schema.names != self.source_schema.names
                    or batch.schema.field(self.source_on).type != self.source_schema.field(self.source_on).type):
                raise ValueError("Source schema or key type changed during indexed_lookup_join")
            try:
                compatible = pa.unify_schemas([self.source_schema, batch.schema])
            except (pa.ArrowInvalid, pa.ArrowTypeError) as error:
                raise ValueError("Source schema or key type changed during indexed_lookup_join") from error
            # Every actor must retain the driver's schema, including already emitted blocks.
            if compatible != self.source_schema:
                raise ValueError("Source schema or key type changed during indexed_lookup_join")
            batch = batch.cast(self.source_schema)
        keys = pc.unique(pc.drop_null(batch[self.source_on])).to_pylist()
        if not keys:
            yield self.output_schema.empty_table()
            return
        key_filter = self.predicates.is_in(self.lookup_on, keys)
        predicate = (key_filter if self.lookup_filter is None else
                     PredicateBuilder.and_predicates([key_filter, self.lookup_filter]))
        builder = self.table.new_read_builder().with_filter(predicate).with_projection(self.projection)
        # Only the proven key index selects candidates; other filters are checked on data.
        splits = self.scanner.plan(builder, key_filter).splits()
        left = pa.table({"key": batch[self.source_on], "source_row": pa.array(range(batch.num_rows))})
        with closing(builder.new_read().to_arrow_batch_reader(splits)) as reader:
            for record_batch in reader:
                lookup = pa.Table.from_batches([record_batch])
                right = pa.table({"key": lookup[self.lookup_on],
                                  "lookup_row": pa.array(range(lookup.num_rows))})
                pairs = left.join(right, keys="key", join_type="inner")
                # Join row positions so nested payload columns need no Arrow join support.
                for start in range(0, pairs.num_rows, self.output_batch_size):
                    positions = pairs.slice(start, self.output_batch_size)
                    source_rows = batch.take(positions["source_row"])
                    lookup_rows = lookup.drop([self.lookup_on]).take(positions["lookup_row"])
                    yield pa.Table.from_arrays(source_rows.columns + lookup_rows.columns,
                                               schema=self.output_schema)

    def close(self):
        if self.scanner is not None:
            self.scanner.close()
            self.scanner = None

    def __del__(self):
        if getattr(self, "scanner", None) is not None:
            self.close()


def indexed_lookup_join(source, lookup_table, catalog_options, *, source_on, lookup_on,
                        lookup_projection=None, lookup_filter=None, batch_size=1024,
                        concurrency=1, output_batch_size=4096):
    """Inner-join a Ray Dataset to a completely indexed data-evolution table.

    Requires Ray 2.50 or later for lazy result composition.

    Source payload types must be concrete, including nested fields. Unknown
    null types raise up front; use Arrow blocks with an explicit shared schema.

    Both keys must be single integer or string columns of the same type. The
    result retains source columns and lookup non-key columns, with SQL equality
    semantics: duplicate matches multiply and NULL keys do not match. Column
    names must not collide. ``lookup_filter`` is a Paimon Predicate evaluated
    together with the lookup keys; projections must retain the lookup key.

    The lookup snapshot is fixed when this function is called. Missing, stale,
    disabled or incomplete indexes raise instead of repeatedly scanning an
    unindexed tail. Use a normal Ray join for those tables. ``batch_size`` bounds
    source rows per lookup; ``output_batch_size`` bounds emitted batches, but
    high-fanout keys can still require substantial memory within a worker.
    """
    from pypaimon.catalog.catalog_factory import CatalogFactory
    from pypaimon.ray.ray_paimon import _require_ray_data
    from packaging.version import Version

    ray_data = _require_ray_data()
    import ray
    if Version(ray.__version__) < Version("2.50.0"):
        raise ValueError("indexed_lookup_join requires Ray 2.50 or later for lazy Dataset.union")
    if not isinstance(source, ray_data.Dataset):
        raise TypeError("source must be a Ray Dataset")
    for name, value in (("batch_size", batch_size), ("concurrency", concurrency),
                        ("output_batch_size", output_batch_size)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("{} must be a positive integer".format(name))
    if not isinstance(source_on, str) or not isinstance(lookup_on, str):
        raise ValueError("source_on and lookup_on must each name one column")
    if lookup_filter is not None and not isinstance(lookup_filter, Predicate):
        raise TypeError("lookup_filter must be a Paimon Predicate")
    table = _prepare_lookup(CatalogFactory.create(catalog_options).get_table(lookup_table), lookup_on)
    projection = table.field_names if lookup_projection is None else list(lookup_projection)
    source_schema = source.schema()
    if source_schema is not None and not isinstance(source_schema.base_schema, pa.Schema):
        import pandas as pd

        pandas_schema = source_schema.base_schema
        # Ray converts pandas blocks to Arrow before invoking this identity map.
        source = source.map_batches(lambda batch: batch, batch_format="pyarrow")
        source_schema = source.schema()
        if source_schema is None or not isinstance(source_schema.base_schema, pa.Schema):
            # Ray skips the map for empty blocks; recover their declared dtypes.
            empty = pd.DataFrame({name: pd.Series(dtype=dtype)
                                  for name, dtype in zip(pandas_schema.names, pandas_schema.types)})
            source_schema = pa.Schema.from_pandas(empty, preserve_index=False)
        else:
            source_schema = source_schema.base_schema
    elif source_schema is not None:
        source_schema = source_schema.base_schema
    if not isinstance(source_schema, pa.Schema):
        raise ValueError("source must have an Arrow schema, including when empty")
    schema = _output_schema(source_schema, table, source_on, lookup_on, projection)
    result = source.map_batches(
        _LookupBatch, batch_format="pyarrow", batch_size=batch_size, concurrency=concurrency,
        fn_constructor_args=(table, source_schema, source_on, lookup_on, projection,
                             lookup_filter, output_batch_size))
    # Ray may skip map_batches entirely for an empty source; retain its join schema.
    return result.union(ray_data.from_arrow(schema.empty_table()))
