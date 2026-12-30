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

"""Arrow transport for Rust's postpone bucket statistics and planning."""

from functools import cached_property

import pyarrow as pa

from pypaimon.execution.native.table import _native_table
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.write.bucket_plan import PostponeBucketPlan


def _plan_dict(plan):
    # Both Core and Python use positional columns. Partition keys may be
    # called total_buckets, row_count or data_size.
    columns = [column.to_pylist() for column in plan.columns]
    return {tuple(column[row] for column in columns[:-1]): columns[-1][row]
            for row in range(plan.num_rows)}


class _ArrowBucketPlan(PostponeBucketPlan):
    """Keep the positional Rust plan across Ray tasks until a mapping is requested."""

    def __init__(self, batch):
        self._batch = batch

    def to_arrow(self, table):
        return self._batch

    @cached_property
    def _num_buckets(self):
        return _plan_dict(self._batch)


class NativePostponeBucketPlanner:
    """Keep Python plans serializable while Rust evaluates all input rows."""

    def __init__(self, table, known_num_buckets=None):
        self.table = table
        self._planner = None
        native_table = _native_table(table)
        if known_num_buckets is None:
            known_num_buckets = self._load_bucket_metadata(table, native_table)
        self._plan = (known_num_buckets if isinstance(known_num_buckets, PostponeBucketPlan)
                      else PostponeBucketPlan(known_num_buckets))
        self._prepare(native_table)

    # Legacy attributes are introspection only. Rust configures the planner.
    @cached_property
    def default_bucket_num(self):
        return self.table.options.postpone_default_bucket_num()

    @cached_property
    def max_num_buckets(self):
        return self.table.options.postpone_batch_write_fixed_bucket_max_parallelism()

    @cached_property
    def target_row_num_per_bucket(self):
        if self.default_bucket_num is None:
            return self.table.options.postpone_target_row_num_per_bucket()

    @cached_property
    def target_size_per_bucket(self):
        if self.default_bucket_num is None and self.target_row_num_per_bucket is None:
            return self.table.options.postpone_target_size_per_bucket()

    def _prepare(self, native_table=None):
        from pypaimon_rust.datafusion import PostponeBucketPlanner
        if native_table is None:
            native_table = _native_table(self.table)
        self._planner = PostponeBucketPlanner(
            native_table.schema(), self._plan.to_arrow(self.table))

    def _ensure_planner(self):
        if self._planner is None:
            self._prepare()
        return self._planner

    def current_plan(self):
        self._plan = _ArrowBucketPlan(self._ensure_planner().current_plan())
        return self._plan

    def partition_statistics(self, data):
        stats = pa.Table.from_batches([self._ensure_planner().input_statistics(data)])
        # Ray needs unique names even when a partition key is called row_count.
        return stats.rename_columns([str(i) for i in range(stats.num_columns)])

    def combine_statistics(self, batches):
        schema = self._statistics_schema()
        # Ray uses positional names to allow partition keys named row_count or data_size.
        partials = (pa.RecordBatch.from_arrays(batch.columns, schema=schema)
                    for table in batches for batch in table.to_batches())
        return pa.RecordBatchReader.from_batches(schema, partials)

    def input_partition_stats(self, data):
        # Only the standalone mapping API needs Python keys. Ray passes the
        # positional batches directly to Core, which combines worker totals.
        stats = self._ensure_planner().input_statistics(data)
        return {tuple(row[:-2]): row[-2:] for row in zip(*(column.to_pylist() for column in stats.columns))}

    def _statistics_schema(self):
        fields = [self.table.field_dict[name] for name in self.table.partition_keys]
        schema = PyarrowFieldParser.from_paimon_schema(fields)
        schema = schema.append(pa.field('row_count', pa.int64(), nullable=False))
        schema = schema.append(pa.field('data_size', pa.int64(), nullable=False))
        return schema

    def plan(self, partition_stats):
        if not isinstance(partition_stats, (pa.RecordBatch, pa.RecordBatchReader, pa.Table)):
            partition_stats = self._statistics_batch(partition_stats)
        self._plan = _ArrowBucketPlan(self._ensure_planner().plan(partition_stats))
        return self._plan

    def _statistics_batch(self, partition_stats):
        schema = self._statistics_schema()
        partitions = list(partition_stats)
        if any(len(partition) != len(schema) - 2 for partition in partitions):
            raise ValueError('Input statistics partition arity does not match the table schema')
        columns = [pa.array([partition[i] for partition in partitions], type=field.type)
                   for i, field in enumerate(list(schema)[:-2])]
        columns.extend([
            pa.array([partition_stats[partition][i] for partition in partitions], type=pa.int64())
            for i in range(2)])
        return pa.RecordBatch.from_arrays(columns, schema=schema)

    def __getstate__(self):
        state = dict(self.__dict__)
        state['_planner'] = None
        return state

    @staticmethod
    def _load_bucket_metadata(table, native_table=None):
        # Writer restoration uses the catalog's write identity. Query plans
        # would add SELECT rules and can combine different physical layouts.
        if native_table is None:
            native_table = _native_table(table)
        plan = native_table.new_postpone_fixed_bucket_write_builder().resolve_bucket_plan()
        # A partition key may itself be called total_buckets. Keep the
        # positional schema used by the Core plan and with_bucket_plan input.
        return _ArrowBucketPlan(plan)
