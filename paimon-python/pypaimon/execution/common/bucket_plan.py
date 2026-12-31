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

"""Arrow transport for per-partition bucket counts and statistics."""

import pyarrow as pa

from pypaimon.schema.data_types import PyarrowFieldParser


def _partition_schema(table):
    return PyarrowFieldParser.from_paimon_schema([table.field_dict[name] for name in table.partition_keys])


def _partition_columns(values, schema, label):
    if any(len(partition) != len(schema) for partition in values):
        raise ValueError(f'{label} partition arity does not match the table schema')
    return [pa.array([partition[i] for partition in values], type=field.type)
            for i, field in enumerate(schema)]


def bucket_plan_batch(table, plan):
    schema = _partition_schema(table)
    columns = _partition_columns(plan, schema, 'Bucket plan')
    if any(isinstance(count, bool) or not isinstance(count, int)
           or not 0 < count <= 2147483647 for count in plan.values()):
        raise ValueError('Bucket plan total_buckets must be a positive 32-bit integer')
    schema = schema.append(pa.field('total_buckets', pa.int32(), nullable=False))
    columns.append(pa.array(list(plan.values()), type=pa.int32()))
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def statistics_schema(table):
    schema = _partition_schema(table).append(pa.field('row_count', pa.int64(), nullable=False))
    return schema.append(pa.field('data_size', pa.int64(), nullable=False))


def statistics_batch(schema, stats):
    columns = _partition_columns(stats, list(schema)[:-2], 'Input statistics')
    columns.extend(pa.array([value[i] for value in stats.values()], type=pa.int64()) for i in range(2))
    return pa.RecordBatch.from_arrays(columns, schema=schema)
