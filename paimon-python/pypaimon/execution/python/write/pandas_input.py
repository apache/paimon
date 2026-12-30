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

"""Convert only the Pandas columns requested by the selected writer."""

import pyarrow as pa


def transport_schema(schema, required):
    if required is None:
        return schema
    required = set(required)
    return pa.schema([field if field.name in required else field.with_nullable(True)
                      for field in schema], metadata=schema.metadata)


def pandas_write_batch(dataframe, schema, table_schema, routing, required):
    # Convert the selected fields first so a named DataFrame index can supply
    # a selected value. Ignored events are checked by the writer after conversion.
    batch = pa.RecordBatch.from_pandas(dataframe, schema=transport_schema(schema, required))
    selected = set(schema.names)
    missing = set(routing) - selected
    if not missing or schema.names == table_schema.names:
        return batch

    extra_schema = pa.schema([field.with_nullable(True) for field in table_schema if field.name in missing])
    extra = pa.RecordBatch.from_pandas(dataframe, schema=extra_schema)
    columns = dict(zip(batch.schema.names, batch.columns))
    columns.update(zip(extra.schema.names, extra.columns))
    # Fill the transport layout without accessing unwritten payloads.
    fields = [field if field.name in selected else field.with_nullable(True) for field in table_schema]
    arrays = [columns[field.name] if field.name in columns else pa.nulls(batch.num_rows, field.type)
              for field in fields]
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=table_schema.metadata))
