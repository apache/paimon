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
from pypaimon.execution.python.common import table_options as py_options


def write_value_schema(table, schema):
    """Java's KV value type can persist DELETEs with only keys and sequence."""
    from pypaimon.execution.python.common.table_options import MergeEngine

    if (not table.is_primary_key_table or table.cross_partition_update
            or table.options.get(py_options.MERGE_ENGINE) != MergeEngine.DEDUPLICATE):
        return schema
    required = set(table.primary_keys + py_options.sequence_field(table.options))
    return pa.schema([field if field.name in required else field.with_nullable(True)
                      for field in schema], metadata=schema.metadata)


def pandas_write_schema(table, schema):
    """Keep ignored events available for the normal row-kind NULL checks."""
    if table is None or not table.is_primary_key_table:
        return schema
    schema = write_value_schema(table, schema)
    options = table.options
    raw = options.to_map()
    if (raw.get('rowkind.field') is None
            or not (py_options.ignore_delete(options)
                    or str(raw.get('ignore-update-before', 'false')).lower() == 'true')):
        return schema
    # Pandas checks top-level NOT NULL before Arrow reaches the writer. Only
    # relax the transport; the declared schema and nested fields stay intact.
    return pa.schema([field.with_nullable(True) for field in schema], metadata=schema.metadata)
