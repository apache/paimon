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

"""Local vector search through the Rust core Scan -> Plan -> Read path."""

from pypaimon.execution.native.table import _native_table, _options_to_native
from pypaimon.execution.native.read.builder import _with_snapshot, configure_search_filters
from pypaimon.execution.native.read.native_search_plan import _result


def _native_vector_builder(builder, batch=False):
    table = builder._table
    native_table = _native_table(table)
    native = (native_table.new_batch_vector_search_builder() if batch else
              native_table.new_vector_search_builder())
    native = _with_snapshot(table, native, search=builder)
    if builder._vector_column is not None:
        native.with_vector_column(builder._vector_column.name)
    native.with_limit(builder._limit).with_options(_options_to_native(builder._options))
    return configure_search_filters(native, builder)


def _set_native_query(native, builder, queries, batch):
    if batch:
        native.with_query_vectors(queries)
    elif getattr(builder, '_multi_vector', None) is not None:
        native.with_multi_vector(builder._multi_vector)
    else:
        native.with_query_vector(queries)


def native_vector_search(builder, queries, batch=False):
    native = _native_vector_builder(builder, batch)
    table = builder._table
    _set_native_query(native, builder, queries, batch)
    result = native.execute()
    primary_key = builder._is_primary_key_vector_search()
    if batch:
        return [_result(table, item, primary_key) for item in result]
    return _result(table, result, primary_key)
