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

"""Local full-text search delegated to Rust core."""

from pypaimon.execution.native.table import _native_table
from pypaimon.execution.native.read.builder import _with_snapshot, configure_search_filters
from pypaimon.execution.native.read.native_search_plan import _result


def _native_full_text_builder(builder):
    table = builder._table
    native = _with_snapshot(table, _native_table(table).new_full_text_search_builder(), search=builder)
    native.with_query(builder._text_columns()[0].name, builder._query)
    # Check before NULL folding can turn a mixed predicate into a partition-only filter.
    if builder._filter is not None and native.is_primary_key_search():
        raise NotImplementedError("Primary-key full-text search does not support non-partition filters yet.")
    if builder._limit is not None:
        native.with_limit(builder._limit)
    return configure_search_filters(native, builder)


def native_full_text_search(builder):
    native = _native_full_text_builder(builder)
    table = builder._table
    primary_key = native.is_primary_key_search()
    result = native.execute()
    return _result(table, result, primary_key)
