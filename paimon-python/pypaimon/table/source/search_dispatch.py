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

"""Coordinate search execution and transport without coupling the backends.

The selected backend consumes ordinary snapshot-and-split plans, including
transported plans. An execution error never triggers another search.
"""

from pypaimon.common.native_support import require_native, unsupported_native


def _native_requested(builder):
    table = getattr(builder, '_table', None)
    return table is not None and table.options.native_read_enabled()


def create_vector_scan(builder, execution, batch=False):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_search_plan import native_vector_scan
        return require_native(native_vector_scan(builder, batch), 'this vector search scan')
    from pypaimon.execution.python.read.search.factories import new_vector_scan
    return new_vector_scan(execution)


def create_vector_read(builder, batch=False):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_search_plan import native_vector_read
        return require_native(native_vector_read(builder, batch), 'this vector search read')
    from pypaimon.execution.python.read.search.factories import new_batch_vector_read, new_vector_read
    return new_batch_vector_read(builder) if batch else new_vector_read(builder)


def create_full_text_scan(builder, execution):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_search_plan import native_full_text_scan
        return require_native(native_full_text_scan(builder), 'this full-text search scan')
    from pypaimon.execution.python.read.search.factories import new_full_text_scan
    return new_full_text_scan(execution)


def create_full_text_read(builder, execution):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_search_plan import native_full_text_read
        return require_native(native_full_text_read(builder), 'this full-text search read')
    from pypaimon.execution.python.read.search.factories import new_full_text_read
    return new_full_text_read(execution)


def execute_vector_search(builder, queries, batch=False):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_vector_search import try_native_vector_search
        return require_native(try_native_vector_search(builder, queries, batch), 'this vector search')
    reader = builder.new_batch_vector_search_read() if batch else builder.new_vector_search_read()
    plan = builder.new_vector_search_scan().scan()
    return reader.read_batch_plan(plan) if batch else reader.read_plan(plan)


def execute_full_text_search(builder):
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_full_text_search import try_native_full_text_search
        return require_native(try_native_full_text_search(builder), 'this full-text search')
    return builder.new_full_text_read().read_plan(builder.new_full_text_scan().scan())


def _standard_hybrid_builder(builder):
    from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl
    # Instance and subclass hooks own their execution protocol. Native cannot
    # replace them, and copying their owner would change observable side effects.
    return type(builder) is HybridSearchBuilderImpl and not any(name in vars(builder) for name in (
        'route_builders', 'to_route_result', 'rank', '_new_vector_search_builder', '_new_full_text_search_builder'))


def execute_hybrid_search(builder, executor=None):
    if _native_requested(builder):
        if not _standard_hybrid_builder(builder):
            unsupported_native('custom hybrid search hooks')
        from pypaimon.execution.native.read.native_hybrid_search import try_native_hybrid_search
        result = (try_native_hybrid_search(builder) if executor is None else
                  try_native_hybrid_search(builder, executor=executor))
        return require_native(result, 'this hybrid search')
    from pypaimon.execution.python.read.search.hybrid_search import execute
    return execute(builder, executor)


def hybrid_route_builders(builder):
    from pypaimon.catalog.table_query_auth import reject_search_under_query_auth
    reject_search_under_query_auth(builder._table)
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_hybrid_search import try_native_hybrid_routes
        return require_native(try_native_hybrid_routes(builder), 'these hybrid search routes')
    from pypaimon.execution.python.read.search.hybrid_search import route_builders
    return route_builders(builder)


def rank_hybrid_results(builder, route_results):
    builder._validate_search()
    if _native_requested(builder):
        from pypaimon.execution.native.read.native_hybrid_search import rank_hybrid_results as rank
    else:
        from pypaimon.execution.python.read.search.hybrid_search import rank
    return rank(builder, route_results)
