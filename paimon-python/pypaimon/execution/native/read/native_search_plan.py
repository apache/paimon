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

"""Search factories. SDK scans, plans, splits, readers and hits stay in Rust."""


from pypaimon.common.predicate import Predicate


def _and(previous, predicate):
    # Rust validates each original field before folding constants.
    return predicate if previous is None else Predicate('and', None, None, [previous, predicate])


def with_filter(request, predicate):
    request._filter = _and(request._filter, predicate)


def with_partition_filter(request, predicate):
    request._partition_filter = _and(request._partition_filter, predicate)


def configure_search(native, request):
    if request._table.is_snapshot_pinned():
        native.with_snapshot(request._table.resolve_snapshot())
    if request._partition_filter is not None:
        native.with_partition_filter(request._partition_filter)
    if request._filter is not None:
        native.with_filter(request._filter)
    return native


def new_vector_scan(request):
    from pypaimon.execution.native.read.native_vector_search import _native_vector_builder
    native = _native_vector_builder(request, request._native_batch_search)
    if getattr(request, '_multi_vector', None) is not None:
        native.with_multi_vector(request._multi_vector)
    return native.new_vector_search_scan()


def new_vector_read(request):
    from pypaimon.execution.native.read.native_vector_search import vector_query
    return vector_query(request).new_vector_search_read()


def execute_vector(request):
    from pypaimon.execution.native.read.native_vector_search import vector_query
    return vector_query(request).execute()


def new_batch_vector_read(request):
    from pypaimon.execution.native.read.native_vector_search import batch_vector_query
    return batch_vector_query(request).new_batch_vector_search_read()


def execute_batch_vector(request):
    from pypaimon.execution.native.read.native_vector_search import batch_vector_query
    return batch_vector_query(request).execute()


def new_full_text_scan(request):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    return _native_full_text_builder(request).new_full_text_scan()


def new_full_text_read(request):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    return _native_full_text_builder(request).new_full_text_read()


def execute_full_text(request):
    from pypaimon.execution.native.read.native_full_text_search import _native_full_text_builder
    return _native_full_text_builder(request).execute()


def execute_hybrid(builder, executor):
    from pypaimon.execution.native.runtime import unsupported_native
    from pypaimon.execution.native.read.native_hybrid_search import native_hybrid_search
    if not _standard_hybrid_builder(builder):
        unsupported_native('custom hybrid search hooks')
    return native_hybrid_search(builder, executor=executor)


def route_builders(builder):
    from pypaimon.execution.native.read.native_hybrid_search import native_hybrid_routes
    return native_hybrid_routes(builder)


def rank(builder, results):
    from pypaimon.execution.native.read.native_hybrid_search import rank_hybrid_results
    return rank_hybrid_results(builder, results)


def _standard_hybrid_builder(builder):
    from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl
    # Instance and subclass hooks own their execution protocol. Native cannot
    # replace them, and copying their owner would change observable side effects.
    return type(builder) is HybridSearchBuilderImpl and not any(name in vars(builder) for name in (
        'route_builders', 'to_route_result', 'rank'))
