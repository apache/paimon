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

"""Transport hybrid queries, captured routes and weighted results to Rust Core."""

from pypaimon.execution.native.read.native_search_plan import NativeScoredResult, to_native_scored_result
from pypaimon.execution.native.table import _native_table, _options_to_native
from pypaimon.execution.native.read.builder import _with_snapshot, configure_search_filters


def _native_builder(builder, executor=None):
    table = builder._table
    builder._validate_search()
    if executor is not None and not table.options.data_evolution_enabled():
        raise ValueError('Distributed search supports only data-evolution tables')
    native = _with_snapshot(table, _native_table(table).new_hybrid_search_builder())
    native.with_limit(builder._limit).with_ranker(builder._ranker)
    for route in builder._routes:
        options = _options_to_native(route.options)
        if route.is_vector():
            native.add_vector_route(route.field_name, route.vector, route.limit, route.weight, options)
        else:
            native.add_full_text_route(route.field_name, route.full_text_query, route.limit, route.weight, options)
    return table, configure_search_filters(native, builder)


def native_hybrid_search(builder, executor=None):
    """Core owns one snapshot, routes and fusion for the complete query."""
    table, native = _native_builder(builder, executor)
    if executor is None:
        result = native.execute()
    else:
        from pypaimon.execution.native.read.search_execution import native_task_executor
        callback = native_task_executor(table, executor)
        try:
            result = native._execute_with_executor(callback)
        finally:
            callback.cancel()
            callback.raise_if_failed()
    return NativeScoredResult(result)


def native_hybrid_routes(builder):
    _, native = _native_builder(builder)
    return _captured_routes(builder, native)


def _captured_routes(builder, native):
    from pypaimon.table.source.hybrid_search_builder import HybridSearchRouteBuilder

    routes = []
    for route, native_route in zip(builder._routes, native.route_builders()):
        search = (builder._new_vector_search_builder(route) if route.is_vector() else
                  builder._new_full_text_search_builder(route))
        # Keep the Rust snapshot on the route, including an explicitly empty read.
        search._native_snapshot = native_route.snapshot()
        routes.append(HybridSearchRouteBuilder(route, search))
    return routes


def rank_hybrid_results(builder, route_results):
    """Fuse supplied scores without table access or validation of unused queries."""
    from pypaimon_rust.datafusion import HybridSearchRanker, HybridSearchWeightedResult
    from pypaimon.table.source.hybrid_search_builder import MRR_RANKER, RRF_RANKER, WEIGHTED_SCORE_RANKER

    ranker = {
        RRF_RANKER: HybridSearchRanker.RRF,
        MRR_RANKER: HybridSearchRanker.MRR,
        WEIGHTED_SCORE_RANKER: HybridSearchRanker.WEIGHTED_SCORE,
    }[builder._ranker]
    weighted = [
        HybridSearchWeightedResult(to_native_scored_result(item.result, default_score=0.0), item.route.weight)
        for item in route_results
    ]
    return NativeScoredResult(ranker.rank(weighted, builder._limit))
