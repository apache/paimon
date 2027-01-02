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

from pypaimon.execution.native.read.search_result import to_native_scored_result
from pypaimon.execution.native.table import _native_table, _options_to_native
from pypaimon.execution.native.read.native_search_plan import configure_search


def _native_builder(builder):
    table = builder._table
    builder._validate_search()
    if builder._execution is not None:
        return builder._execution
    native = _native_table(table).new_hybrid_search_builder()
    native.with_limit(builder._limit).with_ranker(builder._ranker)
    for route in builder._routes:
        options = _options_to_native(route.options)
        if route.is_vector():
            native.add_vector_route(route.field_name, route.vector, route.limit, route.weight, options)
        else:
            native.add_full_text_route(route.field_name, route.full_text_query, route.limit, route.weight, options)
    builder._execution = configure_search(native, builder)
    return builder._execution


def native_hybrid_search(builder, executor=None):
    """Core owns one snapshot, routes and fusion for the complete query."""
    native = _native_builder(builder)
    return native.execute() if executor is None else native.execute(executor=executor)


def native_hybrid_routes(builder):
    return _native_builder(builder).route_builders()


def native_route_result(route, result):
    from pypaimon_rust import HybridSearchRouteResult
    return HybridSearchRouteResult(route.route(), to_native_scored_result(result, default_score=0.0))


def rank_hybrid_results(builder, route_results):
    """Fuse supplied scores without table access or validation of unused queries."""
    from pypaimon_rust import HybridSearchRouteResult
    from pypaimon_rust.datafusion import HybridSearchRanker, HybridSearchWeightedResult
    from pypaimon.table.source.hybrid_search_builder import MRR_RANKER, RRF_RANKER, WEIGHTED_SCORE_RANKER

    ranker = {
        RRF_RANKER: HybridSearchRanker.RRF,
        MRR_RANKER: HybridSearchRanker.MRR,
        WEIGHTED_SCORE_RANKER: HybridSearchRanker.WEIGHTED_SCORE,
    }[builder._ranker]
    results = [
        item if isinstance(item, HybridSearchRouteResult) else
        HybridSearchWeightedResult(to_native_scored_result(item.result, default_score=0.0), item.route.weight)
        for item in route_results
    ]
    return ranker.rank(results, builder._limit)
