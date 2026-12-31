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
from pypaimon.execution.native.read.builder import _predicate_to_native, _with_snapshot, configure_search_filters


def _native_builder(builder):
    table = builder._table
    builder._validate_search()
    native = _with_snapshot(table, _native_table(table).new_hybrid_search_builder())
    native.with_limit(builder._limit).with_ranker(builder._ranker)
    for route in builder._routes:
        options = _options_to_native(route.options)
        if route.is_vector():
            native.add_vector_route(route.field_name, route.vector, route.limit, route.weight, options)
        else:
            native.add_full_text_route(route.field_name, route.full_text_query, route.limit, route.weight, options)
    return configure_search_filters(native, builder)


def native_hybrid_search(builder, executor=None):
    """Core owns one snapshot, routes and fusion for the complete query."""
    native = _native_builder(builder)
    return native.execute() if executor is None else native.execute(executor=executor)


def native_hybrid_routes(builder):
    from pypaimon.table.source.hybrid_search_builder import HybridSearchRouteBuilder

    captured = _native_builder(builder).route_builders()
    return [HybridSearchRouteBuilder(route, _RouteSearch(handle.search_builder()))
            for route, handle in zip(builder._routes, captured)]


class _RouteSearch:
    """Keep the captured Rust builder live across mutations, reads and worker transport."""

    def __init__(self, builder):
        self._builder = builder

    def execute_local(self):
        return self._builder.execute()

    def with_filter(self, predicate):
        if predicate is not None:
            self._builder.with_filter(_predicate_to_native(predicate))
        return self

    def with_partition_filter(self, predicate):
        if predicate is not None:
            self._builder.with_partition_filter(_predicate_to_native(predicate))
        return self

    def with_options(self, options):
        self._builder.with_options(_options_to_native(options))
        return self

    def with_option(self, key, value):
        return self.with_options({key: value})

    def with_limit(self, limit):
        self._builder.with_limit(limit)
        return self

    def with_query(self, field_name, query):
        self._builder.with_query(field_name, query)
        return self

    def with_vector_column(self, name):
        self._builder.with_vector_column(name)
        return self

    def with_query_vector(self, vector):
        self._builder.with_query_vector(vector)
        return self

    def with_multi_vector(self, vectors):
        self._builder.with_multi_vector(vectors)
        return self

    def __getattr__(self, name):
        if name.startswith("new_"):
            return getattr(self._builder, name)
        raise AttributeError(name)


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
    return ranker.rank(weighted, builder._limit)
