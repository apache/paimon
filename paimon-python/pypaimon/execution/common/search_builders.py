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


"""Fluent search requests shared by both execution backends."""

from math import isfinite
from typing import List, Optional

from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
from pypaimon.table.source.batch_vector_search_builder import BatchVectorSearchBuilder
from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilder
from pypaimon.table.source.hybrid_search_builder import (
    HybridSearchBuilder, HybridSearchRoute, HybridSearchRouteBuilder, HybridSearchRouteResult,
    RRF_RANKER, _normalize_ranker,
)
from pypaimon.table.source.vector_search_builder import VectorSearchBuilder
from pypaimon.table.table import Table


class SearchFilters:
    """Let the execution backend classify filters against its table schema."""

    _execution = None

    def __getstate__(self):
        # Workers rebuild the local SDK builder from the captured request.
        return {key: value for key, value in vars(self).items() if key != '_execution'}

    def _changed(self):
        # Previously issued scans and readers keep their captured configuration.
        self._execution = None
        return self

    def with_filter(self, predicate):
        if predicate is not None:
            self._table._search.with_filter(self, predicate)
        return self._changed()

    def with_partition_filter(self, partition_filter):
        if partition_filter is not None:
            self._table._search.with_partition_filter(self, partition_filter)
        return self._changed()


class AbstractVectorSearchBuilderImpl(SearchFilters):
    """Shared state and filter/partition handling for the vector search builders."""

    _native_batch_search = False

    def __init__(self, table):
        self._table = table
        self._limit = 0
        self._vector_column = None
        self._filter = None
        self._partition_filter = None
        self._options = {}

    def with_limit(self, limit):
        # type: (int) -> VectorSearchBuilder
        self._limit = limit
        return self._changed()

    def with_vector_column(self, name):
        # type: (str) -> VectorSearchBuilder
        field_dict = {f.name: f for f in self._table.fields}
        if name not in field_dict:
            raise ValueError("Vector column '%s' not found in table schema" % name)
        self._vector_column = field_dict[name]
        return self._changed()

    def with_option(self, key, value):
        # type: (str, str) -> VectorSearchBuilder
        return self.with_options({key: value})

    def with_options(self, options):
        # type: (dict) -> VectorSearchBuilder
        if options is not None:
            self._options.update(options)
        return self._changed()

    def new_vector_search_scan(self):
        search = self._table._search
        if self._vector_column is None:
            raise ValueError("Vector column must be set via with_vector_column()")
        return search.new_vector_scan(self)


class VectorSearchBuilderImpl(AbstractVectorSearchBuilderImpl, VectorSearchBuilder):
    """Implementation for VectorSearchBuilder."""

    def __init__(self, table):
        super().__init__(table)
        self._query_vector = None
        self._multi_vector = None

    def with_query_vector(self, vector):
        # type: (list) -> VectorSearchBuilder
        self._query_vector = vector
        self._multi_vector = None
        return self._changed()

    def with_multi_vector(self, vectors):
        try:
            query = tuple(tuple(vector) for vector in vectors)
            valid = (query and query[0] and all(len(vector) == len(query[0]) for vector in query)
                     and all(isfinite(value) for vector in query for value in vector))
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("A query matrix requires numeric vectors with finite coordinates.") from exc
        if not valid:
            raise ValueError("A query matrix requires non-empty, equally sized vectors with finite coordinates.")
        self._multi_vector = query
        self._query_vector = None
        return self._changed()

    def execute_local(self):
        return self._table._search.execute_vector(self)

    def new_vector_search_read(self):
        search = self._table._search
        if self._limit <= 0:
            raise ValueError("Limit must be positive, set via with_limit()")
        if self._vector_column is None:
            raise ValueError("Vector column must be set via with_vector_column()")
        if self._query_vector is None and self._multi_vector is None:
            raise ValueError("Query must be set via with_query_vector() or with_multi_vector()")
        return search.new_vector_read(self)


class BatchVectorSearchBuilderImpl(AbstractVectorSearchBuilderImpl,
                                   BatchVectorSearchBuilder):
    """Implementation for BatchVectorSearchBuilder."""

    _native_batch_search = True

    def __init__(self, table):
        super().__init__(table)
        self._query_vectors = None

    def with_query_vectors(self, vectors):
        # type: (list) -> BatchVectorSearchBuilder
        self._query_vectors = vectors
        return self._changed()

    def execute_batch_local(self):
        return self._table._search.execute_batch_vector(self)

    def new_batch_vector_search_read(self):
        search = self._table._search
        if self._limit <= 0:
            raise ValueError("Limit must be positive, set via with_limit()")
        if self._vector_column is None:
            raise ValueError("Vector column must be set via with_vector_column()")
        if not self._query_vectors:
            raise ValueError(
                "Query vectors must be set via with_query_vectors()")
        return search.new_batch_vector_read(self)


class FullTextSearchBuilderImpl(SearchFilters, FullTextSearchBuilder):
    """Implementation for FullTextSearchBuilder."""

    def __init__(self, table: Table):
        self._table = table
        self._limit: int = 0
        self._field_name: Optional[str] = None
        self._query: Optional[str] = None
        self._partition_filter = None
        self._filter = None

    def with_limit(self, limit: int) -> 'FullTextSearchBuilder':
        self._limit = limit
        return self._changed()

    def _validate_limit(self):
        if self._limit <= 0:
            raise ValueError("Limit must be positive, set via with_limit()")

    def execute_local(self) -> GlobalIndexResult:
        search = self._table._search
        self._validate_limit()
        return search.execute_full_text(self)

    def with_query(self, field_name: str, query: str) -> 'FullTextSearchBuilder':
        self._field_name = field_name
        self._query = query
        return self._changed()

    def new_full_text_scan(self):
        return self._table._search.new_full_text_scan(self)

    def new_full_text_read(self):
        search = self._table._search
        self._validate_limit()
        return search.new_full_text_read(self)

    def _text_columns(self):
        if self._query is None:
            raise ValueError("Query must be set via with_query()")
        if self._field_name is None:
            raise ValueError("Field name must be set via with_query()")
        field_dict = {f.name: f for f in self._table.fields}
        if self._field_name not in field_dict:
            raise ValueError(
                f"Text column '{self._field_name}' not found in table schema")
        return [field_dict[self._field_name]]


class HybridSearchBuilderImpl(SearchFilters, HybridSearchBuilder):
    """Implementation for HybridSearchBuilder."""

    def __init__(self, table):
        self._table = table
        self._routes = []
        self._limit = 0
        self._ranker = RRF_RANKER
        self._filter = None
        self._partition_filter = None

    def with_limit(self, limit: int) -> 'HybridSearchBuilder':
        self._limit = limit
        return self._changed()

    def with_ranker(self, ranker: str) -> 'HybridSearchBuilder':
        self._ranker = _normalize_ranker(ranker)
        return self._changed()

    def add_route(self, route: HybridSearchRoute) -> 'HybridSearchBuilder':
        if route is None:
            raise ValueError("Route cannot be None")
        self._routes.append(route)
        return self._changed()

    def route_builders(self) -> List[HybridSearchRouteBuilder]:
        return self._search().route_builders(self)

    def to_route_result(
            self, route_builder: HybridSearchRouteBuilder,
            result: GlobalIndexResult) -> HybridSearchRouteResult:
        # This is public result-type validation, independent of execution. Keep
        # scored objects intact, including custom score getters and metadata.
        if result.is_scored():
            scored = result
        elif result.results().is_empty():
            scored = ScoredGlobalIndexResult.create_empty()
        else:
            raise ValueError(
                "Hybrid search requires scored index results, but got: %s"
                % result.__class__.__name__)
        if isinstance(route_builder, HybridSearchRouteBuilder):
            return HybridSearchRouteResult(route_builder.route, scored)
        from pypaimon.execution.native.read.native_hybrid_search import native_route_result
        return native_route_result(route_builder, scored)

    def rank(self, route_results: List[HybridSearchRouteResult]) -> ScoredGlobalIndexResult:
        self._validate_search()
        return self._search().rank(self, route_results)

    def _validate_search(self):
        if not self._routes:
            raise ValueError("Routes cannot be empty")
        if self._limit <= 0:
            raise ValueError("Limit must be positive, got: %s" % self._limit)
