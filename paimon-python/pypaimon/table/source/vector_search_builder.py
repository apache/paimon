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

"""Builder to build vector search."""

from abc import ABC, abstractmethod
from math import isfinite

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.vector_index_options import VectorIndexOptions
from pypaimon.table.source.search_filters import SearchFilters
from pypaimon.globalindex.vindex_options import is_multi_vector_type


class VectorSearchBuilder(ABC):
    """Builder to build vector search."""

    @abstractmethod
    def with_limit(self, limit):
        # type: (int) -> VectorSearchBuilder
        """The top k results to return."""
        pass

    @abstractmethod
    def with_vector_column(self, name):
        # type: (str) -> VectorSearchBuilder
        """The vector column to search."""
        pass

    @abstractmethod
    def with_query_vector(self, vector):
        # type: (list) -> VectorSearchBuilder
        """The query vector (list of floats)."""
        pass

    def with_multi_vector(self, vectors):
        """Rank each row's embedding list against a query matrix using cosine MaxSim."""
        raise NotImplementedError("%s does not support MultiVector search." % type(self).__name__)

    def with_option(self, key, value):
        # type: (str, str) -> VectorSearchBuilder
        """Option for vector indexes."""
        raise NotImplementedError(
            "%s does not support vector options."
            % self.__class__.__name__)

    def with_options(self, options):
        # type: (dict) -> VectorSearchBuilder
        """Options for vector indexes."""
        raise NotImplementedError(
            "%s does not support vector options."
            % self.__class__.__name__)

    @abstractmethod
    def with_filter(self, predicate):
        # type: (Predicate) -> VectorSearchBuilder
        """Scalar predicate used to pre-filter rows before vector search."""
        pass

    @abstractmethod
    def with_partition_filter(self, partition_filter):
        # type: (Predicate) -> VectorSearchBuilder
        """Partition predicate used to prune index manifest entries."""
        pass

    @abstractmethod
    def new_vector_search_scan(self):
        # type: () -> VectorSearchScan
        """Create vector search scan to scan index files."""
        pass

    @abstractmethod
    def new_vector_search_read(self):
        # type: () -> VectorSearchRead
        """Create vector search read to read index files."""
        pass

    def execute_local(self):
        # type: () -> GlobalIndexResult
        """Execute vector search locally."""
        return self.new_vector_search_read().read_plan(
            self.new_vector_search_scan().scan()
        )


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
        return self

    def with_vector_column(self, name):
        # type: (str) -> VectorSearchBuilder
        field_dict = {f.name: f for f in self._table.fields}
        if name not in field_dict:
            raise ValueError("Vector column '%s' not found in table schema" % name)
        self._vector_column = field_dict[name]
        return self

    def with_option(self, key, value):
        # type: (str, str) -> VectorSearchBuilder
        return self.with_options({key: value})

    def with_options(self, options):
        # type: (dict) -> VectorSearchBuilder
        if options is not None:
            self._options.update(options)
            prefilter_key = CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key()
            if self._options.get(prefilter_key) is None:
                self._options.pop(prefilter_key, None)
        return self

    def new_vector_search_scan(self):
        # type: () -> VectorSearchScan
        search = self._table._search
        if self._vector_column is None:
            raise ValueError("Vector column must be set via with_vector_column()")
        self._validate_query_matrix_column()
        return search.new_vector_scan(self)

    def _is_primary_key_vector_search(self):
        if self._vector_column is None or not self._table.primary_keys:
            return False
        return self._vector_column.name in VectorIndexOptions.columns(self._table.options.options)

    def _validate_query_matrix_column(self):
        if getattr(self, '_multi_vector', None) is not None and (
                not self._table.options.data_evolution_enabled()
                or not is_multi_vector_type(getattr(self._vector_column, 'type', None))):
            raise ValueError("A query matrix requires a MultiVector column on a Data Evolution table.")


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
        return self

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
        return self

    def execute_local(self):
        if self._multi_vector is not None:
            self._validate_query_matrix_column()
        return self._table._search.execute_vector(self)

    def new_vector_search_read(self):
        # type: () -> VectorSearchRead
        search = self._table._search
        if self._limit <= 0:
            raise ValueError("Limit must be positive, set via with_limit()")
        if self._vector_column is None:
            raise ValueError("Vector column must be set via with_vector_column()")
        self._validate_query_matrix_column()
        if self._query_vector is None and self._multi_vector is None:
            raise ValueError("Query must be set via with_query_vector() or with_multi_vector()")
        return search.new_vector_read(self)
