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

"""Construct Python search executors from the public builder configuration."""

from copy import copy
from typing import NamedTuple

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.predicate_utils import _split_and, bind_predicate_indices, predicate_field_names
from pypaimon.execution.python.common.index_options import IndexOptions
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions
from pypaimon.execution.python.index.pk.primary_key_index_definitions import (
    PrimaryKeyIndexDefinitions, PrimaryKeyIndexFamily,
)
from pypaimon.execution.python.globalindex.vindex_options import is_multi_vector_type


def _append(previous, parts):
    if not parts:
        return previous
    predicate = PredicateBuilder.and_predicates(parts)
    return predicate if previous is None else PredicateBuilder.and_predicates([previous, predicate])


def with_filter(request, predicate):
    keys = request._table.partition_keys or []
    if not keys:
        request._filter = _append(request._filter, [predicate])
        return
    positions = {name: i for i, name in enumerate(keys)}
    partitions, data = [], []
    for part in _split_and(predicate):
        if predicate_field_names(part).issubset(positions):
            partitions.append(bind_predicate_indices(part, positions))
        else:
            data.append(part)
    request._partition_filter = _append(request._partition_filter, partitions)
    request._filter = _append(request._filter, data)


def with_partition_filter(request, partition_filter):
    keys = list(request._table.partition_keys or [])
    if not keys:
        raise ValueError("with_partition_filter called on a non-partitioned table")
    extras = predicate_field_names(partition_filter) - set(keys)
    if extras:
        raise ValueError(
            "Partition filter must reference only partition keys "
            "(%s); got non-partition field(s): %s" % (keys, sorted(extras)))
    bound = bind_predicate_indices(partition_filter, {name: i for i, name in enumerate(keys)})
    request._partition_filter = _append(request._partition_filter, [bound])


def _is_primary_key_vector_search(request):
    if request._vector_column is None or not request._table.primary_keys:
        return False
    return request._vector_column.name in VectorIndexOptions.columns(request._table.options)


def _primary_key_full_text_definition(request):
    text_column = request._text_columns()[0]
    core = request._table.options
    indexes = IndexOptions(core)
    if (not request._table.primary_keys or core.get(CoreOptions.DATA_EVOLUTION_ENABLED)
            or not indexes.full_text_index_columns()):
        return None
    definitions = PrimaryKeyIndexDefinitions.from_fields(request._table.fields, indexes)
    for definition in definitions.definitions:
        if (definition.family == PrimaryKeyIndexFamily.FULL_TEXT
                and definition.field_id == text_column.id):
            # Check the original fields before folding NULL comparisons
            # can turn a mixed predicate into a partition-only predicate.
            if request._filter is not None:
                raise NotImplementedError(
                    "Primary-key full-text search does not support non-partition filters yet.")
            return definition
    return None


class _VectorSearchTypes(NamedTuple):
    scan: type
    read: type
    batch_read: type


def _vector_search_types(request):
    matrix = getattr(request, '_multi_vector', None) is not None
    multi_vector = is_multi_vector_type(getattr(request._vector_column, 'type', None))
    if matrix and (not multi_vector or not request._table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)):
        raise ValueError("A query matrix requires a MultiVector column on a Data Evolution table.")
    if multi_vector:
        raise NotImplementedError(
            'MultiVector search requires native.enabled and a supported pypaimon-rust runtime and table.')
    if _is_primary_key_vector_search(request):
        from pypaimon.execution.python.read.search.primary_key_vector_scan import PrimaryKeyVectorScan
        from pypaimon.execution.python.read.search.primary_key_vector_read import PrimaryKeyVectorRead
        from pypaimon.execution.python.read.search.primary_key_batch_vector_read import BatchPrimaryKeyVectorRead
        return _VectorSearchTypes(PrimaryKeyVectorScan, PrimaryKeyVectorRead, BatchPrimaryKeyVectorRead)
    from pypaimon.execution.python.read.search.vector_search_scan import DataEvolutionVectorScan
    from pypaimon.execution.python.read.search.vector_search_read import (
        DataEvolutionVectorRead, BatchVectorSearchReadImpl,
    )
    return _VectorSearchTypes(DataEvolutionVectorScan, DataEvolutionVectorRead, BatchVectorSearchReadImpl)


def _vector_options(request):
    # None clears a query override, leaving the table's prefilter mode in effect.
    from pypaimon.execution.python.common.table_options import SCALAR_INDEX_PREFILTER_SEARCH_MODE
    options = dict(request._options)
    key = SCALAR_INDEX_PREFILTER_SEARCH_MODE.key()
    if options.get(key) is None:
        options.pop(key, None)
    return options


def new_vector_scan(request):
    request = copy(request)
    request._options = _vector_options(request)
    return _vector_search_types(request).scan(
        request._table,
        request._vector_column,
        filter_=request._filter,
        partition_filter=request._partition_filter,
        options=request._options,
    )


def new_vector_read(request):
    request = copy(request)
    request._options = _vector_options(request)
    request._query_vector = copy(request._query_vector)
    return _new_vector_reader(request, _vector_search_types(request).read, request._query_vector)


def new_batch_vector_read(request):
    request = copy(request)
    request._options = _vector_options(request)
    request._query_vectors = [copy(vector) for vector in request._query_vectors]
    return _new_vector_reader(request, _vector_search_types(request).batch_read, request._query_vectors)


def _new_vector_reader(request, read_class, queries):
    return read_class(
        request._table,
        request._limit,
        request._vector_column,
        queries,
        filter_=request._filter,
        partition_filter=request._partition_filter,
        options=request._options,
    )


def new_full_text_scan(request):
    request = copy(request)
    definition = _primary_key_full_text_definition(request)
    if definition is not None:
        from pypaimon.execution.python.read.search.primary_key_full_text_scan import PrimaryKeyFullTextScan
        return PrimaryKeyFullTextScan(
            request._table, definition, partition_filter=request._partition_filter)
    from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan
    return DataEvolutionFullTextScan(
        request._table,
        request._text_columns(),
        partition_filter=request._partition_filter,
        filter_=request._filter,
    )


def new_full_text_read(request):
    request = copy(request)
    if _primary_key_full_text_definition(request) is not None:
        from pypaimon.execution.python.read.search.primary_key_full_text_read import PrimaryKeyFullTextRead
        return PrimaryKeyFullTextRead(
            request._table, request._limit, request._text_columns(), request._query,
            partition_filter=request._partition_filter)
    if request._filter is not None and not request._table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
        raise NotImplementedError("Full-text row filters require a data-evolution table")
    from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
    return DataEvolutionFullTextRead(
        request._table,
        request._limit,
        request._text_columns(),
        request._query,
        partition_filter=request._partition_filter,
        filter_=request._filter,
    )


def execute_vector(request):
    reader = request.new_vector_search_read()
    return reader.read_plan(request.new_vector_search_scan().scan())


def execute_batch_vector(request):
    reader = request.new_batch_vector_search_read()
    return reader.read_batch_plan(request.new_vector_search_scan().scan())


def execute_full_text(request):
    return request.new_full_text_read().read_plan(request.new_full_text_scan().scan())


def execute_hybrid(builder, executor):
    from pypaimon.execution.python.read.search.hybrid_search import execute
    return execute(builder, executor)


def route_builders(builder):
    from pypaimon.execution.python.read.search.hybrid_search import route_builders
    return route_builders(builder)


def rank(builder, results):
    from pypaimon.execution.python.read.search.hybrid_search import rank
    return rank(builder, results)
