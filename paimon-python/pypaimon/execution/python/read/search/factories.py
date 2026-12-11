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

from typing import NamedTuple

from pypaimon.globalindex.vindex_options import is_multi_vector_type
from pypaimon.read.push_down_utils import simplify_filter


class _VectorSearchTypes(NamedTuple):
    scan: type
    read: type
    batch_read: type


def _vector_search_types(request):
    if (getattr(request, '_multi_vector', None) is not None
            or is_multi_vector_type(getattr(request._vector_column, 'type', None))):
        raise NotImplementedError(
            'MultiVector search requires read.native.enabled and a supported pypaimon-rust runtime and table.')
    if request._is_primary_key_vector_search():
        from pypaimon.execution.python.read.search.primary_key_vector_scan import PrimaryKeyVectorScan
        from pypaimon.execution.python.read.search.primary_key_vector_read import PrimaryKeyVectorRead
        from pypaimon.execution.python.read.search.primary_key_batch_vector_read import BatchPrimaryKeyVectorRead
        return _VectorSearchTypes(PrimaryKeyVectorScan, PrimaryKeyVectorRead, BatchPrimaryKeyVectorRead)
    from pypaimon.execution.python.read.search.vector_search_scan import DataEvolutionVectorScan
    from pypaimon.execution.python.read.search.vector_search_read import (
        DataEvolutionVectorRead, BatchVectorSearchReadImpl,
    )
    return _VectorSearchTypes(DataEvolutionVectorScan, DataEvolutionVectorRead, BatchVectorSearchReadImpl)


def new_vector_scan(request):
    return _vector_search_types(request).scan(
        request._table,
        request._vector_column,
        filter_=simplify_filter(request._filter),
        partition_filter=request._partition_filter,
        options=request._options,
    )


def new_vector_read(request):
    return _new_vector_reader(request, _vector_search_types(request).read, request._query_vector)


def new_batch_vector_read(request):
    return _new_vector_reader(request, _vector_search_types(request).batch_read, request._query_vectors)


def _read_filter(request):
    # A supplied plan may still contain candidates excluded by a false partition filter.
    partition_filter = simplify_filter(request._partition_filter)
    if partition_filter is not None and partition_filter.constant_value() is False:
        return partition_filter
    return simplify_filter(request._filter)


def _new_vector_reader(request, read_class, queries):
    return read_class(
        request._table,
        request._limit,
        request._vector_column,
        queries,
        filter_=_read_filter(request),
        partition_filter=request._partition_filter,
        options=request._options,
    )


def new_full_text_scan(request):
    definition = request._primary_key_full_text_definition()
    if definition is not None:
        from pypaimon.execution.python.read.search.primary_key_full_text_scan import PrimaryKeyFullTextScan
        return PrimaryKeyFullTextScan(
            request._table, definition, partition_filter=request._partition_filter)
    from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan
    return DataEvolutionFullTextScan(
        request._table,
        request._text_columns(),
        partition_filter=request._partition_filter,
        filter_=simplify_filter(request._filter),
    )


def new_full_text_read(request):
    definition = request._primary_key_full_text_definition()
    if request._filter is not None and not request._table.options.data_evolution_enabled():
        row_filter = simplify_filter(request._filter)
        if row_filter is not None and row_filter.constant_value() is None:
            raise NotImplementedError("Full-text row filters require a data-evolution table.")
    if definition is not None:
        from pypaimon.execution.python.read.search.primary_key_full_text_read import PrimaryKeyFullTextRead
        return PrimaryKeyFullTextRead(
            request._table, request._limit, request._text_columns(), request._query,
            definition=definition, partition_filter=request._partition_filter, filter_=_read_filter(request))
    from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
    return DataEvolutionFullTextRead(
        request._table,
        request._limit,
        request._text_columns(),
        request._query,
        partition_filter=request._partition_filter,
        filter_=_read_filter(request),
    )
