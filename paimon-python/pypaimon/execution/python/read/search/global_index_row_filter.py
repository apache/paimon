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

"""Exact row filtering for data-evolution search candidates."""

from pypaimon.common.read_support import managed_arrow_reader
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.predicate_builder import try_optimize_like
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.table.special_fields import SpecialFields
from pypaimon.execution.python.read.search.global_index_live_row_filter import live_rows, table_at_snapshot
from pypaimon.utils.roaring_bitmap import RoaringBitmap64


def string_match_fields(predicate):
    """Fields with contains, suffix or LIKE filters left after equality/prefix rewrites."""
    fields = set()
    pending = [predicate] if predicate is not None else []
    while pending:
        leaf = pending.pop()
        method = leaf.method
        if method in ('and', 'or'):
            pending.extend(leaf.literals)
            continue
        if method == 'like':
            optimized = try_optimize_like(leaf.literals[0])
            if optimized is not None:
                method = optimized[0]
        if method in ('contains', 'endsWith', 'ends_with', 'like'):
            fields.add(leaf.field)
    return fields


def scalar_index_result(table, predicate, files, partition_filter, snapshot, *, keep_exact_or_matches=False):
    """Decide exactness after intersecting predicates and excluding deleted candidates."""
    from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
        DataEvolutionGlobalIndexScanner,
    )

    if not files:
        return None
    scanner = DataEvolutionGlobalIndexScanner.create(
        table, index_files=files, snapshot=snapshot, partition_filter=partition_filter)
    if scanner is None:
        return None

    try:
        refine = table.options.get(py_options.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA)
        eligible = None
        if not refine and string_match_fields(predicate):
            live = live_rows(table, partition_filter, snapshot)
            if live is not None:
                eligible = GlobalIndexResult.create(live)
        if keep_exact_or_matches and predicate.method == 'or' and not refine:
            # Vector search keeps independently proven OR arms even when a
            # different arm would need a data read. A declined arm still
            # requires the normal fallback for an unsupported predicate.
            confirmed = RoaringBitmap64()
            for child in predicate.literals:
                result = scanner.scan(child, eligible)
                if result is None:
                    return None
                if result.is_exact():
                    confirmed.or_inplace(result.results())
            return GlobalIndexResult.create(confirmed)
        return scanner.scan(predicate, eligible)
    finally:
        scanner.close()


def matching_rows(table, predicate, candidates, partition_filter=None, snapshot=None):
    """Read only filter dependencies and row IDs, closing both reader and source."""
    matched = RoaringBitmap64()
    if candidates.is_empty():
        return matched
    table = table_at_snapshot(table, snapshot)
    builder = (table.new_read_builder().with_filter(predicate)
               .with_projection([SpecialFields.ROW_ID.name]))
    if partition_filter is not None:
        builder = builder.with_partition_filter(partition_filter)
    splits = builder.new_scan().with_row_ranges(candidates.to_range_list()).plan().splits()
    with managed_arrow_reader(builder.new_read(), splits) as batch_reader:
        for batch in batch_reader:
            for row_id in batch.column(SpecialFields.ROW_ID.name).to_pylist():
                matched.add(row_id)
    return matched
