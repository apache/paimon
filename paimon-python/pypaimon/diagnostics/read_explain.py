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

"""Render a scan explanation from the selected planner's results."""

from collections import Counter

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.diagnostics.explain import ExplainResult, ExplainSplitInfo
from pypaimon.diagnostics.explain_render import render_predicate
from pypaimon.table.source.split import is_native_split, split_files, split_partition
from pypaimon.table.bucket_mode import BucketMode


def explain(builder, verbose: bool = False) -> ExplainResult:
    result, _ = explain_with_splits(builder, verbose)
    return result


def explain_with_splits(builder, verbose=True):
    """Return the execution inputs alongside diagnostics from a single planning pass."""
    table = builder.table
    scan = builder.new_scan()
    plan, summary = scan.table._read.planner.explain(scan._execution)
    snapshot_id = plan_snapshot_id(plan)
    projection = None
    if builder.output_projection() is not None or builder.read_type() != table.fields:
        projection = [field.name for field in builder._output_fields()]
    splits = plan.splits() if verbose else None
    return ExplainResult(
        table_identifier=str(table.identifier.get_full_name()),
        is_primary_key_table=bool(table.is_primary_key_table),
        bucket_mode=_safe_bucket_mode(table),
        deletion_vectors_enabled=bool(table.options.get(CoreOptions.DELETION_VECTORS_ENABLED)),
        data_evolution_enabled=bool(table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)),
        snapshot_id=snapshot_id,
        schema_id=table.schema().id if snapshot_id is not None else None,
        predicate=render_predicate(builder._predicate) if builder._predicate is not None else None,
        projection=projection,
        limit=builder._limit,
        splits=[_split_info(split, table) for split in splits] if verbose else None,
        **summary,
    ), splits


def _split_info(split, table):
    native = is_native_split(split)
    files = split_files(split) if native else getattr(split, 'files', []) or []
    deletions = (split.deletion_files() if native else getattr(split, 'data_deletion_files', None)) or []
    deletion_count = sum(d is not None for d in deletions)
    return ExplainSplitInfo(
        partition=_format_partition(split, table),
        bucket=split.bucket() if native else int(getattr(split, 'bucket', -1)),
        file_count=len(files),
        row_count=split.row_count() if native else split.row_count,
        merged_row_count=split.merged_row_count(),
        file_size=split.total_size() if native else int(getattr(split, 'file_size', 0) or 0),
        raw_convertible=split.raw_convertible() if native else bool(getattr(split, 'raw_convertible', False)),
        has_deletion_vectors=deletion_count > 0,
        level_histogram=dict(Counter(getattr(f, 'level', 0) or 0 for f in files)),
        deletion_file_count=deletion_count,
        file_paths=[f.file_path for f in files] if native else list(getattr(split, 'file_paths', []) or []),
        data_files=list(files),
    )


def _safe_bucket_mode(table) -> str:
    try:
        return BucketMode.from_table(table).name
    except Exception:
        return "UNKNOWN"


def _format_partition(split, table) -> dict:
    keys = list(table.partition_keys or [])
    partition = split_partition(split) if keys else None
    if partition is None or not keys:
        return {}
    values = getattr(partition, 'values', None) or []
    return {k: v for k, v in zip(keys, values)}
