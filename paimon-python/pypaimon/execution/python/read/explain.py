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

"""Summarize the Python scanner's split list and pruning stages."""

from typing import List, Optional

from pypaimon.diagnostics.explain import PruningStat
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.execution.python.read.scanner.file_scanner import ScanStats
from pypaimon.table.source.split import Split
from pypaimon.execution.python.read.table_scan import PythonTableScan as TableScan


def explain(planner):
    plan, stats = planner.scan_with_stats()
    summary = summarize_splits(plan.splits())
    if stats is not None:
        summary.update(
            partition_pruning=_partition_pruning(stats, planner),
            bucket_pruning=_bucket_pruning(stats, planner._file_scanner()),
            file_skipping=_file_skipping(stats, planner))
    return plan, summary


def summarize_splits(splits: List[Split]):
    """Summarize public split lists, including plans edited by callers."""
    files_per_split = [len(getattr(s, 'files', []) or []) for s in splits]
    sizes = [int(getattr(s, 'file_size', 0) or 0) for s in splits]

    rows_total = sum(int(getattr(s, 'row_count', 0) or 0) for s in splits)
    merged_per_split = [s.merged_row_count() for s in splits]
    if splits and all(v is not None for v in merged_per_split):
        merged_total: Optional[int] = sum(merged_per_split)
    else:
        merged_total = None

    file_count = sum(files_per_split)
    total_size = sum(sizes)
    level_hist: dict = {}
    deletion_file_total = 0
    splits_raw_convertible = 0
    splits_with_dv = 0
    splits_all_above_l0 = 0

    plan_has_auth = any(isinstance(s, QueryAuthSplit) for s in splits)

    for split in splits:
        files = getattr(split, 'files', []) or []
        for f in files:
            lv = getattr(f, 'level', 0) or 0
            level_hist[lv] = level_hist.get(lv, 0) + 1
        dvs = getattr(split, 'data_deletion_files', None) or []
        dv_count_here = sum(1 for d in dvs if d is not None)
        deletion_file_total += dv_count_here
        has_dv = dv_count_here > 0
        raw = bool(getattr(split, 'raw_convertible', False))
        if raw:
            splits_raw_convertible += 1
        if has_dv:
            splits_with_dv += 1
        if files and all((getattr(f, 'level', 0) or 0) > 0 for f in files):
            splits_all_above_l0 += 1

    fps_min, fps_max, fps_avg = _min_max_avg(files_per_split)
    sz_min, sz_max, sz_avg = _min_max_avg(sizes)
    sz_p50 = _percentile(sizes, 50)
    sz_p95 = _percentile(sizes, 95)

    return dict(
        file_count=file_count,
        total_file_size=total_size,
        estimated_row_count=rows_total,
        estimated_merged_row_count=merged_total,
        deletion_file_count=deletion_file_total,
        level_histogram=level_hist,
        split_count=len(splits),
        splits_raw_convertible=splits_raw_convertible,
        splits_with_deletion_vectors=splits_with_dv,
        splits_all_above_l0=splits_all_above_l0,
        files_per_split_min=fps_min,
        files_per_split_max=fps_max,
        files_per_split_avg=fps_avg,
        split_size_min=sz_min,
        split_size_max=sz_max,
        split_size_avg=sz_avg,
        split_size_p50=sz_p50,
        split_size_p95=sz_p95,
        has_auth=plan_has_auth,
    )


def _partition_pruning(stats: ScanStats, scan: TableScan) -> Optional[PruningStat]:
    if scan.read_predicate is None:
        return None
    table_partition_keys = scan.table.partition_keys or []
    if not table_partition_keys:
        return None
    # ``entries_potential_total`` is the count from manifest-file metadata
    # (manifest-level pruning has not been applied yet). The "after" side
    # is everything that survived both manifest-stats and per-entry
    # partition filters.
    return PruningStat(
        before=stats.entries_potential_total,
        after=stats.entries_after_partition,
    )


def _bucket_pruning(stats: ScanStats, scanner) -> Optional[PruningStat]:
    # Visible whenever the scan applies any bucket-level filtering — the
    # HASH_FIXED predicate-driven selector OR the POSTPONE_BUCKET
    # synthetic-bucket skip. Tables with neither (e.g. BUCKET_UNAWARE
    # append) leave this counter as ``None``.
    if scanner._bucket_selector is None and not scanner.only_read_real_buckets:
        return None
    return PruningStat(before=stats.entries_after_partition, after=stats.entries_after_bucket)


def _file_skipping(stats: ScanStats, scan: TableScan) -> Optional[PruningStat]:
    # Captures the funnel between bucket-stage survivors and the entries
    # that actually feed the split generator. The drop here includes both
    # predicate-driven file-stats pruning AND structural skips that fire
    # in ``_filter_manifest_entry`` once a file is fully decoded (most
    # notably the "do not read level-0 file" rule for DV-enabled PK
    # tables, which is an LSM-shape decision rather than a predicate
    # test).
    if scan.read_predicate is None:
        return None
    return PruningStat(before=stats.entries_after_bucket, after=stats.entries_after_stats)


def _min_max_avg(values):
    if not values:
        return 0, 0, 0.0
    return min(values), max(values), sum(values) / float(len(values))


def _percentile(values, pct: int) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    idx = int(round((pct / 100.0) * (len(ordered) - 1)))
    return int(ordered[idx])
