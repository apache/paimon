#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Shuffle-free Ray join for tables clustered by the first join key.

Plan ranges from file statistics in the manifests. Splits without reliable
bounds participate in every range and are filtered in memory.
"""

from typing import Any, Dict, List, Optional

from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.ray.join_common import (
    OnSpec,
    key_type,
    norm_on,
    read_splits,
)

__all__ = ["range_join"]

_MAX_RANGES = 512


def _range_scan(table, projection, partitions):
    from pypaimon.common.predicate_builder import PredicateBuilder
    schema_id = table.schema().id
    snapshot = table.latest_snapshot()
    if snapshot is None:
        return None, schema_id
    rb = table.copy_with_snapshot(snapshot, full_scan=True).new_read_builder()
    if partitions:
        # Build the partition predicate before projection, so its field list still has
        # the partition columns. None means the null partition (is_null, not = None).
        pb = rb.new_predicate_builder()
        rb = rb.with_partition_filter(PredicateBuilder.and_predicates(
            [pb.is_null(c) if v is None else pb.equal(c, v)
             for c, v in partitions.items()]))
    if projection is not None:
        rb = rb.with_projection(projection)
    return rb.new_scan(), schema_id


def _group_by_range(backend, left_scan, right_scan, left_key, right_key, num_ranges):
    left = backend.range_input(left_scan, left_key)
    right = backend.range_input(right_scan, right_key)
    if not left or not right:
        return []
    count = min(_MAX_RANGES, num_ranges or max(len(left), len(right)))
    return backend.group_by_range(left, right, left_key, right_key, count)


def _restrict_to_range(arrow_table, col, lo, hi):
    """Keep rows with ``lo <= col < hi``. Null keys are always dropped (an inner
    join never matches them), which also keeps the result independent of num_ranges."""
    import pyarrow.compute as pc
    mask = pc.is_valid(arrow_table[col])
    if lo is not None:
        mask = pc.and_(mask, pc.greater_equal(arrow_table[col], lo))
    if hi is not None:
        mask = pc.and_(mask, pc.less(arrow_table[col], hi))
    return arrow_table.filter(mask)


def range_join(
    left: str,
    right: str,
    catalog_options: Dict[str, str],
    *,
    on: Optional[OnSpec] = None,
    left_on: Optional[OnSpec] = None,
    right_on: Optional[OnSpec] = None,
    num_ranges: Optional[int] = None,
    left_projection: Optional[List[str]] = None,
    right_projection: Optional[List[str]] = None,
    left_partitions: Optional[Dict[str, Any]] = None,
    right_partitions: Optional[Dict[str, Any]] = None,
    join_type: str = "inner",
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> "ray.data.Dataset":
    """Join two tables clustered by the first join key with no global shuffle.

    ``on`` when both sides use the same column names, or ``left_on``/``right_on``
    when they differ (positionally paired). The first pair is the range key used to
    cut the key space. ``left_partitions``/``right_partitions`` ({column: value} dicts
    on partition columns) prune each side to those partitions first. Sides must not
    share column names other than ``on`` keys. Returns a ``ray.data.Dataset``.
    """
    import ray

    if not hasattr(ray.data, "from_arrow_refs"):
        raise RuntimeError(
            "range_join needs a Ray version with ray.data.from_arrow_refs; "
            f"installed ray is {ray.__version__}.")

    if (on is None) == (left_on is None and right_on is None):
        raise ValueError("range_join requires exactly one of on= or left_on=/right_on=.")
    if on is not None:
        lkeys = rkeys = norm_on(on)
    else:
        if left_on is None or right_on is None:
            raise ValueError("range_join requires both left_on= and right_on=.")
        lkeys, rkeys = norm_on(left_on), norm_on(right_on)
    if len(lkeys) != len(rkeys) or not lkeys:
        raise ValueError(
            f"range_join join keys must pair up non-empty; got left_on={lkeys}, right_on={rkeys}.")
    if join_type != "inner":
        # Outer joins would need every unmatched row emitted exactly once across
        # ranges plus null-key handling; only inner is supported for now.
        raise ValueError(f"range_join currently supports only join_type='inner'; got {join_type!r}.")

    catalog = CatalogFactory.create(catalog_options)
    ltable, rtable = catalog.get_table(left), catalog.get_table(right)

    # Partition filters must name partition columns, else they'd be silently ignored.
    for name, tbl, parts in (("left_partitions", ltable, left_partitions),
                             ("right_partitions", rtable, right_partitions)):
        bad = sorted(set(parts) - set(tbl.partition_keys)) if parts else []
        if bad:
            raise ValueError(
                f"range_join {name} keys {bad} are not partition columns; "
                f"partition columns are {list(tbl.partition_keys)}.")

    missing = [c for c in lkeys if c not in ltable.field_dict] \
        + [c for c in rkeys if c not in rtable.field_dict]
    if missing:
        raise ValueError(f"range_join keys not found in table schema: {missing}.")
    type_mismatch = [
        (lc, rc, key_type(ltable, lc), key_type(rtable, rc))
        for lc, rc in zip(lkeys, rkeys)
        if key_type(ltable, lc) != key_type(rtable, rc)
    ]
    if type_mismatch:
        raise ValueError(
            "range_join key columns must have the same type on both sides; "
            f"mismatched (left, right, left type, right type): {type_mismatch}.")

    # Reject unsupported key types up front (not inside a worker as ArrowInvalid). Every
    # join key must be hashable; nested (ARRAY<>/MAP<>/ROW<>/...) and VARIANT are not.
    for c in lkeys:
        t = key_type(ltable, c).upper()
        if "<" in t or t.startswith("VARIANT"):
            raise ValueError(
                f"range_join join key {c!r} must not be a nested/complex type; got {t}.")
    # The range key (first pair) additionally must be range-partitionable.
    range_key_type = key_type(ltable, lkeys[0]).upper()
    reason = None
    if range_key_type.startswith(("FLOAT", "DOUBLE")):
        # NaN falls out of every range while the hash join still matches it -> drops rows.
        reason = "FLOAT/DOUBLE"
    elif "LOCAL TIME ZONE" in range_key_type or "TIMESTAMP_LTZ" in range_key_type:
        reason = "TIMESTAMP WITH LOCAL TIME ZONE"
    if reason:
        raise ValueError(
            f"range_join range key {lkeys[0]!r} must not be {reason}; "
            "use an integer/string/date/timestamp key.")

    # The join keys must survive projection, or the local join has no key.
    if left_projection is not None and not set(lkeys) <= set(left_projection):
        raise ValueError(
            f"left_projection must include the join keys {lkeys}; got {left_projection}.")
    if right_projection is not None and not set(rkeys) <= set(right_projection):
        raise ValueError(
            f"right_projection must include the join keys {rkeys}; got {right_projection}.")
    # pyarrow drops the right keys (coalesced into the left), so the output keeps the LEFT
    # key names. A right non-key column sharing a left column name collides -> reject it.
    lcols = left_projection if left_projection is not None else ltable.field_names
    rcols = right_projection if right_projection is not None else rtable.field_names
    collisions = sorted(set(lcols) & (set(rcols) - set(rkeys)))
    if collisions:
        raise ValueError(
            f"range_join output columns collide: {collisions}. The output keeps the left "
            "key names and the right non-key columns; project or rename the overlap away.")

    l_range_col, r_range_col = lkeys[0], rkeys[0]
    left_scan, l_schema_id = _range_scan(ltable, left_projection, left_partitions)
    right_scan, r_schema_id = _range_scan(rtable, right_projection, right_partitions)

    def _empty():
        empty = read_splits(
            left, catalog_options, left_projection, [], l_schema_id, "range_join").join(
            read_splits(right, catalog_options, right_projection, [], r_schema_id, "range_join"),
            keys=lkeys, right_keys=rkeys, join_type=join_type)
        return ray.data.from_arrow(empty)

    if left_scan is None or right_scan is None:
        return _empty()
    if num_ranges is not None and (not isinstance(num_ranges, int) or num_ranges < 1):
        raise ValueError(f"num_ranges must be an int >= 1; got {num_ranges!r}.")
    groups = _group_by_range(ltable._read, left_scan, right_scan, l_range_col, r_range_col, num_ranges)

    def _join_range(left_splits, right_splits, lo, hi):
        # No predicate pushdown: the range key may be schema-evolved (e.g. a file stored
        # as INT read as STRING), which the reader can't compare against a new-type bound.
        # The in-memory clip below does the exact, evolution-safe filtering.
        lt = _restrict_to_range(
            read_splits(left, catalog_options, left_projection, left_splits,
                        l_schema_id, "range_join"),
            l_range_col, lo, hi)
        rt = _restrict_to_range(
            read_splits(right, catalog_options, right_projection, right_splits,
                        r_schema_id, "range_join"),
            r_range_col, lo, hi)
        return lt.join(rt, keys=lkeys, right_keys=rkeys, join_type=join_type)

    # ``@ray.remote()`` (empty parens) is rejected by Ray, so wrap conditionally.
    remote_fn = ray.remote(**ray_remote_args)(_join_range) if ray_remote_args else ray.remote(_join_range)
    refs = []
    for group in groups:
        if not group.left or not group.right:  # inner join: a one-sided range can't match
            continue
        refs.append(remote_fn.remote(group.left, group.right, group.lower, group.upper))
    if not refs:
        return _empty()
    # Keep each range's result as a distributed object ref -- never pulled into the driver.
    return ray.data.from_arrow_refs(refs)
