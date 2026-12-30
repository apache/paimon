################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Optional pre-clustering and write guards for Ray writes.

The legacy ``map_groups`` strategy groups rows by
``(partition_keys..., bucket)`` so every distinct group lands in a
single Ray task. Primary-key writes consume the complete group in that
task; append-only writes use the regrouped rows as a file-count
optimization. Postpone fixed-bucket writes use the same grouping to keep
one writer per partition/bucket. Ray requires each ``map_groups`` group
to fit in memory on one node.

For append-only tables in any other bucket mode the dataset is returned
unchanged.
"""

import uuid
from typing import TYPE_CHECKING, List

import pyarrow as pa

from pypaimon.common.read_projection import table_arrow_schema
from pypaimon.table.bucket_mode import BucketMode

if TYPE_CHECKING:
    import ray.data

    from pypaimon.table.table import Table

# Default transient column name. A collision-safe variant is picked at
# runtime by ``_pick_bucket_col_name`` so user tables that happen to
# contain a column with this name still work correctly.
BUCKET_KEY_COL = "__paimon_bucket__"
HASH_FIXED_PRECLUSTER_AUTO = "auto"
HASH_FIXED_PRECLUSTER_OFF = "off"
HASH_FIXED_PRECLUSTER_MAP_GROUPS = "map_groups"
HASH_FIXED_PRECLUSTER_MODES = frozenset([
    HASH_FIXED_PRECLUSTER_AUTO,
    HASH_FIXED_PRECLUSTER_OFF,
    HASH_FIXED_PRECLUSTER_MAP_GROUPS,
])


def _pick_internal_col_name(existing_names, default_name) -> str:
    if default_name not in existing_names:
        return default_name
    while True:
        candidate = "{}_{}_".format(default_name, uuid.uuid4().hex[:8])
        if candidate not in existing_names:
            return candidate


def _pick_bucket_col_name(existing_names) -> str:
    """Return a collision-free transient bucket column name."""
    return _pick_internal_col_name(existing_names, BUCKET_KEY_COL)


def validate_precluster_mode(hash_fixed_precluster):
    if hash_fixed_precluster not in HASH_FIXED_PRECLUSTER_MODES:
        raise ValueError(
            "hash_fixed_precluster must be one of {}, got {!r}".format(
                sorted(HASH_FIXED_PRECLUSTER_MODES),
                hash_fixed_precluster,
            )
        )


def maybe_apply_repartition(
        dataset: "ray.data.Dataset",
        table: "Table",
        hash_fixed_precluster: str = HASH_FIXED_PRECLUSTER_AUTO,
) -> "ray.data.Dataset":
    """Optionally cluster rows for HASH_FIXED tables.

    ``auto`` currently behaves like ``off`` for append-only tables
    because the old ``map_groups`` strategy materializes each
    ``(partition, bucket)`` group on one Ray node. For primary-key
    tables, unsafe Ray write plans are rejected because multiple Ray
    tasks create independent Paimon writers and can assign overlapping
    sequence numbers.
    """
    validate_precluster_mode(hash_fixed_precluster)

    bucket_mode = BucketMode.from_table(table)
    is_primary_key_table = getattr(table, "is_primary_key_table", False)

    if bucket_mode != BucketMode.HASH_FIXED:
        if is_primary_key_table and bucket_mode in (
                BucketMode.HASH_DYNAMIC,
                BucketMode.CROSS_PARTITION,
        ):
            raise ValueError(
                "{} primary-key Ray writes are not supported. Multiple "
                "Ray tasks create independent Paimon writers, which can "
                "assign overlapping buckets or sequence numbers.".format(
                    bucket_mode.name
                )
            )
        return dataset

    if hash_fixed_precluster in (
            HASH_FIXED_PRECLUSTER_AUTO,
            HASH_FIXED_PRECLUSTER_OFF,
    ):
        if is_primary_key_table:
            raise ValueError(
                "HASH_FIXED primary-key Ray writes require "
                "hash_fixed_precluster='map_groups'. Direct writes can "
                "create overlapping sequence numbers when multiple Ray "
                "tasks write the same bucket."
            )
        return dataset

    grouped, bucket_col = _group_by_partition_bucket(dataset, table)
    regrouped = grouped.map_groups(_identity_batch, batch_format="pyarrow")
    return regrouped.drop_columns([bucket_col])


def _group_by_partition_bucket(
        dataset: "ray.data.Dataset",
        table: "Table",
        router=None,
):
    partition_keys = list(table.partition_keys or [])
    if router is None:
        from pypaimon.write.input_adapter import create_input_router
        router = create_input_router(table)
    col_names = set(f.name for f in table.fields)
    bucket_col = _pick_bucket_col_name(col_names)
    bucket_udf = _make_bucket_udf(router, bucket_col, table_arrow_schema(table, runtime=True))

    ds_with_bucket = dataset.map_batches(
        bucket_udf, batch_format="pyarrow", zero_copy_batch=True,
    )
    group_keys: List[str] = partition_keys + [bucket_col]
    return ds_with_bucket.groupby(group_keys), bucket_col


def _identity_batch(batch: pa.Table) -> pa.Table:
    return batch


def _make_bucket_udf(router, bucket_col, target_schema=None):
    """Build a map_batches UDF that appends a transient bucket column.

    The prepared router uses the writer's bucket assignment for each row.
    """
    def _udf(batch: pa.Table) -> pa.Table:
        if target_schema is not None:
            # Route and group by the values the writer will store.
            from pypaimon.ray.write_schema import _cast_to_table_schema
            batch = _cast_to_table_schema(batch, target_schema)
        if batch.num_rows == 0:
            return batch.append_column(
                bucket_col, pa.array([], type=pa.int32())
            )
        record_batch = batch.combine_chunks().to_batches()[0]
        return batch.append_column(bucket_col, router.route(record_batch))

    return _udf
