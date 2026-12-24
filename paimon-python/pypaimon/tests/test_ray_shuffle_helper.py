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

"""Unit tests for the Ray pre-shuffle helper in pypaimon/ray/shuffle.py.

These tests exercise the helper in isolation: the bucket-key UDF (with a
stub router), the collision-safe column name picker, the
large-type coercion, and the bucket-mode dispatch in
``maybe_apply_repartition``. Ray-based end-to-end behaviour is covered
in ``pypaimon/tests/ray_repartition_test.py``.
"""

import importlib.util
from pathlib import Path
import unittest
from unittest.mock import MagicMock

import pyarrow as pa

from pypaimon.schema.schema import Schema
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.bucket_mode import BucketMode

_SHUFFLE_PATH = (
    Path(__file__).resolve().parents[1] / "ray" / "shuffle.py"
)
_SHUFFLE_SPEC = importlib.util.spec_from_file_location(
    "pypaimon_ray_shuffle_under_test", _SHUFFLE_PATH)
_SHUFFLE = importlib.util.module_from_spec(_SHUFFLE_SPEC)
_SHUFFLE_SPEC.loader.exec_module(_SHUFFLE)

BUCKET_KEY_COL = _SHUFFLE.BUCKET_KEY_COL
_make_bucket_udf = _SHUFFLE._make_bucket_udf
_pick_bucket_col_name = _SHUFFLE._pick_bucket_col_name
maybe_apply_repartition = _SHUFFLE.maybe_apply_repartition


class BucketUdfTest(unittest.TestCase):
    """The bucket-key UDF appends a deterministic int32 column."""

    def _make_router(self, buckets_per_row):
        router = MagicMock(spec=["route"])
        router.route.return_value = pa.array(buckets_per_row, type=pa.int32())
        return router

    def test_appends_int32_bucket_column(self):
        router = self._make_router([0, 1, 0])
        udf = _make_bucket_udf(router, BUCKET_KEY_COL)
        batch = pa.table({"id": [10, 11, 12]})

        out = udf(batch)

        self.assertEqual(out.column_names, ["id", BUCKET_KEY_COL])
        self.assertEqual(out.schema.field(BUCKET_KEY_COL).type, pa.int32())
        self.assertEqual(out.column(BUCKET_KEY_COL).to_pylist(), [0, 1, 0])

    def test_empty_batch_appends_empty_column(self):
        router = self._make_router([])
        udf = _make_bucket_udf(router, BUCKET_KEY_COL)
        batch = pa.table({"id": pa.array([], type=pa.int32())})

        out = udf(batch)

        self.assertEqual(out.num_rows, 0)
        self.assertEqual(out.column_names, ["id", BUCKET_KEY_COL])
        # The router is short-circuited on empty input — we don't pay
        # the cost of combining empty chunks just to call into it.
        router.route.assert_not_called()

    def test_multichunk_batch_combines_before_routing(self):
        # Two record batches in the same table — the UDF must combine
        # before calling the router, otherwise the router sees
        # half the rows.
        router = self._make_router([0, 1, 2, 3])
        udf = _make_bucket_udf(router, BUCKET_KEY_COL)
        rb1 = pa.record_batch({"id": [1, 2]})
        rb2 = pa.record_batch({"id": [3, 4]})
        batch = pa.Table.from_batches([rb1, rb2])

        out = udf(batch)

        self.assertEqual(out.num_rows, 4)
        self.assertEqual(out.column(BUCKET_KEY_COL).to_pylist(), [0, 1, 2, 3])
        # Router is called exactly once with all four rows.
        router.route.assert_called_once()
        call = router.route.call_args
        passed_batch = call.args[0]
        self.assertEqual(passed_batch.num_rows, 4)


class PickBucketColNameTest(unittest.TestCase):
    """``_pick_bucket_col_name`` avoids collision with user columns."""

    def test_default_name_when_no_collision(self):
        self.assertEqual(
            _pick_bucket_col_name({"id", "name"}), BUCKET_KEY_COL)

    def test_fallback_when_default_collides(self):
        name = _pick_bucket_col_name({"id", BUCKET_KEY_COL})
        self.assertNotEqual(name, BUCKET_KEY_COL)
        self.assertTrue(name.startswith("__paimon_bucket_"))
        self.assertNotIn(name, {"id", BUCKET_KEY_COL})


class BucketModeDispatchTest(unittest.TestCase):
    """``maybe_apply_repartition`` clusters only supported HASH_FIXED
    writes and rejects unsafe primary-key Ray writes."""

    def _make_table(self, bucket_mode, is_primary_key_table=False):
        table = MagicMock()
        table.options.native_write_enabled.return_value = False
        table.options.bucket.return_value = {
            BucketMode.HASH_FIXED: 2, BucketMode.POSTPONE_MODE: -2,
        }.get(bucket_mode, -1)
        table.schema.return_value.cross_partition_update.return_value = bucket_mode == BucketMode.CROSS_PARTITION
        table.is_primary_key_table = is_primary_key_table
        return table

    def test_bucket_unaware_returns_dataset_unchanged(self):
        dataset = object()  # sentinel; must not be wrapped or mutated
        table = self._make_table(BucketMode.BUCKET_UNAWARE)

        self.assertIs(maybe_apply_repartition(dataset, table), dataset)

    def test_hash_dynamic_returns_dataset_unchanged(self):
        dataset = object()
        table = self._make_table(BucketMode.HASH_DYNAMIC)

        self.assertIs(maybe_apply_repartition(dataset, table), dataset)

    def test_hash_dynamic_primary_key_raises_value_error(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(
            BucketMode.HASH_DYNAMIC, is_primary_key_table=True)

        with self.assertRaisesRegex(ValueError, "HASH_DYNAMIC primary-key"):
            maybe_apply_repartition(dataset, table)
        dataset.map_batches.assert_not_called()

    def test_hash_dynamic_primary_key_map_groups_raises_value_error(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(
            BucketMode.HASH_DYNAMIC, is_primary_key_table=True)

        with self.assertRaisesRegex(ValueError, "HASH_DYNAMIC primary-key"):
            maybe_apply_repartition(dataset, table, "map_groups")
        dataset.map_batches.assert_not_called()

    def test_cross_partition_returns_dataset_unchanged(self):
        dataset = object()
        table = self._make_table(BucketMode.CROSS_PARTITION)

        self.assertIs(maybe_apply_repartition(dataset, table), dataset)

    def test_cross_partition_primary_key_raises_value_error(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(
            BucketMode.CROSS_PARTITION, is_primary_key_table=True)

        with self.assertRaisesRegex(ValueError, "CROSS_PARTITION primary-key"):
            maybe_apply_repartition(dataset, table)
        dataset.map_batches.assert_not_called()

    def test_postpone_primary_key_returns_dataset_unchanged(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(
            BucketMode.POSTPONE_MODE, is_primary_key_table=True)

        self.assertIs(maybe_apply_repartition(dataset, table), dataset)
        dataset.map_batches.assert_not_called()

    def test_hash_fixed_default_returns_dataset_unchanged(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(BucketMode.HASH_FIXED, is_primary_key_table=False)

        self.assertIs(maybe_apply_repartition(dataset, table), dataset)
        dataset.map_batches.assert_not_called()

    def test_hash_fixed_off_returns_dataset_unchanged(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(BucketMode.HASH_FIXED, is_primary_key_table=False)

        self.assertIs(
            maybe_apply_repartition(dataset, table, "off"),
            dataset,
        )
        dataset.map_batches.assert_not_called()

    def test_hash_fixed_primary_key_default_raises_value_error(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(BucketMode.HASH_FIXED, is_primary_key_table=True)

        with self.assertRaises(ValueError):
            maybe_apply_repartition(dataset, table)
        dataset.map_batches.assert_not_called()

    def test_hash_fixed_primary_key_off_raises_value_error(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(BucketMode.HASH_FIXED, is_primary_key_table=True)

        with self.assertRaises(ValueError):
            maybe_apply_repartition(dataset, table, "off")
        dataset.map_batches.assert_not_called()

    def test_hash_fixed_map_groups_runs_map_batches_groupby_chain(self):
        dataset = MagicMock(name="dataset")
        dataset.map_batches.return_value.groupby.return_value \
            .map_groups.return_value.drop_columns.return_value = "clustered"
        table = self._make_table(BucketMode.HASH_FIXED)
        table.schema.return_value = TableSchema(
            fields=Schema.from_pyarrow_schema(pa.schema([
                ('id', pa.int64()), ('value', pa.string())])).fields,
            options={'bucket': '2', 'bucket-key': 'id'},
        )
        table.partition_keys = table.schema().partition_keys
        table.fields = table.schema().fields

        out = maybe_apply_repartition(dataset, table, "map_groups")

        self.assertEqual(out, "clustered")
        # The helper appends a transient bucket column, groups by it,
        # runs the identity batch over each group, then drops the
        # transient column. We assert the call chain, not its kwargs,
        # since defaults are an implementation detail.
        dataset.map_batches.assert_called_once()
        dataset.map_batches.return_value.groupby.assert_called_once()
        dataset.map_batches.return_value.groupby.return_value \
            .map_groups.assert_called_once()
        dataset.map_batches.return_value.groupby.return_value \
            .map_groups.return_value.drop_columns.assert_called_once_with(
                [BUCKET_KEY_COL]
            )

    def test_hash_fixed_groups_include_partition_keys(self):
        dataset = MagicMock(name="dataset")
        table = self._make_table(BucketMode.HASH_FIXED)
        table.schema.return_value = TableSchema(
            fields=Schema.from_pyarrow_schema(pa.schema([
                ('id', pa.int64()), ('dt', pa.string())])).fields,
            partition_keys=['dt'], options={'bucket': '2', 'bucket-key': 'id'},
        )
        table.partition_keys = table.schema().partition_keys
        table.fields = table.schema().fields

        maybe_apply_repartition(dataset, table, "map_groups")

        group_call = dataset.map_batches.return_value.groupby.call_args
        passed_keys = group_call.args[0]
        self.assertEqual(passed_keys, ["dt", BUCKET_KEY_COL])

    def test_invalid_precluster_mode_raises_value_error(self):
        dataset = object()
        table = self._make_table(BucketMode.HASH_FIXED)

        with self.assertRaises(ValueError):
            maybe_apply_repartition(dataset, table, "hash_shuffle")


if __name__ == "__main__":
    unittest.main()
