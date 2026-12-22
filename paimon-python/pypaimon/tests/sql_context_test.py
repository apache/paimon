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

import os
import unittest

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange

SQLContext = pytest.importorskip('pypaimon_rust.datafusion').SQLContext

pytestmark = pytest.mark.native_plan


WAREHOUSE = os.environ.get("PAIMON_TEST_WAREHOUSE", "/tmp/paimon-warehouse")


class SQLContextTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        """Create the test table once before all tests in this class."""
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": WAREHOUSE})
        ctx.sql("DROP TABLE IF EXISTS sql_test_table")
        ctx.sql("CREATE TABLE sql_test_table (id INT, name STRING)")
        ctx.sql("INSERT INTO sql_test_table VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')")

    @classmethod
    def tearDownClass(cls):
        """Clean up the test table after all tests."""
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": WAREHOUSE})
        ctx.sql("DROP TABLE IF EXISTS sql_test_table")

    def _create_sql_context(self):
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": WAREHOUSE})
        return ctx

    def test_sql_returns_table(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT id, name FROM sql_test_table ORDER BY id")
        table = pa.Table.from_batches(batches)
        self.assertIsInstance(table, pa.Table)
        self.assertEqual(table.num_rows, 3)
        self.assertEqual(table.column("id").to_pylist(), [1, 2, 3])
        self.assertEqual(table.column("name").to_pylist(), ["alice", "bob", "carol"])

    def test_sql_to_pandas(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT id, name FROM sql_test_table ORDER BY id")
        table = pa.Table.from_batches(batches)
        df = table.to_pandas()
        self.assertEqual(len(df), 3)
        self.assertListEqual(list(df.columns), ["id", "name"])

    def test_sql_with_filter(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT id, name FROM sql_test_table WHERE id > 1 ORDER BY id")
        table = pa.Table.from_batches(batches)
        self.assertEqual(table.num_rows, 2)
        self.assertEqual(table.column("id").to_pylist(), [2, 3])

    def test_sql_with_empty_result(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT id, name FROM sql_test_table WHERE id > 4 ORDER BY id")
        self.assertEqual(len(batches), 0)

    def test_sql_with_aggregation(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT count(*) AS cnt FROM sql_test_table")
        table = pa.Table.from_batches(batches)
        self.assertEqual(table.column("cnt").to_pylist(), [3])

    def test_sql_two_part_reference(self):
        ctx = self._create_sql_context()
        batches = ctx.sql("SELECT count(*) AS cnt FROM default.sql_test_table")
        table = pa.Table.from_batches(batches)
        self.assertEqual(table.column("cnt").to_pylist(), [3])


def _create_sequence_field_table(tmp_path, sequence_fields, other_column="other_ts", sequence_column="ts"):
    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("db", False)
    ctx = SQLContext()
    ctx.register_catalog("paimon", options)
    ctx.sql(
        f'CREATE TABLE paimon.db.t (id INT, t0 INT, "{sequence_column}" INT, "{other_column}" INT, amount INT, '
        "PRIMARY KEY (id)) "
        f"WITH ('bucket'='1', 'merge-engine'='partial-update', 'sequence.field'='{sequence_fields}')"
    )
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 5, 10, 1, 100)")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 5, 9, 99, 900)")
    return catalog, options


def _read_sequence_field_table(options, column):
    reopened = SQLContext()
    reopened.register_catalog("paimon", options)
    batches = reopened.sql(f"SELECT {column}, amount FROM paimon.db.t")
    return pa.Table.from_batches(batches).to_pylist()


@pytest.mark.parametrize("sequence_fields,reuse_old_name", [
    ("t0, ts", False), ("t0, ts", True), ("t0,ts", True),
])
def test_rename_sequence_field(tmp_path, sequence_fields, reuse_old_name):
    catalog, options = _create_sequence_field_table(tmp_path, sequence_fields)
    changes = [SchemaChange.rename_column("ts", "stamp")]
    if reuse_old_name:
        changes.append(SchemaChange.rename_column("other_ts", "ts"))
    catalog.alter_table("db.t", changes)
    assert _read_sequence_field_table(options, "stamp") == [{"stamp": 10, "amount": 100}]


def test_rename_trailing_empty_sequence_field(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0,", sequence_column="")
    catalog.alter_table("db.t", [SchemaChange.rename_column("", "stamp")])
    assert _read_sequence_field_table(options, "stamp") == [{"stamp": 10, "amount": 100}]
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == "t0,stamp"


def test_rename_sequence_field_to_trailing_empty_name(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts")
    catalog.alter_table("db.t", [
        SchemaChange.rename_column("ts", " ts"),
        SchemaChange.rename_column(" ts", ""),
    ])
    assert _read_sequence_field_table(options, '""') == [{"": 10, "amount": 100}]
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == "t0, "


def test_rename_sequence_fields_reuses_temporary_name(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts")
    catalog.alter_table("db.t", [
        SchemaChange.rename_column("t0", "temporary"),
        SchemaChange.rename_column("temporary", "t0"),
        SchemaChange.rename_column("ts", "temporary"),
        SchemaChange.rename_column("other_ts", "ts"),
    ])
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == "t0,temporary"
    assert _read_sequence_field_table(options, "temporary") == [{"temporary": 10, "amount": 100}]


@pytest.mark.parametrize("initial_sequence, updated_sequence, expected_sequence, expected_row", [
    pytest.param("t0, other_ts", "t0, ts", "t0, ts", {"stamp": 9, "amount": 900}, id="changed"),
    pytest.param("t0, ts", "t0, ts", "t0,stamp", {"stamp": 10, "amount": 100}, id="same-padded-value"),
])
def test_rename_sequence_field_and_set_reused_name(
        tmp_path, initial_sequence, updated_sequence, expected_sequence, expected_row):
    catalog, options = _create_sequence_field_table(tmp_path, initial_sequence)
    catalog.alter_table("db.t", [
        SchemaChange.rename_column("ts", "stamp"),
        SchemaChange.rename_column("other_ts", "ts"),
        SchemaChange.set_option("sequence.field", updated_sequence),
    ])
    assert _read_sequence_field_table(options, "stamp") == [expected_row]
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == expected_sequence


def test_rename_non_sequence_column_matching_padded_entry(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts", other_column=" ts")
    catalog.alter_table("db.t", [SchemaChange.rename_column(" ts", "backup")])
    assert _read_sequence_field_table(options, "ts") == [{"ts": 10, "amount": 100}]


def test_rename_sequence_field_keeps_native_control_character(tmp_path):
    other_column = "\x1cts"
    catalog, options = _create_sequence_field_table(tmp_path, f"t0, {other_column}", other_column)
    catalog.alter_table("db.t", [SchemaChange.rename_column("ts", "stamp")])
    assert _read_sequence_field_table(options, "stamp") == [{"stamp": 9, "amount": 900}]


def test_rename_control_character_column_preserves_python_sequence_order(tmp_path):
    other_column = "\x1cts"
    catalog, _ = _create_sequence_field_table(tmp_path, f"t0,{other_column}", other_column)
    catalog.alter_table("db.t", [
        SchemaChange.rename_column(other_column, " ts"),
        SchemaChange.rename_column(" ts", "backup"),
    ])
    table = catalog.get_table("db.t").copy({
        "scan.native-plan.enabled": "false",
        "read.native.enabled": "false",
    })
    read = table.new_read_builder().with_projection(["ts", "amount"])
    splits = read.new_scan().plan().splits()
    assert read.new_read().to_arrow(splits).to_pylist() == [{"ts": 10, "amount": 100}]


def test_rename_sequence_field_to_native_control_character(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts")
    new_name = "\x1cstamp"
    catalog.alter_table("db.t", [
        SchemaChange.rename_column("ts", " ts"),
        SchemaChange.rename_column(" ts", new_name),
    ])
    assert _read_sequence_field_table(options, f'"{new_name}"') == [{new_name: 10, "amount": 100}]


@pytest.fixture
def catalog_sql(tmp_path):
    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("db", False)

    def sql(query):
        ctx = SQLContext()
        ctx.register_catalog("paimon", options)
        return [row for batch in ctx.sql(query) for row in batch.to_pylist()]

    return catalog, sql


def test_rename_ordering_column_preserves_group_deletes(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (
               id BIGINT, ts BIGINT, channel STRING, ts2 BIGINT, label STRING, op STRING, PRIMARY KEY (id)
           ) WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
                   'fields.ts.sequence-group'='channel', 'fields.ts.sequence-group.sort-order'='ascending',
                   'fields.ts2.sequence-group'='label', 'partial-update.remove-record-on-sequence-group'='ts,ts2')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 'organic', 100, 'active', '+I')")
    catalog.alter_table("db.events", [SchemaChange.rename_column("ts", "event_time")])
    options = catalog.get_table("db.events").table_schema.options
    assert options["partial-update.remove-record-on-sequence-group"] == "event_time,ts2"

    query = "SELECT event_time, channel, label FROM paimon.db.events"
    original = [{"event_time": 100, "channel": "organic", "label": "active"}]
    assert sql(query) == original
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 'older', NULL, NULL, '+I')")
    assert sql(query) == original
    sql("INSERT INTO paimon.db.events VALUES (1, 90, NULL, NULL, NULL, '-D')")
    assert sql(query) == original
    sql("INSERT INTO paimon.db.events VALUES (1, 101, NULL, NULL, NULL, '-D')")
    assert sql(query) == []


def _create_amount_table(sql, *, original_sum=False):
    aggregation = ", 'fields.amount.aggregate-function'='sum'" if original_sum else ""
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount'{aggregation})""")


@pytest.mark.parametrize("set_group", [None, "ts", "event_time"])
def test_remove_original_group_after_rename(catalog_sql, set_group):
    catalog, sql = catalog_sql
    _create_amount_table(sql)
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    changes = [SchemaChange.rename_column("ts", "event_time")]
    if set_group == "ts":
        changes.insert(0, SchemaChange.set_option("fields.ts.sequence-group", "amount"))
    if set_group == "event_time":
        changes.append(SchemaChange.set_option("fields.event_time.sequence-group", "amount"))
    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.ts.sequence-group")])

    query = "SELECT amount FROM paimon.db.events"
    keep_group = set_group == "event_time"
    sql("INSERT INTO paimon.db.events (id, amount) VALUES (1, 5)")
    assert sql(query) == [{"amount": 7 if keep_group else 5}]
    sql("INSERT INTO paimon.db.events (id, event_time) VALUES (1, 101)")
    assert sql(query) == [{"amount": None if keep_group else 5}]


def test_remove_original_group_after_reusing_ordering_name(catalog_sql):
    catalog, sql = catalog_sql
    _create_amount_table(sql)
    catalog.alter_table("db.events", [
        SchemaChange.rename_column("ts", "event_time"),
        SchemaChange.add_column("ts", AtomicType("INT")),
        SchemaChange.remove_option("fields.ts.sequence-group"),
    ])

    # A stale group would discard both amounts during the write because event_time is null.
    sql("INSERT INTO paimon.db.events (id, ts, amount) VALUES (2, 101, 4), (2, 102, 6)")
    assert sql("SELECT ts, amount FROM paimon.db.events") == [{"ts": 102, "amount": 6}]
    assert "fields.event_time.sequence-group" not in catalog.get_table("db.events").table_schema.options


@pytest.mark.parametrize("names", [("ts", "ts2"), ("ts2", "ts"), ("ts", "old_ts"), ("old_ts", "ts")],
                         ids=["original", "original-reversed", "current", "current-reversed"])
def test_remove_both_groups_after_reusing_ordering_name(catalog_sql, names):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, ts2 INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update',
                 'fields.ts.sequence-group'='amount', 'fields.ts2.sequence-group'='tax',
                 'fields.ts.sequence-group.sort-order'='ascending',
                 'fields.ts2.sequence-group.sort-order'='descending')""")
    changes = [SchemaChange.rename_column("ts", "old_ts"), SchemaChange.rename_column("ts2", "ts")]
    for name in names:
        changes.append(SchemaChange.remove_option(f"fields.{name}.sequence-group"))
        changes.append(SchemaChange.remove_option(f"fields.{name}.sequence-group.sort-order"))
    catalog.alter_table("db.events", changes)

    sql("INSERT INTO paimon.db.events (id, amount, tax) VALUES (1, 4, 10), (1, 6, 12)")
    assert sql("SELECT amount, tax FROM paimon.db.events") == [{"amount": 6, "tax": 12}]
    assert not any(".sequence-group" in k for k in catalog.get_table("db.events").table_schema.options)


@pytest.mark.parametrize("changes", [
    [SchemaChange.rename_column("ts", "event_time")],
    [SchemaChange.rename_column("amount", "tmp"), SchemaChange.rename_column("tax", "amount"),
     SchemaChange.rename_column("tmp", "tax")],
], ids=["ordering", "swap-values"])
def test_rename_preserves_historical_group_bindings(catalog_sql, changes):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                 'fields.ts.sequence-group.sort-order'='ascending', 'fields.amount.aggregate-function'='sum',
                 'partial-update.remove-record-on-sequence-group'='ts')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, 9)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, 1)")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", changes)
    table = catalog.get_table("db.events")

    def read(view):
        builder = view.new_read_builder().with_projection(["amount", "tax"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    snapshot = table.copy({"scan.snapshot-id": "2"})
    assert read(snapshot) == [{"amount": 12, "tax": 1}]
    assert snapshot.table_schema.options["fields.ts.sequence-group.sort-order"] == "ascending"
    assert snapshot.table_schema.options["partial-update.remove-record-on-sequence-group"] == "ts"

    # Explicit overrides and removals survive chained copies.
    key = "fields.amount.aggregate-function"
    assert read(table.copy({key: "max"}).copy({"scan.tag-name": "before"})) == [{"amount": 7, "tax": 1}]
    assert read(snapshot.copy({key: None})) == [{"amount": 5, "tax": 1}]


def test_renamed_member_inherits_snapshot_default_aggregate(catalog_sql):
    catalog, sql = catalog_sql
    default = "fields.default-aggregate-function"
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='tax, amount',
                 'fields.default-aggregate-function'='sum')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, 9)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, 1)")
    catalog.alter_table("db.events", [
        SchemaChange.remove_option(default),
        SchemaChange.set_option("fields.amount.aggregate-function", "sum"),
    ])
    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])

    def read(view):
        builder = view.new_read_builder().with_projection(["amount", "tax"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    snapshot = catalog.get_table("db.events").copy({"scan.version": "2"})
    # Only amount changed names. Restoring the table-wide SUM would also sum tax.
    assert read(snapshot) == [{"amount": 12, "tax": 1}]
    assert read(snapshot.copy({default: "max"})) == [{"amount": 7, "tax": 9}]
    assert read(snapshot.copy({default: None})) == [{"amount": 5, "tax": 1}]


@pytest.mark.parametrize("data_type, first, second, expected", [
    ("INT", "9", "1", 1),
    ("INT", "9", "NULL", None),
    ("STRING", "'open'", "'closed'", "closed"),
])
def test_renamed_member_does_not_inherit_new_default_aggregate(catalog_sql, data_type, first, second, expected):
    catalog, sql = catalog_sql
    default = "fields.default-aggregate-function"
    amount = "fields.amount.aggregate-function"
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, value {data_type}, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount,value',
                  'fields.amount.aggregate-function'='sum')""")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 100, 7, {first})")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 101, 5, {second})")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [
        SchemaChange.remove_option(amount),
        SchemaChange.set_option(default, "sum"),
        SchemaChange.set_option("fields.value.aggregate-function", "last_non_null_value"),
    ])
    catalog.alter_table("db.events", [SchemaChange.rename_column("value", "renamed")])

    def read(view):
        builder = view.new_read_builder().with_projection(["amount", "value"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    # Only amount inherits SUM. The original value can still be cleared by NULL.
    table = catalog.get_table("db.events")
    assert read(table.copy({"scan.version": "2"})) == [{"amount": 12, "value": expected}]
    tagged = table.copy({"scan.version": "before", amount: "max"})
    assert read(tagged) == [{"amount": 7, "value": expected}]
    assert read(tagged.copy({amount: None})) == [{"amount": 12, "value": expected}]
    assert read(table.copy({"scan.version": "2", default: None})) == [{"amount": 5, "value": expected}]

    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])
    snapshot = catalog.get_table("db.events").copy({"scan.version": "2", amount: None})
    assert read(snapshot) == [{"amount": 12, "value": expected}]


@pytest.mark.parametrize("function, first, second", [("last_non_null_value", 9, "NULL"), ("max", 90, "70")])
def test_former_ordering_field_inherits_default_after_unrelated_rename(catalog_sql, function, first, second):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, rev INT, amount INT, memo STRING, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.rev.sequence-group'='amount',
                  'fields.amount.aggregate-function'='{function}')""")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 100, {first}, 10, 'a')")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 101, {second}, 10, 'b')")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [
        SchemaChange.remove_option("fields.rev.sequence-group"),
        SchemaChange.set_option("fields.ts.sequence-group", "rev,amount"),
        SchemaChange.remove_option("fields.amount.aggregate-function"),
        SchemaChange.set_option("fields.default-aggregate-function", function),
        SchemaChange.set_option("fields.memo.aggregate-function", "last_non_null_value"),
    ])

    def read(view):
        builder = view.new_read_builder().with_projection(["rev"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    assert read(catalog.get_table("db.events").copy({"scan.version": "2"})) == [{"rev": first}]
    catalog.alter_table("db.events", [SchemaChange.rename_column("memo", "note")])
    table = catalog.get_table("db.events")
    for selector in ({"scan.snapshot-id": "2"}, {"scan.tag-name": "before"}):
        snapshot = table.copy(selector)
        assert read(snapshot) == [{"rev": first}]
        assert "fields.ts.aggregate-function" not in snapshot.table_schema.options


def test_renamed_member_uses_target_snapshot_aggregate_on_repeated_copy(catalog_sql):
    catalog, sql = catalog_sql
    _create_amount_table(sql, original_sum=True)
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5)")
    catalog.get_table("db.events").create_tag("before", 2)
    key = "fields.amount.aggregate-function"
    catalog.alter_table("db.events", [SchemaChange.set_option(key, "max")])
    sql("INSERT INTO paimon.db.events VALUES (2, 102, 1)")
    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])
    table = catalog.get_table("db.events")

    def read(view):
        builder = view.new_read_builder().with_projection(["id", "amount"])
        rows = builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()
        return {row["id"]: row["amount"] for row in rows}

    older = table.copy({"scan.version": "before"})
    newer = table.copy({"scan.version": "3"})
    assert read(older) == read(newer.copy({"scan.version": "before"})) == {1: 12}
    assert read(newer) == read(older.copy({"scan.version": "3"})) == {1: 7, 2: 1}
    assert read(older.copy({key: None}).copy({"scan.version": "3"})) == {1: 5, 2: 1}


@pytest.mark.parametrize("ordering", ["ts", "ts,seq"])
def test_rename_ordering_column_keeps_current_member_aggregate(catalog_sql, ordering):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, seq INT, amount INT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.{ordering}.sequence-group'='amount',
                  'fields.amount.aggregate-function'='sum')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 1, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 2, 5)")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [SchemaChange.set_option("fields.amount.aggregate-function", "max")])
    query = "SELECT amount FROM paimon.db.events"
    assert sql(query + " VERSION AS OF 2") == [{"amount": 7}]

    # The ordering column keeps its ID, so amount is still in the same group.
    catalog.alter_table("db.events", [SchemaChange.rename_column("ts", "event_time")])
    assert sql(query) == [{"amount": 7}]
    table = catalog.get_table("db.events")
    for version in ("2", "before"):
        builder = table.copy({"scan.version": version}).new_read_builder().with_projection(["amount"])
        assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist() == [{"amount": 7}]


@pytest.mark.parametrize("original_sum, members, current_value, historical_value", [
    (True, "amount,tax", 2, 12),
    (False, "amount,tax", 5, 5),
    (True, "tax,amount", 2, 12),
], ids=["sum-on-original", "sum-on-replacement", "reordered-members"])
def test_readded_group_column_keeps_its_historical_aggregation(
        catalog_sql, original_sum, members, current_value, historical_value):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount,tax')""")
    key = "fields.amount.aggregate-function"
    if original_sum:
        catalog.alter_table("db.events", [SchemaChange.set_option(key, "sum")])
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, 9)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, 1)")
    catalog.get_table("db.events").create_tag("before", 2)

    changes = [
        SchemaChange.rename_column("amount", "old_amount"),
        SchemaChange.drop_column("old_amount"),
        SchemaChange.add_column("amount", AtomicType("INT")),
        SchemaChange.set_option("fields.ts.sequence-group", members),
        # The unchanged tax column should keep its current aggregate even on historical reads.
        SchemaChange.set_option("fields.tax.aggregate-function", "max"),
    ]
    if not original_sum:
        changes.append(SchemaChange.set_option(key, "sum"))
    catalog.alter_table("db.events", changes)

    query = "SELECT amount FROM paimon.db.events"
    assert sql(query) == [{"amount": None}]
    sql("INSERT INTO paimon.db.events (id, ts, amount) VALUES (1, 102, 3)")
    sql("INSERT INTO paimon.db.events (id, ts, amount) VALUES (1, 103, 2)")
    assert sql(query) == [{"amount": current_value}]

    table = catalog.get_table("db.events")
    for selector in ({"scan.snapshot-id": "2"}, {"scan.tag-name": "before"}):
        historical = table.copy(selector)
        builder = historical.new_read_builder().with_projection(["amount", "tax"])
        rows = builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()
        assert rows == [{"amount": historical_value, "tax": 9}]


def test_rename_replacement_preserves_snapshot_aggregate(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                 'fields.amount.aggregate-function'='sum')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5)")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [
        SchemaChange.drop_column("amount"),
        SchemaChange.add_column("amount", AtomicType("INT")),
        SchemaChange.set_option("fields.ts.sequence-group", "amount"),
        SchemaChange.rename_column("amount", "total"),
    ])

    query = "SELECT total FROM paimon.db.events"
    assert sql(query) == [{"total": None}]
    sql("INSERT INTO paimon.db.events VALUES (1, 102, 3)")
    sql("INSERT INTO paimon.db.events VALUES (1, 103, 2)")
    assert sql(query) == [{"total": 2}]

    table = catalog.get_table("db.events")
    for version in ("2", "before"):
        builder = table.copy({"scan.version": version}).new_read_builder().with_projection(["amount"])
        assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist() == [{"amount": 12}]


@pytest.mark.parametrize("initial_group", [False, True], ids=["added", "expanded"])
def test_rename_preserves_added_group_with_default_aggregate(catalog_sql, initial_group):
    catalog, sql = catalog_sql
    group = "fields.ts.sequence-group"
    default = "fields.default-aggregate-function"
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update')""")
    if initial_group:
        catalog.alter_table("db.events", [SchemaChange.set_option(group, "amount")])
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, 9)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, 1)")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [
        SchemaChange.set_option(group, "amount,tax"),
        SchemaChange.set_option(default, "sum"),
    ])

    def read(table):
        builder = table.new_read_builder().with_projection(["amount", "tax"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    expected = [{"amount": 12, "tax": 10}]
    assert read(catalog.get_table("db.events").copy({"scan.version": "2"})) == expected
    catalog.alter_table("db.events", [SchemaChange.rename_column("ts", "event_time")])
    table = catalog.get_table("db.events")
    for version in ("2", "before"):
        assert read(table.copy({"scan.version": version})) == expected
    assert read(table.copy({"fields.amount.aggregate-function": "max", "scan.version": "2"})) == [
        {"amount": 7, "tax": 10}]
    assert read(table.copy({default: "max"}).copy({"scan.version": "2"})) == [{"amount": 7, "tax": 9}]
    assert read(table.copy({"scan.version": "before", default: None})) == [{"amount": 5, "tax": 1}]


@pytest.mark.parametrize("ordering, sum_option, expected_tax", [
    ("ts,seq", "fields.tax.aggregate-function", 1),
    ("ts,seq", "fields.default-aggregate-function", 1),
    ("seq", "fields.tax.aggregate-function", 10),
])
def test_rename_preserves_historical_ordering_field_ownership(catalog_sql, ordering, sum_option, expected_tax):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, seq INT, amount INT, tax INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                 'fields.default-aggregate-function'='last_non_null_value')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 2, 7, 9)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 1, 5, 1)")
    catalog.get_table("db.events").create_tag("before", 2)
    catalog.alter_table("db.events", [
        SchemaChange.remove_option("fields.ts.sequence-group"),
        SchemaChange.set_option(f"fields.{ordering}.sequence-group", "amount,tax"),
        SchemaChange.set_option(sum_option, "sum"),
    ])
    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])
    assert sql("SELECT tax FROM paimon.db.events") == [{"tax": 10}]

    table = catalog.get_table("db.events")

    def read(options):
        builder = table.copy(options).new_read_builder().with_projection(["amount", "tax"])
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    # The historical group owns ts until explicitly removed. Only an independent group can aggregate tax.
    for version in ("2", "before"):
        assert read({"scan.version": version}) == [{"amount": 7, "tax": expected_tax}]
    assert read({"scan.version": "2", "fields.ts.sequence-group": None}) == [{"amount": 5, "tax": 10}]


@pytest.mark.parametrize("column, direction, expected", [
    ("amount", "descending", 5), ("ts", "ascending", 7), ("seq", "ascending", 7),
], ids=["remove", "rename-old", "rename-new"])
def test_rename_after_removing_or_moving_historical_group(catalog_sql, column, direction, expected):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, seq INT, amount INT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                  'fields.ts.sequence-group.sort-order'='{direction}')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 2, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 1, 5)")
    changes = [SchemaChange.remove_option("fields.ts.sequence-group"),
               SchemaChange.remove_option("fields.ts.sequence-group.sort-order")]
    if column != "amount":
        changes.append(SchemaChange.set_option("fields.seq.sequence-group", "amount"))
    catalog.alter_table("db.events", changes)
    catalog.alter_table("db.events", [SchemaChange.rename_column(column, "renamed")])

    snapshot = catalog.get_table("db.events").copy({"scan.snapshot-id": "2"})
    builder = snapshot.new_read_builder().with_projection(["amount"])
    assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist() == [{"amount": expected}]


def test_remove_original_composite_group_after_drop(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, seq INT, amount INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts,seq.sequence-group'='amount')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 2, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 1, 5)")
    query = "SELECT amount FROM paimon.db.events"
    assert sql(query) == [{"amount": 7}]

    catalog.alter_table("db.events", [
        SchemaChange.rename_column("ts", "event_time"),
        SchemaChange.drop_column("seq"),
        SchemaChange.remove_option("fields.ts,seq.sequence-group"),
    ])

    assert sql("SELECT event_time, amount FROM paimon.db.events") == [{"event_time": 100, "amount": 5}]
    sql("INSERT INTO paimon.db.events (id, amount) VALUES (1, 3)")
    assert sql(query) == [{"amount": 3}]


@pytest.mark.parametrize("original_sum", [False, True])
def test_rebind_group_and_sum_to_reused_column_name(catalog_sql, original_sum):
    catalog, sql = catalog_sql
    _create_amount_table(sql, original_sum=original_sum)
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    original = catalog.get_table("db.events").table_schema
    changes = [
        SchemaChange.rename_column("amount", "previous"),
        SchemaChange.add_column("amount", AtomicType("INT")),
        SchemaChange.set_option("fields.amount.aggregate-function", "sum"),
    ]
    # The group still protects previous until it is explicitly rebound to the new amount.
    with pytest.raises(RuntimeError, match="amount.*requires a sequence group"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema == original
    assert sql("SELECT amount FROM paimon.db.events") == [{"amount": 7}]

    changes.append(SchemaChange.set_option("fields.ts.sequence-group", "amount"))
    # An explicit aggregate on the now ungrouped column cannot be discarded.
    conflict = SchemaChange.set_option("fields.previous.aggregate-function", "sum")
    with pytest.raises(RuntimeError, match="previous.*requires a sequence group"):
        catalog.alter_table("db.events", changes + [conflict])
    assert catalog.get_table("db.events").table_schema.id == 0

    catalog.alter_table("db.events", changes)
    query = "SELECT previous, amount FROM paimon.db.events"
    assert sql(query) == [{"previous": 7, "amount": None}]
    sql("INSERT INTO paimon.db.events VALUES (1, 101, NULL, 3)")
    sql("INSERT INTO paimon.db.events VALUES (1, 102, NULL, 2)")
    assert sql(query) == [{"previous": 7, "amount": 5}]


def test_rename_protected_column_preserves_aggregation(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id BIGINT, ts BIGINT, amount BIGINT, op STRING, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                 'fields.amount.aggregate-function'='sum', 'fields.amount.ignore-retract'='true',
                 'rowkind.field'='op')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, '+I')")
    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])
    options = catalog.get_table("db.events").table_schema.options
    assert options["fields.total.aggregate-function"] == "sum"
    assert "fields.amount.aggregate-function" not in options

    query = "SELECT total FROM paimon.db.events"
    assert sql(query) == [{"total": 7}]
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, '+I')")
    assert sql(query) == [{"total": 12}]
    sql("INSERT INTO paimon.db.events VALUES (1, 102, 2, '-D')")
    assert sql(query) == [{"total": 12}]


@pytest.mark.parametrize("changes, expected, after_insert", [
    ([SchemaChange.rename_column("amount", "total")], 5, 3),
    ([SchemaChange.rename_column("amount", "total"),
      SchemaChange.set_option("fields.total.aggregate-function", "sum")], 12, 15),
    ([SchemaChange.rename_column("amount", "subtotal"),
      SchemaChange.set_option("fields.subtotal.aggregate-function", "max"),
      SchemaChange.rename_column("subtotal", "total")], 7, 7),
    ([SchemaChange.rename_column("amount", "total"),
      SchemaChange.add_column("amount", AtomicType("INT"))], 12, 15),
], ids=["remove-migrated-sum", "explicit-sum", "intermediate-max", "reused-column-name"])
def test_remove_original_aggregation_after_rename(catalog_sql, changes, expected, after_insert):
    catalog, sql = catalog_sql
    _create_amount_table(sql, original_sum=True)
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5)")

    catalog.alter_table("db.events", changes + [
        SchemaChange.set_option("fields.ts.sequence-group", "total"),
        SchemaChange.remove_option("fields.amount.aggregate-function"),
    ])

    query = "SELECT total FROM paimon.db.events"
    assert sql(query) == [{"total": expected}]
    sql("INSERT INTO paimon.db.events (id, ts, total) VALUES (1, 102, 3)")
    assert sql(query) == [{"total": after_insert}]


def test_rename_without_aggregation_keeps_unused_target_retract_option(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, amount INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.total.ignore-retract'='true')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 5)")
    assert sql("SELECT amount FROM paimon.db.events") == [{"amount": 5}]

    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])

    assert sql("SELECT total FROM paimon.db.events") == [{"total": 5}]
    assert catalog.get_table("db.events").table_schema.options["fields.total.ignore-retract"] == "true"


@pytest.mark.parametrize("column, expected_key", [("id", 1), ("ts", 101)])
def test_rename_key_with_default_aggregation_keeps_unused_target_retract_option(catalog_sql, column, expected_key):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, op STRING, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
                 'fields.ts.sequence-group'='amount', 'fields.default-aggregate-function'='sum',
                 'fields.op.aggregate-function'='last_non_null_value', 'fields.renamed.ignore-retract'='true')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, '+I')")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 2, '-D')")
    expected = [{"renamed": expected_key, "amount": 5}]
    assert sql(f"SELECT {column} AS renamed, amount FROM paimon.db.events") == expected

    catalog.alter_table("db.events", [SchemaChange.rename_column(column, "renamed")])

    assert sql("SELECT renamed, amount FROM paimon.db.events") == expected
    assert catalog.get_table("db.events").table_schema.options["fields.renamed.ignore-retract"] == "true"


@pytest.mark.parametrize("sum_option", ["fields.amount.aggregate-function", "fields.default-aggregate-function"])
def test_rename_rejects_target_retract_option(catalog_sql, sum_option):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, op STRING, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
                  'fields.ts.sequence-group'='amount', '{sum_option}'='sum',
                  'fields.op.aggregate-function'='last_non_null_value', 'fields.total.ignore-retract'='true')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, '+I')")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 2, '-D')")
    rename = SchemaChange.rename_column("amount", "total")
    with pytest.raises(RuntimeError, match=r"fields\.total\.ignore-retract"):
        catalog.alter_table("db.events", [rename])
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT amount FROM paimon.db.events") == [{"amount": 5}]

    catalog.alter_table("db.events", [SchemaChange.remove_option("fields.total.ignore-retract"), rename])
    assert sql("SELECT total FROM paimon.db.events") == [{"total": 5}]


def test_rename_protected_column_preserves_listagg_options(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id BIGINT, ts BIGINT, tags STRING, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='tags',
                 'fields.tags.aggregate-function'='listagg', 'fields.tags.list-agg-delimiter'='|',
                 'fields.tags.distinct'='true')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 'a')")
    catalog.alter_table("db.events", [SchemaChange.rename_column("tags", "labels")])

    query = "SELECT labels FROM paimon.db.events"
    assert sql(query) == [{"labels": "a"}]
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 'a|b')")
    assert sql(query) == [{"labels": "a|b"}]


@pytest.mark.parametrize("function,operand", [("sum", 1), ("product", 2)])
def test_rename_preserves_integer_overflow_check(catalog_sql, function, operand):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount',
                  'fields.amount.aggregate-function'='{function}',
                  'fields.amount.{function}.fail-on-overflow'='true')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 2147483647)")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 101, {operand})")
    with pytest.raises(ValueError, match="overflowed"):
        sql("SELECT amount FROM paimon.db.events")
    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "total")])
    with pytest.raises(ValueError, match="overflowed"):
        sql("SELECT total FROM paimon.db.events")


def test_rename_preserves_merge_map_time_field(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, attrs MAP(STRING, STRUCT<stamp STRING, payload STRING>),
               PRIMARY KEY (id)) WITH ('bucket'='1', 'merge-engine'='partial-update',
               'fields.ts.sequence-group'='attrs', 'fields.attrs.aggregate-function'='merge_map_with_keytime',
               'fields.attrs.ts-field'='stamp', 'fields.attrs.overwrite-on-equal-ts'='true')""")
    for ts, stamp, payload in [(100, "9", "a"), (101, "1", "z")]:
        sql(f"""INSERT INTO paimon.db.events VALUES
                (1, {ts}, MAP(['x'], [named_struct('stamp', '{stamp}', 'payload', '{payload}')]))""")
    expected = [{"attrs": [("x", {"stamp": "9", "payload": "a"})]}]
    assert sql("SELECT attrs FROM paimon.db.events") == expected
    catalog.alter_table("db.events", [SchemaChange.rename_column("attrs", "labels")])
    assert sql("SELECT labels AS attrs FROM paimon.db.events") == expected
    options = catalog.get_table("db.events").table_schema.options
    for suffix, value in [("ts-field", "stamp"), ("overwrite-on-equal-ts", "true")]:
        assert options[f"fields.labels.{suffix}"] == value
        assert f"fields.attrs.{suffix}" not in options


@pytest.mark.parametrize("modifiers, second_key, expected_value", [
    ({}, "1", 4),
    ({"nested-sequence-field": "v"}, "1", 9),
    ({"nested-key-null-strategy": "ignore"}, "CAST(NULL AS BIGINT)", 9),
    ({"count-limit": "1"}, "2", 9),
], ids=["nested-key", "nested-sequence-field", "nested-key-null-strategy", "count-limit"])
def test_rename_protected_column_preserves_nested_aggregation(catalog_sql, modifiers, second_key, expected_value):
    catalog, sql = catalog_sql
    settings = {"aggregate-function": "nested_update", "nested-key": "k", **modifiers}
    field_options = ", ".join(f"'fields.items.{key}'='{value}'" for key, value in settings.items())
    sql(f"""CREATE TABLE paimon.db.events (
               id BIGINT, ts BIGINT, items STRUCT<k BIGINT, v BIGINT>[], PRIMARY KEY (id)
           ) WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='items',
                   {field_options})""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, [named_struct('k', 1, 'v', 9)])")
    sql(f"INSERT INTO paimon.db.events VALUES (1, 101, [named_struct('k', {second_key}, 'v', 4)])")
    expected = [{"items": [{"k": 1, "v": expected_value}]}]
    assert sql("SELECT items FROM paimon.db.events") == expected

    catalog.alter_table("db.events", [SchemaChange.rename_column("items", "labels")])

    assert sql("SELECT labels AS items FROM paimon.db.events") == expected
    options = catalog.get_table("db.events").table_schema.options
    for key, value in settings.items():
        assert options[f"fields.labels.{key}"] == value
        assert f"fields.items.{key}" not in options


def test_deduplicate_rename_with_unused_sequence_group(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id BIGINT, ts BIGINT, amount BIGINT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='deduplicate', 'fields.ts.sequence-group'='amount')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")

    catalog.alter_table("db.events", [SchemaChange.rename_column("amount", "amount,usd")])

    assert sql('SELECT "amount,usd" FROM paimon.db.events') == [{"amount,usd": 7}]


@pytest.mark.parametrize("engine, change, new_name, expected", [
    ("deduplicate", SchemaChange.set_option("merge-engine", "partial-update"), "stamp", 7),
    ("partial-update", SchemaChange.set_option("merge-engine", "deduplicate"), "event,time", 3),
    ("partial-update", SchemaChange.remove_option("merge-engine"), "event,time", 3),
], ids=["enable-group", "disable-group", "reset-engine"])
@pytest.mark.parametrize("rename_first", [True, False], ids=["rename-first", "engine-first"])
def test_rename_uses_final_merge_engine(catalog_sql, engine, change, new_name, expected, rename_first):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, ts INT, amount INT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='{engine}', 'fields.ts.sequence-group'='amount')""")
    rename = SchemaChange.rename_column("ts", new_name)
    catalog.alter_table("db.events", [rename, change] if rename_first else [change, rename])

    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 3)")
    assert sql("SELECT amount FROM paimon.db.events") == [{"amount": expected}]


@pytest.mark.parametrize("groups, resolve_conflict", [
    ("'fields.ts.sequence-group'='a', 'fields.ts2.sequence-group'='b'",
     SchemaChange.remove_option("fields.ts2.sequence-group")),
    ("'fields.ts.sequence-group'='a,b'", SchemaChange.set_option("fields.ts.sequence-group", "b")),
], ids=["across-groups", "within-group"])
def test_rename_checks_final_protected_column_ownership(catalog_sql, groups, resolve_conflict):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id BIGINT, ts BIGINT, ts2 BIGINT, a BIGINT, b BIGINT, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', {groups}, 'fields.b.aggregate-function'='sum')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 100, 7, 1)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 101, 5, 2)")
    changes = [SchemaChange.drop_column("b"), SchemaChange.rename_column("a", "b")]

    with pytest.raises(RuntimeError, match="Field 'b' is protected"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT a, b FROM paimon.db.events") == [{"a": 5, "b": 3}]

    catalog.alter_table("db.events", changes + [resolve_conflict])
    assert sql("SELECT b FROM paimon.db.events") == [{"b": 5}]


def test_reused_ordering_name_cannot_protect_the_same_column_twice(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, ts2 INT, amount INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='amount')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 1, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 2, 5)")
    original = catalog.get_table("db.events").table_schema
    changes = [SchemaChange.rename_column("ts", "old_ts"), SchemaChange.rename_column("ts2", "ts"),
               SchemaChange.set_option("fields.ts.sequence-group", "amount")]

    with pytest.raises(RuntimeError, match="Field 'amount' is protected"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema == original
    query = "SELECT amount FROM paimon.db.events"
    assert sql(query) == [{"amount": 7}]

    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.old_ts.sequence-group")])
    assert sql(query) == [{"amount": 5}]
    sql("INSERT INTO paimon.db.events VALUES (1, 70, 3, 4)")
    assert sql(query) == [{"amount": 4}]

    # The group name is unchanged, but its ordering column has a different ID.
    catalog.alter_table("db.events", [SchemaChange.set_option("fields.amount.aggregate-function", "sum")])
    snapshot = catalog.get_table("db.events").copy({"scan.snapshot-id": "2"})
    builder = snapshot.new_read_builder().with_projection(["amount"])
    assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist() == [{"amount": 7}]


def test_rename_checks_final_ordering_column_ownership(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (
               id BIGINT, ts BIGINT, ts2 BIGINT, seq BIGINT, a BIGINT, b BIGINT, PRIMARY KEY (id)
           ) WITH ('bucket'='1', 'merge-engine'='partial-update',
                   'fields.ts.sequence-group'='a', 'fields.ts2,seq.sequence-group'='b')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 200, 1, 7, 9)")
    changes = [SchemaChange.drop_column("ts2"), SchemaChange.rename_column("ts", "ts2")]

    with pytest.raises(RuntimeError, match="Ordering field 'ts2'") as error:
        catalog.alter_table("db.events", changes)
    assert "fields.ts2.sequence-group" in str(error.value)
    assert "fields.ts2,seq.sequence-group" in str(error.value)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT ts, ts2, a, b FROM paimon.db.events") == [{"ts": 100, "ts2": 200, "a": 7, "b": 9}]

    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.ts2,seq.sequence-group")])
    assert sql("SELECT ts2, a, b FROM paimon.db.events") == [{"ts2": 100, "a": 7, "b": 9}]


def test_rename_preserves_retraction_order_for_shared_field(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, a INT, b INT, v INT, op STRING, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
                 'fields.a.sequence-group'='b', 'fields.b.sequence-group'='v')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 10, 10, 7, '+I')")
    sql("INSERT INTO paimon.db.events VALUES (1, 20, 20, NULL, '-D')")
    expected = [{"id": 1, "seq": 20, "b": 20, "v": None, "op": "+I"}]
    assert sql("SELECT id, a AS seq, b, v, op FROM paimon.db.events") == expected

    with pytest.raises(RuntimeError, match="retraction order"):
        catalog.alter_table("db.events", [SchemaChange.rename_column("a", "z")])
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT id, a AS seq, b, v, op FROM paimon.db.events") == expected

    # Only the published schema matters. Moving through z is safe if the final group order is preserved.
    catalog.alter_table("db.events", [SchemaChange.rename_column("a", "z"), SchemaChange.rename_column("z", "aa")])
    assert sql("SELECT id, aa AS seq, b, v, op FROM paimon.db.events") == expected

    catalog.alter_table("db.events", [SchemaChange.set_option("ignore-delete", "true")])
    expected = sql("SELECT id, aa AS seq, b, v, op FROM paimon.db.events")
    catalog.alter_table("db.events", [SchemaChange.rename_column("aa", "z")])
    assert sql("SELECT id, z AS seq, b, v, op FROM paimon.db.events") == expected


@pytest.mark.parametrize("rename_first", [False, True], ids=["rename-after-add", "rename-before-drop"])
def test_rename_cannot_transfer_group_to_readded_ordering_column(catalog_sql, rename_first):
    catalog, sql = catalog_sql
    _create_amount_table(sql, original_sum=True)
    # Separate commits force the reader to merge both versions using the ordering column.
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5)")
    query = "SELECT ts, amount FROM paimon.db.events"
    assert sql(query) == [{"ts": 101, "amount": 12}]
    original = catalog.get_table("db.events").table_schema

    replace = [SchemaChange.drop_column("ts"), SchemaChange.add_column("ts", AtomicType("INT"))]
    rename = SchemaChange.rename_column("amount", "total")
    with pytest.raises(RuntimeError, match=r"fields\.ts\.sequence-group.*dropped field"):
        catalog.alter_table("db.events", [rename] + replace if rename_first else replace + [rename])

    assert catalog.get_table("db.events").table_schema == original
    assert sql(query) == [{"ts": 101, "amount": 12}]

    catalog.alter_table("db.events", [rename])
    query = "SELECT ts, total FROM paimon.db.events"
    assert sql(query) == [{"ts": 101, "total": 12}]
    sql("INSERT INTO paimon.db.events (id, ts, total) VALUES (1, 102, 3)")
    assert sql(query) == [{"ts": 102, "total": 15}]


def test_rename_readded_ordering_column_can_remove_original_group(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, a INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='a')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7)")
    original = catalog.get_table("db.events").table_schema
    changes = [SchemaChange.drop_column("ts"), SchemaChange.add_column("ts", AtomicType("INT")),
               SchemaChange.rename_column("ts", "new_ts")]
    with pytest.raises(RuntimeError, match="dropped field"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == original.id

    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.ts.sequence-group")])
    stored = catalog.get_table("db.events").table_schema
    assert not any(key.endswith(".sequence-group") for key in stored.options)
    assert next(f.id for f in stored.fields if f.name == "new_ts") > original.highest_field_id
    assert sql("SELECT id, new_ts, a FROM paimon.db.events") == [{"id": 1, "new_ts": None, "a": 7}]


@pytest.mark.parametrize("direction", [None, "ascending"], ids=["remove-sort-order", "set-sort-order"])
def test_renamed_group_cannot_inherit_dropped_sort_order(catalog_sql, direction):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, x INT, y INT, v INT, w INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.x.sequence-group'='v',
                 'fields.y.sequence-group'='w', 'fields.y.sequence-group.sort-order'='descending')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 10, 7, 4)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 20, 9, 5)")
    changes = [SchemaChange.drop_column("y"), SchemaChange.remove_option("fields.y.sequence-group"),
               SchemaChange.rename_column("x", "y")]
    order = "fields.y.sequence-group.sort-order"
    with pytest.raises(RuntimeError, match=r"fields\.y\.sequence-group\.sort-order"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT x, v FROM paimon.db.events") == [{"x": 100, "v": 7}]

    resolve = SchemaChange.remove_option(order) if direction is None else SchemaChange.set_option(order, direction)
    catalog.alter_table("db.events", changes + [resolve])
    assert catalog.get_table("db.events").table_schema.options.get(order) == direction
    assert sql("SELECT y, v FROM paimon.db.events") == [{"y": 100, "v": 7}]


@pytest.mark.parametrize("delete_fields", ["y", "x,y"])
def test_rename_cannot_collapse_composite_ordering_fields(catalog_sql, delete_fields):
    catalog, sql = catalog_sql
    sql(f"""CREATE TABLE paimon.db.events (id INT, x INT, y INT, a INT, op STRING, PRIMARY KEY (id))
            WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
                  'fields.x,y.sequence-group'='a',
                  'partial-update.remove-record-on-sequence-group'='{delete_fields}')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 10, 7, '+I')")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 20, 9, '-D')")
    with pytest.raises(RuntimeError, match="dropped field"):
        catalog.alter_table("db.events", [SchemaChange.drop_column("x"), SchemaChange.rename_column("y", "x")])
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT id, a FROM paimon.db.events") == [{"id": 1, "a": 7}]


def test_rename_cannot_transfer_protection_through_reused_name(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, a INT, b INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='b')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 1, 10)")
    sql("INSERT INTO paimon.db.events VALUES (1, 80, 2, 20)")
    changes = [SchemaChange.drop_column("b"), SchemaChange.rename_column("a", "b"),
               SchemaChange.rename_column("b", "c")]
    with pytest.raises(RuntimeError, match=r"fields\.ts\.sequence-group"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT a, b FROM paimon.db.events") == [{"a": 2, "b": 10}]

    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.ts.sequence-group")])
    assert sql("SELECT c FROM paimon.db.events") == [{"c": 2}]


@pytest.mark.parametrize("changes", [
    [SchemaChange.drop_column("ts2"), SchemaChange.rename_column("ts", "ts2"),
     SchemaChange.remove_option("fields.ts2,seq.sequence-group")],
    [SchemaChange.rename_column("ts2", "stamp"), SchemaChange.drop_column("stamp"),
     SchemaChange.add_column("stamp", AtomicType("INT")),
     # Explicitly bind the new field to the group. The delete list still belongs to the old field.
     SchemaChange.remove_option("fields.stamp,seq.sequence-group"),
     SchemaChange.set_option("fields.stamp,seq.sequence-group", "b")],
], ids=["rename-into-dropped-name", "replace-renamed-column"])
def test_reused_column_name_cannot_inherit_group_deletes(catalog_sql, changes):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, ts2 INT, seq INT, a INT, b INT, op STRING,
               PRIMARY KEY (id)) WITH ('bucket'='1', 'merge-engine'='partial-update', 'rowkind.field'='op',
               'fields.ts.sequence-group'='a', 'fields.ts2,seq.sequence-group'='b',
               'partial-update.remove-record-on-sequence-group'='ts2')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 200, 1, 7, 9, '+I')")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, NULL, NULL, NULL, NULL, '-D')")
    query = "SELECT id, a, b FROM paimon.db.events"
    assert sql(query) == [{"id": 1, "a": None, "b": 9}]

    with pytest.raises(RuntimeError, match="partial-update.remove-record-on-sequence-group"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql(query) == [{"id": 1, "a": None, "b": 9}]


def test_rename_protected_column_to_dropped_ordering_field(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, a INT, b INT, v INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='a',
                 'fields.a.aggregate-function'='sum', 'fields.b.sequence-group'='v')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 7, 50, 11)")
    sql("INSERT INTO paimon.db.events VALUES (1, 101, 5, 60, 12)")
    changes = [SchemaChange.drop_column("b"), SchemaChange.rename_column("a", "b")]
    with pytest.raises(RuntimeError, match="fields.b.sequence-group"):
        catalog.alter_table("db.events", changes)
    assert catalog.get_table("db.events").table_schema.id == 0
    assert sql("SELECT a, v FROM paimon.db.events") == [{"a": 12, "v": 12}]

    catalog.alter_table("db.events", changes + [SchemaChange.remove_option("fields.b.sequence-group")])
    assert sql("SELECT b, v FROM paimon.db.events") == [{"b": 12, "v": 12}]


def test_rename_unrelated_column_preserves_native_group_control_character(catalog_sql):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, "\x1cts" INT, amount INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields. \x1cts.sequence-group'='amount')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 1, 10, 7)")
    sql("INSERT INTO paimon.db.events VALUES (1, 2, 8, 5)")
    catalog.alter_table("db.events", [SchemaChange.rename_column("ts", "stamp")])
    assert sql("SELECT amount FROM paimon.db.events") == [{"amount": 7}]


def test_ambiguous_sequence_group_rename_preserves_group_binding(catalog_sql):
    catalog, sql = catalog_sql

    sql("""CREATE TABLE paimon.db.events (
               id BIGINT, ts BIGINT, " ts " BIGINT, channel STRING, " channel " STRING, PRIMARY KEY (id)
           ) WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields. ts .sequence-group'=' channel ')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 100, 10, 'organic', 'first')")

    for name in (" channel ", "channel", " ts ", "ts"):
        with pytest.raises(RuntimeError, match="ambiguous"):
            catalog.alter_table("db.events", [SchemaChange.rename_column(name, "aux")])
    for literal in (" channel ", " ts "):
        with pytest.raises(RuntimeError, match="dropped field"):
            catalog.alter_table("db.events", [SchemaChange.drop_column(literal),
                                              SchemaChange.rename_column(literal.strip(), "aux")])
    assert catalog.get_table("db.events").table_schema.id == 0

    sql("INSERT INTO paimon.db.events VALUES (1, 80, 20, 'older', 'later')")
    rows = sql("SELECT * FROM paimon.db.events")
    assert rows == [{"id": 1, "ts": 100, " ts ": 20, "channel": "organic", " channel ": "later"}]


@pytest.mark.parametrize("set_sum, expected", [(False, 3), (True, 5)], ids=["default", "explicit-sum"])
@pytest.mark.parametrize("rename_first", [False, True], ids=["rename-after-add", "rename-before-drop"])
def test_rename_readded_column_uses_its_own_aggregation(catalog_sql, rename_first, set_sum, expected):
    catalog, sql = catalog_sql
    sql("""CREATE TABLE paimon.db.events (id INT, ts INT, b INT, PRIMARY KEY (id))
           WITH ('bucket'='1', 'merge-engine'='partial-update', 'fields.ts.sequence-group'='b',
                 'fields.b.aggregate-function'='sum')""")
    sql("INSERT INTO paimon.db.events VALUES (1, 10, 9)")

    rename = SchemaChange.rename_column("b", "c")
    name = "c" if rename_first else "b"
    changes = [rename] if rename_first else []
    changes.extend([SchemaChange.drop_column(name), SchemaChange.add_column(name, AtomicType("INT"))])
    if set_sum:
        changes.append(SchemaChange.set_option(f"fields.{name}.aggregate-function", "sum"))
    if not rename_first:
        changes.append(rename)
    changes.append(SchemaChange.set_option("fields.ts.sequence-group", "c"))
    catalog.alter_table("db.events", changes)

    query = "SELECT c FROM paimon.db.events"
    assert sql(query) == [{"c": None}]
    sql("INSERT INTO paimon.db.events VALUES (1, 11, 2)")
    sql("INSERT INTO paimon.db.events VALUES (1, 12, 3)")
    assert sql(query) == [{"c": expected}]
    options = catalog.get_table("db.events").table_schema.options
    assert "fields.b.aggregate-function" not in options
    assert options.get("fields.c.aggregate-function") == ("sum" if set_sum else None)


if __name__ == "__main__":
    unittest.main()
