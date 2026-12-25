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

import json
import os
import unittest

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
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


def _create_sequence_field_table(tmp_path, sequence_fields, other_column="other_ts", *, legacy_empty_name=False):
    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create({**options, "native.enabled": not legacy_empty_name})
    catalog.create_database("db", False)
    ctx = SQLContext()
    ctx.register_catalog("paimon", options)
    ctx.sql(
        f'CREATE TABLE paimon.db.t (id INT, t0 INT, ts INT, "{other_column}" INT, amount INT, '
        "PRIMARY KEY (id)) "
        f"WITH ('bucket'='1', 'merge-engine'='partial-update', 'sequence.field'='{sequence_fields}')"
    )
    if legacy_empty_name:
        # Reproduce a legacy schema. Java and recent Rust catalogs reject empty names on CREATE.
        path = tmp_path / "db.db" / "t" / "schema" / "schema-0"
        schema = json.loads(path.read_text(encoding="utf-8"))
        next(field for field in schema["fields"] if field["name"] == "ts")["name"] = ""
        schema["options"]["sequence.field"] = "t0,"
        path.write_text(json.dumps(schema), encoding="utf-8")
        ctx = SQLContext()
        ctx.register_catalog("paimon", options)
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


@pytest.mark.parametrize("option", [",", ",,"])
def test_unrelated_rename_preserves_empty_sequence_list(tmp_path, option):
    catalog, options = _create_sequence_field_table(tmp_path, option)
    before = _read_sequence_field_table(options, "ts")
    catalog.alter_table("db.t", [SchemaChange.rename_column("other_ts", "stamp")])
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == option
    assert _read_sequence_field_table(options, "ts") == before


def test_rename_ignores_trailing_sequence_separator(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0,ts", legacy_empty_name=True)
    assert catalog.get_table("db.t").field_names == ["id", "t0", "", "other_ts", "amount"]
    before = _read_sequence_field_table(options, "t0")
    catalog.alter_table("db.t", [SchemaChange.rename_column("", "stamp")])
    assert _read_sequence_field_table(options, "t0") == before
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == "t0"


def test_rename_sequence_field_rejects_empty_name(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts")
    before = _read_sequence_field_table(options, "ts")
    with pytest.raises(RuntimeError, match="non-whitespace character"):
        catalog.alter_table("db.t", [
            SchemaChange.rename_column("ts", " ts"),
            SchemaChange.rename_column(" ts", ""),
        ])
    assert _read_sequence_field_table(options, "ts") == before
    assert catalog.get_table("db.t").table_schema.options["sequence.field"] == "t0, ts"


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


def test_rename_sequence_field_uses_java_control_character_trimming(tmp_path):
    other_column = "\x1cts"
    catalog, options = _create_sequence_field_table(tmp_path, f"t0, {other_column}", other_column)
    catalog.alter_table("db.t", [SchemaChange.rename_column("ts", "stamp")])
    assert _read_sequence_field_table(options, "stamp") == [{"stamp": 10, "amount": 100}]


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


def test_rename_sequence_field_rejects_unrepresentable_control_character(tmp_path):
    catalog, options = _create_sequence_field_table(tmp_path, "t0, ts")
    with pytest.raises(RuntimeError, match="Cannot represent column"):
        catalog.alter_table("db.t", [
            SchemaChange.rename_column("ts", " ts"),
            SchemaChange.rename_column(" ts", "\x1cstamp"),
        ])
    assert _read_sequence_field_table(options, "ts") == [{"ts": 10, "amount": 100}]


if __name__ == "__main__":
    unittest.main()
