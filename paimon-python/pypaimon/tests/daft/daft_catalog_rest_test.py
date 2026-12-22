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

"""Tests for the daft + REST catalog code path."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

pypaimon = pytest.importorskip("pypaimon")
daft = pytest.importorskip("daft")

from daft.catalog import Identifier, NotFoundError
from pypaimon.catalog.catalog_exception import (
    DatabaseNotExistException,
    TableNotExistException,
)

from pypaimon.daft.daft_catalog import PaimonCatalog
from pypaimon.tests.rest.rest_base_test import RESTBaseTest

# ---------------------------------------------------------------------------
# Helpers: build a mock inner catalog that mimics RESTCatalog's interface
# ---------------------------------------------------------------------------


def _make_rest_inner(
    databases: list[str] | None = None,
    tables_by_db: dict[str, list[str]] | None = None,
):
    """Return a mock that quacks like a RESTCatalog."""
    inner = MagicMock(spec=pypaimon.catalog.catalog.Catalog)

    inner.list_databases = MagicMock(return_value=databases or [])
    inner.list_tables = MagicMock(side_effect=lambda db: (tables_by_db or {}).get(db, []))
    inner.drop_database = MagicMock()
    inner.drop_table = MagicMock()

    inner.get_database = MagicMock()
    inner.create_database = MagicMock()
    inner.get_table = MagicMock()
    inner.create_table = MagicMock()

    return inner


# ---------------------------------------------------------------------------
# _list_namespaces — REST path
# ---------------------------------------------------------------------------


def test_rest_list_namespaces_delegates_to_list_databases():
    inner = _make_rest_inner(databases=["db_a", "db_b", "db_c"])
    cat = PaimonCatalog(inner)

    result = cat.list_namespaces()

    inner.list_databases.assert_called_once()
    assert Identifier("db_a") in result
    assert Identifier("db_b") in result
    assert Identifier("db_c") in result


def test_rest_list_namespaces_with_pattern():
    inner = _make_rest_inner(databases=["prod_orders", "prod_users", "staging_data"])
    cat = PaimonCatalog(inner)

    result = cat.list_namespaces(pattern="prod")

    assert all(str(r).startswith("prod") for r in result)
    assert len(result) == 2


def test_rest_list_namespaces_empty():
    inner = _make_rest_inner(databases=[])
    cat = PaimonCatalog(inner)
    assert cat.list_namespaces() == []


# ---------------------------------------------------------------------------
# _list_tables — REST path
# ---------------------------------------------------------------------------


def test_rest_list_tables_delegates_to_list_databases_and_list_tables():
    inner = _make_rest_inner(
        databases=["db_a", "db_b"],
        tables_by_db={"db_a": ["orders", "users"], "db_b": ["events"]},
    )
    cat = PaimonCatalog(inner)

    result = cat.list_tables()

    assert Identifier("db_a", "orders") in result
    assert Identifier("db_a", "users") in result
    assert Identifier("db_b", "events") in result
    assert len(result) == 3


def test_rest_list_tables_calls_list_tables_per_database():
    inner = _make_rest_inner(
        databases=["db_a", "db_b"],
        tables_by_db={"db_a": ["t1"], "db_b": ["t2"]},
    )
    cat = PaimonCatalog(inner)
    cat.list_tables()

    assert inner.list_tables.call_count == 2
    inner.list_tables.assert_any_call("db_a")
    inner.list_tables.assert_any_call("db_b")


def test_rest_list_tables_with_pattern():
    inner = _make_rest_inner(
        databases=["db_a"],
        tables_by_db={"db_a": ["orders", "order_items", "users"]},
    )
    cat = PaimonCatalog(inner)

    result = cat.list_tables(pattern="db_a.order")

    assert Identifier("db_a", "orders") in result
    assert Identifier("db_a", "order_items") in result
    assert Identifier("db_a", "users") not in result


def test_rest_list_tables_empty_database():
    inner = _make_rest_inner(
        databases=["empty_db"],
        tables_by_db={"empty_db": []},
    )
    cat = PaimonCatalog(inner)
    assert cat.list_tables() == []


# ---------------------------------------------------------------------------
# _drop_namespace — REST path
# ---------------------------------------------------------------------------


def test_rest_drop_namespace_delegates_to_drop_database():
    inner = _make_rest_inner(databases=["my_db"])
    cat = PaimonCatalog(inner)

    cat.drop_namespace("my_db")

    inner.drop_database.assert_called_once_with("my_db", ignore_if_not_exists=False)


def test_rest_drop_namespace_not_found_raises_notfounderror():
    inner = _make_rest_inner()
    inner.drop_database.side_effect = DatabaseNotExistException("my_db")
    cat = PaimonCatalog(inner)

    with pytest.raises(NotFoundError):
        cat.drop_namespace("my_db")


# ---------------------------------------------------------------------------
# _drop_table — REST path
# ---------------------------------------------------------------------------


def test_rest_drop_table_delegates_to_drop_table():
    inner = _make_rest_inner()
    cat = PaimonCatalog(inner)

    cat.drop_table("my_db.my_table")

    inner.drop_table.assert_called_once_with("my_db.my_table", ignore_if_not_exists=False)


def test_rest_drop_table_not_found_raises_notfounderror():
    inner = _make_rest_inner()
    fake_ident = MagicMock()
    fake_ident.get_full_name.return_value = "my_db.my_table"
    inner.drop_table.side_effect = TableNotExistException(fake_ident)
    cat = PaimonCatalog(inner)

    with pytest.raises(NotFoundError):
        cat.drop_table("my_db.my_table")


# ---------------------------------------------------------------------------
# _has_namespace — strips catalog prefix from multi-part identifiers
# ---------------------------------------------------------------------------


def test_has_namespace_single_part():
    inner = _make_rest_inner()
    inner.get_database.return_value = MagicMock()
    cat = PaimonCatalog(inner)

    assert cat.has_namespace("my_db") is True
    inner.get_database.assert_called_once_with("my_db")


def test_has_namespace_not_found_returns_false():
    inner = _make_rest_inner()
    inner.get_database.side_effect = DatabaseNotExistException("nope")
    cat = PaimonCatalog(inner)

    assert cat.has_namespace("nope") is False


# ---------------------------------------------------------------------------
# _create_namespace — delegates properly
# ---------------------------------------------------------------------------


def test_create_namespace_single_part():
    inner = _make_rest_inner()
    cat = PaimonCatalog(inner)

    cat.create_namespace("new_db")

    inner.create_database.assert_called_once_with("new_db", ignore_if_exists=False)


class DaftRestReadTest(RESTBaseTest):

    def test_catalog_name_is_a_namespace_component(self):
        from pypaimon.common.identifier import Identifier as TableIdentifier

        catalog = PaimonCatalog(self.rest_catalog)
        namespace = Identifier("paimon", "sales")
        target = namespace + Identifier("orders")
        catalog.create_namespace(namespace)
        catalog.create_namespace("sales")
        original = daft.from_pydict({"id": [18]})
        catalog.create_table("sales.orders", original.schema())
        catalog.write_table("sales.orders", original)
        self.assertTrue(catalog.has_namespace(namespace))
        self.assertIn(namespace, catalog.list_namespaces())
        self.assertFalse(catalog.has_table(target))
        created = catalog.create_table(target, daft.from_pydict({"id": [1]}).schema())
        self.assertEqual(created._inner.identifier, TableIdentifier("paimon.sales", "orders"))
        self.assertIn(target, catalog.list_tables())
        self.assertEqual(catalog.get_table(target)._inner.identifier, TableIdentifier("paimon.sales", "orders"))
        catalog.drop_table(target)
        self.assertEqual(self.rest_catalog.list_tables("paimon.sales"), [])
        catalog.drop_namespace(namespace)
        self.assertFalse(catalog.has_table(target))
        with self.assertRaises(NotFoundError):
            catalog.get_table(target)
        with self.assertRaises(DatabaseNotExistException):
            catalog.create_table_if_not_exists(target, original.schema())
        with self.assertRaises(NotFoundError):
            catalog.write_table("paimon.sales.orders", daft.from_pydict({"id": [36]}), mode="overwrite")
        self.assertEqual(catalog.read_table("sales.orders").to_pydict(), {"id": [18]})
        with self.assertRaises(NotFoundError):
            catalog.drop_table(target)
        self.assertEqual(self.rest_catalog.list_tables("sales"), ["orders"])

    def test_nested_and_dotted_table_names_survive_worker_serialization(self):
        from daft.pickle import dumps, loads

        from pypaimon.common.identifier import Identifier as TableIdentifier
        from pypaimon.daft.daft_datasink import PaimonDataSink
        from pypaimon.daft.daft_paimon import _source_for_table

        catalog = PaimonCatalog(self.rest_catalog)
        for db, name in [("sales", "cn.orders"), ("sales.cn", "orders"), ("paimon.sales.cn", "orders")]:
            self.rest_catalog.create_database(db, False)
            self.rest_catalog.create_table(
                TableIdentifier(db, name), pypaimon.Schema.from_pyarrow_schema(self.pa_schema), False)
        for parts, expected in [(("sales", "cn.orders"), TableIdentifier("sales", "cn.orders")),
                                (("sales", "cn", "orders"), TableIdentifier("sales.cn", "orders")),
                                (("paimon", "sales", "cn", "orders"), TableIdentifier("paimon.sales.cn", "orders"))]:
            table = catalog._get_table(Identifier(*parts))._inner
            self.assertEqual(table.identifier, expected)
            for task in (_source_for_table(table, catalog_options=self.options), PaimonDataSink(table)):
                restored = loads(dumps(task))._table
                self.assertEqual(restored.identifier, expected)
                self.assertEqual(restored.catalog_environment.uuid, table.catalog_environment.uuid)

    def test_read_table_forwards_full_catalog_options_to_datasource(self):
        from pypaimon.daft.daft_datasource import PaimonDataSource
        from pypaimon.daft.daft_paimon import _read_table

        captured = {}
        original_init = PaimonDataSource.__init__

        def spy_init(_self, table, storage_config, catalog_options, **kwargs):
            captured["catalog_options"] = dict(catalog_options)
            return original_init(
                _self, table,
                storage_config=storage_config,
                catalog_options=catalog_options,
                **kwargs,
            )

        with patch.object(PaimonDataSource, "__init__", spy_init):
            _read_table(self.table, catalog_options=self.options)

        received = captured["catalog_options"]
        self.assertEqual(received.get("metastore"), "rest", received)
        self.assertIn("uri", received, received)
        self.assertIn("token", received, received)

    def test_drop_listed_table_preserves_dotted_object(self):
        catalog = PaimonCatalog(self.rest_catalog)
        flat = Identifier("sales", "cn.orders")
        nested = Identifier("sales", "cn", "orders")
        schema = daft.from_pydict({"id": [1]}).schema()
        for target in (flat, nested):
            catalog.create_namespace(Identifier(*target[:-1]))
            catalog.create_table(target, schema)

        tables = catalog.list_tables()
        self.assertIn(nested, tables)
        listed = next(table for table in tables if table == flat)
        self.assertEqual(catalog.get_table(listed).name, "cn.orders")
        catalog.drop_table(listed)
        self.assertFalse(catalog.has_table(flat))
        self.assertTrue(catalog.has_table(nested))
        self.assertEqual(self.rest_catalog.list_tables("sales.cn"), ["orders"])

    def test_read_table_enriches_io_config_with_rest_token(self):
        from pypaimon.daft import daft_io_config
        from pypaimon.daft.daft_paimon import _read_table

        token_payload = {
            "fs.oss.accessKeyId": "ak-from-dlf",
            "fs.oss.accessKeySecret": "sk-from-dlf",
            "fs.oss.securityToken": "sts-from-dlf",
        }
        fake_token = MagicMock()
        fake_token.token = token_payload
        fake_file_io = MagicMock()
        fake_file_io.token = fake_token

        captured = {}
        original_builder = daft_io_config._convert_paimon_catalog_options_to_io_config

        def spy_builder(opts):
            captured["opts"] = dict(opts)
            return original_builder(opts)

        oss_options = {**self.options, "warehouse": "morax_test"}
        oss_table_path = "oss://my-bucket/db.db/tbl-abc"

        with patch.object(self.table, "file_io", fake_file_io), \
             patch.object(self.table, "table_path", oss_table_path), \
             patch.object(daft_io_config, "_convert_paimon_catalog_options_to_io_config", spy_builder):
            _read_table(self.table, catalog_options=oss_options)

        for k, v in token_payload.items():
            self.assertEqual(captured["opts"].get(k), v, captured["opts"])
        self.assertEqual(captured["opts"].get("warehouse"), "oss://my-bucket", captured["opts"])
        fake_file_io.try_to_refresh_token.assert_called()

    def test_source_deserialization_refreshes_rest_io_config(self):
        from daft.pickle import dumps, loads

        from pypaimon.daft.daft_paimon import _source_for_table

        initial_token = {
            "fs.oss.accessKeyId": "initial-key",
            "fs.oss.accessKeySecret": "initial-secret",
            "fs.oss.securityToken": "initial-token",
        }
        refreshed_token = {
            "fs.oss.accessKeyId": "refreshed-key",
            "fs.oss.accessKeySecret": "refreshed-secret",
            "fs.oss.securityToken": "refreshed-token",
        }
        fake_token = MagicMock()
        fake_token.token = initial_token
        fake_file_io = MagicMock()
        fake_file_io.token = fake_token

        catalog_options = {**self.options, "warehouse": "morax_test"}
        fake_file_io.properties = catalog_options
        table_path = "oss://my-bucket/db.db/tbl-abc"

        with patch.object(self.table, "file_io", fake_file_io), patch.object(
            self.table, "table_path", table_path
        ):
            source = _source_for_table(self.table, catalog_options=catalog_options)
            serialized = dumps(source)

            fake_token.token = refreshed_token
            with patch(
                "pypaimon.daft.daft_datasource._load_table",
                return_value=self.table,
            ):
                restored = loads(serialized)

        initial_oss = source._storage_config.io_config.opendal_backends["oss"]
        restored_oss = (restored._storage_config.io_config.opendal_backends or {}).get(
            "oss", {}
        )
        self.assertEqual(
            (
                initial_oss.get("access_key_id"),
                initial_oss.get("access_key_secret"),
                initial_oss.get("security_token"),
            ),
            ("initial-key", "initial-secret", "initial-token"),
        )
        self.assertEqual(
            (
                restored_oss.get("access_key_id"),
                restored_oss.get("access_key_secret"),
                restored_oss.get("security_token"),
            ),
            ("refreshed-key", "refreshed-secret", "refreshed-token"),
        )
        self.assertEqual(fake_file_io.try_to_refresh_token.call_count, 2)

    def test_enrich_is_noop_when_not_rest_metastore(self):
        from pypaimon.daft.daft_paimon import _enrich_options_with_rest_token
        opts = {"warehouse": "/tmp/x", "metastore": "filesystem"}
        self.assertIs(_enrich_options_with_rest_token(opts, self.table), opts)

    def test_enrich_is_noop_when_file_io_has_no_refresh(self):
        from pypaimon.daft.daft_paimon import _enrich_options_with_rest_token
        with patch.object(self.table, "file_io", MagicMock(spec=[])):
            self.assertIs(_enrich_options_with_rest_token(self.options, self.table), self.options)

    def test_enrich_is_noop_when_token_is_none(self):
        from pypaimon.daft.daft_paimon import _enrich_options_with_rest_token
        fake_file_io = MagicMock()
        fake_file_io.token = None
        with patch.object(self.table, "file_io", fake_file_io):
            self.assertIs(_enrich_options_with_rest_token(self.options, self.table), self.options)
