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
#################################################################################

import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import contextmanager
from unittest.mock import patch

import pyarrow as pa

from pypaimon import CatalogFactory, Schema
from pypaimon.catalog.catalog_exception import (
    DatabaseAlreadyExistException,
    DatabaseNotExistException,
    TableAlreadyExistException,
    TableNotExistException
)
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
from pypaimon.execution.python.catalog.jdbc_catalog import JdbcCatalog, _convert_qmark_placeholders
from pypaimon.catalog.property_change import PropertyChange
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.schema.schema_change import SchemaChange


class JdbcCatalogTest(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="unittest_")
        self.warehouse = os.path.join(self.temp_dir, "warehouse")
        self.jdbc_path = os.path.join(self.temp_dir, "catalog.db")
        self.options = {
            "metastore": "jdbc",
            "warehouse": self.warehouse,
            "uri": "jdbc:sqlite:" + self.jdbc_path,
            "catalog-key": "test-jdbc-catalog",
        }

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @contextmanager
    def catalog_error(self, catalog, python_error, code, resource):
        if isinstance(catalog, JdbcCatalog):
            with self.assertRaises(python_error):
                yield
        else:
            from pypaimon_rust import CatalogError
            with self.assertRaises(CatalogError) as caught:
                yield
            self.assertEqual((caught.exception.code, caught.exception.resource_type), (code, resource))

    def test_create_jdbc_catalog(self):
        catalog = CatalogFactory.create(self.options)
        self.assertIsInstance(catalog, (JdbcCatalog, RustCatalog))

        with sqlite3.connect(self.jdbc_path) as conn:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        self.assertIn("paimon_tables", tables)
        self.assertIn("paimon_database_properties", tables)
        self.assertIn("paimon_table_properties", tables)

    def test_jdbc_catalog_context_manager_closes_connection(self):
        with CatalogFactory.create({**self.options, "native.enabled": False}) as catalog:
            self.assertTrue(isinstance(catalog, JdbcCatalog))

        with self.assertRaises(sqlite3.ProgrammingError):
            catalog.list_databases()

    def test_placeholder_conversion_skips_string_literals(self):
        sql = "SELECT '?' AS q, \"?\" AS quoted, col FROM tbl WHERE a = ? AND b = '?'"
        self.assertEqual(
            _convert_qmark_placeholders(sql, "%s"),
            "SELECT '?' AS q, \"?\" AS quoted, col FROM tbl WHERE a = %s AND b = '?'"
        )

    def test_database(self):
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False, {"owner": "owner1"})

        with self.catalog_error(catalog, DatabaseAlreadyExistException, 409, "DATABASE"):
            catalog.create_database("test_db", False)

        self.assertEqual(catalog.list_databases(), ["test_db"])
        database = catalog.get_database("test_db")
        self.assertEqual(database.name, "test_db")
        self.assertEqual(database.options["owner"], "owner1")
        self.assertEqual(
            database.options["location"],
            os.path.join(self.warehouse, "test_db.db")
        )

        reloaded = CatalogFactory.create(self.options)
        self.assertEqual(reloaded.list_databases(), ["test_db"])
        reloaded.alter_database(
            "test_db",
            [
                PropertyChange.set_property("comment", "new comment"),
                PropertyChange.remove_property("owner"),
            ]
        )
        updated = reloaded.get_database("test_db")
        self.assertEqual(updated.options["comment"], "new comment")
        self.assertNotIn("owner", updated.options)

        reloaded.drop_database("test_db")
        with self.catalog_error(reloaded, DatabaseNotExistException, 404, "DATABASE"):
            reloaded.get_database("test_db")

    def test_table(self):
        fields = [
            DataField.from_dict({"id": 1, "name": "f0", "type": "INT"}),
            DataField.from_dict({"id": 2, "name": "f1", "type": "STRING"}),
        ]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table(
            "test_db.test_table",
            Schema(fields=fields, partition_keys=["f1"], options={"bucket": "1"}),
            False
        )

        with self.catalog_error(catalog, TableAlreadyExistException, 409, "TABLE"):
            catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(
            os.path.exists(
                os.path.join(self.warehouse, "test_db.db", "test_table", "schema", "schema-0")
            )
        )

        reloaded = CatalogFactory.create(self.options)
        table = reloaded.get_table("test_db.test_table")
        if isinstance(reloaded, JdbcCatalog):
            cache = table.catalog_environment.blob_index_cache()
            self.assertIs(cache, reloaded.context.blob_index_cache)
            self.assertIsNot(cache, catalog.context.blob_index_cache)
            with table.catalog_environment.catalog_loader.load() as loaded:
                self.assertIs(loaded.context.blob_index_cache, cache)
        self.assertEqual(table.fields[0].name, "f0")
        self.assertTrue(isinstance(table.fields[0].type, AtomicType))
        self.assertEqual(table.fields[0].type.type, "INT")

        with sqlite3.connect(self.jdbc_path) as conn:
            properties = dict(
                conn.execute(
                    "SELECT property_key, property_value FROM paimon_table_properties "
                    "WHERE catalog_key = ? AND database_name = ? AND table_name = ?",
                    ("test-jdbc-catalog", "test_db", "test_table")
                ).fetchall()
            )
        self.assertEqual(properties["bucket"], "1")
        self.assertEqual(properties["partition"], "f1")

        reloaded.alter_table(
            "test_db.test_table",
            [SchemaChange.add_column("f2", AtomicType("BIGINT"))]
        )
        self.assertEqual(len(reloaded.get_table("test_db.test_table").fields), 3)

        reloaded.rename_table("test_db.test_table", "test_db.renamed_table")
        self.assertEqual(reloaded.list_tables("test_db"), ["renamed_table"])
        with self.catalog_error(reloaded, TableNotExistException, 404, "TABLE"):
            reloaded.get_table("test_db.test_table")

        reloaded.drop_table("test_db.renamed_table")
        self.assertEqual(reloaded.list_tables("test_db"), [])
        with self.catalog_error(reloaded, TableNotExistException, 404, "TABLE"):
            reloaded.get_table("test_db.renamed_table")

    def test_create_table_rolls_back_metadata_on_failure(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create({**self.options, "native.enabled": False})
        catalog.create_database("test_db", False)

        def fail_insert_table_properties(identifier, properties):
            raise RuntimeError("injected failure")

        catalog._insert_table_properties = fail_insert_table_properties
        with self.assertRaises(RuntimeError):
            catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        with sqlite3.connect(self.jdbc_path) as conn:
            table_count = conn.execute(
                "SELECT COUNT(*) FROM paimon_tables "
                "WHERE catalog_key = ? AND database_name = ? AND table_name = ?",
                ("test-jdbc-catalog", "test_db", "test_table")
            ).fetchone()[0]
        self.assertEqual(table_count, 0)
        self.assertFalse(os.path.exists(os.path.join(self.warehouse, "test_db.db", "test_table")))

    def test_drop_main_branch_preserves_table(self):
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        data = pa.table({"id": [1]})
        catalog.create_table("test_db.test_table", Schema.from_pyarrow_schema(data.schema), False)
        table = catalog.get_table("test_db.test_table")
        builder = table.new_batch_write_builder()
        writer = builder.new_write()
        try:
            writer.write_arrow(data)
            builder.new_commit().commit(writer.prepare_commit())
        finally:
            writer.close()

        with self.assertRaisesRegex(ValueError, r"main.*(cannot be deleted|default branch)"):
            table.branch_manager().drop_branch("main")
        self.assertTrue(os.path.isdir(table.table_path))
        table = catalog.get_table("test_db.test_table")
        reader = table.new_read_builder()
        self.assertEqual(
            reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict(),
            {"id": [1]},
        )

    def test_rename_table_keeps_metadata_when_file_move_fails(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create({**self.options, "native.enabled": False})
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        def fail_rename(source, target):
            raise OSError("injected failure")

        catalog.file_io.rename = fail_rename
        with self.assertRaises(OSError):
            catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(os.path.join(self.warehouse, "test_db.db", "test_table")))

    def test_rename_table_keeps_metadata_when_file_move_returns_false(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        catalog.file_io.rename = lambda source, target: False
        with self.assertRaisesRegex(RuntimeError, "Failed to rename table"):
            catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(os.path.join(self.warehouse, "test_db.db", "test_table")))
        self.assertFalse(
            os.path.exists(os.path.join(self.warehouse, "test_db.db", "renamed_table")))

    def test_rename_table_rejects_existing_target_directory(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")
        os.makedirs(target_path)
        marker = os.path.join(target_path, "marker")
        with open(marker, "w") as f:
            f.write("preexisting")

        with self.assertRaisesRegex(RuntimeError, "target path already exists"):
            catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertTrue(os.path.exists(marker))
        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(os.path.join(self.warehouse, "test_db.db", "test_table")))

    def test_rename_table_reports_lost_rename_race(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        other = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        original_rename = catalog.file_io.rename

        def rename_after_other_client(src, dst):
            # Both clients pass the existence checks before either moves the table.
            other.rename_table("test_db.test_table", "test_db.winner")
            return original_rename(src, dst)

        with patch.object(catalog.file_io, "rename", side_effect=rename_after_other_client):
            with self.assertRaisesRegex(RuntimeError, "Failed to rename table"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["winner"])
        self.assertIsNotNone(catalog.get_table("test_db.winner"))

        catalog.rename_table("test_db.winner", "test_db.renamed_table")
        self.assertEqual(other.list_tables("test_db"), ["renamed_table"])

    def test_rename_table_loser_does_not_restore_winner_directory(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        other = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        original_rename = catalog.file_io.rename

        def rename_after_winner(src, dst):
            # The competing client completes the same source -> target rename first.
            other.rename_table("test_db.test_table", "test_db.renamed_table")
            return original_rename(src, dst)

        with patch.object(catalog.file_io, "rename", side_effect=rename_after_winner):
            with self.assertRaisesRegex(RuntimeError, "Failed to rename table"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["renamed_table"])
        self.assertIsNotNone(catalog.get_table("test_db.renamed_table"))
        self.assertIsNotNone(other.get_table("test_db.renamed_table"))
        self.assertTrue(os.path.exists(target_path))
        self.assertFalse(os.path.exists(source_path))

    def test_rename_table_dropped_during_move_does_not_restore_directory(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        other = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        original_rename = catalog.file_io.rename

        def rename_after_drop(src, dst):
            moved = original_rename(src, dst)
            if moved:
                # The competing client drops the table after the directory has been moved away
                # but before the catalog metadata is updated.
                other.drop_table("test_db.test_table", False)
            return moved

        with patch.object(catalog.file_io, "rename", side_effect=rename_after_drop):
            with self.assertRaisesRegex(RuntimeError, "Table does not exist"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), [])
        self.assertFalse(os.path.exists(source_path))
        self.assertFalse(os.path.exists(target_path))
        reloaded = CatalogFactory.create(self.options)
        with self.assertRaises(TableNotExistException):
            reloaded.get_table("test_db.test_table")
        with self.assertRaises(TableNotExistException):
            reloaded.get_table("test_db.renamed_table")
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        self.assertTrue(os.path.exists(source_path))

    def test_rename_table_rejects_missing_source_directory(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        shutil.rmtree(source_path)

        with self.assertRaisesRegex(RuntimeError, "source path .* does not exist"):
            catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertFalse(
            os.path.exists(os.path.join(self.warehouse, "test_db.db", "renamed_table")))

    def test_rename_table_keeps_directory_when_commit_ack_is_lost(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        @contextmanager
        def lost_ack_transaction():
            yield
            # The commit succeeded, a real rollback returns normally, but the caller sees an error.
            catalog.connection.connection.commit()
            catalog.connection.connection.rollback()
            raise RuntimeError("lost commit acknowledgement")

        with patch.object(catalog.connection, "transaction", lost_ack_transaction):
            catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["renamed_table"])
        self.assertTrue(os.path.exists(target_path))
        self.assertFalse(os.path.exists(source_path))
        self.assertIsNotNone(catalog.get_table("test_db.renamed_table"))

    def test_rename_table_restores_directory_when_commit_fails_before_commit(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        @contextmanager
        def failed_transaction():
            try:
                yield
                raise RuntimeError("commit failed")
            except Exception:
                catalog.connection.connection.rollback()
                raise

        with patch.object(catalog.connection, "transaction", failed_transaction):
            with self.assertRaisesRegex(RuntimeError, "commit failed"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(source_path))
        self.assertFalse(os.path.exists(target_path))
        self.assertIsNotNone(catalog.get_table("test_db.test_table"))

    def test_rename_table_does_not_move_directory_on_unknown_commit_state(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        @contextmanager
        def failed_transaction():
            try:
                yield
                raise RuntimeError("commit failed")
            except Exception:
                catalog.connection.connection.rollback()
                raise

        with patch.object(catalog.connection, "transaction", failed_transaction), \
                patch.object(catalog, "_rename_commit_state", lambda source, target: "unknown"):
            with self.assertRaisesRegex(RuntimeError, "commit failed"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(target_path))
        self.assertFalse(os.path.exists(source_path))

    def test_rename_table_detects_destination_created_during_move(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        original_rename = catalog.file_io.rename
        raced = [False]

        def rename_into_existing_target(src, dst):
            if not raced[0]:
                raced[0] = True
                os.makedirs(dst, exist_ok=True)
                with open(os.path.join(dst, "marker"), "w") as f:
                    f.write("preexisting")
            return original_rename(src, dst)

        with patch.object(catalog.file_io, "rename", side_effect=rename_into_existing_target):
            with self.assertRaisesRegex(RuntimeError, "destination already exists"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertTrue(os.path.exists(os.path.join(target_path, "marker")))
        self.assertTrue(os.path.exists(source_path))
        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertIsNotNone(catalog.get_table("test_db.test_table"))

    def test_rename_table_restores_directory_when_post_move_verification_fails(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)
        source_path = os.path.join(self.warehouse, "test_db.db", "test_table")
        target_path = os.path.join(self.warehouse, "test_db.db", "renamed_table")

        original_rename = catalog.file_io.rename
        original_exists = catalog.file_io.exists
        moved = [False]
        failed = [False]

        def rename_tracking(src, dst):
            result = original_rename(src, dst)
            if result:
                moved[0] = True
            return result

        def flaky_exists(path):
            if moved[0] and path == source_path and not failed[0]:
                failed[0] = True
                raise OSError("transient exists failure")
            return original_exists(path)

        with patch.object(catalog.file_io, "rename", side_effect=rename_tracking), \
                patch.object(catalog.file_io, "exists", side_effect=flaky_exists):
            with self.assertRaisesRegex(OSError, "transient exists failure"):
                catalog.rename_table("test_db.test_table", "test_db.renamed_table")

        self.assertEqual(catalog.list_tables("test_db"), ["test_table"])
        self.assertTrue(os.path.exists(source_path))
        self.assertTrue(os.path.exists(os.path.join(source_path, "schema")))
        self.assertFalse(os.path.exists(target_path))
        self.assertIsNotNone(catalog.get_table("test_db.test_table"))

    def test_drop_database_requires_cascade_for_non_empty_database(self):
        fields = [DataField.from_dict({"id": 1, "name": "f0", "type": "INT"})]
        catalog = CatalogFactory.create(self.options)
        catalog.create_database("test_db", False)
        catalog.create_table("test_db.test_table", Schema(fields=fields), False)

        with self.assertRaises(ValueError):
            catalog.drop_database("test_db")

        catalog.drop_database("test_db", cascade=True)
        self.assertEqual(catalog.list_databases(), [])


if __name__ == '__main__':
    unittest.main()
