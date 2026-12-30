# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest
from types import SimpleNamespace
from unittest import mock

from pypaimon.execution.python.rest.rest_api import RESTApi
from pypaimon.execution.python.read.blob_view_lookup import dependency_read_context
from pypaimon.execution.python.rest.rest_util import RESTUtil
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.execution.python.catalog.catalog_context import PythonCatalogContext
from pypaimon.execution.python.catalog.catalog_environment import CatalogEnvironment
from pypaimon.execution.python.catalog.filesystem_catalog_loader import FileSystemCatalogLoader
from pypaimon.execution.python.rest.rest_catalog_loader import RESTCatalogLoader
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions
from pypaimon.execution.python.read.blob_view_lookup import BlobViewLookup


class CatalogEnvironmentTest(unittest.TestCase):

    _READ_VIA_OPTION = RESTApi.HEADER_PREFIX + RESTApi.READ_VIA_HEADER

    def test_copy_preserves_uuid_only_for_same_identifier(self):
        main = Identifier.create("db", "table")
        explicit_main = Identifier.create("db", "table", branch="main")
        dev = Identifier.create("db", "table", branch="dev")
        cases = [
            (main, main, "source-uuid"),
            (main, explicit_main, "source-uuid"),
            (explicit_main, main, "source-uuid"),
            (dev, dev, "source-uuid"),
            (main, dev, None),
            (dev, main, None),
            (dev, Identifier.create("db", "table", branch="release"), None),
            (main, Identifier.create("db", "other"), None),
            (main, Identifier.create("other_db", "table"), None),
        ]
        loader = mock.Mock()
        for source, target, expected_uuid in cases:
            with self.subTest(source=source, target=target):
                environment = CatalogEnvironment(
                    identifier=source, uuid="source-uuid", catalog_loader=loader,
                    supports_version_management=True)

                copied = environment.copy(target)

                self.assertIsNot(copied, environment)
                self.assertEqual(copied.identifier, target)
                self.assertEqual(copied.uuid, expected_uuid)
                self.assertIs(copied.catalog_loader, loader)
                self.assertTrue(copied.supports_version_management)
                self.assertEqual(environment.identifier, source)
                self.assertEqual(environment.uuid, "source-uuid")

    def test_copy_does_not_restore_unknown_uuid(self):
        main = Identifier.create("db", "table")
        dev = Identifier.create("db", "table", branch="dev")
        environment = CatalogEnvironment(identifier=main, uuid="source-uuid")

        self.assertIsNone(environment.copy(dev).copy(main).uuid)
        unknown = CatalogEnvironment(identifier=main)
        self.assertIsNone(unknown.copy(main).uuid)
        self.assertIsNone(unknown.copy(dev).uuid)

    def test_catalog_table_rollback_captures_view_uuid(self):
        catalog = mock.Mock()
        identifier = Identifier.create("db", "table", branch="dev")
        environment = CatalogEnvironment(
            identifier=identifier, uuid="loaded-uuid",
            catalog_loader=mock.Mock(load=mock.Mock(return_value=catalog)),
            supports_version_management=True)
        rollback = environment.catalog_table_rollback()
        environment.uuid = "replacement-uuid"
        instant = mock.sentinel.instant

        rollback.rollback_to(instant, 2)

        catalog.rollback_to.assert_called_once_with(
            identifier, instant, 2, table_uuid="loaded-uuid")

    def test_snapshot_commit_uses_copied_identity(self):
        main = Identifier.create("db", "table")
        environment = CatalogEnvironment(
            identifier=main, uuid="loaded-uuid", catalog_loader=mock.Mock(),
            supports_version_management=True)
        dev = Identifier.create("db", "table", branch="dev")

        self.assertEqual(environment.copy(main).snapshot_commit(None).uuid, "loaded-uuid")
        self.assertIsNone(environment.copy(dev).snapshot_commit(None).uuid)

    def test_restored_python_context_shares_an_empty_worker_cache(self):
        import pickle
        context = PythonCatalogContext({"cache.blob-index.max-size": "2 mb"})
        context.blob_index_cache.put("file", (4,), (0,))
        dependency = PythonCatalogContext(context.options.copy(), context)
        restored, copied = pickle.loads(pickle.dumps((context, dependency)))
        self.assertEqual(restored.blob_index_cache.max_size_bytes, 2 * 1024 * 1024)
        self.assertIs(restored.blob_index_cache, copied.blob_index_cache)
        self.assertEqual(len(restored.blob_index_cache), 0)
        self.assertEqual(len(context.blob_index_cache), 1)

    def test_dependency_read_context_for_rest_catalog(self):
        root = Identifier.create("db", "root", branch="dev")
        options = Options({"other-option": "value"})
        context = PythonCatalogContext(options)
        environment = CatalogEnvironment(
            identifier=root,
            catalog_loader=RESTCatalogLoader(context),
        )

        dependency_context = dependency_read_context(environment)

        self.assertIsNot(dependency_context, context)
        self.assertIs(
            dependency_context.blob_index_cache,
            context.blob_index_cache,
        )
        self.assertFalse(context.options.contains_key(self._READ_VIA_OPTION))
        self.assertEqual(
            dependency_context.options.get(CatalogOptions.METASTORE), "rest")
        self.assertEqual(
            dependency_context.options.to_map()["other-option"], "value")
        read_via = JSON.from_json(
            RESTUtil.decode_string(
                dependency_context.options.to_map()[self._READ_VIA_OPTION]),
            Identifier,
        )
        self.assertEqual(read_via, root)

    def test_dependency_read_context_preserves_outermost_table(self):
        outermost = Identifier.create("db", "outermost")
        read_via = RESTUtil.encode_string(
            JSON.to_json(outermost, separators=(",", ":")))
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.METASTORE.key(): "rest",
            self._READ_VIA_OPTION: read_via,
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "intermediate"),
            catalog_loader=RESTCatalogLoader(context),
        )

        self.assertIs(dependency_read_context(environment), context)
        self.assertEqual(
            context.options.to_map()[self._READ_VIA_OPTION], read_via)

    def test_dependency_read_context_does_not_affect_other_catalogs(self):
        context = CatalogContext.create_from_options(Options({}))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "table"),
            catalog_loader=FileSystemCatalogLoader(context),
        )

        self.assertIs(dependency_read_context(environment), context)
        self.assertFalse(context.options.contains_key(self._READ_VIA_OPTION))

    def test_dependency_read_context_for_external_rest_table(self):
        # Direct RESTCatalog construction is allowed without `metastore=rest` in
        # CatalogContext; URI and warehouse are the options RESTCatalog itself requires.
        context = PythonCatalogContext(Options({
            CatalogOptions.URI.key(): "http://127.0.0.1:1",
            CatalogOptions.WAREHOUSE.key(): "warehouse",
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "external"),
            catalog_context=context,
            rest_table_response="{}",
        )

        copied = environment.copy(environment.identifier)
        self.assertIsNone(copied.catalog_loader)
        self.assertIs(copied.catalog_context(), context)
        self.assertIs(copied.blob_index_cache(), context.blob_index_cache)
        dependency_context = dependency_read_context(copied)
        self.assertIsNot(dependency_context, context)
        self.assertIs(dependency_context.blob_index_cache, context.blob_index_cache)
        self.assertEqual(dependency_context.options.get(CatalogOptions.METASTORE), "rest")
        self.assertFalse(context.options.contains(CatalogOptions.METASTORE))
        self.assertEqual(
            context.options.get(CatalogOptions.METASTORE), "filesystem")
        self.assertFalse(context.options.contains_key(self._READ_VIA_OPTION))
        self.assertEqual(
            JSON.from_json(RESTUtil.decode_string(
                dependency_context.options.to_map()[self._READ_VIA_OPTION]), Identifier),
            environment.identifier,
        )

    def test_filesystem_catalog_loader_preserves_context_cache(self):
        context = PythonCatalogContext(Options({
            CatalogOptions.WAREHOUSE.key(): "/tmp/warehouse",
        }))

        catalog = FileSystemCatalogLoader(context).load()

        self.assertIs(catalog.catalog_context, context)
        self.assertIs(
            catalog.catalog_context.blob_index_cache,
            context.blob_index_cache,
        )

    def test_rest_catalog_shares_cache_only_for_the_same_effective_size(self):
        from pypaimon.execution.python.catalog.rest_catalog import RESTCatalog

        context = PythonCatalogContext({
            CatalogOptions.WAREHOUSE.key(): "/tmp/warehouse",
            CatalogOptions.METASTORE.key(): "rest",
            "cache.blob-index.max-size": "2 mb",
        })
        with mock.patch(
                "pypaimon.execution.python.catalog.rest_catalog.RESTApi") as rest_api:
            rest_api.return_value.options = context.options.copy()
            catalog = RESTCatalog(context)
            rest_api.return_value.options = context.options.copy()
            rest_api.return_value.options.set(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE, "1 mb")
            smaller = RESTCatalog(context)

        self.assertIs(catalog.context.blob_index_cache, context.blob_index_cache)
        self.assertIsNot(smaller.context.blob_index_cache, context.blob_index_cache)
        self.assertEqual(smaller.context.blob_index_cache.max_size_bytes, 1024 * 1024)

    def test_dependency_read_context_preserves_custom_rest_metastore(self):
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.METASTORE.key(): "custom-rest",
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "table"),
            catalog_loader=RESTCatalogLoader(context),
        )

        dependency_context = dependency_read_context(environment)

        self.assertIsNot(dependency_context, context)
        self.assertEqual(
            dependency_context.options.get(CatalogOptions.METASTORE),
            "custom-rest",
        )

    def test_catalog_factory_creates_rest_from_context(self):
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.METASTORE.key(): "rest",
        }))
        dependency_catalog = mock.sentinel.dependency_catalog
        rest_catalog = mock.Mock(return_value=dependency_catalog)

        with mock.patch.dict(
                CatalogFactory.CATALOG_REGISTRY, {"rest": rest_catalog}):
            result = CatalogFactory.create_from_context(context)

        rest_catalog.assert_called_once_with(context, config_required=True)
        self.assertIs(result, dependency_catalog)

    def test_blob_view_lookup_loads_dependency_catalog(self):
        root = Identifier.create("db", "root")
        target = Identifier.create("db", "target")
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.METASTORE.key(): "rest",
            CatalogOptions.NATIVE_ENABLED.key(): True,
        }))
        original_loader = RESTCatalogLoader(context)
        environment = CatalogEnvironment(
            identifier=root,
            catalog_loader=original_loader,
        )
        table = SimpleNamespace(catalog_environment=environment)
        dependency_catalog = mock.MagicMock()
        dependency_table = mock.sentinel.dependency_table
        dependency_catalog.get_table.return_value = dependency_table

        with mock.patch(
                "pypaimon.execution.python.catalog.rest_catalog.RESTCatalog",
                return_value=dependency_catalog) as create_catalog:
            result = BlobViewLookup(table)._load_table(target)

        dependency_context = create_catalog.call_args.args[0]
        create_catalog.assert_called_once_with(
            dependency_context, config_required=False)
        self.assertTrue(
            dependency_context.options.contains_key(self._READ_VIA_OPTION))
        dependency_catalog.get_table.assert_called_once_with(target)
        self.assertIs(result, dependency_table)

    def test_blob_view_lookup_reconstructs_nested_external_rest_catalog(self):
        target = Identifier.create("db", "target")
        outermost = Identifier.create("db", "outermost")
        read_via = RESTUtil.encode_string(
            JSON.to_json(outermost, separators=(",", ":")))
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.URI.key(): "http://127.0.0.1:1",
            CatalogOptions.WAREHOUSE.key(): "warehouse",
            self._READ_VIA_OPTION: read_via,
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "intermediate"),
            catalog_context=context,
            rest_table_response="{}",
        )
        table = SimpleNamespace(catalog_environment=environment)
        dependency_catalog = mock.MagicMock()
        dependency_table = mock.sentinel.dependency_table
        dependency_catalog.get_table.return_value = dependency_table

        create_catalog = mock.Mock(return_value=dependency_catalog)
        with mock.patch.dict(CatalogFactory.CATALOG_REGISTRY, {"rest": create_catalog}):
            result = BlobViewLookup(table)._load_table(target)

        dependency_context = create_catalog.call_args.args[0]
        create_catalog.assert_called_once_with(
            dependency_context, config_required=False)
        self.assertEqual(
            dependency_context.options.get(CatalogOptions.METASTORE), "rest")
        self.assertEqual(
            dependency_context.options.to_map()[self._READ_VIA_OPTION], read_via)
        dependency_catalog.get_table.assert_called_once_with(target)
        self.assertIs(result, dependency_table)

    def test_blob_view_lookup_does_not_default_unproven_context_to_rest(self):
        target = Identifier.create("db", "target")
        context = CatalogContext.create_from_options(Options({
            CatalogOptions.WAREHOUSE.key(): "warehouse",
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "table"),
            catalog_context=context,
        )
        table = SimpleNamespace(catalog_environment=environment)
        dependency_catalog = mock.MagicMock()
        dependency_table = mock.sentinel.dependency_table
        dependency_catalog.get_table.return_value = dependency_table

        with mock.patch(
                "pypaimon.execution.python.catalog.filesystem_catalog.FileSystemCatalog",
                return_value=dependency_catalog) as create_catalog:
            result = BlobViewLookup(table)._load_table(target)

        create_catalog.assert_called_once_with(context.options, context)
        dependency_catalog.get_table.assert_called_once_with(target)
        self.assertIs(result, dependency_table)

    def test_blob_inline_reader_resolves_views_with_external_context(self):
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (
            BlobInlineConvertReader)
        from pypaimon.execution.python.read.reader.iface.record_batch_reader import EmptyRecordBatchReader

        class ExternalEnvironment:
            catalog_loader = None

            def catalog_context(self):
                return mock.sentinel.catalog_context

        table = SimpleNamespace(
            options=CoreOptions(Options({
                "blob-view-field": "picture",
                "blob-as-descriptor": "true",
            })),
            catalog_environment=ExternalEnvironment(),
        )

        reader = BlobInlineConvertReader(EmptyRecordBatchReader(), table)

        self.assertEqual(reader._view_fields, {"picture"})
        reader.close()

    def test_blob_view_lookup_preserves_custom_rest_catalog(self):
        target = Identifier.create("db", "target")
        dependency_table = mock.sentinel.dependency_table

        class CustomRESTCatalog:
            context = None

            def __init__(self, context):
                CustomRESTCatalog.context = context

            def get_table(self, identifier):
                self.identifier = identifier
                return dependency_table

        context = CatalogContext.create_from_options(Options({
            CatalogOptions.METASTORE.key(): "custom-rest",
        }))
        environment = CatalogEnvironment(
            identifier=Identifier.create("db", "root"),
            catalog_loader=RESTCatalogLoader(context),
        )
        table = SimpleNamespace(catalog_environment=environment)

        with mock.patch.dict(
                CatalogFactory.CATALOG_REGISTRY,
                {"custom-rest": CustomRESTCatalog}):
            result = BlobViewLookup(table)._load_table(target)

        dependency_context = CustomRESTCatalog.context
        self.assertEqual(
            dependency_context.options.get(CatalogOptions.METASTORE),
            "custom-rest",
        )
        self.assertTrue(
            dependency_context.options.contains_key(self._READ_VIA_OPTION))
        self.assertIs(result, dependency_table)

    def test_filesystem_catalog_does_not_load_remote_catalogs(self):
        import subprocess
        import sys
        from pathlib import Path

        subprocess.run([sys.executable, '-c', """
import sys
import tempfile
from unittest.mock import patch
from pypaimon import CatalogFactory

registry = CatalogFactory.CATALOG_REGISTRY
assert type(registry) is dict
assert not registry
with patch.dict(registry, {"rest": lambda context: context}):
    CatalogFactory.create({"metastore": "rest", "native.enabled": True})
assert not any(name.startswith(("pypaimon.execution.native", "pypaimon_rust")) for name in sys.modules)
with tempfile.TemporaryDirectory() as path:
    catalog = CatalogFactory.create({"warehouse": path, "native.enabled": False})
    catalog.list_databases()
for module in ("execution.python.catalog.rest_catalog", "execution.python.catalog.jdbc_catalog",
               "execution.python.rest.rest_api"):
    assert 'pypaimon.' + module not in sys.modules, module
"""], cwd=str(Path(__file__).resolve().parents[2]), check=True)

    def test_custom_catalog_receives_the_original_input(self):
        options = {"metastore": "custom", "native.enabled": True}
        context = CatalogContext(options)
        factory = mock.Mock()
        with mock.patch.dict(CatalogFactory.CATALOG_REGISTRY, {"custom": factory}):
            self.assertIs(CatalogFactory.create(options), factory.return_value)
            self.assertIsInstance(factory.call_args.args[0], Options)
            self.assertEqual(factory.call_args.args[0].to_map(), options)
            factory.reset_mock()
            self.assertIs(CatalogFactory.create_from_context(context), factory.return_value)
            factory.assert_called_once_with(context)

    def test_filesystem_override_takes_precedence_and_can_be_removed(self):
        factory = mock.Mock()
        options = {"native.enabled": True}
        context = CatalogContext(options)
        with mock.patch.dict(CatalogFactory.CATALOG_REGISTRY, {"filesystem": factory}):
            self.assertIs(CatalogFactory.create(options), factory.return_value)
            self.assertIsInstance(factory.call_args.args[0], Options)
            factory.reset_mock()
            CatalogFactory.create_from_context(context)
            factory.assert_called_once_with(context.options, context)
        with mock.patch("pypaimon.execution.native.catalog.rust_catalog.RustCatalog.create") as native:
            self.assertIs(CatalogFactory.create_from_context(context), native.return_value)
            native.assert_called_once_with(context.options)

    def test_unknown_catalog_lists_builtins_and_registrations(self):
        with mock.patch.dict(CatalogFactory.CATALOG_REGISTRY, {"custom": mock.Mock()}):
            with self.assertRaisesRegex(ValueError, "Unknown catalog identifier: missing") as error:
                CatalogFactory.create({"metastore": "missing", "native.enabled": False})
        for name in ("filesystem", "jdbc", "rest", "hive", "custom"):
            self.assertIn(name, str(error.exception))

    def test_catalog_response_type_hints(self):
        from typing import get_type_hints

        from pypaimon.catalog.metadata import GetTagResponse, PagedList, Partition
        from pypaimon.catalog.catalog import Catalog
        from pypaimon.execution.python.catalog.catalog import list_partitions_from_file_system
        from pypaimon.execution.python.catalog.filesystem_catalog import FileSystemCatalog

        for cls in (Catalog, FileSystemCatalog):
            self.assertIs(get_type_hints(cls.get_tag)["return"], GetTagResponse)
            self.assertEqual(get_type_hints(cls.list_partitions_paged)["return"], PagedList[Partition])
        self.assertEqual(get_type_hints(list_partitions_from_file_system)["return"], PagedList[Partition])
        self.assertEqual(get_type_hints(Catalog.list_tags_paged)["return"], PagedList[str])
        self.assertIs(get_type_hints(FileSystemCatalog.list_tags_paged)["return"], PagedList)


if __name__ == "__main__":
    unittest.main()
