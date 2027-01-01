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

import unittest

from pypaimon.catalog.catalog_exception import (TableNotExistException,
                                                TagAlreadyExistException,
                                                TagNotExistException)
from pypaimon.common.identifier import Identifier
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
from pypaimon.tests.catalog_errors import raises_catalog_error
from pypaimon.tests.rest.rest_base_test import RESTBaseTest


class RESTCatalogTagCRUDTest(RESTBaseTest):
    """End-to-end Tag CRUD against the in-process mock REST server.

    Mirrors the matrix exercised by Java
    ``RESTCatalogTest::testTags`` (paimon-core/.../rest/RESTCatalogTest.java).
    """

    def _identifier(self):
        # The base test creates ``default.test_reader_iterator`` and commits a
        # snapshot in setUp, so it already has snapshot id 1 to tag.
        return Identifier.from_string("default.test_reader_iterator")

    def test_create_and_get_tag(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1")
        response = self.rest_catalog.get_tag(identifier, "t1")
        if isinstance(self.rest_catalog, RustCatalog):
            from pypaimon_rust import GetTagResponse, Snapshot
        else:
            from pypaimon.catalog.metadata import GetTagResponse
            from pypaimon.snapshot.snapshot import Snapshot
        self.assertIsInstance(response, GetTagResponse)
        self.assertEqual(response.tag_name, "t1")
        self.assertIsInstance(response.snapshot, Snapshot)
        self.assertIn("t1", self.rest_catalog.get_table(identifier).list_tags())

    def test_rest_reads_file_tag_after_snapshot_expires(self):
        identifier = self._identifier()
        table = self.rest_catalog.get_table(identifier)
        table.create_tag("t1", snapshot_id=1, time_retained="1d")
        table.file_io.delete(table.snapshot_manager().get_snapshot_path(1))

        self.assertEqual(self.rest_catalog.list_tags_paged(identifier).elements, ["t1"])
        response = self.rest_catalog.get_tag(identifier, "t1")
        self.assertEqual(response.snapshot.id, 1)
        self.assertIsNotNone(response.tag_create_time)
        self.assertEqual(response.tag_time_retained, "PT24H")

    def test_tag_endpoints_use_the_requested_branch(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "base")
        self.rest_catalog.create_branch(identifier, "dev", tag_name="base")
        branch = Identifier.create(identifier.get_database_name(), identifier.get_table_name(), branch="dev")
        self.rest_catalog.create_tag(branch, "dev_tag", snapshot_id=1)

        self.assertEqual(self.rest_catalog.list_tags_paged(identifier).elements, ["base"])
        self.assertEqual(self.rest_catalog.list_tags_paged(branch).elements, ["dev_tag"])
        self.assertEqual(self.rest_catalog.get_tag(branch, "dev_tag").snapshot.id, 1)

    def test_list_tags_paged_basic(self):
        identifier = self._identifier()
        for name in ("t1", "t2", "t3"):
            self.rest_catalog.create_tag(identifier, name)

        all_tags = self.rest_catalog.list_tags_paged(identifier)
        self.assertEqual(sorted(all_tags.elements), ["t1", "t2", "t3"])

        first_page = self.rest_catalog.list_tags_paged(identifier, max_results=2)
        self.assertEqual(len(first_page.elements), 2)
        self.assertIsNotNone(first_page.next_page_token)

        second_page = self.rest_catalog.list_tags_paged(
            identifier, max_results=2, page_token=first_page.next_page_token)
        self.assertEqual(len(second_page.elements), 1)
        self.assertIsNone(second_page.next_page_token)

    def test_list_tags_paged_with_prefix(self):
        identifier = self._identifier()
        for name in ("prod_v1", "prod_v2", "dev_v1"):
            self.rest_catalog.create_tag(identifier, name)

        result = self.rest_catalog.list_tags_paged(
            identifier, tag_name_prefix="prod_")
        self.assertEqual(sorted(result.elements), ["prod_v1", "prod_v2"])

    def test_create_tag_with_snapshot_id(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1", snapshot_id=1)
        response = self.rest_catalog.get_tag(identifier, "t1")
        self.assertIsNotNone(response.snapshot)
        self.assertEqual(response.snapshot.id, 1)

    def test_create_tag_with_time_retained(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1", time_retained="1d")
        response = self.rest_catalog.get_tag(identifier, "t1")
        self.assertEqual(response.tag_time_retained, "PT24H")

    def test_create_tag_already_exists_raises(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1")
        with raises_catalog_error(self.rest_catalog, TagAlreadyExistException, 409):
            self.rest_catalog.create_tag(identifier, "t1")

    def test_create_tag_already_exists_ignore(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1")
        # ignore_if_exists=True swallows the conflict; no exception raised.
        self.rest_catalog.create_tag(identifier, "t1", ignore_if_exists=True)
        # Still only one tag.
        result = self.rest_catalog.list_tags_paged(identifier)
        self.assertEqual(result.elements, ["t1"])

    def test_create_tag_table_not_exists(self):
        with raises_catalog_error(self.rest_catalog, TableNotExistException, 404):
            self.rest_catalog.create_tag(
                Identifier.from_string("default.no_such_table"), "t1")

    def test_get_tag_not_exists(self):
        identifier = self._identifier()
        with raises_catalog_error(self.rest_catalog, TagNotExistException, 404):
            self.rest_catalog.get_tag(identifier, "absent")

    def test_delete_tag(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1")
        self.rest_catalog.delete_tag(identifier, "t1")
        result = self.rest_catalog.list_tags_paged(identifier)
        self.assertNotIn("t1", result.elements)

    def test_delete_tag_not_exists(self):
        identifier = self._identifier()
        with raises_catalog_error(self.rest_catalog, TagNotExistException, 404):
            self.rest_catalog.delete_tag(identifier, "absent")

    def test_rename_tag_not_supported(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1")
        with self.assertRaises(NotImplementedError) as cm:
            self.rest_catalog.rename_tag(identifier, "t1", "t2")
        self.assertIn("rename_tag", str(cm.exception))
        # The old name still resolves.
        response = self.rest_catalog.get_tag(identifier, "t1")
        self.assertEqual(response.tag_name, "t1")

    def test_replace_tag_not_supported(self):
        identifier = self._identifier()
        self.rest_catalog.create_tag(identifier, "t1", snapshot_id=1)
        with self.assertRaises(NotImplementedError) as cm:
            self.rest_catalog.replace_tag(identifier, "t1", snapshot_id=1)
        self.assertIn("replace_tag", str(cm.exception))
        response = self.rest_catalog.get_tag(identifier, "t1")
        self.assertEqual(response.snapshot.id, 1)


# Note: the previous ``FilesystemCatalogTagInheritsNotImplementedTest`` class
# has been removed because FileSystemCatalog now overrides the tag CRUD
# methods (no longer raises NotImplementedError). The new behavior is
# covered by ``pypaimon/tests/filesystem_catalog_tag_test.py``.


if __name__ == "__main__":
    unittest.main()
