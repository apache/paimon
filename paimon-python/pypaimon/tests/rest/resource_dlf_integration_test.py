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
import tempfile
import unittest
import uuid
from pathlib import Path

from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_exception import (
    ResourceFileNotAvailableException, ResourceVersionAlreadyExistException,
    ResourceVersionNotExistException,
)
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.resource.resource import Resource
from pypaimon.resource.resource_type import ResourceType
from pypaimon.resource.resource_version import ResourceFileSpec


def _file_spec(resource):
    return ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time())


@unittest.skipUnless(os.environ.get("RESOURCE_INTEGRATION_URI"),
                     "Set RESOURCE_INTEGRATION_URI to enable real DLF integration")
class ResourceDlfIntegrationTest(unittest.TestCase):
    """Real HTTP and file reads; the local fixture skips signature verification."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="resource_dlf_it_")
        self.catalog = RESTCatalog(CatalogContext.create_from_options(Options({
            "uri": os.environ["RESOURCE_INTEGRATION_URI"],
            "warehouse": "test_catalog", "token.provider": "dlf",
            "dlf.access-key-id": "local-test", "dlf.access-key-secret": "local-test",
            "dlf.region": "cn-hangzhou", "data-token.enabled": "false",
        })))
        self.identifier = Identifier.create("demo", "python_" + uuid.uuid4().hex + ".bin")

    def tearDown(self):
        try:
            self.catalog.drop_resource(self.identifier, ignore_if_not_exists=True)
        finally:
            self.directory.cleanup()

    def file(self, contents):
        path = Path(self.directory.name) / (uuid.uuid4().hex + ".bin")
        path.write_bytes(contents)
        return Resource.to_resource(
            ResourceType.FILE, self.identifier, "integration", path.as_uri(),
            path.stat().st_size, path.stat().st_mtime_ns // 1000000, None)

    def test_replacement_and_deletion_read_real_files(self):
        identifier = self.identifier
        first = self.file(b"first")
        self.catalog.create_resource(identifier, first.resource_type(), comment=first.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(first.uri(), first.size(), first.last_modified_time()),
            'a',
        )
        first_number = self.catalog.get_resource_version_by_alias(identifier, "a").version()
        self.assertGreaterEqual(first_number, 0)
        self.assertEqual(b"first", self.catalog.get_resource(identifier).to_bytes())
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="integration", ignore_if_exists=True)
        self.assertEqual(1, len(self.catalog.list_resource_versions(identifier)))
        second = self.file(b"second")
        self.catalog.create_resource_version(identifier, _file_spec(second), "b")
        latest = self.catalog.get_resource_version_by_alias(identifier, "b").version()
        replacement = self.file(b"replacement")
        changed = self.catalog.update_resource_version(identifier, first_number, ResourceFileSpec(
            replacement.uri(), replacement.size(), replacement.last_modified_time()))
        self.assertEqual(b"replacement", changed.to_bytes())
        self.assertEqual(b"second", self.catalog.get_resource(identifier).to_bytes())
        self.catalog.delete_resource_version(identifier, latest)
        self.assertEqual(b"replacement", self.catalog.get_resource(identifier).to_bytes())
        self.catalog.delete_resource_version(identifier, first_number)
        self.assertEqual([], self.catalog.list_resource_versions(identifier))
        self.assertIn(identifier.get_object_name(), self.catalog.list_resources("demo"))
        with self.assertRaises(ResourceFileNotAvailableException):
            self.catalog.get_resource(identifier)

    def test_allowed_aliases_round_trip(self):
        identifier = self.identifier
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="integration", ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, _file_spec(self.file(b'alias file')), 'initial')
        first = self.catalog.get_resource_version_by_alias(identifier, 'initial')
        self.assertEqual(b'alias file', first.to_bytes())
        for alias in ('release-a', 'Release_A-1.2', '20261207'):
            with self.subTest(alias=alias):
                self.catalog.set_resource_version_alias(identifier, first.version(), alias)
                selected = self.catalog.get_resource_version_by_alias(identifier, alias)
                self.assertEqual(first.version(), selected.version())
                self.assertEqual(alias, selected.alias())
                self.assertEqual(b'alias file', selected.to_bytes())
                self.catalog.delete_resource_version_alias(identifier, alias)
                self.assertIsNone(self.catalog.get_resource_version(identifier, first.version()).alias())

    def test_alias_and_pagination(self):
        identifier = self.identifier
        data = self.file(b"paged")
        self.catalog.create_resource(identifier, data.resource_type(), comment=data.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(data.uri(), data.size(), data.last_modified_time()),
            None,
        )
        first_number = self.catalog.list_resource_versions(identifier)[0].version()
        self.catalog.create_resource_version(identifier, _file_spec(data), None)
        second_number = next(v.version() for v in self.catalog.list_resource_versions(identifier)
                             if v.version() != first_number)
        self.catalog.create_resource_version(identifier, _file_spec(data), "third")
        expected = {v.version() for v in self.catalog.list_resource_versions(identifier)}
        self.assertEqual(3, len(expected))
        token = None
        seen = set()
        for _ in range(4):
            page = self.catalog.list_resource_versions_paged(identifier, 1, token)
            for version in page.elements:
                self.assertNotIn(version.version(), seen)
                seen.add(version.version())
                self.assertEqual(b"paged", version.to_bytes())
            token = page.next_page_token
            if not token:
                break
        else:
            self.fail("Resource pagination did not terminate")
        self.assertEqual(expected, seen)
        self.catalog.set_resource_version_alias(identifier, first_number, "first")
        self.catalog.set_resource_version_alias(identifier, first_number, "renamed")
        self.assertEqual(first_number, self.catalog.get_resource_version_by_alias(identifier, "renamed").version())
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version_by_alias(identifier, "first")
        with self.assertRaises(ResourceVersionAlreadyExistException):
            self.catalog.set_resource_version_alias(identifier, second_number, "renamed")
        self.catalog.delete_resource_version_alias(identifier, "renamed")
        self.assertIsNone(self.catalog.get_resource_version(identifier, first_number).alias())
