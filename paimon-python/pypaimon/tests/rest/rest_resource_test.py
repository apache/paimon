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

import shutil
import io
import json
import pyarrow as pa
from pypaimon import Schema
import tempfile
import unittest
import uuid
from unittest.mock import Mock, patch

from pypaimon.api.api_response import ConfigResponse, ListResourceVersionsResponse
from pypaimon.api.auth import BearTokenAuthProvider
from pypaimon.catalog.catalog_exception import (
    ResourceNotExistException,
    ResourceAlreadyExistException,
)
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.resource.resource import Resource
from pypaimon.resource.resource_change import ResourceChange
from pypaimon.resource.resource_type import ResourceType
from pypaimon.tests.rest.rest_server import RESTCatalogServer

from pathlib import Path
from pypaimon.resource.resource_version import ResourceVersion, ResourceFileSpec
from pypaimon.catalog.catalog_exception import (
    ResourceVersionNotExistException,
    ResourceVersionAlreadyExistException,
    ResourceFileNotAvailableException,
    DatabaseNoPermissionException,
    TableAlreadyExistException,
)
from pypaimon.common.json_util import JSON
from pypaimon.api.api_request import CreateResourceRequest, CreateResourceVersionRequest
from pypaimon.api.api_response import GetResourceResponse, GetResourceVersionResponse
from pypaimon.api.rest_exception import BadRequestException
from pypaimon.api.rest_exception import AlreadyExistsException, NoSuchResourceException
from pypaimon.api.resource_paths import ResourcePaths
from pypaimon.api.api_request import SetResourceVersionAliasRequest
from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.filesystem.local_file_io import FuseLocalFileIO, LocalFileIO


def _mock_resource(identifier: Identifier) -> Resource:
    return Resource.to_resource(
        ResourceType.FILE,
        identifier=identifier,
        comment="comment",
        uri="/a/b/c.txt",
        size=100,
        last_modified_time=1,
        file_io=None,
    )


def _file_spec(resource):
    return ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time())


class RESTResourceTest(unittest.TestCase):

    def test_create_version_with_file_spec(self):
        identifier = Identifier.create('new_input', 'weights.bin')
        self.catalog.create_database('new_input', True)
        file = _mock_resource(identifier)
        session = self.catalog.rest_api.client.session
        with patch.object(session, 'request', wraps=session.request) as request:
            self.catalog.create_resource(
                identifier,
                file.resource_type(),
                comment=file.comment(),
                ignore_if_exists=False,
            )
            self.catalog.create_resource_version(
                identifier,
                ResourceFileSpec(file.uri(), file.size(), file.last_modified_time()),
                'initial',
            )
            self.catalog.create_resource_version(identifier, _file_spec(file), alias='new')
        registrations = [json.loads(call.kwargs['data']) for call in request.call_args_list
                         if call.kwargs['url'].endswith('/versions')]
        self.assertEqual(2, len(registrations))
        for body in registrations:
            self.assertNotIn('version', body)
        self.assertEqual(file.uri(), self.catalog.get_resource_version_by_alias(identifier, 'new').uri())
        self.assertEqual(2, len(self.catalog.list_resource_versions(identifier)))

    def test_raw_version_creation_accepts_omission_null_and_legacy_zero(self):
        database = 'version_wire'
        self.catalog.create_database(database, False)
        for name, extra in [('omitted', {}), ('null', {'version': None}), ('legacy', {'version': 0})]:
            identifier = Identifier(database, name + '.bin')
            self.catalog.rest_api.create_resource(identifier, None, ResourceType.FILE)
            url = (f'http://localhost:{self.server.port}/v1/mock-test/databases/{database}'
                   f'/resources/{identifier.get_object_name()}/versions')
            for number in range(2):
                with self.subTest(name=name, number=number):
                    body = dict(extra, uri=f'/file-{number}', size=number, lastModifiedTime=-1)
                    response = self.catalog.rest_api.client.session.post(
                        url, json=body, headers={'Authorization': 'Bearer ' + self.token})
                    self.assertEqual(200, response.status_code, response.text)
            versions = self.catalog.list_resource_versions(identifier)
            self.assertEqual([0, 1], [version.version() for version in versions])
            self.assertEqual('/file-0', self.catalog.get_resource_version(identifier, 0).uri())

    def test_raw_invalid_version_numbers_do_not_register_files(self):
        database = 'invalid_version_wire'
        self.catalog.create_database(database, False)
        for existing in (False, True):
            identifier = Identifier(database, f'weights-{existing}.bin')
            self.catalog.rest_api.create_resource(identifier, None, ResourceType.FILE)
            if existing:
                self.catalog.create_resource_version(identifier, ResourceFileSpec('/original', 1, 1))
            before = [version.to_dict() for version in self.catalog.list_resource_versions(identifier)]
            url = (f'http://localhost:{self.server.port}/v1/mock-test/databases/{database}'
                   f'/resources/{identifier.get_object_name()}/versions')
            for invalid in (1, -1, '0', True, False, 0.0, 0.5, 2**32):
                with self.subTest(existing=existing, version=invalid):
                    response = self.catalog.rest_api.client.session.post(
                        url, json={'version': invalid, 'uri': '/invalid', 'size': 1, 'lastModifiedTime': 1},
                        headers={'Authorization': 'Bearer ' + self.token})
                    self.assertEqual(400, response.status_code, response.text)
                    actual = [version.to_dict() for version in self.catalog.list_resource_versions(identifier)]
                    self.assertEqual(before, actual)

    def test_empty_alias_selectors_are_rejected_without_requests(self):
        identifier = Identifier.create('demo', 'weights.bin')
        with patch.object(self.catalog.rest_api.client.session, 'request') as request:
            for operation in (self.catalog.get_resource_version_by_alias,
                              self.catalog.delete_resource_version_alias):
                with self.subTest(operation=operation), self.assertRaisesRegex(ValueError, 'alias must not be None'):
                    operation(identifier, None)
            request.assert_not_called()

    def test_setting_alias_requires_a_value_without_clearing_the_existing_alias(self):
        identifier = Identifier.create('required_alias_db', 'weights.bin')
        self.catalog.create_database(identifier.get_database_name(), False)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)), 'release-a')
        session = self.catalog.rest_api.client.session
        with patch.object(session, 'request', wraps=session.request) as request:
            with self.assertRaisesRegex(ValueError, 'alias must not be None'):
                self.catalog.set_resource_version_alias(identifier, 0, None)
            request.assert_not_called()
        url = (f'http://localhost:{self.server.port}/v1/mock-test/databases/required_alias_db'
               '/resources/weights.bin/versions/0/aliases')
        for body in ({}, {'alias': None}, {'alias': ''}):
            with self.subTest(body=body):
                response = session.post(url, json=body, headers={'Authorization': 'Bearer ' + self.token})
                self.assertEqual(400, response.status_code, response.text)
                self.assertEqual('release-a', self.catalog.get_resource_version(identifier, 0).alias())
        self.catalog.delete_resource_version_alias(identifier, 'release-a')
        self.assertIsNone(self.catalog.get_resource_version(identifier, 0).alias())

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="resource_test_")
        self.config = ConfigResponse(defaults={"prefix": "mock-test"})
        self.token = str(uuid.uuid4())
        self.server = RESTCatalogServer(
            data_path=self.temp_dir,
            auth_provider=BearTokenAuthProvider(self.token),
            config=self.config,
            warehouse="warehouse",
        )
        self.server.start()

        options = Options({
            "metastore": "rest",
            "uri": f"http://localhost:{self.server.port}",
            "warehouse": "warehouse",
            "token.provider": "bear",
            "token": self.token,
        })
        self.catalog = RESTCatalog(CatalogContext.create_from_options(options))

    def tearDown(self):
        self.server.shutdown()
        import gc
        gc.collect()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_resource_type(self):
        self.assertEqual(ResourceType.from_value("FILE"), ResourceType.FILE)
        self.assertEqual(ResourceType.from_value("jar"), ResourceType.JAR)
        self.assertEqual(ResourceType.PY.get_value(), "py")
        with self.assertRaises(ValueError):
            ResourceType.from_value("unknown")

    def test_resource(self):
        self.catalog.create_database("rest_catalog_db", True)

        identifier = Identifier.from_string("rest_catalog_db.resource_na_me-01")
        resource = _mock_resource(identifier)

        self.catalog.drop_resource(identifier, True)
        self.catalog.create_resource(
            identifier,
            resource.resource_type(),
            comment=resource.comment(),
            ignore_if_exists=True,
        )
        self.catalog.create_resource_version(identifier, _file_spec(resource))
        with self.assertRaises(ResourceAlreadyExistException):
            self.catalog.create_resource(
                identifier,
                resource.resource_type(),
                comment=resource.comment(),
                ignore_if_exists=False,
            )

        self.assertIn(resource.name(),
                      self.catalog.list_resources(identifier.get_database_name()))

        get_resource = self.catalog.get_resource(identifier)
        self.assertEqual(get_resource.name(), resource.name())
        self.assertEqual(get_resource.uri(), resource.uri())
        self.assertEqual(get_resource.comment(), resource.comment())
        self.assertEqual(get_resource.resource_type(), ResourceType.FILE)

        self.catalog.drop_resource(identifier, True)
        self.assertNotIn(resource.name(),
                         self.catalog.list_resources(identifier.get_database_name()))

        with self.assertRaises(ResourceNotExistException):
            self.catalog.drop_resource(identifier, False)
        with self.assertRaises(ResourceNotExistException):
            self.catalog.get_resource(identifier)

    def test_alter_resource(self):
        identifier = Identifier.create("rest_catalog_db", "alter_resource_name")
        self.catalog.create_database(identifier.get_database_name(), True)
        self.catalog.drop_resource(identifier, True)

        with self.assertRaises(ResourceNotExistException):
            self.catalog.alter_resource(
                identifier, [ResourceChange.update_comment("c")], False)

        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=True)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)))

        new_comment = "new comment"
        self.catalog.alter_resource(
            identifier, [ResourceChange.update_comment(new_comment)], False)
        self.assertEqual(self.catalog.get_resource(identifier).comment(), new_comment)

        new_uri = "/x/y/z.txt"
        self.catalog.alter_resource(
            identifier, [ResourceChange.update_uri(new_uri)], False)
        self.assertEqual(self.catalog.get_resource(identifier).uri(), new_uri)

    def test_resource_versions(self):
        identifier = Identifier.create("versions_db", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), True)
        first_file = Path(self.temp_dir) / "weights-release-a.bin"
        first_file.write_bytes(b"first")
        first = Resource.to_resource(ResourceType.FILE, identifier, "weights", str(first_file), 5, 10)
        self.catalog.create_resource(identifier, first.resource_type(), comment=first.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(first.uri(), first.size(), first.last_modified_time()),
            'release-a',
        )
        a = self.catalog.get_resource_version_by_alias(identifier, "release-a")
        self.assertEqual(a.version(), 0)
        self.assertEqual(a.to_bytes(), b"first")

        second_file = Path(self.temp_dir) / "weights-release-b.bin"
        second_file.write_bytes(b"second")
        uploaded = Resource.to_resource(ResourceType.FILE, identifier, None, str(second_file), 6, 20)
        self.catalog.create_resource_version(identifier, _file_spec(uploaded), "release-b")
        b = self.catalog.get_resource_version_by_alias(identifier, "release-b")
        self.assertGreater(b.version(), a.version())
        self.assertEqual(b.resource_type(), ResourceType.FILE)
        self.assertEqual(b.to_bytes(), b"second")
        self.assertEqual((b.size(), b.last_modified_time()), (6, 20))
        self.assertEqual(self.catalog.get_resource(identifier).to_bytes(), b"second")
        self.assertEqual(self.catalog.get_resource_version(identifier, a.version()).to_bytes(), b"first")

        first_file.write_bytes(b"replacement-a")
        updated = self.catalog.update_resource_version(
            identifier, a.version(), ResourceFileSpec(str(first_file), 13, 30))
        self.assertEqual((updated.version(), updated.alias(), updated.uri()),
                         (a.version(), "release-a", str(first_file)))
        self.assertEqual(updated.to_bytes(), b"replacement-a")
        self.assertEqual((updated.size(), updated.last_modified_time()), (13, 30))
        self.assertEqual(self.catalog.get_resource(identifier).to_bytes(), b"second")
        self.catalog.delete_resource_version(identifier, b.version())
        self.assertEqual(self.catalog.get_resource(identifier).to_bytes(), b"replacement-a")
        self.assertTrue(second_file.exists())
        self.catalog.create_resource_version(identifier, _file_spec(uploaded), "release-c")
        c = self.catalog.get_resource_version_by_alias(identifier, "release-c")
        self.assertGreater(c.version(), 0)
        self.catalog.delete_resource_version(identifier, a.version())
        self.catalog.delete_resource_version(identifier, c.version())
        with self.assertRaises(ResourceFileNotAvailableException):
            self.catalog.get_resource(identifier)
        self.assertIn(identifier.get_object_name(), self.catalog.list_resources(identifier.get_database_name()))
        self.catalog.drop_resource(identifier)
        with self.assertRaises(ResourceNotExistException):
            self.catalog.list_resource_versions(identifier)

    def test_version_aliases(self):
        identifier = Identifier.create("alias_versions", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), True)
        path = Path(self.temp_dir) / "weights.bin"
        path.write_bytes(b"weights")
        file = Resource.to_resource(ResourceType.FILE, identifier, "comment", str(path), 7, 10)
        self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(file.uri(), file.size(), file.last_modified_time()),
            None,
        )
        first = self.catalog.list_resource_versions(identifier)[0]
        self.assertIsNone(first.alias())
        self.catalog.create_resource_version(identifier, _file_spec(file), None)
        self.catalog.create_resource_version(identifier, _file_spec(file), None)
        versions = self.catalog.list_resource_versions(identifier)
        self.assertEqual(len(versions), 3)
        self.assertTrue(all(v.alias() is None for v in versions))
        second = versions[1].version()
        self.catalog.set_resource_version_alias(identifier, first.version(), "release-a")
        self.catalog.set_resource_version_alias(identifier, first.version(), "Release_1.2-beta")
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version_by_alias(identifier, "release-a")
        named = self.catalog.get_resource_version_by_alias(identifier, "Release_1.2-beta")
        self.assertEqual(named.version(), first.version())
        self.assertEqual((named.uri(), named.size(), named.last_modified_time(), named.comment()),
                         (str(path), 7, 10, "comment"))
        self.assertEqual(named.to_bytes(), b"weights")
        with self.assertRaises(ResourceVersionAlreadyExistException):
            self.catalog.set_resource_version_alias(identifier, second, "Release_1.2-beta")
        self.assertIsNone(self.catalog.get_resource_version(identifier, second).alias())
        self.catalog.delete_resource_version_alias(identifier, "Release_1.2-beta")
        cleared = self.catalog.get_resource_version(identifier, first.version())
        self.assertIsNone(cleared.alias())
        self.assertEqual(cleared.to_bytes(), b"weights")
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 3)
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version_by_alias(identifier, "Release_1.2-beta")
        self.catalog.set_resource_version_alias(identifier, second, "Release_1.2-beta")
        self.assertEqual(self.catalog.get_resource_version_by_alias(identifier, "Release_1.2-beta").version(), second)
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.set_resource_version_alias(identifier, 999, "missing")
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.delete_resource_version_alias(identifier, "missing")
        self.server.no_permission_databases.append(identifier.get_database_name())
        with self.assertRaises(DatabaseNoPermissionException):
            self.catalog.set_resource_version_alias(identifier, second, "forbidden")
        with self.assertRaises(DatabaseNoPermissionException):
            self.catalog.delete_resource_version_alias(identifier, "Release_1.2-beta")

    def test_logical_resource_creation_does_not_create_version(self):
        identifier = Identifier.create("logical_db", "weights.bin")
        self.catalog.create_database("logical_db", False)
        with patch.object(self.catalog.rest_api.client, "post_without_retry",
                          wraps=self.catalog.rest_api.client.post_without_retry) as post:
            self.catalog.create_resource(identifier, ResourceType.FILE, "weights")
            self.assertEqual(set(post.call_args.args[1].to_dict()),
                             {"name", "comment", "resourceType"})
        self.assertEqual(self.catalog.list_resource_versions(identifier), [])
        with self.assertRaises(ResourceFileNotAvailableException):
            self.catalog.get_resource(identifier)
        file = _mock_resource(identifier)
        with patch.object(self.catalog, "create_resource_version",
                          wraps=self.catalog.create_resource_version) as create:
            self.catalog.create_resource(
                identifier,
                file.resource_type(),
                comment=file.comment(),
                ignore_if_exists=True,
            )
            with self.assertRaises(ResourceAlreadyExistException):
                self.catalog.create_resource(
                    identifier,
                    file.resource_type(),
                    comment=file.comment(),
                    ignore_if_exists=False,
                )
            create.assert_not_called()
        self.catalog.create_resource_version(identifier, _file_spec(file), "release-a")
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 1)

    def test_resource_version_rejects_full_name_collision(self):
        target = Identifier("demo", "weights.bin")
        source = Identifier("unknown", "demo.weights.bin")
        self.assertNotEqual(target, source)
        self.assertEqual(target.get_full_name(), source.get_full_name())
        with self.assertRaisesRegex(ValueError, "Resource version file must belong to the same resource"):
            ResourceVersion(target, 0, None, _mock_resource(source))

    def test_queried_version_zero_cannot_be_used_as_creation_input(self):
        identifier = Identifier("version_input", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), False)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)), None)
        selected = self.catalog.get_resource_version(identifier, 0)
        self.assertEqual(0, selected.version())
        self.assertIsNone(selected.alias())
        with patch.object(self.catalog.rest_api.client, "post_without_retry") as register:
            with self.assertRaisesRegex(TypeError, "file_spec must be a ResourceFileSpec"):
                self.catalog.create_resource_version(identifier, selected)
            with self.assertRaises(TypeError):
                self.catalog.create_resource_version(identifier, version=selected)
            register.assert_not_called()
        self.assertEqual([0], [v.version() for v in self.catalog.list_resource_versions(identifier)])

    def test_typed_resource_names_are_validated_before_create(self):
        cases = [(ResourceType.JAR, "library.bin"), (ResourceType.JAR, "library.JAR"),
                 (ResourceType.PY, "library.bin"), (ResourceType.PY, "library.PY")]
        for resource_type, name in cases:
            with self.subTest(resource_type=resource_type, name=name):
                identifier = Identifier("demo", name)
                with patch.object(self.catalog.rest_api.client, "post_without_retry") as post:
                    with self.assertRaisesRegex(ValueError, "resource name must end with"):
                        self.catalog.create_resource(identifier, resource_type, comment=None, ignore_if_exists=False)
                    post.assert_not_called()

    def test_creation_metadata_types_fail_before_any_request(self):
        identifier = Identifier.create('demo', 'weights.bin')
        with patch.object(self.catalog.rest_api.client, 'post_without_retry') as post:
            for value in (None, 'file', 1):
                with self.subTest(resource_type=value), self.assertRaisesRegex(TypeError, 'resource_type'):
                    self.catalog.create_resource(identifier, value)
            for value in (1, True, [], {}, ResourceFileSpec('/weights.bin', 1, 1)):
                with self.subTest(comment=value), self.assertRaisesRegex(TypeError, 'comment'):
                    self.catalog.create_resource(identifier, ResourceType.FILE, comment=value)
            with self.assertRaises(ValueError):
                self.catalog.create_resource(None, ResourceType.FILE)
            post.assert_not_called()

    def test_typed_resources_with_valid_suffixes(self):
        self.catalog.create_database("typed_resources", False)
        for resource_type, name in [(ResourceType.JAR, "library.jar"), (ResourceType.PY, "library.py")]:
            with self.subTest(name=name):
                identifier = Identifier("typed_resources", name)
                resource = Resource.to_resource(resource_type, identifier, None, "/library", 1, 1)
                self.catalog.create_resource(
                    identifier,
                    resource.resource_type(),
                    comment=resource.comment(),
                    ignore_if_exists=False,
                )
                self.catalog.create_resource_version(
                    identifier,
                    ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time()),
                    None,
                )
                self.assertEqual(self.catalog.get_resource(identifier).resource_type(),
                                 resource.resource_type())

    def test_resource_allowed_aliases_round_trip(self):
        identifier = Identifier.create("alias_path_db", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), True)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)), "release-a")
        version = self.catalog.get_resource_version_by_alias(identifier, "release-a").version()
        for alias in ("Release_A-1.2", "20261207", "a" * 255):
            with self.subTest(alias=alias):
                self.catalog.set_resource_version_alias(identifier, version, alias)
                selected = self.catalog.get_resource_version_by_alias(identifier, alias)
                self.assertEqual(version, selected.version())
                self.assertEqual(alias, selected.alias())
                self.catalog.delete_resource_version_alias(identifier, alias)
                self.assertIsNone(self.catalog.get_resource_version(identifier, version).alias())

    def test_invalid_aliases_are_rejected_before_any_write(self):
        identifier = Identifier('demo', 'weights.bin')
        spec = ResourceFileSpec('/weights.bin', 1, 1)
        for alias in ('', '.', '..', 'release/a', 'release a', 'a' * 256):
            with self.subTest(alias=alias), patch.object(self.catalog.rest_api.client, 'post_without_retry') as create:
                with self.assertRaises(ValueError):
                    self.catalog.create_resource_version(identifier, spec, alias)
                create.assert_not_called()
            with self.subTest(alias=alias, setter=True), patch.object(
                    self.catalog.rest_api.client, 'post_without_retry') as post:
                with self.assertRaises(ValueError):
                    self.catalog.set_resource_version_alias(identifier, 0, alias)
                post.assert_not_called()

    def _fused_catalog(self, root, mode="pvfs", data_token_enabled=False, local_cache_enabled=False):
        options = self.catalog.context.options.to_map().copy()
        options.update({"fuse.enabled": True, "fuse.root": str(root),
                        "fuse.mode": mode, "fuse.validation-mode": "none",
                        "data-token.enabled": data_token_enabled,
                        "local-cache.enabled": local_cache_enabled,
                        "local-cache.whitelist": "data"})
        return RESTCatalog(CatalogContext.create_from_options(Options(options)), config_required=False)

    def test_resource_versions_keep_file_uris_with_pvfs_enabled(self):
        identifier = Identifier("fuse_versions", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), False)
        root = Path(self.temp_dir)
        first, second, replacement = (root / name for name in ("release-a.bin", "release-b.bin", "replacement.bin"))
        first.write_bytes(b"first")
        second.write_bytes(b"second")
        replacement.write_bytes(b"replacement")
        self.catalog.create_resource(identifier, ResourceType.FILE, comment=None, ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, ResourceFileSpec(first.as_uri(), 5, 1), "a")
        self.catalog.create_resource_version(
            identifier,
            _file_spec(Resource.to_resource(ResourceType.FILE, identifier, None, second.as_uri(), 6, 1)), "b")
        mount = root / "mount"
        wrong_file = mount / "fuse_versions" / "weights.bin"
        wrong_file.parent.mkdir(parents=True)
        wrong_file.write_bytes(b"wrong table mapping")
        fused = self._fused_catalog(mount)

        self.assertEqual(fused.get_resource_version(identifier, 0).to_bytes(), b"first")
        self.assertEqual(fused.get_resource_version(identifier, 1).to_bytes(), b"second")
        self.assertEqual(fused.get_resource_version_by_alias(identifier, "a").to_bytes(), b"first")
        self.assertEqual(fused.get_resource(identifier).to_bytes(), b"second")
        updated = fused.update_resource_version(identifier, 0, ResourceFileSpec(replacement.as_uri(), 11, 2))
        self.assertEqual(updated.to_bytes(), b"replacement")
        fused.delete_resource_version(identifier, 1)
        self.assertEqual(fused.get_resource(identifier).to_bytes(), b"replacement")

    def test_resource_versions_preserve_bucket_with_raw_fuse_enabled(self):
        identifier = Identifier("raw_fuse_versions", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), False)
        mount = Path(self.temp_dir) / "mount"
        mount.mkdir()
        (mount / "file.bin").write_bytes(b"wrong bucket mapping")
        for version, bucket in enumerate(("bucket-a", "bucket-b")):
            resource = Resource.to_resource(
                ResourceType.FILE, identifier, None, "oss://{}/file.bin".format(bucket), 1, 1)
            if version == 0:
                self.catalog.create_resource(
                    identifier,
                    resource.resource_type(),
                    comment=resource.comment(),
                    ignore_if_exists=False,
                )
                self.catalog.create_resource_version(
                    identifier,
                    ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time()),
                    None,
                )
            else:
                self.catalog.create_resource_version(identifier, _file_spec(resource), None)
        fused = self._fused_catalog(mount, mode="raw")

        def file_io(uri, options):
            result = Mock()
            contents = b"first" if "bucket-a" in uri else b"second"
            result.new_input_stream.return_value = io.BytesIO(contents)
            return result

        with patch('pypaimon.common.file_io.FileIO.get', side_effect=file_io) as factory:
            self.assertEqual(fused.get_resource_version(identifier, 0).to_bytes(), b"first")
            self.assertEqual(fused.get_resource_version(identifier, 1).to_bytes(), b"second")
        self.assertEqual(["oss://bucket-a/file.bin", "oss://bucket-b/file.bin"],
                         [call.args[0] for call in factory.call_args_list])

    def test_standard_file_uris_read_escaped_names(self):
        self.catalog.create_database("escaped_files", False)
        for number, name in enumerate(('with space.bin', 'plus+.bin', 'percent%20.bin', 'hash#.bin', '中文.bin')):
            path = Path(self.temp_dir) / name
            data = name.encode('utf-8')
            path.write_bytes(data)
            identifier = Identifier('escaped_files', 'file_{}.bin'.format(number))
            resource = Resource.to_resource(ResourceType.FILE, identifier, None, path.as_uri(), len(data), 0)
            self.catalog.create_resource(
                identifier,
                resource.resource_type(),
                comment=resource.comment(),
                ignore_if_exists=False,
            )
            self.catalog.create_resource_version(
                identifier,
                ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time()),
                None,
            )
            self.assertEqual(data, self.catalog.get_resource(identifier).to_bytes())
            with LocalFileIO().new_input_stream(str(path)) as stream:
                self.assertEqual(data, stream.read())

    def test_file_io_failures_are_not_mapped_to_metadata_errors(self):
        identifier = Identifier("io_failures", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), False)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)), None)
        failure = NoSuchResourceException("DATABASE", "default", "Auxiliary database missing")
        with patch.object(self.catalog, '_file_io_for_resource', side_effect=failure):
            for action in (lambda: self.catalog.get_resource(identifier),
                           lambda: self.catalog.list_resource_details_paged(identifier.get_database_name())):
                with self.subTest(action=action), self.assertRaises(NoSuchResourceException) as raised:
                    action()
                self.assertIs(failure, raised.exception)

    def test_ignore_if_exists_only_skips_explicit_resource_conflicts(self):
        identifier = Identifier("conflicts", "weights.bin")
        for resource_type in ("RESOURCE", "TABLE", None):
            with self.subTest(resource_type=resource_type), patch.object(
                    self.catalog.rest_api, 'create_resource',
                    side_effect=AlreadyExistsException(resource_type, identifier.get_full_name(), "Name conflict")), \
                    patch.object(self.catalog, 'create_resource_version') as create_version:
                if resource_type == "RESOURCE":
                    self.catalog.create_resource(
                        identifier,
                        ResourceType.FILE,
                        comment="comment",
                        ignore_if_exists=True,
                    )
                else:
                    with self.assertRaises(ResourceAlreadyExistException):
                        self.catalog.create_resource(
                            identifier,
                            ResourceType.FILE,
                            comment="comment",
                            ignore_if_exists=True,
                        )
                create_version.assert_not_called()

    def test_table_and_resource_names_conflict_in_both_creation_orders(self):
        schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int32())]))
        for table_first in (True, False):
            database = 'namespace_' + str(table_first).lower()
            identifier = Identifier(database, 'shared')
            self.catalog.create_database(database, False)
            if table_first:
                self.catalog.create_table(identifier, schema, False)
                with self.assertRaises(ResourceAlreadyExistException):
                    self.catalog.create_resource(
                        identifier,
                        ResourceType.FILE,
                        comment="comment",
                        ignore_if_exists=True,
                    )
                self.assertNotIn('shared', self.catalog.list_resources(database))
            else:
                self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
                with self.assertRaises(TableAlreadyExistException):
                    self.catalog.create_table(identifier, schema, False)
                self.assertEqual([], self.catalog.list_resource_versions(identifier))
                with self.assertRaises(ResourceFileNotAvailableException):
                    self.catalog.get_resource(identifier)

    def test_invalid_numbers_are_rejected_before_version_registration(self):
        identifier = Identifier('numbers', 'weights.bin')
        for field in ('size', 'last_modified_time'):
            for value in (True, False, 1.5, '1', 2**63, -2):
                values = dict(uri='/weights.bin', size=1, last_modified_time=1)
                values[field] = value
                with self.subTest(field=field, value=value), patch.object(
                        self.catalog.rest_api, 'create_resource_version') as register:
                    with self.assertRaises(ValueError):
                        self.catalog.create_resource_version(identifier, ResourceFileSpec(**values))
                    register.assert_not_called()
        for value in (-1, 0, 2**63 - 1):
            ResourceFileSpec('/weights.bin', value, value)

    def test_invalid_versions_and_empty_databases_do_not_send_requests(self):
        identifier = Identifier("numbers", "weights.bin")
        for version in (True, False, 0.5, 2**31, -1):
            with self.subTest(version=version), patch.object(self.catalog.rest_api.client, 'get') as get:
                with self.assertRaises(ValueError):
                    self.catalog.get_resource_version(identifier, version)
                with self.assertRaises(ValueError):
                    ResourceVersion(identifier, version, None, _mock_resource(identifier))
                get.assert_not_called()
        with self.assertRaises(TypeError):
            CreateResourceVersionRequest("/weights.bin", 1, 0, version=0)
        for database in (None, "", " "):
            with self.subTest(database=database), patch.object(
                    self.catalog.rest_api.client, 'get_with_params') as get:
                with self.assertRaises(ValueError):
                    self.catalog.list_resources(database)
                get.assert_not_called()
        identifier = Identifier.from_string(".weights.bin")
        with patch.object(self.catalog.rest_api.client, 'post') as post:
            with self.assertRaises(ValueError):
                self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
            post.assert_not_called()

    def test_resource_pvfs_bypass_keeps_token_and_cache(self):
        identifier = Identifier("fuse_tokens", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), False)
        resource = _mock_resource(identifier)
        self.catalog.create_resource(
            identifier,
            resource.resource_type(),
            comment=resource.comment(),
            ignore_if_exists=False,
        )
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(resource.uri(), resource.size(), resource.last_modified_time()),
            None,
        )
        fused = self._fused_catalog(Path(self.temp_dir) / "mount",
                                    data_token_enabled=True, local_cache_enabled=True)

        file_io = fused.get_resource(identifier)._file_io
        self.assertIsInstance(file_io, RESTTokenFileIO)
        self.assertEqual(file_io.identifier, identifier)
        self.assertEqual(file_io.path, resource.uri())
        table_io = fused.file_io_for_data("oss://bucket/table", Identifier("fuse_tokens", "table"))
        self.assertIsInstance(table_io, CachingFileIO)
        self.assertIsInstance(table_io._delegate, FuseLocalFileIO)

        non_token_fused = self._fused_catalog(Path(self.temp_dir) / "mount",
                                              data_token_enabled=False, local_cache_enabled=True)
        cached_resource_io = non_token_fused.get_resource(identifier)._file_io
        self.assertIsInstance(cached_resource_io, CachingFileIO)

    def test_logical_creation_failure_does_not_report_confirmed_creation(self):
        identifier = Identifier.create('failed_creation_db', 'weights.bin')
        failure = BadRequestException('DLF rejected logical creation')
        with patch.object(self.catalog.rest_api, 'create_resource', side_effect=failure), \
                patch.object(self.catalog.rest_api, 'create_resource_version') as register:
            with self.assertRaises(ValueError) as error:
                self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
            self.assertIs(failure, error.exception.__cause__)
            register.assert_not_called()

    def test_logical_creation_and_first_version_registration_are_independent(self):
        identifier = Identifier('partial_db', 'weights.bin')
        self.catalog.create_database('partial_db', False)
        file = _mock_resource(identifier)
        failure = BadRequestException('DLF rejected first version')
        with patch.object(self.catalog.rest_api, 'create_resource_version', side_effect=failure) as register:
            self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment())
            register.assert_not_called()
            self.assertIn(identifier.get_object_name(), self.catalog.list_resources('partial_db'))
            self.assertEqual([], self.catalog.list_resource_versions(identifier))
            with self.assertRaises(ResourceFileNotAvailableException):
                self.catalog.get_resource(identifier)
            with self.assertRaises(ValueError) as error:
                self.catalog.create_resource_version(identifier, _file_spec(file), 'release-a')
            self.assertIs(failure, error.exception.__cause__)
            self.catalog.create_resource(identifier, file.resource_type(), ignore_if_exists=True)
            with self.assertRaises(ResourceAlreadyExistException):
                self.catalog.create_resource(identifier, file.resource_type())
            register.assert_called_once()
            self.assertEqual([], self.catalog.list_resource_versions(identifier))
        self.catalog.create_resource_version(identifier, _file_spec(file), 'release-a')
        self.assertEqual(1, len(self.catalog.list_resource_versions(identifier)))
        self.assertEqual(file.size(), self.catalog.get_resource(identifier).size())

    def test_each_creation_method_sends_one_request(self):
        identifier = Identifier('separate_requests_db', 'weights.bin')
        self.catalog.create_database(identifier.get_database_name(), False)
        file = _mock_resource(identifier)
        with patch.object(self.catalog.rest_api.client, 'post_without_retry',
                          wraps=self.catalog.rest_api.client.post_without_retry) as post:
            self.catalog.create_resource(identifier, file.resource_type(), file.comment())
            self.assertEqual(1, post.call_count)
            logical = post.call_args
            self.assertTrue(logical.args[0].endswith('/databases/separate_requests_db/resources'))
            self.assertEqual({'name', 'comment', 'resourceType'}, set(logical.args[1].to_dict()))
            self.catalog.create_resource_version(identifier, _file_spec(file), 'release-a')
            self.assertEqual(2, post.call_count)
            version = post.call_args
            self.assertTrue(version.args[0].endswith('/resources/weights.bin/versions'))
            self.assertEqual({'alias': 'release-a', 'uri': file.uri(), 'size': file.size(),
                              'lastModifiedTime': file.last_modified_time()}, version.args[1].to_dict())
        self.assertEqual(1, len(self.catalog.list_resource_versions(identifier)))

    def test_create_resource_bad_request_mapping(self):
        identifier = Identifier.create("demo", "weights.bin")
        self.catalog.rest_api.create_resource = Mock(side_effect=BadRequestException("DLF rejected resource"))
        with self.assertRaises(ValueError) as context:
            self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=False)
        self.assertIsInstance(context.exception.__cause__, BadRequestException)

    def test_legacy_version_updates(self):
        identifier = Identifier.create("legacy_versions", "lib.jar")
        self.catalog.create_database(identifier.get_database_name(), True)
        first_path = Path(self.temp_dir) / "a.jar"
        first_path.write_bytes(b"first jar")
        file = Resource.to_resource(
            ResourceType.FILE, identifier, "old", first_path.as_uri(), first_path.stat().st_size,
            first_path.stat().st_mtime_ns // 1000000)
        self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(file.uri(), file.size(), file.last_modified_time()),
            None,
        )
        a = self.catalog.list_resource_versions(identifier)[0]
        self.assertIsNone(a.alias())
        self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment(), ignore_if_exists=True)
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 1)
        next_path = Path(self.temp_dir) / "b.jar"
        next_path.write_bytes(b"latest jar")
        uploaded = Resource.to_resource(
            ResourceType.FILE, identifier, None, next_path.as_uri(), next_path.stat().st_size,
            next_path.stat().st_mtime_ns // 1000000)
        self.catalog.create_resource_version(identifier, _file_spec(uploaded), "new")
        b = self.catalog.get_resource_version_by_alias(identifier, "new")
        relocated_path = Path(self.temp_dir) / "c.jar"
        next_path.rename(relocated_path)
        self.catalog.alter_resource(identifier, [ResourceChange.update_uri(relocated_path.as_uri())])
        relocated = self.catalog.get_resource_version(identifier, b.version())
        self.assertEqual(relocated.uri(), relocated_path.as_uri())
        self.assertEqual(relocated.version(), b.version())
        self.assertEqual(relocated.alias(), "new")
        self.assertEqual(relocated.to_bytes(), b"latest jar")
        self.assertEqual(relocated.size(), b.size())
        self.assertEqual(relocated.size(), relocated_path.stat().st_size)
        self.assertEqual(relocated.last_modified_time(), b.last_modified_time())
        self.assertEqual(relocated.last_modified_time(), relocated_path.stat().st_mtime_ns // 1000000)
        self.assertEqual(self.catalog.get_resource(identifier).to_bytes(), b"latest jar")
        self.assertEqual(self.catalog.get_resource_version(identifier, a.version()).uri(), first_path.as_uri())
        self.assertEqual(self.catalog.get_resource_version(identifier, a.version()).to_bytes(), b"first jar")
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 2)
        self.catalog.alter_resource(identifier, [ResourceChange.update_comment("new comment")])
        self.assertEqual(self.catalog.get_resource_version(identifier, a.version()).comment(), "new comment")
        self.assertEqual(self.catalog.get_resource_version(identifier, b.version()).comment(), "new comment")

    def test_version_errors(self):
        identifier = Identifier.create("error_versions", "weights.bin")
        self.catalog.create_database(identifier.get_database_name(), True)
        file = _mock_resource(identifier)
        self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(file.uri(), file.size(), file.last_modified_time()),
            'a',
        )
        with self.assertRaises(ResourceAlreadyExistException):
            self.catalog.create_resource(
                identifier,
                file.resource_type(),
                comment=file.comment(),
                ignore_if_exists=False,
            )
        uploaded = Resource.to_resource(ResourceType.FILE, identifier, None, "/b", 11, 1)
        self.catalog.create_resource_version(identifier, _file_spec(uploaded), "Release_1.2-beta")
        version = self.catalog.get_resource_version_by_alias(identifier, "Release_1.2-beta")
        self.assertEqual(version.uri(), "/b")
        with self.assertRaises(ResourceVersionAlreadyExistException):
            self.catalog.create_resource_version(identifier, _file_spec(file), "Release_1.2-beta")
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 2)
        self.assertEqual(self.catalog.get_resource_version_by_alias(identifier, "Release_1.2-beta").uri(), "/b")
        with self.assertRaises(ValueError):
            ResourceVersion(identifier, 0, "missing-file", None)
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version_by_alias(identifier, "missing-file")
        self.assertEqual(len(self.catalog.list_resource_versions(identifier)), 2)
        with self.assertRaises(ValueError):
            CreateResourceVersionRequest(uri="", size=0, last_modified_time=0, alias="invalid")
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version(identifier, 999)
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.get_resource_version_by_alias(identifier, "missing")
        with self.assertRaises(ResourceVersionNotExistException):
            self.catalog.delete_resource_version(identifier, 999)
        with self.assertRaises(ResourceNotExistException):
            self.catalog.get_resource_version("error_versions.missing.bin", version.version())
        with self.assertRaises(ValueError):
            ResourceVersion(identifier, -1, "a", file)
        with self.assertRaises(ValueError):
            self.catalog.get_resource_version(identifier, -1)
        with self.assertRaises(ValueError):
            ResourceVersion(Identifier.create("error_versions", "other.bin"), 0, "a", file)
        with self.assertRaises(ValueError):
            ResourceFileSpec("", 0, 0)
        self.server.no_permission_databases.append(identifier.get_database_name())
        with self.assertRaises(DatabaseNoPermissionException):
            self.catalog.list_resource_versions(identifier)

    def test_version_pagination(self):
        identifier = Identifier.create("paged_versions", "script.py")
        self.catalog.create_database(identifier.get_database_name(), True)
        file = _mock_resource(identifier)
        self.catalog.create_resource(identifier, file.resource_type(), comment=file.comment(), ignore_if_exists=False)
        self.catalog.create_resource_version(
            identifier,
            ResourceFileSpec(file.uri(), file.size(), file.last_modified_time()),
            'a',
        )
        for i in range(5):
            self.catalog.create_resource_version(identifier, _file_spec(file), f"v{i}")
        versions = self.catalog.list_resource_versions(identifier)
        self.assertEqual(len(versions), 6)
        first_page = self.catalog.list_resource_versions_paged(identifier, 1)
        self.assertEqual(first_page.elements[0].version(), 0)
        self.assertEqual(first_page.next_page_token, "0")
        self.assertEqual(self.catalog.list_resource_versions_paged(identifier, 1, "0").elements[0].version(), 1)
        numbers, token = [], None
        while True:
            page = self.catalog.list_resource_versions_paged(identifier, 2, token)
            numbers.extend(v.version() for v in page.elements)
            token = page.next_page_token
            if token is None:
                break
        self.assertEqual(numbers, [v.version() for v in versions])

    def test_resource_details_follow_versions(self):
        identifier = Identifier.create("details_versions", "weights.bin")
        database = identifier.get_database_name()
        self.catalog.create_database(database, True)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment=None, ignore_if_exists=False)
        self.catalog.create_resource_version(identifier, ResourceFileSpec("/a", 5, 10), "a")
        a = self.catalog.get_resource_version_by_alias(identifier, "a")
        uploaded = Resource.to_resource(ResourceType.FILE, identifier, None, "/b", 11, 20)
        self.catalog.create_resource_version(identifier, _file_spec(uploaded), "b")
        b = self.catalog.get_resource_version_by_alias(identifier, "b")

        def assert_details(uri, size, modified):
            details = self.catalog.list_resource_details_paged(database).elements
            self.assertEqual(len(details), 1)
            self.assertEqual((details[0].uri(), details[0].size(), details[0].last_modified_time()),
                             (uri, size, modified))

        assert_details("/b", 11, 20)
        self.catalog.update_resource_version(identifier, b.version(), ResourceFileSpec("/b", 13, 30))
        assert_details("/b", 13, 30)
        self.catalog.delete_resource_version(identifier, b.version())
        assert_details("/a", 5, 10)
        self.catalog.delete_resource_version(identifier, a.version())
        self.assertEqual(self.catalog.list_resource_details_paged(database).elements, [])
        self.assertIn(identifier.get_object_name(), self.catalog.list_resources(database))

    def test_version_listing_stops_at_empty_token(self):
        api = self.catalog.rest_api
        identifier = Identifier.create("versions_db", "weights.bin")
        item = object()
        with patch.object(api.client, 'get_with_params', side_effect=[
                ListResourceVersionsResponse([item], ''),
                AssertionError('First page requested again')]) as page:
            self.assertEqual(api.list_resource_versions(identifier), [item])
            page.assert_called_once_with(
                api.resource_paths.resource_versions(identifier.get_database_name(), identifier.get_object_name()),
                {}, ListResourceVersionsResponse, api.rest_auth_function)

    def test_version_json_compatibility(self):
        old = JSON.from_json(
            '{"name":"weights.bin","uri":"/a","resourceType":"file"}', CreateResourceRequest)
        self.assertEqual(old.name, "weights.bin")
        body = CreateResourceRequest("weights.bin", resource_type="file")
        encoded = json.loads(JSON.to_json(body))
        self.assertEqual(set(encoded), {"name", "comment", "resourceType"})
        parsed = JSON.from_json(JSON.to_json(body), CreateResourceRequest)
        self.assertFalse(hasattr(parsed, "uri"))
        version = JSON.from_json('{"alias":"release-b","uri":"/b","size":11,"lastModifiedTime":20}',
                                 CreateResourceVersionRequest)
        self.assertEqual((version.alias, version.uri, version.size), ("release-b", "/b", 11))
        self.assertNotIn("requestId", version.to_dict())
        self.assertNotIn("version", version.to_dict())
        response = GetResourceVersionResponse(
            name="weights.bin", uri="/a", resource_type="file", size=42, version=7, alias="release-a")
        parsed = JSON.from_json(JSON.to_json(response), GetResourceVersionResponse)
        self.assertEqual((parsed.version, parsed.alias), (7, "release-a"))
        unnamed = JSON.from_json('{"uri":"/a","size":5,"lastModifiedTime":10}', CreateResourceVersionRequest)
        self.assertIsNone(unnamed.alias)
        parsed = GetResourceVersionResponse.from_dict({"name": "weights.bin", "version": 7, "uri": "/a",
                                                       "size": -1, "lastModifiedTime": -1, "resourceType": "file"})
        self.assertIsNone(parsed.alias)
        alias = JSON.from_json(
            JSON.to_json(SetResourceVersionAliasRequest("release-a")), SetResourceVersionAliasRequest)
        self.assertEqual(alias.alias, "release-a")
        paths = ResourcePaths("demo")
        self.assertTrue(paths.resource_version_by_alias("db", "weights.bin", "release-a").endswith(
            "/resources/weights.bin/aliases/release-a"))
        self.assertTrue(paths.resource_version_alias("db", "weights.bin", 7).endswith(
            "/resources/weights.bin/versions/7/aliases"))
        legacy = JSON.from_json(JSON.to_json(response), GetResourceResponse)
        self.assertEqual(legacy.uri, "/a")

    def test_list_resources(self):
        db1 = "db_rest_catalog_db"
        db2 = "db2_rest_catalog"
        identifier = Identifier.create(db1, "list_resource")
        identifier1 = Identifier.create(db1, "resource")
        identifier2 = Identifier.create(db2, "list_resource")
        identifier3 = Identifier.create(db2, "resource")

        self.catalog.create_database(db1, True)
        self.catalog.create_database(db2, True)
        self.catalog.create_resource(identifier, ResourceType.FILE, comment="comment", ignore_if_exists=True)
        self.catalog.create_resource_version(identifier, _file_spec(_mock_resource(identifier)), None)
        self.catalog.create_resource(identifier1, ResourceType.FILE, comment="comment", ignore_if_exists=True)
        self.catalog.create_resource_version(identifier1, _file_spec(_mock_resource(identifier1)), None)
        self.catalog.create_resource(identifier2, ResourceType.FILE, comment="comment", ignore_if_exists=True)
        self.catalog.create_resource_version(identifier2, _file_spec(_mock_resource(identifier2)), None)
        self.catalog.create_resource(identifier3, ResourceType.FILE, comment="comment", ignore_if_exists=True)
        self.catalog.create_resource_version(identifier3, _file_spec(_mock_resource(identifier3)), None)

        result = self.catalog.list_resources_paged(db1, None, None, None)
        self.assertEqual(
            set(result.elements),
            {identifier.get_object_name(), identifier1.get_object_name()},
        )

        result = self.catalog.list_resources_paged(db1, None, None, "res%")
        self.assertEqual(result.elements, [identifier1.get_object_name()])

        result = self.catalog.list_resources_paged_globally("db2_rest%", "res%", None, None)
        self.assertEqual(len(result.elements), 1)
        self.assertEqual(result.elements[0].get_full_name(), identifier3.get_full_name())

        result = self.catalog.list_resource_details_paged(db2, 4, None, "res%")
        self.assertEqual(len(result.elements), 1)
        self.assertEqual(result.elements[0].full_name(), identifier3.get_full_name())


if __name__ == "__main__":
    unittest.main()
