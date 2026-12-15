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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
import json
import nturl2path
import pickle
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

from pypaimon.api.api_response import (
    GetResourceResponse, GetResourceVersionResponse, GetTableTokenResponse,
    ListResourceDetailsResponse, ListResourcesGloballyResponse, ListResourcesResponse,
    ListResourceVersionsResponse, PagedList)
from pypaimon.api.resource_paths import ResourcePaths
from pypaimon.api.api_request import (
    CreateResourceVersionRequest, UpdateResourceVersionRequest, SetResourceVersionAliasRequest)
from pypaimon.api.rest_util import RESTUtil
from pypaimon.api.rest_exception import AlreadyExistsException, ForbiddenException
from pypaimon.catalog.catalog_exception import (
    ResourceAlreadyExistException, ResourceFileNotAvailableException, ResourceNotExistException,
    ResourceVersionAlreadyExistException, ResourceVersionNotExistException)
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.catalog.rest.rest_token import RESTToken
from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.common.options import Options
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.resource.resource import _ResourceFileIO
from pypaimon.execution.python.read.reader.format_avro_reader import FormatAvroReader
from pypaimon.execution.python.read.reader.format_pyarrow_reader import FormatPyArrowReader
from pypaimon.resource.resource import Resource, ResourceImpl
from pypaimon.resource.resource_type import ResourceType
from pypaimon.resource.resource_change import ResourceChange
from pypaimon.resource.resource_version import ResourceVersion, ResourceFileSpec
from pypaimon.schema.schema import Schema
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.format.format_table import FormatTable, Format
from pypaimon.table.format.format_table_write import FormatTableWrite


class ResourceRegressionTest(unittest.TestCase):
    def test_version_response_rejects_non_string_uri_and_alias(self):
        valid = {'name': 'weights.bin', 'resourceType': 'file', 'version': 0,
                 'uri': '/weights.bin', 'size': 0, 'lastModifiedTime': 0, 'alias': None}
        for field in ('uri', 'alias'):
            for value in (123, True, 1.5, [], {}):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    GetResourceVersionResponse.from_dict(dict(valid, **{field: value}))
        self.assertIsNone(GetResourceVersionResponse.from_dict(valid).alias)
        self.assertEqual('stable', GetResourceVersionResponse.from_dict(dict(valid, alias='stable')).alias)

    def test_windows_file_uri_resolves_local_backend_before_decoding(self):
        cases = [('file://C:/a%20b.bin', 'C:/a b.bin'),
                 ('file:///C:/a%20b.bin', 'C:\\a b.bin'),
                 ('file://localhost/C:/a%20b.bin', 'C:\\a b.bin')]
        for token_enabled in (False, True):
            for uri, expected in cases:
                with self.subTest(token_enabled=token_enabled, uri=uri):
                    options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test',
                                       'data-token.enabled': str(token_enabled).lower(),
                                       'resolving-file-io.enabled': 'true'})
                    catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
                    self.addCleanup(catalog.rest_api.client.session.close)
                    identifier = Identifier.create('demo', 'weights.bin')
                    file_io = catalog._file_io_for_resource(uri, identifier)
                    if token_enabled:
                        file_io.token = RESTToken({}, int(time.time() * 1000) + 7_200_000)
                    resource = Resource.to_resource(ResourceType.FILE, identifier, None, uri, 7, 0, file_io)
                    with patch.object(LocalFileIO, 'get_file_status', return_value=Mock(size=7)) as status:
                        self.assertEqual(7, file_io.get_file_size(expected))
                        status.assert_called_once_with(expected)
                    with patch('pypaimon.resource.resource.url2pathname', nturl2path.url2pathname), patch.object(
                            LocalFileIO, 'new_input_stream', return_value=io.BytesIO(b'weights')) as open_file:
                        self.assertEqual(b'weights', resource.to_bytes())
                        open_file.assert_called_once_with(expected)

    def test_standard_windows_uri_reads_with_content_cache_and_token(self):
        for token_enabled in (False, True):
            with self.subTest(token_enabled=token_enabled):
                options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test',
                                   'data-token.enabled': str(token_enabled).lower(),
                                   'resolving-file-io.enabled': 'true', 'local-cache.enabled': 'true',
                                   'local-cache.whitelist': 'data'})
                catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
                self.addCleanup(catalog.rest_api.client.session.close)
                identifier = Identifier.create('demo', 'weights.bin')
                uri = 'file:///C:/a%20b.bin'
                file_io = catalog._file_io_for_resource(uri, identifier)
                if token_enabled:
                    self.assertIsInstance(file_io, RESTTokenFileIO)
                    file_io.token = RESTToken({}, int(time.time() * 1000) + 7_200_000)
                resource = Resource.to_resource(ResourceType.FILE, identifier, None, uri, 7, 0, file_io)
                with patch('pypaimon.resource.resource.url2pathname', nturl2path.url2pathname), patch.object(
                        LocalFileIO, 'get_file_status', return_value=Mock(size=7)) as status, patch.object(
                        LocalFileIO, 'new_input_stream', side_effect=lambda _: io.BytesIO(b'weights')) as stream:
                    self.assertEqual(b'weights', resource.to_bytes())
                    self.assertEqual(b'weights', resource.to_bytes())
                    if token_enabled:
                        self.assertEqual(2, stream.call_count)
                        status.assert_not_called()
                    else:
                        status.assert_called_once_with('C:\\a b.bin')
                        stream.assert_called_once_with('C:\\a b.bin')

    def test_resource_uri_binding_does_not_affect_directory_and_write_dispatch(self):
        backend = Mock()
        with patch('pypaimon.filesystem.resolving_file_io.FileIO.get', return_value=backend) as get:
            file_io = _ResourceFileIO('file:///resource.bin', Options({}))
            file_io.new_input_stream('/resource.bin')
            self.assertEqual('file:///resource.bin', get.call_args.args[0])
            file_io.mkdirs('hdfs://namenode/another-directory')
            self.assertEqual('hdfs://namenode/another-directory', get.call_args.args[0])
            file_io.rename('hdfs://namenode/source', 'hdfs://namenode/destination')
            backend.rename.assert_called_once_with('hdfs://namenode/source', 'hdfs://namenode/destination')

    def test_conflict_messages_preserve_actual_object_and_optional_alias(self):
        options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        catalog.rest_api = Mock()
        identifier = Identifier.create('demo', 'weights.bin')
        for resource_type in ('TABLE', None, '', ' ', 123, True, ['TABLE']):
            conflict = AlreadyExistsException(resource_type, 'weights.bin', 'Name conflict')
            catalog.rest_api.create_resource.side_effect = conflict
            with self.subTest(resource_type=resource_type):
                with self.assertRaises(ResourceAlreadyExistException) as raised:
                    catalog.create_resource(identifier, ResourceType.FILE, ignore_if_exists=True)
                self.assertIn('Name conflict', str(raised.exception))
                self.assertNotIn(': : ', str(raised.exception))
                if isinstance(resource_type, str) and resource_type.strip():
                    self.assertIn(resource_type, str(raised.exception))
                else:
                    self.assertEqual(
                        'Cannot create Resource demo.weights.bin: Name conflict',
                        str(raised.exception))
                self.assertIs(conflict, raised.exception.__cause__)
                restored = pickle.loads(pickle.dumps(raised.exception))
                self.assertEqual(str(raised.exception), str(restored))
                self.assertEqual(identifier, restored.identifier)
        conflict = AlreadyExistsException('RESOURCE_VERSION', 'weights.bin', 'Version conflict')
        catalog.rest_api.create_resource_version.side_effect = conflict
        with self.assertRaises(ResourceVersionAlreadyExistException) as raised:
            catalog.create_resource_version(identifier, ResourceFileSpec('/file', 1, 1))
        self.assertEqual('Resource version demo.weights.bin already exists', str(raised.exception))
        self.assertIsNone(raised.exception.alias)
        self.assertIs(conflict, raised.exception.__cause__)

    def test_resource_metadata_defers_filesystem_initialization_until_read(self):
        options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        catalog.rest_api = Mock()
        identifier = Identifier.create('demo', 'weights.bin')
        response = GetResourceVersionResponse.from_dict({
            'name': 'weights.bin', 'resourceType': 'file', 'version': 0, 'alias': 'release-a',
            'uri': 'dfs://cluster/test/demo/_Resources/weights.bin', 'size': 8, 'lastModifiedTime': 1000,
        })
        catalog.rest_api.get_resource.return_value = response
        catalog.rest_api.list_resource_details_paged.return_value = PagedList([response], None)
        catalog.rest_api.get_resource_version.return_value = response
        catalog.rest_api.get_resource_version_by_alias.return_value = response
        catalog.rest_api.list_resource_versions.return_value = [response]
        catalog.rest_api.list_resource_versions_paged.return_value = PagedList([response], None)
        catalog.rest_api.update_resource_version.return_value = response
        spec = ResourceFileSpec(response.uri, response.size, response.last_modified_time)
        actions = [
            ('get', lambda: [catalog.get_resource(identifier)]),
            ('details', lambda: catalog.list_resource_details_paged('demo').elements),
            ('version', lambda: [catalog.get_resource_version(identifier, 0)]),
            ('alias', lambda: [catalog.get_resource_version_by_alias(identifier, 'release-a')]),
            ('versions', lambda: catalog.list_resource_versions(identifier)),
            ('paged versions', lambda: catalog.list_resource_versions_paged(identifier).elements),
            ('update', lambda: [catalog.update_resource_version(identifier, 0, spec)]),
        ]
        failure = ValueError('Unrecognized filesystem type in URI: dfs')
        with patch('pypaimon.common.file_io.FileIO.get', side_effect=failure) as backend:
            for name, action in actions:
                with self.subTest(operation=name):
                    backend.reset_mock()
                    resources = action()
                    self.assertEqual(1, len(resources))
                    self.assertEqual(response.uri, resources[0].uri())
                    self.assertEqual(response.size, resources[0].size())
                    backend.assert_not_called()
                    with self.assertRaises(ValueError) as raised:
                        resources[0].to_bytes()
                    self.assertIs(failure, raised.exception)
                    backend.assert_called_once()
        catalog.rest_api.update_resource_version.assert_called_once_with(identifier, 0, spec)

    def test_resource_version_conflicts_only_map_alias_writes(self):
        options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        catalog.rest_api = Mock()
        identifier = Identifier.create('demo', 'weights.bin')
        spec = ResourceFileSpec('/weights.bin', 8, 1000)
        for method, action in [
            ('create_resource_version', lambda: catalog.create_resource_version(identifier, spec, 'release-a')),
            ('set_resource_version_alias', lambda: catalog.set_resource_version_alias(identifier, 0, 'release-a')),
        ]:
            conflict = AlreadyExistsException('RESOURCE_VERSION', 'weights.bin', 'Alias conflict')
            getattr(catalog.rest_api, method).side_effect = conflict
            with self.subTest(operation=method):
                with self.assertRaises(ResourceVersionAlreadyExistException) as raised:
                    action()
                self.assertEqual('release-a', raised.exception.alias)
                self.assertIs(conflict, raised.exception.__cause__)
        for method, action in [
            ('delete_resource_version', lambda: catalog.delete_resource_version(identifier, 0)),
            ('delete_resource_version_alias', lambda: catalog.delete_resource_version_alias(identifier, 'release-a')),
        ]:
            conflict = AlreadyExistsException('RESOURCE_VERSION', 'weights.bin:0', 'Deletion conflict')
            getattr(catalog.rest_api, method).side_effect = conflict
            with self.subTest(operation=method):
                with self.assertRaises(AlreadyExistsException) as raised:
                    action()
                self.assertIs(conflict, raised.exception)

    def test_alias_types_and_update_request_metadata_fail_as_value_errors(self):
        for alias in (123, True, b'release-a', [], {}):
            with self.subTest(alias=alias), self.assertRaises(ValueError):
                RESTUtil.validate_resource_version_alias(alias)
            with self.subTest(alias=alias, request=True), self.assertRaises(ValueError):
                SetResourceVersionAliasRequest(alias)
        RESTUtil.validate_resource_version_alias(None)
        with self.assertRaisesRegex(ValueError, 'alias must not be None'):
            SetResourceVersionAliasRequest(None)
        self.assertIsNone(CreateResourceVersionRequest(uri='/file', size=0, last_modified_time=-1).alias)
        for values in [('', 0, 0), (None, 0, 0), ('/file', True, 0), ('/file', 0, 1.5),
                       ('/file', -2, 0), ('/file', 2**63, 0)]:
            with self.subTest(values=values), self.assertRaises(ValueError):
                UpdateResourceVersionRequest(*values)
        for number in (0, -1):
            request = UpdateResourceVersionRequest('/file', number, number)
            self.assertEqual((number, number), (request.size, request.last_modified_time))

    def test_resource_task_copies_reuse_backends_without_sharing_other_catalogs(self):
        identifier = Identifier.create('demo', 'weights.bin')
        options = Options({'uri': 'http://example.invalid'})
        token_io = RESTTokenFileIO(
            identifier, 'file:///weights.bin', options, resource_scope=uuid.uuid4())
        token_io.token = RESTToken({'scope': str(uuid.uuid4())}, int(time.time() * 1000) + 7_200_000)
        backend = Mock()
        backend.new_input_stream.side_effect = lambda path: io.BytesIO(b'weights')
        with patch.object(RESTTokenFileIO, 'try_to_refresh_token'), patch(
                'pypaimon.catalog.rest.rest_token_file_io.FileIO.get', return_value=backend) as factory:
            subject = ResourceVersion(
                identifier, 0, None,
                Resource.to_resource(ResourceType.FILE, identifier, None, 'file:///weights.bin', 7, -1, token_io))
            self.assertEqual(b'weights', subject.to_bytes())
            copies = [pickle.loads(pickle.dumps(subject)) for _ in range(8)]
            for copy in copies:
                self.assertEqual(b'weights', copy.to_bytes())
                self.assertEqual(b'weights', copy.to_bytes())
            factory.assert_called_once()
            other = RESTTokenFileIO(identifier, token_io.path, options, resource_scope=uuid.uuid4())
            other.token = token_io.token
            other.file_io()
            self.assertEqual(2, factory.call_count)

    def test_ordinary_and_paged_details_validate_current_file_metadata(self):
        valid = {'name': 'weights.bin', 'resourceType': 'file', 'uri': 'file:///weights.bin',
                 'size': 0, 'lastModifiedTime': 0}
        for field in ('size', 'lastModifiedTime'):
            missing = dict(valid)
            del missing[field]
            for data in [missing] + [dict(valid, **{field: value})
                                     for value in (None, 1.5, True, '2', 2**63, -2)]:
                with self.subTest(field=field, data=data), self.assertRaises(ValueError):
                    GetResourceResponse.from_dict(data)
                with self.subTest(field=field, paged=True), self.assertRaises(ValueError):
                    ListResourceDetailsResponse.from_dict({'resources': [data]})
        for number in (0, -1):
            data = dict(valid, size=number, lastModifiedTime=number)
            for response in (GetResourceResponse.from_dict(data),
                             ListResourceDetailsResponse.from_dict({'resources': [data]}).resources[0]):
                self.assertEqual((number, number), (response.size, response.last_modified_time))

    def test_table_overwrite_keeps_literal_percent_partition_distinct_on_local_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = pa.table({'value': [1, 2], 'p': ['a b', 'a%20b']})
            schema = TableSchema.from_schema(0, Schema.from_pyarrow_schema(rows.schema, partition_keys=['p']))
            # A raw local path preserves the literal '%' in partition values. File URIs
            # are percent-decoded by LocalFileIO and are covered separately below.
            table = FormatTable(LocalFileIO(), Identifier.create('demo', 'table'), schema,
                                str(root), Format.JSON)
            FormatTableWrite(table).write_arrow(rows)
            FormatTableWrite(table, overwrite=True, static_partitions={'p': 'a%20b'}).write_arrow(
                pa.table({'value': [3], 'p': ['a%20b']}))
            contents = {}
            for part in root.iterdir():
                contents[part.name] = [
                    json.loads(line)['value']
                    for file in part.glob('*.json')
                    for line in file.read_text().splitlines()
                ]
            self.assertEqual({'p=a b': [1], 'p=a%20b': [3]}, contents)

    def test_resource_decodes_standard_file_uri_without_changing_table_paths(self):
        identifier = Identifier.create('demo', 'weights.bin')
        with tempfile.TemporaryDirectory() as directory:
            for name in ('a b', 'a%20b', 'a#b', '中文.bin'):
                path = Path(directory) / name
                path.write_bytes(name.encode())
                resource = Resource.to_resource(ResourceType.FILE, identifier, None, path.as_uri(), 0, 0, LocalFileIO())
                self.assertEqual(name.encode(), resource.to_bytes())

    def test_resource_file_uri_rejects_remote_authorities_before_opening_local_file(self):
        identifier = Identifier.create('demo', 'weights.bin')
        backend = Mock(wraps=LocalFileIO())
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'weights.bin'
            path.write_bytes(b'local file')
            for authority in ('archive.example', 'localhost:80', 'user@localhost', 'drive:', '1:', '中:'):
                resource = Resource.to_resource(
                    ResourceType.FILE, identifier, None, f'file://{authority}{path}', 10, 0, backend)
                with self.subTest(authority=authority), self.assertRaisesRegex(ValueError, 'authority'):
                    resource.to_bytes()
            backend.new_input_stream.assert_not_called()
            for authority in ('', 'localhost', 'LOCALHOST'):
                resource = Resource.to_resource(
                    ResourceType.FILE, identifier, None, f'file://{authority}{path}', 10, 0, backend)
                with self.subTest(authority=authority):
                    self.assertEqual(b'local file', resource.to_bytes())

    def test_resource_file_uri_keeps_windows_drive_and_decodes_path(self):
        identifier = Identifier.create('demo', 'weights.bin')
        for authority in ('C:', 'z:'):
            backend = Mock()
            resource = Resource.to_resource(
                ResourceType.FILE, identifier, None, f'file://{authority}/a%20b.bin', 0, 0, backend)
            resource.new_input_stream()
            backend.new_input_stream.assert_called_once_with(f'{authority}/a b.bin')

    def test_resource_paths_encode_database_as_one_segment(self):
        paths = ResourcePaths('test')
        for database, encoded in [('demo/archive', 'demo%2Farchive'), ('demo%2Farchive', 'demo%252Farchive')]:
            with self.subTest(database=database):
                base = '/v1/test/databases/' + encoded
                self.assertEqual(base + '/resources', paths.resources(database))
                self.assertEqual(base + '/resource-details', paths.resource_details(database))
                self.assertEqual(base + '/resources/weights.bin/versions/0',
                                 paths.resource_version(database, 'weights.bin', 0))

    def test_resource_equality_and_hash_distinguish_resource_types(self):
        identifier = Identifier.create('demo', 'weights.bin')
        resources = [Resource.to_resource(resource_type, identifier, None, '/weights.bin', 10, 0)
                     for resource_type in (ResourceType.FILE, ResourceType.ARCHIVE)]
        for resource in resources:
            equal = Resource.to_resource(resource.resource_type(), identifier, None, '/weights.bin', 10, 0)
            self.assertEqual(resource, equal)
            self.assertEqual(hash(resource), hash(equal))
        self.assertNotEqual(resources[0], resources[1])
        self.assertNotEqual(resources[1], resources[0])
        self.assertEqual(2, len(set(resources)))
        self.assertEqual(2, len(dict.fromkeys(resources)))

    def test_resource_type_and_metadata_survive_pickle(self):
        for resource_type in ResourceType:
            name = {ResourceType.JAR: 'library.jar', ResourceType.PY: 'library.py'}.get(
                resource_type, 'weights.bin')
            identifier = Identifier.create('demo', name)
            resource = Resource.to_resource(resource_type, identifier, 'weights', '/file', 10, 20)
            same = ResourceImpl(resource_type, identifier, 'weights', '/file', 10, 20)
            with self.subTest(resource_type=resource_type):
                self.assertEqual(resource_type, resource.resource_type())
                self.assertEqual(identifier.get_full_name(), resource.full_name())
                self.assertEqual(name, resource.name())
                self.assertEqual('weights', resource.comment())
                self.assertEqual(('/file', 10, 20),
                                 (resource.uri(), resource.size(), resource.last_modified_time()))
                self.assertEqual(resource, same)
                self.assertEqual(hash(resource), hash(same))
                self.assertEqual(resource, pickle.loads(pickle.dumps(resource)))

    def test_resource_construction_rejects_missing_type_or_identifier(self):
        identifier = Identifier.create('demo', 'weights.bin')
        for create in (Resource.to_resource, ResourceImpl):
            for resource_type in (None, 'file', 1):
                with self.subTest(create=create.__name__, resource_type=resource_type), \
                        self.assertRaisesRegex(ValueError, 'Unknown resource type'):
                    create(resource_type, identifier, None, '/file', 1, 1)
            with self.subTest(create=create.__name__, identifier=None), \
                    self.assertRaisesRegex(ValueError, 'Resource identifier must not be None'):
                create(ResourceType.FILE, None, None, '/file', 1, 1)

    def test_typed_resource_construction_rejects_wrong_suffixes(self):
        for resource_type in (ResourceType.JAR, ResourceType.PY):
            for name in ('library', 'library.bin', 'library.' + resource_type.name):
                identifier = Identifier.create('demo', name)
                for create in (Resource.to_resource, ResourceImpl):
                    with self.subTest(create=create.__name__, resource_type=resource_type, name=name), \
                            self.assertRaisesRegex(ValueError, 'resource name must end with'):
                        create(resource_type, identifier, None, '/file', 1, 1)

    def test_table_readers_keep_local_backend_reading(self):
        with tempfile.TemporaryDirectory() as directory:
            parquet = Path(directory) / 'data.parquet'
            pq.write_table(pa.table({'value': [7]}), parquet)
            avro = Path(directory) / 'data.avro'
            with avro.open('wb') as stream:
                schema = {'type': 'record', 'name': 'row', 'fields': [{'name': 'value', 'type': 'int'}]}
                fastavro.writer(stream, schema, [{'value': 7}])
            file_io = LocalFileIO()
            reader = FormatPyArrowReader(file_io, 'parquet', str(parquet), [], None)
            self.assertEqual([{'value': 7}], reader.dataset.to_table().to_pylist())
            fields = Schema.from_pyarrow_schema(pa.schema([('value', pa.int32())])).fields
            reader = FormatAvroReader(file_io, str(avro), ['value'], fields, None)
            self.assertEqual([{'value': 7}], list(reader._avro_reader))
            reader._file.close()

    def test_response_rejects_invalid_required_fields_but_keeps_zero_and_unknown(self):
        valid = {'name': 'weights.bin', 'resourceType': 'file', 'version': 0,
                 'alias': None, 'uri': 'file:///weights.bin', 'size': -1, 'lastModifiedTime': -1}
        self.assertEqual(0, GetResourceVersionResponse.from_dict(valid).version)
        for field in ('version', 'uri', 'size', 'lastModifiedTime', 'name', 'resourceType'):
            with self.subTest(field=field, missing=True):
                data = dict(valid)
                del data[field]
                with self.assertRaises((ValueError, TypeError)):
                    GetResourceVersionResponse.from_dict(data)
            with self.subTest(field=field, value=None), self.assertRaises((ValueError, TypeError)):
                GetResourceVersionResponse.from_dict(dict(valid, **{field: None}))
        for field in ('size', 'lastModifiedTime'):
            for value in (1.5, True, '2', 2**63, -2):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    GetResourceVersionResponse.from_dict(dict(valid, **{field: value}))
        for value in (2.7, True, '3', -1, 2**31):
            with self.subTest(version=value), self.assertRaises(ValueError):
                GetResourceVersionResponse.from_dict(dict(valid, version=value))

    def test_invalid_uri_is_rejected_before_registering_version(self):
        options = Options({'uri': 'http://localhost:1', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        identifier = Identifier.create('demo', 'weights.bin')
        catalog.rest_api.client = Mock()
        with self.assertRaisesRegex(TypeError, 'file_spec must be a ResourceFileSpec'):
            catalog.create_resource_version(identifier, None)
        for spec in (None, object()):
            with self.subTest(spec=spec), self.assertRaisesRegex(TypeError, 'spec must be a ResourceFileSpec'):
                catalog.update_resource_version(identifier, 0, spec)
        for uri in (b'/uploaded', '', '  ', None):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                catalog.create_resource_version(identifier, ResourceFileSpec(uri, 0, 0))
        self.assertEqual([], catalog.rest_api.client.mock_calls)

    def test_invalid_resource_paths_do_not_normalize_to_another_object(self):
        paths = ResourcePaths('test')
        for name in ('folder/../weights.bin', '../weights.bin', 'a/b', '.', ''):
            with self.subTest(name=name), self.assertRaises(ValueError):
                paths.resource('demo', name)

    def test_metadata_json_excludes_reading_state(self):
        identifier = Identifier.create('demo', 'weights.bin')
        resource = Resource.to_resource(ResourceType.FILE, identifier, 'weights', 'file:///weights.bin', -1, -1, Mock())
        version = ResourceVersion(identifier, 0, None, resource)
        data = json.loads(JSON.to_json(version))
        self.assertEqual({'name': 'weights.bin', 'comment': 'weights', 'uri': 'file:///weights.bin',
                          'resourceType': 'file', 'version': 0, 'alias': None,
                          'size': -1, 'lastModifiedTime': -1}, data)

    def test_resource_exception_pickle_preserves_constructor_arguments(self):
        identifier = Identifier.create('demo', 'weights.bin')
        for error in (ResourceNotExistException(identifier), ResourceAlreadyExistException(identifier),
                      ResourceFileNotAvailableException(identifier), ResourceVersionNotExistException(identifier, 0),
                      ResourceAlreadyExistException(identifier, 'Cannot create Resource: TABLE: Name conflict'),
                      ResourceVersionAlreadyExistException(identifier, None),
                      ResourceVersionAlreadyExistException(identifier, 'release-a')):
            with self.subTest(error=type(error)):
                restored = pickle.loads(pickle.dumps(error))
                self.assertEqual(type(error), type(restored))
                self.assertEqual(str(error), str(restored))
                self.assertEqual(vars(error), vars(restored))

    def test_old_uri_change_rejects_blank_input(self):
        for uri in ('', ' ', None, b'/uploaded'):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                ResourceChange.update_uri(uri)

    def test_token_authorized_resource_reads_bypass_content_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / 'shared.bin'
            target.write_bytes(b'secret-weights')
            uri = target.as_uri()
            options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test',
                               'data-token.enabled': 'true', 'local-cache.enabled': 'true',
                               'local-cache.whitelist': 'meta,global-index,data'})
            catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
            self.addCleanup(catalog.rest_api.client.session.close)
            allowed_id = Identifier.create('demo', 'allowed.bin')
            denied_id = Identifier.create('demo', 'denied.bin')
            allowed_io = catalog._file_io_for_resource(uri, allowed_id)
            denied_io = catalog._file_io_for_resource(uri, denied_id)
            self.assertIsInstance(allowed_io, RESTTokenFileIO)
            self.assertIsInstance(denied_io, RESTTokenFileIO)
            allowed_io.token = RESTToken({}, int(time.time() * 1000) + 7_200_000)
            denied_api = Mock()
            denied_api.rest_auth_function.auth_provider = Mock()
            denied_api.load_resource_token.side_effect = ForbiddenException('Forbidden')
            denied_io.api_instance = denied_api
            allowed = Resource.to_resource(ResourceType.FILE, allowed_id, None, uri, 14, 0, allowed_io)
            denied = Resource.to_resource(ResourceType.FILE, denied_id, None, uri, 14, 0, denied_io)
            self.assertEqual(b'secret-weights', allowed.to_bytes())
            with self.assertRaises(ForbiddenException):
                denied.to_bytes()
            denied_api.load_resource_token.assert_called_once_with(denied_id)

    def test_dot_segment_database_names_are_rejected(self):
        paths = ResourcePaths('test')
        for db in ('.', '..', '', ' '):
            with self.subTest(db=db):
                with self.assertRaises(ValueError):
                    paths.resources(db)
                with self.assertRaises(ValueError):
                    paths.resource_details(db)
                with self.assertRaises(ValueError):
                    paths.resource(db, 'weights.bin')
                with self.assertRaises(ValueError):
                    paths.resource_token(db, 'weights.bin')

    def test_version_selector_mismatch_and_malformed_list_responses_raise_value_error(self):
        options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        catalog.rest_api = Mock()
        identifier = Identifier.create('demo', 'weights.bin')
        response = GetResourceVersionResponse.from_dict({
            'name': 'weights.bin', 'resourceType': 'file', 'version': 2, 'alias': 'other',
            'uri': 'file:///weights.bin', 'size': 1, 'lastModifiedTime': 1,
        })
        catalog.rest_api.get_resource_version.return_value = response
        catalog.rest_api.update_resource_version.return_value = response
        catalog.rest_api.get_resource_version_by_alias.return_value = response
        with self.assertRaises(ValueError):
            catalog.get_resource_version(identifier, 0)
        with self.assertRaises(ValueError):
            catalog.update_resource_version(identifier, 0, ResourceFileSpec('/new', 1, 1))
        with self.assertRaises(ValueError):
            catalog.get_resource_version_by_alias(identifier, 'stable')
        for bad_alias in ('../bad', '..', '.', ''):
            with self.subTest(bad_alias=bad_alias), self.assertRaises(ValueError):
                GetResourceVersionResponse.from_dict({
                    'name': 'weights.bin', 'resourceType': 'file', 'version': 0, 'alias': bad_alias,
                    'uri': 'file:///weights.bin', 'size': 1, 'lastModifiedTime': 1,
                })
        for bad_type in (123, False, [], {}):
            with self.subTest(bad_type=bad_type), self.assertRaises(ValueError):
                ResourceType.from_value(bad_type)
        with self.assertRaises(ValueError):
            ListResourcesResponse.from_dict({'resources': 'ab'})
        with self.assertRaises(ValueError):
            ListResourcesGloballyResponse.from_dict({'resources': [{}]})
        for bad_global_str in ('db.', '.obj', 'nodot', '', '`unclosed.db', '` `.`weights.bin`'):
            with self.subTest(bad_global_str=bad_global_str), self.assertRaises(ValueError):
                ListResourcesGloballyResponse.from_dict({'resources': [bad_global_str]})
        quoted = ListResourcesGloballyResponse.from_dict({'resources': ['`my.db`.`weights.bin`']})
        self.assertEqual([Identifier.create('my.db', 'weights.bin')], quoted.data())
        catalog.rest_api.get_resource.return_value = GetResourceResponse.from_dict({
            'name': 'other.bin', 'resourceType': 'file', 'uri': 'file:///other.bin',
            'size': 1, 'lastModifiedTime': 1,
        })
        with self.assertRaises(ValueError):
            catalog.get_resource(identifier)
        catalog.rest_api.get_resource.return_value = GetResourceResponse.from_dict({
            'name': 'WEIGHTS.BIN', 'resourceType': 'file', 'uri': 'file:///weights.bin',
            'size': 1, 'lastModifiedTime': 1,
        })
        with self.assertRaises(ValueError):
            catalog.get_resource(identifier)
        for opt_key in ('case-sensitive', 'allow-upper-case'):
            with self.subTest(opt_key=opt_key):
                insensitive_opts = Options({
                    'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test',
                    opt_key: 'false',
                })
                insensitive = RESTCatalog(
                    CatalogContext.create_from_options(insensitive_opts), config_required=False)
                self.addCleanup(insensitive.rest_api.client.session.close)
                insensitive.rest_api = catalog.rest_api
                self.assertEqual('file:///weights.bin', insensitive.get_resource(identifier).uri())
        override_opts = Options({
            'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test',
            'case-sensitive': 'true', 'allow-upper-case': 'false',
        })
        override_catalog = RESTCatalog(
            CatalogContext.create_from_options(override_opts), config_required=False)
        self.addCleanup(override_catalog.rest_api.client.session.close)
        override_catalog.rest_api = catalog.rest_api
        with self.assertRaises(ValueError):
            override_catalog.get_resource(identifier)
        with self.assertRaises(ValueError):
            ListResourceDetailsResponse.from_dict({'resources': 'bad'})
        for bad_versions in (False, '', [None]):
            with self.subTest(bad_versions=bad_versions), self.assertRaises(ValueError):
                ListResourceVersionsResponse.from_dict({'versions': bad_versions})

    def test_invalid_resource_names_are_rejected_across_all_responses(self):
        for bad_name in ('123', 'bad/name.jar', 'x$partitions.jar', '\u212a.jar', '\u017fample.jar'):
            resource_dict = {
                'name': bad_name, 'resourceType': 'file', 'uri': 'file:///x',
                'size': 1, 'lastModifiedTime': 1,
            }
            version_dict = {
                'name': bad_name, 'resourceType': 'file', 'version': 0, 'alias': 'stable',
                'uri': 'file:///x', 'size': 1, 'lastModifiedTime': 1,
            }
            with self.subTest(bad_name=bad_name):
                with self.assertRaises(ValueError):
                    GetResourceResponse.from_dict(resource_dict)
                with self.assertRaises(ValueError):
                    GetResourceVersionResponse.from_dict(version_dict)
                with self.assertRaises(ValueError):
                    ListResourceDetailsResponse.from_dict({'resources': [resource_dict]})
                with self.assertRaises(ValueError):
                    ListResourcesResponse.from_dict({'resources': [bad_name]})
                with self.assertRaises(ValueError):
                    ListResourcesGloballyResponse.from_dict(
                        {'resources': [{'database': 'db', 'object': bad_name}]})
                with self.assertRaises(ValueError):
                    ListResourcesGloballyResponse.from_dict({'resources': [f'db.{bad_name}']})

    def test_case_insensitive_typed_resource_lookup_uses_canonical_name_and_token_path(self):
        with tempfile.TemporaryDirectory() as directory:
            for resource_type_str, canonical_name, requested_name in (
                ('jar', 'sample.jar', 'SAMPLE.JAR'),
                ('py', 'script.py', 'SCRIPT.PY'),
            ):
                target = Path(directory) / canonical_name
                content = f'bytes-{canonical_name}'.encode('utf-8')
                target.write_bytes(content)
                uri = target.as_uri()
                requested = Identifier.create('db', requested_name)
                canonical = Identifier.create('db', canonical_name)
                ordinary = GetResourceResponse.from_dict({
                    'name': canonical_name, 'resourceType': resource_type_str,
                    'uri': uri, 'size': len(content), 'lastModifiedTime': 1,
                })
                versioned = GetResourceVersionResponse.from_dict({
                    'name': canonical_name, 'resourceType': resource_type_str, 'version': 0,
                    'alias': 'stable', 'uri': uri, 'size': len(content), 'lastModifiedTime': 1,
                })
                token_path = f'/v1/test/databases/db/tables/{canonical_name}/token'
                responses = {
                    f'/v1/test/databases/db/resources/{requested_name}': ordinary,
                    f'/v1/test/databases/db/resources/{requested_name}/versions/0': versioned,
                    f'/v1/test/databases/db/resources/{requested_name}/aliases/stable': versioned,
                    token_path: GetTableTokenResponse(
                        token={}, expires_at_millis=int(time.time() * 1000) + 7_200_000),
                }
                for opt_key in ('case-sensitive', 'allow-upper-case'):
                    with self.subTest(resource_type=resource_type_str, opt_key=opt_key):
                        opts = Options({
                            'uri': 'http://example.invalid', 'prefix': 'test',
                            'token.provider': 'bear', 'token': 'test',
                            'data-token.enabled': 'true', opt_key: 'false',
                        })
                        insensitive = RESTCatalog(
                            CatalogContext.create_from_options(opts), config_required=False)
                        self.addCleanup(insensitive.rest_api.client.session.close)
                        seen_paths = []

                        def fake_get(path, *_args, **_kwargs):
                            seen_paths.append(path)
                            if path not in responses:
                                raise AssertionError(f'Unexpected GET path: {path}')
                            return responses[path]

                        insensitive.rest_api.client = Mock()
                        insensitive.rest_api.client.get.side_effect = fake_get
                        with self.assertRaises(ValueError):
                            insensitive.create_resource(
                                requested, ResourceType.from_value(resource_type_str))
                        self.assertEqual([], seen_paths)
                        res = insensitive.get_resource(requested)
                        self.assertEqual(canonical_name, res.name())
                        self.assertEqual(canonical.get_full_name(), res.full_name())
                        by_ver = insensitive.get_resource_version(requested, 0)
                        self.assertEqual(canonical, by_ver.identifier())
                        self.assertEqual(canonical_name, by_ver.name())
                        by_alias = insensitive.get_resource_version_by_alias(requested, 'stable')
                        self.assertEqual(canonical, by_alias.identifier())
                        self.assertEqual(canonical_name, by_alias.name())
                        self.assertEqual('stable', by_alias.alias())
                        file_io = by_alias._resource._file_io
                        self.assertIsInstance(file_io, RESTTokenFileIO)
                        self.assertEqual(canonical, file_io.identifier)
                        file_io.api_instance = insensitive.rest_api
                        self.assertEqual(content, by_alias.to_bytes())
                        self.assertIn(token_path, seen_paths)

    def test_resource_file_spec_json_round_trip(self):
        spec = ResourceFileSpec('file:///tmp/weights.bin', 0, -1)
        restored = JSON.from_json(JSON.to_json(spec), ResourceFileSpec)
        self.assertEqual(spec, restored)

    def test_invalid_resource_name_raises_value_error_across_all_catalog_methods(self):
        options = Options({'uri': 'http://example.invalid', 'token.provider': 'bear', 'token': 'test'})
        catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
        self.addCleanup(catalog.rest_api.client.session.close)
        catalog.rest_api.client = Mock()
        bad = Identifier.create('demo', '123')
        spec = ResourceFileSpec('/file', 1, 1)
        calls = [
            lambda: catalog.create_resource(bad, ResourceType.FILE),
            lambda: catalog.drop_resource(bad),
            lambda: catalog.get_resource(bad),
            lambda: catalog.alter_resource(bad, [ResourceChange.update_comment('c')]),
            lambda: catalog.create_resource_version(bad, spec),
            lambda: catalog.get_resource_version(bad, 0),
            lambda: catalog.update_resource_version(bad, 0, spec),
            lambda: catalog.delete_resource_version(bad, 0),
            lambda: catalog.list_resource_versions(bad),
            lambda: catalog.list_resource_versions_paged(bad),
            lambda: catalog.get_resource_version_by_alias(bad, 'stable'),
            lambda: catalog.set_resource_version_alias(bad, 0, 'stable'),
            lambda: catalog.delete_resource_version_alias(bad, 'stable'),
            lambda: catalog.rest_api.create_resource(bad, None, ResourceType.FILE),
            lambda: catalog.rest_api.create_resource(
                Identifier.create('demo', 'library.bin'), None, ResourceType.JAR),
        ]
        for action in calls:
            with self.subTest(action=action), self.assertRaises(ValueError):
                action()
        self.assertEqual([], catalog.rest_api.client.mock_calls)
