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
import tempfile
import time
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from pypaimon.api.rest_api import RESTApi
from pypaimon.api.client import ExponentialRetry, HttpClient
from pypaimon.api.rest_exception import RESTException
from pypaimon.catalog.filesystem_catalog import FileSystemCatalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.api.rest_exception import BadRequestException
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.resource.resource_change import ResourceChange
from pypaimon.resource.resource_type import ResourceType
from pypaimon.resource.resource_version import ResourceFileSpec


class ResourceDeletionTest(unittest.TestCase):
    def setUp(self):
        self.deletes = 0
        self.gets = 0
        self.status = 503
        self.replacement_exists = False
        self.fail_next_get = False
        state = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def reply(self, status, body):
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.send_header('Retry-After', '0')
                self.end_headers()
                self.wfile.write(data)

            def do_DELETE(self):
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                state.deletes += 1
                state.replacement_exists = state.deletes == 1
                if state.deletes == 1:
                    self.reply(state.status, {'code': state.status, 'message': 'Failure after commit'})
                else:
                    self.reply(200, {})

            do_POST = do_DELETE

            def do_GET(self):
                state.gets += 1
                if state.fail_next_get:
                    state.fail_next_get = False
                    self.reply(503, {'code': 503, 'message': 'Try again'})
                else:
                    self.reply(200, {'resources': []})

        self.server = HTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.api = RESTApi(Options({
            'uri': f'http://127.0.0.1:{self.server.server_port}',
            'prefix': 'test', 'token.provider': 'bear', 'token': 'test-token',
        }), config_required=False)
        self.identifier = Identifier.create('demo', 'weights.bin')

    def tearDown(self):
        self.api.client.session.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def test_resource_deletes_do_not_replay_against_replacements(self):
        actions = [
            lambda: self.api.delete_resource_version_alias(self.identifier, 'stable'),
            lambda: self.api.drop_resource(self.identifier),
            lambda: self.api.delete_resource_version(self.identifier, 0),
        ]
        for status in (429, 503):
            for action in actions:
                with self.subTest(status=status, action=action):
                    self.deletes = 0
                    self.status = status
                    with self.assertRaises(RESTException):
                        action()
                    self.assertEqual(1, self.deletes)
                    self.assertTrue(self.replacement_exists)
        self.fail_next_get = True
        self.assertEqual([], self.api.list_resources('demo'))
        self.assertEqual(2, self.gets)

    def test_resource_writes_disable_standard_adapter_retries_without_mutating_it(self):
        retry = Retry(total=1, status_forcelist=[503], allowed_methods={'POST', 'DELETE'},
                      raise_on_status=False)
        adapter = HTTPAdapter(max_retries=retry)
        self.api.client.session.mount('http://', adapter)
        spec = ResourceFileSpec('/weights.bin', 1, 0)
        actions = [
            lambda: self.api.delete_resource_version_alias(self.identifier, 'stable'),
            lambda: self.api.create_resource_version(self.identifier, spec),
            lambda: self.api.update_resource_version(self.identifier, 0, spec),
            lambda: self.api.set_resource_version_alias(self.identifier, 0, 'stable'),
        ]
        for action in actions:
            with self.subTest(action=action):
                self.deletes = 0
                with self.assertRaises(RESTException):
                    action()
                self.assertEqual(1, self.deletes)
                self.assertIs(adapter, self.api.client.session.get_adapter(self.api.client.uri))
                self.assertIs(retry, adapter.max_retries)
        self.deletes = 0
        self.api.drop_function(self.identifier)
        self.assertEqual(2, self.deletes)

    def test_selected_transport_keeps_slots_pools_and_does_not_use_pickle(self):
        marker = object()
        pool = None

        class Session(requests.Session):
            __slots__ = ('marker',)

            def __getstate__(self):
                raise AssertionError('session pickle hooks must not run')

            def send(self, request, **kwargs):
                assert self.marker is marker
                return super().send(request, **kwargs)

        class BoundAdapter(HTTPAdapter):
            __slots__ = ('source_address', '__marker')

            def __init__(self, **kwargs):
                self.source_address = ('127.0.0.1', 0)
                self.__marker = marker
                super().__init__(**kwargs)

            def init_poolmanager(self, connections, maxsize, block=False, **kwargs):
                kwargs['source_address'] = self.source_address
                return super().init_poolmanager(connections, maxsize, block=block, **kwargs)

            def __getstate__(self):
                raise AssertionError('adapter pickle hooks must not run')

            def send(self, request, **kwargs):
                assert self.__marker is marker
                assert self.source_address == ('127.0.0.1', 0)
                assert self.poolmanager is pool
                return super().send(request, **kwargs)

        self.api.client.session.close()
        session = Session()
        session.marker = marker
        self.api.client.session = session
        retry = Retry(total=1, status_forcelist=[503], allowed_methods={'POST', 'DELETE'},
                      raise_on_status=False)
        selected = BoundAdapter(max_retries=retry)
        pool = selected.poolmanager
        session.mount('http://', selected)
        session.mount('https://', BoundAdapter())
        with self.assertRaises(RESTException):
            self.api.create_resource_version(self.identifier, ResourceFileSpec('/weights.bin', 1, 0))
        self.assertEqual(1, self.deletes)
        self.assertIs(selected, session.get_adapter(self.api.client.uri))
        self.assertIs(retry, selected.max_retries)
        self.deletes = 0
        self.api.drop_function(self.identifier)
        self.assertEqual(2, self.deletes)

    def test_unselected_adapter_is_not_copied_or_initialized(self):
        class UnusedAdapter(HTTPAdapter):
            def __getstate__(self):
                raise AssertionError('unused adapter must not be copied')

        self.api.client.session.mount('https://', UnusedAdapter())
        with self.assertRaises(RESTException):
            self.api.create_resource_version(self.identifier, ResourceFileSpec('/weights.bin', 1, 0))
        self.assertEqual(1, self.deletes)

    def test_other_deletes_keep_retrying(self):
        self.api.drop_function(self.identifier)
        self.assertEqual(2, self.deletes)


class ResourceDefaultsAndPagingTest(unittest.TestCase):
    def test_no_retry_delete_uses_mounted_transport_without_mutating_it(self):
        requests_seen = []
        marker = object()
        pool = None

        class Mounted(HTTPAdapter):
            def send(self, request, **kwargs):
                assert self.marker is marker
                assert self.poolmanager is pool
                requests_seen.append(request.method)
                response = requests.Response()
                response.status_code = 200
                response._content = b'{}'
                response.request = request
                return response

        client = HttpClient('http://example.invalid')
        self.addCleanup(client.session.close)
        retry = ExponentialRetry().adapter.max_retries
        adapter = Mounted(max_retries=retry)
        adapter.marker = marker
        pool = adapter.poolmanager
        client.session.mount('http://', adapter)
        client.get('/read', None, lambda _: {})
        client.delete_without_retry('/delete', lambda _: {})
        self.assertEqual(['GET', 'DELETE'], requests_seen)
        self.assertIs(adapter, client.session.get_adapter('http://example.invalid'))
        self.assertIs(retry, adapter.max_retries)

    def test_non_rest_catalog_has_resource_defaults(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = FileSystemCatalog(Options({'warehouse': Path(directory).as_uri()}))
            identifier = Identifier.create('demo', 'weights.bin')
            actions = [
                lambda: catalog.list_resources('demo'),
                lambda: catalog.list_resources_paged('demo'),
                lambda: catalog.list_resources_paged_globally(),
                lambda: catalog.get_resource(identifier),
                lambda: catalog.create_resource(identifier, ResourceType.FILE, comment=None, ignore_if_exists=False),
                lambda: catalog.drop_resource(identifier),
                lambda: catalog.alter_resource(identifier, []),
            ]
            for action in actions:
                with self.subTest(action=action), self.assertRaises(NotImplementedError):
                    action()
            page = catalog.list_resource_details_paged('demo')
            self.assertEqual([], page.elements)
            self.assertIsNone(page.next_page_token)
            catalog.list_resources = Mock(return_value=['weights.bin'])
            self.assertEqual(['weights.bin'], catalog.list_resources_paged('demo').elements)

    def test_resource_lists_handle_null_and_follow_empty_intermediate_pages(self):
        api = RESTApi(Options({'uri': 'http://localhost:1', 'token.provider': 'bear',
                              'token': 'test-token'}), config_required=False)
        self.addCleanup(api.client.session.close)
        api.client = Mock()
        actions = [lambda: api.list_resources('demo'),
                   lambda: api.list_resource_versions(Identifier.create('demo', 'weights.bin'))]
        for action in actions:
            with self.subTest(action=action, pages='null'):
                api.client.get_with_params.side_effect = None
                api.client.get_with_params.return_value = SimpleNamespace(
                    data=lambda: None, next_page_token=None, get_next_page_token=lambda: None)
                self.assertEqual([], action())
            with self.subTest(action=action, pages='empty-intermediate'):
                pages = iter([(None, '0'), ([], ' '), (['entry'], None)])
                tokens = []

                def page(path, params, *args):
                    tokens.append(params.get(RESTApi.PAGE_TOKEN))
                    data, token = next(pages)
                    return SimpleNamespace(data=lambda: data, next_page_token=token,
                                           get_next_page_token=lambda: token)
                api.client.get_with_params.side_effect = page
                self.assertEqual(['entry'], action())
                self.assertEqual([None, '0', ' '], tokens)


class ResourceTokenPathTest(unittest.TestCase):
    def test_alias_query_and_token_encode_the_same_database_segment(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'weights.bin'
            path.write_bytes(b'weights')
            seen = []

            class Handler(BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass

                def do_GET(self):
                    seen.append(self.path)
                    if self.path.endswith('/token'):
                        body = {'token': {'test-case': 'encoded-db'},
                                'expiresAtMillis': int(time.time() * 1000) + 7_200_000}
                    else:
                        body = {'name': 'weights.bin', 'resourceType': 'file', 'uri': path.as_uri(),
                                'version': 0, 'alias': 'stable', 'size': 7, 'lastModifiedTime': 0}
                    data = json.dumps(body).encode()
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)

            server = HTTPServer(('127.0.0.1', 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                options = Options({'uri': f'http://127.0.0.1:{server.server_port}',
                                   'prefix': 'test', 'token.provider': 'bear', 'token': 'test',
                                   'data-token.enabled': 'true'})
                catalog = RESTCatalog(CatalogContext.create_from_options(options), config_required=False)
                try:
                    identifier = Identifier.create('demo/archive', 'weights.bin')
                    resource = catalog.get_resource_version_by_alias(identifier, 'stable')
                    self.assertEqual(b'weights', resource.to_bytes())
                    self.assertEqual([
                        '/v1/test/databases/demo%2Farchive/resources/weights.bin/aliases/stable',
                        '/v1/test/databases/demo%2Farchive/tables/weights.bin/token'], seen)
                    self.assertEqual(seen[1], catalog.rest_api.resource_paths.table_token(
                        'demo/archive', 'weights.bin'))
                finally:
                    catalog.rest_api.client.session.close()
            finally:
                server.shutdown()
                server.server_close()
                thread.join()


class ResourceRedirectTest(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.status = 307
        self.location = True
        self.body = {}
        state = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def reply(self):
                state.requests.append((self.command, self.path))
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                self.send_response(200 if self.path == '/redirected' else state.status)
                if state.location:
                    self.send_header('Location', '/redirected')
                body = json.dumps(state.body).encode()
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = reply
            do_POST = reply
            do_DELETE = reply

        self.server = HTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.api = RESTApi(Options({'uri': f'http://127.0.0.1:{self.server.server_port}',
                                   'token.provider': 'bear', 'token': 'test'}), config_required=False)

    def tearDown(self):
        self.api.client.session.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def test_resource_writes_neither_redirect_nor_accept_unconfirmed_3xx(self):
        identifier = Identifier.create('demo', 'weights.bin')
        actions = [
            lambda: self.api.create_resource(identifier, None, ResourceType.FILE),
            lambda: self.api.create_resource_version(
                identifier, ResourceFileSpec('/file', 1, 1)),
            lambda: self.api.update_resource_version(identifier, 0, ResourceFileSpec('/file', 1, 1)),
            lambda: self.api.set_resource_version_alias(identifier, 0, 'stable'),
            lambda: self.api.alter_resource(identifier, [ResourceChange.update_uri('/file')]),
            lambda: self.api.drop_resource(identifier),
            lambda: self.api.delete_resource_version(identifier, 0),
            lambda: self.api.delete_resource_version_alias(identifier, 'stable'),
        ]
        for status, location in ((307, True), (303, True), (307, False)):
            self.status, self.location = status, location
            for action in actions:
                with self.subTest(status=status, location=location, action=action):
                    self.requests.clear()
                    with self.assertRaises(RESTException):
                        action()
                    self.assertEqual(1, len(self.requests))
                    self.assertNotEqual('/redirected', self.requests[0][1])

    def test_read_requests_keep_redirect_behavior(self):
        self.api.client.get('/read', None, lambda _: {})
        self.assertEqual([('GET', '/read'), ('GET', '/redirected')], self.requests)

    def catalog(self):
        catalog = RESTCatalog(CatalogContext.create_from_options(Options({
            'uri': f'http://127.0.0.1:{self.server.server_port}',
            'token.provider': 'bear', 'token': 'test', 'data-token.enabled': 'false'})), config_required=False)
        catalog.rest_api.client.session.close()
        catalog.rest_api = self.api
        return catalog

    def test_four_version_operations_map_server_400_and_preserve_cause(self):
        self.status, self.location = 400, False
        catalog = self.catalog()
        identifier = Identifier.create('demo', 'weights.bin')
        for action in (lambda: catalog.get_resource_version(identifier, 0),
                       lambda: catalog.get_resource_version_by_alias(identifier, 'stable'),
                       lambda: catalog.delete_resource_version(identifier, 0),
                       lambda: catalog.delete_resource_version_alias(identifier, 'stable')):
            with self.subTest(action=action), self.assertRaises(ValueError) as error:
                action()
            self.assertIsInstance(error.exception.__cause__, BadRequestException)

    def test_legacy_alter_maps_server_400_and_preserves_cause(self):
        self.status, self.location = 400, False
        with self.assertRaises(ValueError) as error:
            self.catalog().alter_resource('demo.weights.bin', [ResourceChange.update_uri('/new')])
        self.assertIsInstance(error.exception.__cause__, BadRequestException)

    def test_ordinary_and_details_queries_reject_missing_metadata(self):
        self.status, self.location = 200, False
        catalog = self.catalog()
        valid = {'name': 'weights.bin', 'resourceType': 'file', 'uri': 'file:///weights.bin',
                 'size': 0, 'lastModifiedTime': 0}
        for field in ('size', 'lastModifiedTime'):
            missing = dict(valid)
            del missing[field]
            self.body = missing
            with self.subTest(field=field), self.assertRaises(RESTException):
                catalog.get_resource('demo.weights.bin')
            self.body = {'resources': [missing]}
            with self.subTest(field=field, paged=True), self.assertRaises(RESTException):
                catalog.list_resource_details_paged('demo')
