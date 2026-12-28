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
from urllib.parse import parse_qs, urlsplit

import pytest

from pypaimon.execution.python.rest.api_response import GetSemanticViewResponse, SemanticViewDefinition
from pypaimon.execution.python.rest.rest_exception import (
    AlreadyExistsException, BadRequestException, ForbiddenException, NoSuchResourceException, NotAuthorizedException,
    NotImplementedException, RESTException, ServiceFailureException,
)
from pypaimon.common.identifier import Identifier
from pypaimon.tests.rest import rest_branch_transport_test as transport


transport_server = transport.transport_server
BASE_PATH = '/v1/catalog%2Fid/databases'


@pytest.fixture
def catalog(transport_server):
    transport_server.require_v4 = True
    catalog = transport.transport_catalog(transport_server, **{
        'prefix': 'catalog/id', 'token.provider': 'dlf', 'dlf.region': 'cn-hangzhou',
        'dlf.signing-algorithm': 'openapi-v4', 'dlf.access-key-id': 'test-key',
        'dlf.access-key-secret': 'test-secret', 'dlf.security-token': 'test-sts',
    })
    transport_server.requests.clear()
    transport_server.bodies.clear()
    return catalog


IDENTIFIERS_AND_PATHS = [
    ('sales.order.metrics', '/sales/semantic-views/order.metrics'),
    (Identifier.create('sales /\u534e+%', 'model.a/b+% ?#~'),
     '/sales+%2F%E5%8D%8E%2B%25/semantic-views/model.a%2Fb%2B%25+%3F%23~'),
    (Identifier.create('.', '..'), '/%2E/semantic-views/%2E%2E'),
    (Identifier.create('..', '%2E'), '/%2E%2E/semantic-views/%252E'),
    (Identifier.create('\u00a0', 'revenue'), '/%C2%A0/semantic-views/revenue'),
]


@pytest.mark.parametrize('identifier,path', IDENTIFIERS_AND_PATHS)
def test_get_semantic_view(catalog, transport_server, identifier, path):
    content = '# \u6307\u6807\r\nversion: 1\nfuture: {expr: "a + b\\c"}\n'
    transport_server.respond = lambda *_: (200, json.dumps({
        'name': 'returned-name', 'definition': {'format': 'provider-yaml', 'content': content},
    }))

    view = catalog.get_semantic_view(identifier)

    assert view.name == 'returned-name'
    assert view.definition.format == 'provider-yaml'
    assert view.definition.content == content
    [(method, target, headers)] = transport_server.requests
    assert (method, target) == ('GET', BASE_PATH + path)
    assert headers['x-acs-action'] == 'GetSemanticView'
    assert transport_server.bodies == [None]


@pytest.mark.parametrize('identifier,path', IDENTIFIERS_AND_PATHS)
def test_write_semantic_view(catalog, transport_server, identifier, path):
    content = '# \u6307\u6807\r\nfuture: {expr: "a + b\\c"}\n'
    definition = SemanticViewDefinition('provider-yaml', 'original content')
    definition.content = content
    replies = iter([
        (200, '{"name":"returned-name","definition":{"format":"stored-yaml","content":"stored content"}}'),
        (200, ''),
    ])
    transport_server.respond = lambda *_: next(replies)

    assert catalog.upsert_semantic_view(identifier, definition) == GetSemanticViewResponse(
        'returned-name', SemanticViewDefinition('stored-yaml', 'stored content'))
    assert catalog.delete_semantic_view(identifier) is None

    post, delete = transport_server.requests
    assert post[:2] == ('POST', BASE_PATH + path)
    assert delete[:2] == ('DELETE', BASE_PATH + path)
    assert post[2]['x-acs-action'] == 'UpsertSemanticView'
    assert post[2]['Content-Type'] == 'application/json'
    assert delete[2]['x-acs-action'] == 'DeleteSemanticView'
    assert transport_server.bodies == [{'definition': {'format': 'provider-yaml', 'content': content}}, None]


@pytest.mark.parametrize('status', [202, 300, 303])
@pytest.mark.parametrize('method', ['POST', 'DELETE'])
@pytest.mark.parametrize('identifier,path', [
    ('sales.revenue', '/sales/semantic-views/revenue'),
    (Identifier.create('.', '..'), '/%2E/semantic-views/%2E%2E'),
])
def test_semantic_view_write_requires_http_200(transport_server, identifier, path, method, status):
    catalog = transport.transport_catalog(transport_server)
    transport_server.requests.clear()
    existing = '{"name":"revenue","definition":{"format":"provider-yaml","content":"existing"}}'
    if status == 303:
        transport_server.response_headers['Location'] = '/v1/test/databases/sales/semantic-views/revenue'

    def respond(request_method, *_):
        if request_method == 'GET':
            return 200, existing
        return status, existing if method == 'POST' else ''

    transport_server.respond = respond

    with pytest.raises(RESTException, match='HTTP {}'.format(status)):
        if method == 'POST':
            catalog.upsert_semantic_view(identifier, SemanticViewDefinition('provider-yaml', 'replacement'))
        else:
            catalog.delete_semantic_view(identifier)

    assert [request[:2] for request in transport_server.requests] == [(method, '/v1/test/databases' + path)]


def test_get_semantic_view_follows_redirect(transport_server):
    catalog = transport.transport_catalog(transport_server)
    transport_server.requests.clear()
    redirect_target = '/v1/test/databases/sales/semantic-views/revenue'
    transport_server.response_headers['Location'] = redirect_target
    replies = iter([
        (303, ''),
        (200, '{"name":"revenue","definition":{"format":"provider-yaml","content":"existing"}}'),
    ])
    transport_server.respond = lambda *_: next(replies)

    assert catalog.get_semantic_view(Identifier.create('.', '..')).name == 'revenue'
    assert [request[:2] for request in transport_server.requests] == [
        ('GET', '/v1/test/databases/%2E/semantic-views/%2E%2E'),
        ('GET', redirect_target),
    ]


def test_dot_only_names_preserve_existing_gateway_path_normalization(transport_server):
    def respond(method, target, body):
        path = urlsplit(target).path
        if path.endswith('/v1/config'):
            return 200, '{"defaults":{"prefix":"test"}}'
        if path.endswith('/databases'):
            return 200, '{"databases":["sales"],"nextPageToken":null}'
        return 200, '{"name":"..","definition":{"format":"provider-yaml","content":"model"}}'

    transport_server.respond = respond
    uri = 'http://localhost:{}/old/../gateway/%2E/%7E'.format(transport_server.server_port)
    catalog = transport.transport_catalog(transport_server, uri=uri)

    assert catalog.list_databases_paged().elements == ['sales']
    assert catalog.get_semantic_view(Identifier.create('.', '..')).name == '..'
    assert [urlsplit(target).path for _, target, _ in transport_server.requests] == [
        '/gateway/./~/v1/config',
        '/gateway/./~/v1/test/databases',
        '/gateway/./~/v1/test/databases/%2E/semantic-views/%2E%2E',
    ]


@pytest.mark.parametrize('prefix,encoded_prefix', [('.', '%2E'), ('..', '%2E%2E'), ('catalog/id', 'catalog%2Fid')])
@pytest.mark.parametrize('operation', ['GET', 'LIST', 'POST', 'DELETE'])
def test_semantic_views_use_prefix_discovered_from_config(transport_server, prefix, encoded_prefix, operation):
    collection_path = '/gateway/v1/{}/databases/sales/semantic-views'.format(encoded_prefix)
    view_path = collection_path + '/revenue'

    def respond(method, target, body):
        path = urlsplit(target).path
        if path == '/gateway/v1/config':
            return 200, json.dumps({'defaults': {'prefix': prefix}})
        if path == collection_path:
            return 200, '{"semanticViews":["revenue"]}'
        if path == view_path:
            if method == 'DELETE':
                return 200, ''
            return 200, '{"name":"revenue","definition":{"format":"provider-yaml","content":"model"}}'
        return 404, json.dumps({'message': 'Unexpected path: ' + path})

    transport_server.respond = respond
    uri = 'http://localhost:{}/gateway'.format(transport_server.server_port)
    catalog = transport.transport_catalog(transport_server, uri=uri)

    http_method, resource_path = operation, view_path
    if operation == 'LIST':
        assert catalog.list_semantic_views_paged('sales').elements == ['revenue']
        http_method, resource_path = 'GET', collection_path
    elif operation == 'POST':
        assert catalog.upsert_semantic_view(
            'sales.revenue', SemanticViewDefinition('provider-yaml', 'model')).name == 'revenue'
    elif operation == 'DELETE':
        catalog.delete_semantic_view('sales.revenue')
    else:
        assert catalog.get_semantic_view('sales.revenue').name == 'revenue'
    assert [(method, urlsplit(target).path) for method, target, _ in transport_server.requests] == [
        ('GET', '/gateway/v1/config'), (http_method, resource_path),
    ]


def test_listed_semantic_view_name_can_be_used_to_read_definition(catalog, transport_server):
    name = '\u00a0'
    definition = {'format': '\u00a0', 'content': '\u2003'}
    replies = iter([{'semanticViews': [name]}, {'name': name, 'definition': definition}])
    transport_server.respond = lambda *_: (200, json.dumps(next(replies)))

    page = catalog.list_semantic_views_paged('sales')
    assert page.elements == [name]
    view = catalog.get_semantic_view(Identifier.create('sales', page.elements[0]))

    assert view.name == name
    assert view.definition.format == definition['format']
    assert view.definition.content == definition['content']
    assert [target for _, target, _ in transport_server.requests] == [
        BASE_PATH + '/sales/semantic-views', BASE_PATH + '/sales/semantic-views/%C2%A0',
    ]


def test_list_semantic_views_paged(catalog, transport_server):
    token = 'next +/%?&\u534e'
    replies = iter([
        {'semanticViews': ['revenue', 'margin'], 'nextPageToken': token},
        {'semanticViews': ['volume']},
        {'semanticViews': []},
        {'semanticViews': None},
    ])
    transport_server.respond = lambda *_: (200, json.dumps(next(replies)))

    first = catalog.list_semantic_views_paged('..', max_results=1000)
    last = catalog.list_semantic_views_paged('..', max_results=1, page_token=first.next_page_token)
    empty = catalog.list_semantic_views_paged('..')
    null_names = catalog.list_semantic_views_paged('..', page_token='')

    assert (first.elements, first.next_page_token) == (['revenue', 'margin'], token)
    assert (last.elements, last.next_page_token) == (['volume'], None)
    assert (empty.elements, empty.next_page_token) == ([], None)
    assert (null_names.elements, null_names.next_page_token) == ([], None)
    assert len(transport_server.requests) == 4
    for (method, target, headers), query in zip(transport_server.requests, [
        {'maxResults': ['1000']}, {'maxResults': ['1'], 'pageToken': [token]}, {}, {'pageToken': ['']},
    ]):
        url = urlsplit(target)
        assert (method, url.path) == ('GET', BASE_PATH + '/%2E%2E/semantic-views')
        assert parse_qs(url.query, keep_blank_values=True) == query
        assert headers['x-acs-action'] == 'ListSemanticViews'
    assert transport_server.bodies == [None] * 4


@pytest.mark.parametrize('status,exception', [
    (400, BadRequestException), (401, NotAuthorizedException), (403, ForbiddenException),
    (404, NoSuchResourceException), (500, ServiceFailureException), (501, NotImplementedException),
])
def test_semantic_view_rest_errors(catalog, transport_server, status, exception):
    transport_server.respond = lambda *_: (status, json.dumps({
        'resourceType': 'SEMANTIC_VIEW', 'resourceName': 'revenue', 'message': 'rejected by catalog',
    }))

    definition = SemanticViewDefinition('provider-yaml', 'model')
    for call in (lambda: catalog.get_semantic_view('sales.revenue'),
                 lambda: catalog.list_semantic_views_paged('sales'),
                 lambda: catalog.upsert_semantic_view('sales.revenue', definition),
                 lambda: catalog.delete_semantic_view('sales.revenue')):
        with pytest.raises(exception, match='rejected by catalog') as error:
            call()
        if status == 404:
            assert error.value.resource_type == 'SEMANTIC_VIEW'
            assert error.value.resource_name == 'revenue'
    assert [(method, urlsplit(target).path) for method, target, _ in transport_server.requests] == [
        ('GET', BASE_PATH + '/sales/semantic-views/revenue'),
        ('GET', BASE_PATH + '/sales/semantic-views'),
        ('POST', BASE_PATH + '/sales/semantic-views/revenue'),
        ('DELETE', BASE_PATH + '/sales/semantic-views/revenue'),
    ]


def test_semantic_view_write_conflicts_and_size_errors(catalog, transport_server):
    definition = SemanticViewDefinition('provider-yaml', 'model')
    transport_server.respond = lambda *_: (409, '{"message":"semantic view conflict"}')
    with pytest.raises(AlreadyExistsException, match='semantic view conflict'):
        catalog.upsert_semantic_view('sales.revenue', definition)
    with pytest.raises(AlreadyExistsException, match='semantic view conflict'):
        catalog.delete_semantic_view('sales.revenue')

    transport_server.respond = lambda *_: (413, '{"message":"semantic view too large"}')
    with pytest.raises(RESTException, match='semantic view too large'):
        catalog.upsert_semantic_view('sales.revenue', definition)


@pytest.mark.parametrize('body,message', [
    ('', 'response body is null'),
    ('null', 'response must not be null'),
])
def test_upsert_semantic_view_requires_saved_object(catalog, transport_server, body, message):
    transport_server.respond = lambda *_: (200, body)
    with pytest.raises(RESTException, match=message):
        catalog.upsert_semantic_view('sales.revenue', SemanticViewDefinition('provider-yaml', 'model'))


@pytest.mark.parametrize('field,value,message', [
    ('format', ' ', 'format must not be blank'),
    ('content', ' ', 'content must not be blank'),
    ('content', '\u534e' * (1024 * 1024 // 3 + 1), 'must not exceed 1 MiB'),
], ids=['blank-format', 'blank-content', 'oversized-content'])
def test_upsert_semantic_view_validates_modified_definition(catalog, transport_server, field, value, message):
    definition = SemanticViewDefinition('provider-yaml', 'original content')
    setattr(definition, field, value)
    transport_server.respond = lambda *_: (
        200, '{"name":"revenue","definition":{"format":"provider-yaml","content":"existing"}}')

    with pytest.raises(ValueError, match=message):
        catalog.upsert_semantic_view('sales.revenue', definition)

    assert transport_server.requests == []


def test_invalid_semantic_view_response_is_rejected(catalog, transport_server):
    oversized = '\u534e' * (1024 * 1024 // 3 + 1)
    for response, message in (
        (None, 'response must not be null'),
        ({'name': 'revenue', 'definition': None}, 'definition must not be null'),
        ({'name': '', 'definition': {'format': 'provider-yaml', 'content': 'model'}}, 'name must not be blank'),
        ({'name': 'revenue', 'definition': {'format': None, 'content': 'model'}}, 'format must not be blank'),
        ({'name': 'revenue', 'definition': {'format': 'provider-yaml', 'content': ' '}}, 'content must not be blank'),
        ({'name': 'revenue', 'definition': {'format': 'provider-yaml', 'content': oversized}}, 'must not exceed 1 MiB'),
    ):
        transport_server.respond = lambda *_: (200, json.dumps(response))
        with pytest.raises(RESTException) as error:
            catalog.get_semantic_view('sales.revenue')
        assert message in str(error.value.get_cause() or error.value)


def test_null_semantic_view_page_is_rejected(catalog, transport_server):
    transport_server.respond = lambda *_: (200, 'null')
    with pytest.raises(RESTException, match='list response must not be null'):
        catalog.list_semantic_views_paged('sales')


def test_invalid_semantic_view_arguments_fail_before_http(catalog, transport_server):
    for page_size in (-1, 0, 1001, 2.5, True):
        with pytest.raises(ValueError, match='max_results'):
            catalog.list_semantic_views_paged('sales', max_results=page_size)
    with pytest.raises(ValueError, match='Database name'):
        catalog.list_semantic_views_paged('  ')
    for name in ('  ', '\x00\t'):
        identifier = Identifier.create('sales', name)
        with pytest.raises(ValueError, match='Semantic view name'):
            catalog.get_semantic_view(identifier)
        with pytest.raises(ValueError, match='Semantic view name'):
            catalog.upsert_semantic_view(identifier, SemanticViewDefinition('provider-yaml', 'model'))
        with pytest.raises(ValueError, match='Semantic view name'):
            catalog.delete_semantic_view(identifier)
    with pytest.raises(ValueError, match='SemanticViewDefinition'):
        catalog.upsert_semantic_view('sales.revenue', None)
    assert not transport_server.requests
