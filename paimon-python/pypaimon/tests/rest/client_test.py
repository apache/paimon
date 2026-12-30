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
import socket
import shutil
import ssl
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

import requests
from urllib3.exceptions import ProtocolError

from pypaimon.execution.python.rest.api_request import CommitLockRequest
from pypaimon.execution.python.rest.client import HttpClient, _parse_error_response
from pypaimon.execution.python.rest.rest_exception import (
    AlreadyExistsException, BadRequestException, ForbiddenException, NoSuchResourceException,
    NotAuthorizedException, RESTException, ServiceFailureException, ServiceUnavailableException
)


@contextmanager
def flaky_server(actions, headers=None):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            received.append((self.path, self.headers.get('X-Test-Nonce')))
            action = actions() if callable(actions) else actions[min(len(received) - 1, len(actions) - 1)]
            status, retry_after = None, None
            if isinstance(action, tuple):
                status, action, retry_after = action
            if action == 'disconnect':
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            self.send_response(status or (action if isinstance(action, int) else 200))
            self.send_header('Content-Length', '100' if action == 'truncated' else '2')
            self.send_header('Connection', 'close')
            if retry_after is not None:
                self.send_header('Retry-After', retry_after)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(b'{' if action == 'truncated' else b'{}')

        do_GET = do_POST = do_DELETE = handle_request

        def log_message(self, *args):
            pass

    server = HTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.daemon = True
    thread.start()
    try:
        bypass = '127.0.0.1,localhost'
        with mock.patch.dict('os.environ', {'NO_PROXY': bypass, 'no_proxy': bypass}):
            yield 'http://127.0.0.1:{}'.format(server.server_port), received
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class HttpClientGetRetryTest(unittest.TestCase):
    def test_get_recovers_and_resigns_each_attempt(self):
        for action in ('disconnect', 'truncated', 429, 502, 503, 504):
            for with_params in (False, True):
                with self.subTest(action=action, with_params=with_params), \
                        flaky_server([action, 200]) as (uri, received), \
                        mock.patch('pypaimon.execution.python.rest.client.time.sleep'):
                    auth = mock.Mock(side_effect=[{'X-Test-Nonce': 'first'}, {'X-Test-Nonce': 'second'}])
                    client = HttpClient(uri)
                    try:
                        if with_params:
                            client.get_with_params('/v1/config', {'warehouse': 'test'}, None, auth)
                        else:
                            client.get('/v1/config', None, auth)
                    finally:
                        client.session.close()
                    self.assertEqual([nonce for _, nonce in received], ['first', 'second'])
                    self.assertEqual(auth.call_count, 2)
                    self.assertEqual(auth.call_args_list[0], auth.call_args_list[1])
                    self.assertEqual(received[0][0], received[1][0])

    def test_disconnect_retries_are_bounded(self):
        with flaky_server(['disconnect']) as (uri, received), \
                mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
            client = HttpClient(uri)
            try:
                with self.assertRaises(RESTException):
                    client.get('/v1/config', None, lambda _: {})
            finally:
                client.session.close()
            self.assertEqual(len(received), 6)
            self.assertEqual(sleep.call_count, 5)

    def test_disconnect_backoff_spans_a_short_outage(self):
        with flaky_server(['disconnect'] * 3 + [200]) as (uri, received), \
                mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
            client = HttpClient(uri)
            try:
                client.get('/v1/config', None, lambda _: {})
            finally:
                client.session.close()
            self.assertEqual(len(received), 4)
            self.assertEqual(sleep.call_args_list, [mock.call(1), mock.call(2), mock.call(4)])

    def test_retry_preserves_encoded_dot_segments(self):
        path = '/v1/databases/%2E/tables/%2E%2E'
        for action in ('disconnect', 'truncated'):
            with self.subTest(action=action), flaky_server([action, 200]) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep'):
                client = HttpClient(uri)
                try:
                    client.get_with_params(path, {}, None, lambda _: {}, preserve_encoded_dots=True)
                finally:
                    client.session.close()
                self.assertEqual([url for url, _ in received], [path, path])

    def test_local_server_bypasses_environment_proxy(self):
        with mock.patch.dict('os.environ', {'HTTP_PROXY': 'http://127.0.0.1:1', 'no_proxy': 'not-local'}), \
                flaky_server([200]) as (uri, received):
            client = HttpClient(uri)
            try:
                client.get('/v1/config', None, lambda _: {})
            finally:
                client.session.close()
            self.assertEqual(len(received), 1)

    def test_retry_after_is_honored(self):
        client = HttpClient('http://localhost')
        response = mock.Mock(status_code=503, headers={'Retry-After': '7'})
        success = mock.Mock(status_code=200, text='{}', headers={}, ok=True)
        try:
            with mock.patch.object(client.session, 'request', side_effect=[response, success]), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client.get('/v1/config', None, lambda _: {})
                sleep.assert_called_once_with(7)
                response.close.assert_called_once_with()
        finally:
            client.session.close()

    def test_invalid_retry_after_date_uses_backoff(self):
        for body in ('complete', 'truncated'):
            with self.subTest(body=body), \
                    flaky_server([(503, body, 'Mon, 01 Jan 10000 00:00:00 GMT'), 200]) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    client.get('/v1/config', None, lambda _: {})
                finally:
                    client.session.close()
                self.assertEqual(len(received), 2)
                sleep.assert_called_once_with(1)

    def test_retry_after_conversion_errors_use_backoff(self):
        for error in (ValueError('invalid date'), OverflowError('date overflow')):
            with self.subTest(error=type(error).__name__), \
                    mock.patch('pypaimon.execution.python.rest.client.Retry.parse_retry_after', side_effect=error), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0):
                self.assertEqual(HttpClient._retry_delay(0, 'invalid', 64), 1)

    def test_response_body_connection_error_preserves_http_error(self):
        class InterruptedResponse(requests.Response):
            @property
            def content(self):
                raise requests.ConnectionError('body connection reset')

        for retry_after, attempts in (('60', 2), ('1', 6)):
            with self.subTest(retry_after=retry_after):
                response = InterruptedResponse()
                response.status_code = 503
                response.headers.update({'Retry-After': retry_after, 'x-request-id': 'body-reset-request'})
                response.raw = mock.Mock()
                response.url = 'http://localhost/v1/config'
                response.request = requests.Request('GET', response.url).prepare()
                client = HttpClient('http://localhost')
                try:
                    with mock.patch.object(client.session, 'request', return_value=response) as request, \
                            mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                            mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                        with self.assertRaisesRegex(ServiceUnavailableException, 'requestId:body-reset-request'):
                            client.get('/v1/config', None, lambda _: {})
                        self.assertEqual(request.call_count, attempts)
                        self.assertEqual(sleep.call_args_list, [mock.call(int(retry_after))] * (attempts - 1))
                finally:
                    client.session.close()

    def test_truncated_throttling_response_preserves_retry_after(self):
        for status in (429, 503):
            elapsed = [0]

            def response():
                return (status, 'truncated', '60') if elapsed[0] < 60 else 200

            def advance(seconds):
                elapsed[0] += seconds

            with self.subTest(status=status), flaky_server(response) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep', side_effect=advance) as sleep:
                client = HttpClient(uri)
                auth = mock.Mock(side_effect=lambda _: {'X-Test-Nonce': str(len(received))})
                try:
                    client.get('/v1/config', None, auth)
                finally:
                    client.session.close()
                sleep.assert_called_once_with(60)
                self.assertEqual(elapsed[0], 60)
                self.assertEqual([nonce for _, nonce in received], ['0', '1'])
                self.assertEqual(auth.call_count, 2)

    def test_retry_after_exceeding_wait_budget_fails_without_retry(self):
        cases = [(status, body, '3600')
                 for status in (429, 502, 503, 504)
                 for body in ('complete', 'truncated')]
        cases.append((504, 'complete', formatdate(time.time() + 3600, usegmt=True)))
        for status, body, retry_after in cases:
            with self.subTest(status=status, body=body, retry_after=retry_after), \
                    flaky_server([(status, body, retry_after), 200]) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    with self.assertRaises(RESTException):
                        client.get('/v1/config', None, lambda _: {})
                finally:
                    client.session.close()
                self.assertEqual(len(received), 1)
                sleep.assert_not_called()

    def test_retry_wait_budget_is_cumulative(self):
        cases = [
            ([(503, 'complete', '40')], 40),
            ([(503, 'truncated', '40')], 40),
            (['disconnect', (504, 'complete', '64')], 1),
            ([(503, 'complete', '63'), 'disconnect'], 63),
        ]
        for actions, expected_wait in cases:
            with self.subTest(actions=actions), flaky_server(actions) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    with self.assertRaises(RESTException) as error:
                        client.get('/v1/config', None, lambda _: {})
                finally:
                    client.session.close()
                self.assertEqual(len(received), 2)
                sleep.assert_called_once_with(expected_wait)
                if actions[-1] == 'disconnect':
                    self.assertIn('retry wait budget', str(error.exception))

    def test_retry_wait_budget_preserves_transport_cause(self):
        errors = (requests.ConnectionError(ProtocolError('disconnected')),
                  requests.ReadTimeout('read timed out'),
                  requests.exceptions.ChunkedEncodingError('truncated body'))
        for cause in errors:
            with self.subTest(cause=type(cause).__name__):
                client = HttpClient('http://localhost')
                response = mock.Mock(status_code=503, headers={'Retry-After': '63'}, ok=False)
                try:
                    with mock.patch.object(client.session, 'request', side_effect=[response, cause]) as request, \
                            mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                            mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                        with self.assertRaisesRegex(RESTException, 'retry wait budget') as error:
                            client.get('/v1/config', None, lambda _: {})
                        self.assertIs(error.exception.get_cause(), cause)
                        self.assertEqual(request.call_count, 2)
                        sleep.assert_called_once_with(63)
                finally:
                    client.session.close()

    def test_retry_jitter_stays_within_wait_budget(self):
        for retry_after in ('60', '64'):
            with self.subTest(retry_after=retry_after), \
                    flaky_server([(503, 'complete', retry_after), 200]) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform',
                               side_effect=lambda low, high: high), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    client.get('/v1/config', None, lambda _: {})
                finally:
                    client.session.close()
                self.assertEqual(len(received), 2)
                sleep.assert_called_once_with(64)

    def test_wait_budget_preserves_service_error_and_request_id(self):
        for body in ('complete', 'truncated'):
            with self.subTest(body=body), \
                    flaky_server([(503, body, '65'), 200],
                                 {'x-request-id': 'retry-budget-request'}) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    with mock.patch.object(client.error_handler, 'accept', wraps=client.error_handler.accept) as accept:
                        with self.assertRaises(ServiceUnavailableException) as error:
                            client.get('/v1/config', None, lambda _: {})
                        self.assertIn('requestId:retry-budget-request', str(error.exception))
                        accept.assert_called_once()
                        parsed, request_id = accept.call_args[0]
                        self.assertEqual(parsed.code, 503)
                        self.assertEqual(request_id, 'retry-budget-request')
                finally:
                    client.session.close()
                self.assertEqual(len(received), 1)
                sleep.assert_not_called()

    def test_retry_limit_preserves_service_error_and_request_id(self):
        for body in ('complete', 'truncated'):
            for with_params in (False, True):
                with self.subTest(body=body, with_params=with_params), \
                        flaky_server([(503, body, '1')],
                                     {'x-request-id': 'retry-limit-request'}) as (uri, received), \
                        mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                    client = HttpClient(uri)
                    auth = mock.Mock(return_value={})
                    try:
                        with mock.patch.object(client.error_handler, 'accept',
                                               wraps=client.error_handler.accept) as accept:
                            with self.assertRaises(ServiceUnavailableException) as error:
                                if with_params:
                                    client.get_with_params('/v1/config', {'warehouse': 'test'}, None, auth)
                                else:
                                    client.get('/v1/config', None, auth)
                            self.assertIn('requestId:retry-limit-request', str(error.exception))
                            accept.assert_called_once()
                            parsed, request_id = accept.call_args[0]
                            self.assertEqual(parsed.code, 503)
                            self.assertEqual(request_id, 'retry-limit-request')
                    finally:
                        client.session.close()
                    self.assertEqual(len(received), 6)
                    self.assertEqual(auth.call_count, 6)
                    self.assertEqual(sleep.call_count, 5)

    def test_truncated_success_response_exhausts_retries(self):
        with flaky_server(['truncated']) as (uri, received), \
                mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
            client = HttpClient(uri)
            try:
                with mock.patch.object(client.error_handler, 'accept') as accept:
                    with self.assertRaises(RESTException) as error:
                        client.get('/v1/config', None, lambda _: {})
                    self.assertIsInstance(error.exception.get_cause(), requests.exceptions.ChunkedEncodingError)
                    accept.assert_not_called()
            finally:
                client.session.close()
            self.assertEqual(len(received), 6)
            self.assertEqual(sleep.call_count, 5)

    @unittest.skipUnless(shutil.which('openssl'), 'requires openssl')
    def test_certificate_verification_failure_has_one_handshake(self):
        handshakes = []
        with tempfile.TemporaryDirectory() as directory:
            cert, key = directory + '/cert.pem', directory + '/key.pem'
            subprocess.run([
                'openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                '-keyout', key, '-out', cert, '-days', '1', '-subj', '/CN=localhost',
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)

            class TLSServer(HTTPServer):
                def get_request(self):
                    connection, address = super().get_request()
                    handshakes.append(address)
                    connection.settimeout(5)
                    try:
                        return context.wrap_socket(connection, server_side=True), address
                    except OSError:
                        connection.close()
                        raise

            server = TLSServer(('127.0.0.1', 0), BaseHTTPRequestHandler)
            thread = threading.Thread(target=server.serve_forever)
            thread.daemon = True
            thread.start()
            client = HttpClient('https://127.0.0.1:{}'.format(server.server_port))
            client.session.trust_env = False
            auth = mock.Mock(return_value={})
            try:
                with mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                    with self.assertRaises(RESTException) as error:
                        client.get('/v1/config', None, auth)
                    self.assertIsInstance(error.exception.get_cause(), requests.exceptions.SSLError)
                    self.assertEqual(len(handshakes), 1)
                    auth.assert_called_once()
                    sleep.assert_not_called()
            finally:
                client.session.close()
                server.shutdown()
                server.server_close()
                thread.join()

    def test_connect_and_read_failures_have_bounded_budgets(self):
        for error, expected in ((requests.ConnectTimeout(), 1), (requests.ReadTimeout(), 6),
                                (requests.exceptions.ProxyError('407 Proxy Authentication Required'), 1),
                                (requests.ConnectionError(), 3)):
            with self.subTest(error=type(error).__name__):
                client = HttpClient('http://localhost')
                try:
                    with mock.patch.object(client.session, 'request', side_effect=error) as request, \
                            mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                        with self.assertRaises(RESTException):
                            client.get('/v1/config', None, lambda _: {})
                        self.assertEqual(request.call_count, expected)
                        self.assertEqual(sleep.call_count, expected - 1)
                finally:
                    client.session.close()

    def test_connect_retry_logs_use_connect_budget(self):
        client = HttpClient('http://localhost')
        try:
            with mock.patch.object(client.session, 'request', side_effect=requests.ConnectionError()), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep'), \
                    self.assertLogs(client.logger, level='WARNING') as logs:
                with self.assertRaises(RESTException):
                    client.get('/v1/config', None, lambda _: {})
            self.assertEqual(len(logs.output), 2)
            self.assertIn('(1/2)', logs.output[0])
            self.assertIn('(2/2)', logs.output[1])
        finally:
            client.session.close()

    def test_status_retries_have_one_budget_and_fresh_signatures(self):
        with flaky_server([503]) as (uri, received), \
                mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
            client = HttpClient(uri)
            auth = mock.Mock(side_effect=[{'X-Test-Nonce': str(i)} for i in range(6)])
            try:
                with self.assertRaises(RESTException):
                    client.get('/v1/config', None, auth)
            finally:
                client.session.close()
            self.assertEqual(len(received), 6)
            self.assertEqual(len(set(nonce for _, nonce in received)), 6)
            self.assertEqual(sleep.call_count, 5)

    def test_get_does_not_retry_permanent_errors(self):
        errors = {400: BadRequestException, 401: NotAuthorizedException, 403: ForbiddenException,
                  404: NoSuchResourceException, 500: ServiceFailureException}
        for status, expected in errors.items():
            for body in ('complete', 'truncated'):
                with self.subTest(status=status, body=body), \
                        flaky_server([(status, body, None)],
                                     {'x-request-id': 'permanent-error'}) as (uri, received), \
                        mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                    client = HttpClient(uri)
                    try:
                        with self.assertRaises(expected) as error:
                            client.get('/v1/config', None, lambda _: {})
                        self.assertIn('requestId:permanent-error', str(error.exception))
                    finally:
                        client.session.close()
                    self.assertEqual(len(received), 1)
                    sleep.assert_not_called()

    def test_retry_logs_include_context_without_query_parameters(self):
        for action, reason in (('disconnect', 'ConnectionError'), (503, '503')):
            with self.subTest(action=action), flaky_server([action, 200]) as (uri, _), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep'):
                client = HttpClient(uri)
                try:
                    with self.assertLogs(client.logger, level='WARNING') as logs:
                        client.get_with_params('/v1/config', {'warehouse': 'private-value'}, None, lambda _: {})
                    self.assertEqual(len(logs.output), 1)
                    self.assertIn('/v1/config', logs.output[0])
                    self.assertIn(reason, logs.output[0])
                    self.assertIn('waiting 1.000s', logs.output[0])
                    self.assertNotIn('private-value', logs.output[0])
                finally:
                    client.session.close()

    def test_zero_retry_after_uses_backoff(self):
        for retry_after in ('0', 'Thu, 01 Jan 1970 00:00:00 GMT'):
            with self.subTest(retry_after=retry_after), \
                    flaky_server([(503, 'complete', retry_after), 200]) as (uri, _), \
                    mock.patch('pypaimon.execution.python.rest.client.random.uniform', return_value=0), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    client.get('/v1/config', None, lambda _: {})
                    sleep.assert_called_once_with(1)
                finally:
                    client.session.close()

    def test_get_does_not_retry_invalid_tls_or_json(self):
        client = HttpClient('http://localhost')
        try:
            with mock.patch.object(client.session, 'request', side_effect=requests.exceptions.SSLError()) as request, \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                with self.assertRaises(RESTException):
                    client.get('/v1/config', None, lambda _: {})
                self.assertEqual(request.call_count, 1)
                sleep.assert_not_called()
            response = mock.Mock(status_code=200, text='invalid json', headers={}, ok=True)
            with mock.patch.object(client.session, 'request', return_value=response) as request, \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                with self.assertRaises(RESTException):
                    client.get('/v1/config', dict, lambda _: {})
                self.assertEqual(request.call_count, 1)
                sleep.assert_not_called()
        finally:
            client.session.close()

    def test_mutations_do_not_retry_disconnect(self):
        for method in ('POST', 'DELETE'):
            with self.subTest(method=method), flaky_server(['disconnect']) as (uri, received), \
                    mock.patch('pypaimon.execution.python.rest.client.time.sleep') as sleep:
                client = HttpClient(uri)
                try:
                    with self.assertRaises(RESTException):
                        client._execute_request(method, uri + '/v1/table', data='{}', headers={})
                finally:
                    client.session.close()
                self.assertEqual(len(received), 1)
                sleep.assert_not_called()


class HttpClientTest(unittest.TestCase):
    def test_parse_error_response_with_valid_json(self):
        """Test parsing a valid error response JSON"""
        response_body = (
            '{"message": "Table not found", "code": 404, '
            '"resourceType": "table", "resourceName": "my_table"}'
        )
        error = _parse_error_response(response_body, 404)

        self.assertEqual(error.message, "Table not found")
        self.assertEqual(error.code, 404)
        self.assertEqual(error.resource_type, "table")
        self.assertEqual(error.resource_name, "my_table")

    def test_parse_error_response_uses_http_status_when_code_is_missing(self):
        response_body = (
            '{"message": "request failed", '
            '"resourceType": "TABLE", "resourceName": "db.t"}'
        )

        for status_code in (404, 409, 503):
            with self.subTest(status_code=status_code):
                error = _parse_error_response(response_body, status_code)

                self.assertEqual(error.message, "request failed")
                self.assertEqual(error.code, status_code)
                self.assertEqual(error.resource_type, "TABLE")
                self.assertEqual(error.resource_name, "db.t")

    def test_parse_error_response_preserves_explicit_zero_code(self):
        error = _parse_error_response('{"message": "request failed", "code": 0}', 500)

        self.assertEqual(error.code, 0)

    def test_parse_error_response_with_unparsable_json(self):
        # Test unparsable JSON with uppercase fields
        response_body = '{"Message":"Your request is denied as lack of ssl protect.","Code":"InvalidProtocol.NeedSsl"}'
        error = _parse_error_response(response_body, 403)
        self.assertEqual(error.message, response_body)
        self.assertEqual(error.code, 403)
        self.assertEqual(error.resource_type, '')
        self.assertEqual(error.resource_name, '')

        # Test plain text response
        response_body = "Internal Server Error: Database connection failed"
        error = _parse_error_response(response_body, 500)
        self.assertEqual(error.message, response_body)
        self.assertEqual(error.code, 500)
        self.assertEqual(error.resource_type, '')
        self.assertEqual(error.resource_name, '')

        # Test null body
        error = _parse_error_response(None, 500)
        self.assertEqual(error.message, "response body is null")
        self.assertEqual(error.code, 500)
        self.assertEqual(error.resource_type, '')
        self.assertEqual(error.resource_name, '')

    def test_execute_request_uses_http_status_for_typed_exception(self):
        client = HttpClient("http://localhost:8080")
        response_body = (
            '{"message": "request failed", '
            '"resourceType": "TABLE", "resourceName": "db.t"}'
        )
        cases = (
            (404, NoSuchResourceException),
            (409, AlreadyExistsException),
            (503, ServiceUnavailableException),
        )

        for status_code, exception_type in cases:
            with self.subTest(status_code=status_code):
                response = mock.Mock(
                    ok=False,
                    status_code=status_code,
                    text=response_body,
                    headers={},
                    url="http://localhost:8080/test",
                )
                response.request.method = "GET"

                with mock.patch.object(client.session, 'request', return_value=response):
                    with self.assertRaises(exception_type):
                        client._execute_request("GET", response.url)

    def test_deadline_post_preserves_timeout(self):
        client = HttpClient('http://localhost')
        try:
            with mock.patch.object(client.session, 'request') as request:
                with self.assertRaisesRegex(TimeoutError, 'deadline exceeded'):
                    client.post_with_response_type(
                        '/commit-lock/release', CommitLockRequest('uuid', 'writer'), None, lambda _: {},
                        deadline=time.monotonic() - 1)
                request.assert_not_called()
        finally:
            client.session.close()

    def test_deadline_post_preserves_truncated_forbidden_response(self):
        with flaky_server([(403, 'truncated', None)], {'x-request-id': 'lease-denied'}) as (uri, received):
            client = HttpClient(uri)
            try:
                with self.assertRaisesRegex(ForbiddenException, 'requestId:lease-denied'):
                    client.post_with_response_type(
                        '/commit-lock', CommitLockRequest('uuid', 'writer'), None, lambda _: {},
                        deadline=time.monotonic() + 5)
                self.assertEqual(len(received), 1)
            finally:
                client.session.close()


class HttpClientTimeoutTest(unittest.TestCase):
    """HttpClient passes its timeout to ``Session.request``.

    ``Session.timeout`` was previously set as an attribute, which the
    requests library does not honour — only ``Session.request(timeout=
    ...)`` does. This test pins the fix in place: every outgoing call
    must carry the configured ``(connect, read)`` tuple, otherwise the
    process would hang forever on a slow upstream.
    """

    def test_session_request_receives_timeout_tuple(self):
        client = HttpClient("http://localhost:8080")
        # 3-minute connect / read timeouts are the conservative default
        # documented on ``HttpClient``; pin them here so the value is
        # caught if someone changes them silently.
        self.assertEqual(client._timeout, (180, 180))

        with mock.patch.object(client.session, 'request') as req:
            req.return_value = mock.Mock(
                status_code=200, text='{}', headers={},
                json=lambda: {})
            client._execute_request('GET', 'http://localhost:8080/x')

        self.assertTrue(req.called, "session.request must be invoked")
        kwargs = req.call_args.kwargs
        self.assertEqual(
            kwargs.get('timeout'), client._timeout,
            "request must carry the timeout; Session.timeout is dead code")


if __name__ == '__main__':
    unittest.main()
