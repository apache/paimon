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
import threading
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.api.api_response import CommitLockResponse
from pypaimon.api.resource_paths import ResourcePaths
from pypaimon.api.rest_api import RESTApi
from pypaimon.api.rest_exception import (AlreadyExistsException, BadRequestException, ForbiddenException,
                                         NoSuchResourceException, NotAuthorizedException)
from pypaimon.catalog.rest.commit_lease import (
    RESTCommitLease, _CLEANUP_RELEASE_BUDGET_SECONDS)
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.snapshot.catalog_snapshot_commit import CatalogSnapshotCommit


def test_commit_lock_wire_format():
    api = RESTApi.__new__(RESTApi)
    api.client = Mock()
    api.resource_paths = ResourcePaths('warehouse')
    api.rest_auth_function = Mock()
    identifier = Identifier('my db', 't$branch_dev')
    path = '/v1/warehouse/databases/my+db/tables/t%24branch_dev/commit-lock'
    for renew in (False, True):
        api.acquire_commit_lock(identifier, 'uuid', 'writer', renew=renew)
        url, request, response, auth = api.client.post_with_response_type.call_args[0]
        assert url == path + ('/renew' if renew else '')
        assert auth is api.rest_auth_function
        assert json.loads(JSON.to_json(request)) == {'tableId': 'uuid', 'commitUser': 'writer'}
        assert JSON.from_json(
            '{"acquired":true,"commitUser":"writer","leaseMillis":60000,"expiresAtMillis":123}',
            response) == CommitLockResponse(True, 'writer', 60000)
    api.release_commit_lock(identifier, 'uuid', 'writer')
    api.client.post_with_response_type.assert_called_with(path + '/release', request, None, auth, deadline=None)


@pytest.fixture
def table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    # The lease protocol unit tests inject a Python CatalogSnapshotCommit.
    options = {'write.native.enabled': 'false', 'commit.native.enabled': 'false',
               'rest.commit.lock-enabled': 'true', 'rest.commit.retry-acquire-lock': 'true',
               'commit.max-retries': '2', 'commit.min-retry-wait': '1 ms'}
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options=options), False)
    return catalog.get_table('default.t')


def publish(table, catalog, callback=None):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        if callback is not None:
            commit.add_commit_callback(callback)
        writer.write_arrow(pa.table({'id': [1]}))
        messages = writer.prepare_commit()
        snapshot = CatalogSnapshotCommit(catalog, Identifier('default', 't'), 'uuid')
        with patch.object(table, 'new_snapshot_commit', return_value=snapshot), patch(
                'pypaimon.execution.native.write.commit.prepare_native_commit') as native:
            commit.commit(messages)
            native.assert_not_called()
    finally:
        writer.close()
        commit.close()


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native', [False, True])
def test_retry_refreshes_snapshot_under_lease(native_rest_catalog, monkeypatch, native):
    from pypaimon.tests.rest.rest_server import RESTCatalogServer

    catalog = native_rest_catalog
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options={
            'write.native.enabled': 'false', 'rest.commit.lock-enabled': 'true'}), False)
    table = catalog.get_table('default.t')
    retrying = table.copy({'rest.commit.retry-acquire-lock': 'true',
                           'commit.native.enabled': str(native).lower()})
    events = []
    handle = RESTCatalogServer._handle_table_resource

    def handle_request(server, method, path_parts, identifier, data, parameters):
        if path_parts[3:4] == ['commit-lock']:
            body = json.loads(data)
            events.append((method, '/'.join(path_parts[3:]), body))
            if len(path_parts) == 5:
                return '', 204
            return server._mock_response(CommitLockResponse(True, body['commitUser'], 60000), 200)
        if path_parts[3:4] == ['commit']:
            snapshot_id = json.loads(data)['snapshot']['id']
            if not events:
                events.append(('first', snapshot_id))
                concurrent = server._get_file_table(identifier).copy({'commit.native.enabled': 'false'})
                write(concurrent, 2)
            else:
                events.append(('publish', snapshot_id))
        if path_parts[3:4] == ['snapshot'] and events and events[-1][:2] == ('POST', 'commit-lock'):
            events.append(('refresh',))
        return handle(server, method, path_parts, identifier, data, parameters)

    monkeypatch.setattr(RESTCatalogServer, '_handle_table_resource', handle_request)

    def write(target, value):
        builder = target.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.table({'id': [value]}))
            commit.commit(writer.prepare_commit())
            if target is retrying:
                assert (commit._native_commit is not None) == native
        finally:
            writer.close()
            commit.close()

    write(retrying, 1)
    latest = table.snapshot_manager().get_latest_snapshot()
    assert latest.id == 2
    assert latest.total_record_count == 2
    body = {'tableId': table.catalog_environment.uuid, 'commitUser': latest.commit_user}
    assert events == [('first', 1), ('POST', 'commit-lock', body), ('refresh',),
                      ('publish', 2), ('POST', 'commit-lock/release', body)]


def test_optimistic_success(table):
    catalog = Mock()
    catalog.commit_snapshot.return_value = True
    publish(table, catalog)
    catalog.rest_api.acquire_commit_lock.assert_not_called()
    catalog.rest_api.release_commit_lock.assert_not_called()


def test_busy_does_not_publish_or_release_another_writers_lease(table):
    catalog = Mock()
    catalog.commit_snapshot.return_value = False
    catalog.rest_api.acquire_commit_lock.return_value = CommitLockResponse(False, 'other', 60000)
    with pytest.raises(TimeoutError, match='acquiring REST commit lease'):
        publish(table, catalog)
    assert catalog.commit_snapshot.call_count == 1
    assert catalog.rest_api.acquire_commit_lock.call_count == 2
    catalog.rest_api.release_commit_lock.assert_not_called()


@pytest.mark.parametrize('error', [
    BadRequestException('invalid'), NotAuthorizedException('unauthorized'), ForbiddenException('denied'),
    NoSuchResourceException('table', 't', 'missing'), AlreadyExistsException('table', 't', 'conflict'),
])
def test_explicit_rejection_at_deadline_does_not_release(error):
    api = Mock()
    api.acquire_commit_lock.side_effect = error
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    with patch('pypaimon.catalog.rest.commit_lease.time') as timer:
        timer.monotonic.side_effect = [0.0, 1.0]
        with pytest.raises(type(error)) as caught:
            lease.acquire(deadline=1.0)
    assert caught.value is error
    api.release_commit_lock.assert_not_called()


def test_renewal_and_release():
    api = Mock()
    renewed = threading.Event()

    def acquire(*args, renew=False, **kwargs):
        if renew:
            renewed.set()
        return CommitLockResponse(True, 'writer', 600)

    api.acquire_commit_lock.side_effect = acquire
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    assert lease.acquire()
    try:
        assert renewed.wait(3)
        lease.check_valid()
    finally:
        lease.close()
    api.release_commit_lock.assert_called_once_with('t', 'uuid', 'writer')
    with pytest.raises(RuntimeError, match='lease is closed'):
        lease.check_valid()


def test_no_lease_without_opt_in(table):
    catalog = Mock()
    catalog.commit_snapshot.side_effect = [False, True]
    publish(table.copy({'rest.commit.retry-acquire-lock': 'false', 'commit.native.enabled': 'false'}), catalog)
    assert catalog.commit_snapshot.call_count == 2
    catalog.rest_api.acquire_commit_lock.assert_not_called()


def test_requires_table_capability(table):
    catalog = Mock()
    with pytest.raises(ValueError, match='rest.commit.lock-enabled'):
        publish(table.copy({'rest.commit.lock-enabled': 'false'}), catalog)
    catalog.commit_snapshot.assert_not_called()


def test_invalid_grant_is_released(table):
    catalog = Mock()
    catalog.commit_snapshot.return_value = False
    catalog.rest_api.acquire_commit_lock.return_value = CommitLockResponse(True, 'wrong', 60000)
    with pytest.raises(RuntimeError, match='Invalid REST commit lease'):
        publish(table, catalog)
    assert catalog.commit_snapshot.call_count == 1
    catalog.rest_api.release_commit_lock.assert_called_once()
    assert catalog.rest_api.release_commit_lock.call_args[0] == catalog.rest_api.acquire_commit_lock.call_args[0]


def test_lost_lease_prevents_publication(table):
    catalog = Mock()
    catalog.commit_snapshot.return_value = False
    catalog.rest_api.acquire_commit_lock.side_effect = (
        lambda identifier, uuid, user, **kwargs: CommitLockResponse(True, user, 60000))
    with patch.object(RESTCommitLease, 'check_valid', side_effect=[None, RuntimeError('expired')]):
        with pytest.raises(RuntimeError, match='expired'):
            publish(table, catalog)
    assert catalog.commit_snapshot.call_count == 1
    catalog.rest_api.release_commit_lock.assert_called_once()


def test_uncertain_publication_is_not_repeated(table):
    local = table.new_snapshot_commit()
    catalog = Mock()

    def publish_then_disconnect(identifier, uuid, base, snapshot, stats):
        assert local.commit(base, snapshot, stats)
        raise OSError('response lost')

    catalog.commit_snapshot.side_effect = publish_then_disconnect
    catalog.rest_api.acquire_commit_lock.side_effect = (
        lambda identifier, uuid, user, **kwargs: CommitLockResponse(True, user, 60000))
    catalog.rest_api.release_commit_lock.side_effect = OSError('release failed')
    publish(table, catalog)
    assert catalog.commit_snapshot.call_count == 1
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    catalog.rest_api.release_commit_lock.assert_called_once()


def test_renewal_failure_invalidates_grant():
    api = Mock()
    api.acquire_commit_lock.side_effect = [CommitLockResponse(True, 'writer', 300), OSError('renew failed')]
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    assert lease.acquire()
    try:
        lease._worker.join(timeout=3)
        with pytest.raises(RuntimeError, match='renewal failed'):
            lease.check_valid()
    finally:
        lease.close()
    api.release_commit_lock.assert_called_once()


def test_grant_after_commit_timeout_is_released(table):
    catalog = Mock()
    catalog.commit_snapshot.return_value = False
    clock = Mock(return_value=100.0)

    def delayed_grant(identifier, uuid, user, **kwargs):
        clock.return_value += 2
        return CommitLockResponse(True, user, 60000)

    catalog.rest_api.acquire_commit_lock.side_effect = delayed_grant
    with patch('pypaimon.execution.python.write.file_store_commit.time') as timer, \
            patch('pypaimon.catalog.rest.commit_lease.time') as lease_timer:
        lease_timer.monotonic = clock
        timer.monotonic = clock
        timer.time.return_value = 100.0
        with pytest.raises(TimeoutError, match='Timed out acquiring'):
            publish(table.copy({'commit.timeout': '1 s'}), catalog)
    assert catalog.commit_snapshot.call_count == 1
    catalog.rest_api.release_commit_lock.assert_called_once()
    assert catalog.rest_api.release_commit_lock.call_args[1]['deadline'] == pytest.approx(
        102.0 + _CLEANUP_RELEASE_BUDGET_SECONDS)


def test_close_does_not_wait_for_stalled_renewal():
    api = Mock()
    renewing = threading.Event()
    resume = threading.Event()
    released = threading.Event()

    def acquire(*args, renew=False, **kwargs):
        if renew:
            renewing.set()
            resume.wait(5)
        return CommitLockResponse(True, 'writer', 300)

    api.acquire_commit_lock.side_effect = acquire
    api.release_commit_lock.side_effect = lambda *args: released.set()
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    assert lease.acquire()
    closer = threading.Thread(target=lease.close)
    try:
        assert renewing.wait(3)
        closer.start()
        assert released.wait(1)
    finally:
        resume.set()
        lease._worker.join(timeout=3)
        if closer.ident is not None:
            closer.join(timeout=3)
        lease.close()
    api.release_commit_lock.assert_called_once()
    assert api.acquire_commit_lock.call_count == 2


@pytest.mark.parametrize('failed_cas', [False, True])
def test_rewrite_preserves_lease_requirement(table, failed_cas):
    from pypaimon.execution.python.write.file_store_commit import (
        CommitFailRetryResult, FileStoreCommit, RewriteResult, RowIdRewriteResult, SuccessResult)

    catalog = Mock()
    catalog.rest_api.acquire_commit_lock.side_effect = (
        lambda identifier, uuid, user, **kwargs: CommitLockResponse(True, user, 60000))
    snapshot = CatalogSnapshotCommit(catalog, Identifier('default', 't'), 'uuid')
    commit = FileStoreCommit(snapshot, table, 'writer')
    latest = Mock(id=7)
    commit.snapshot_manager = Mock()
    commit.snapshot_manager.get_latest_snapshot.return_value = latest
    results = [RewriteResult(RowIdRewriteResult([Mock()], 1)), SuccessResult()]
    if failed_cas:
        results.insert(0, CommitFailRetryResult(latest))
    commit._try_commit_once = Mock(side_effect=results)
    commit._try_commit('APPEND', 1, lambda snapshot: [Mock()])
    held = [kwargs['lease'] is not None for _, kwargs in commit._try_commit_once.call_args_list]
    assert held == ([False, True, True] if failed_cas else [False, False])
    assert catalog.rest_api.release_commit_lock.call_count == sum(held)


@pytest.mark.parametrize('response_lost', [True, False])
def test_release_before_callback(table, response_lost):
    local = table.new_snapshot_commit()
    catalog = Mock()
    events = []

    def attempt(identifier, uuid, base, snapshot, stats):
        if response_lost:
            assert local.commit(base, snapshot, stats)
            raise OSError('response lost')
        return bool(events)

    def acquire(identifier, uuid, user, **kwargs):
        events.append('acquire')
        return CommitLockResponse(True, user, 60000)

    catalog.commit_snapshot.side_effect = attempt
    catalog.rest_api.acquire_commit_lock.side_effect = acquire
    catalog.rest_api.release_commit_lock.side_effect = lambda *args, **kwargs: events.append('release')
    callback = Mock()
    callback.call.side_effect = lambda context: events.append('callback')
    publish(table, catalog, callback)
    assert events == ['acquire', 'release', 'callback']
    assert (catalog.rest_api.release_commit_lock.call_args[1]['deadline']
            == catalog.rest_api.acquire_commit_lock.call_args[1]['deadline'])


@pytest.mark.parametrize('elapsed', [1.1, 0.9995])
def test_busy_lease_limits_backoff_to_remaining_budget(table, elapsed):
    catalog = Mock()
    catalog.commit_snapshot.return_value = False
    with patch('pypaimon.execution.python.write.file_store_commit.time') as timer:
        timer.time.return_value = 100.0
        timer.monotonic.return_value = 100.0

        def busy(*args, **kwargs):
            timer.monotonic.return_value = 100.0 + elapsed
            return CommitLockResponse(False)

        def sleep(seconds):
            timer.monotonic.return_value += seconds

        timer.sleep.side_effect = sleep
        catalog.rest_api.acquire_commit_lock.side_effect = busy
        with pytest.raises(TimeoutError):
            publish(table.copy({'commit.timeout': '1 s'}), catalog)
        waits = [args[0] for args, _ in timer.sleep.call_args_list][1:]
        assert sum(waits) <= max(0, 1 - elapsed) + 1e-9
        catalog.rest_api.acquire_commit_lock.assert_called_once()


@pytest.mark.parametrize('value', ['false', '0', 'true', 0, 1, None])
def test_malformed_acquired_flag(value):
    api = Mock()
    grant = JSON.from_json(json.dumps({
        'acquired': value, 'commitUser': 'writer', 'leaseMillis': 60000,
    }), CommitLockResponse)
    api.acquire_commit_lock.return_value = grant
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    try:
        with pytest.raises(RuntimeError, match='Invalid REST commit lease'):
            lease.acquire()
    finally:
        lease.close()


def test_renewal_rejects_string_false():
    api = Mock()
    api.acquire_commit_lock.side_effect = [
        CommitLockResponse(True, 'writer', 300), CommitLockResponse('false', 'writer', 300)]
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    assert lease.acquire()
    try:
        lease._worker.join(timeout=1)
        with pytest.raises(RuntimeError, match='renewal failed') as error:
            lease.check_valid()
        assert 'Invalid REST commit lease' in str(error.value.__cause__)
    finally:
        lease.close()


@pytest.mark.parametrize('slow', ['acquire', 'stream', 'release', 'sign-acquire', 'sign-release'])
def test_lease_rpc_respects_commit_timeout(table, slow):
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from pypaimon.api.client import HttpClient

    requested = threading.Event()
    releasing = threading.Event()
    returned = threading.Event()
    resume = threading.Event()
    acquire_done = threading.Event()
    stream_done = threading.Event()
    release_done = threading.Event()
    signer_done = threading.Event()

    signers = []

    def sign(params):
        operation = 'release' if params.path.endswith('/release') else 'acquire'
        if slow == 'sign-' + operation:
            signers.append(threading.current_thread())
            resume.wait(1.5)
            signer_done.set()
        return {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            try:
                if self.path.endswith('/release'):
                    releasing.set()
                    resume.wait(1.5)
                    release_done.set()
                    self.send_response(204)
                    self.end_headers()
                    return

                requested.set()
                if slow == 'acquire':
                    resume.wait(1.5)
                    acquire_done.set()
                self.send_response(200)
                self.end_headers()
                if slow == 'stream':
                    # Each read finishes within the socket timeout, but the
                    # complete grant arrives after the commit deadline.
                    for _ in range(25):
                        self.wfile.write(b' ')
                        self.wfile.flush()
                        if returned.wait(0.1):
                            return
                    stream_done.set()
                if slow != 'acquire':
                    self.wfile.write(json.dumps({
                        'acquired': True, 'commitUser': body['commitUser'], 'leaseMillis': 60000,
                    }).encode())
                else:
                    self.wfile.write(b'{"acquired":false}')
            except OSError:
                pass  # The client timed out before the server responded.

    with HTTPServer(('127.0.0.1', 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        api = RESTApi.__new__(RESTApi)
        api.client = HttpClient('http://127.0.0.1:{}'.format(server.server_port))
        api.client.session.trust_env = False
        api.resource_paths = ResourcePaths('warehouse')
        api.rest_auth_function = sign
        catalog = Mock(rest_api=api)
        catalog.commit_snapshot.side_effect = [False, True]
        try:
            target = table.copy({'commit.timeout': '1 s'})
            if slow in ('release', 'sign-release'):
                callback = Mock()
                publish(target, catalog, callback)
                callback.call.assert_called_once()
            else:
                with pytest.raises(TimeoutError, match='Timed out acquiring'):
                    publish(target, catalog)
            # Before releasing the slow path, it must not have completed: the
            # client returned without waiting for the whole RPC.
            if slow == 'acquire':
                assert not acquire_done.is_set()
            elif slow == 'stream':
                assert not stream_done.is_set()
            elif slow == 'release':
                assert not release_done.is_set()
            if slow.startswith('sign-'):
                assert not signer_done.is_set()
            returned.set()
            if slow.startswith('sign-'):
                assert len(signers) == 1
                resume.set()
                signers[0].join(timeout=3)
                assert not signers[0].is_alive()
            assert requested.is_set() == (slow != 'sign-acquire')
            if slow == 'sign-release':
                assert not releasing.is_set()
            elif slow != 'acquire':
                assert releasing.wait(0.5)
            assert catalog.commit_snapshot.call_count == (2 if slow in ('release', 'sign-release') else 1)
        finally:
            resume.set()
            server.shutdown()
            worker.join(timeout=3)
            api.client.session.close()


@pytest.mark.parametrize('received, valid', [(0.31, True), (0.41, False)])
def test_renewal_checks_new_deadline(received, valid):
    api = Mock()
    lease = RESTCommitLease(api, 't', 'uuid', 'writer')
    lease._lease_millis = 300
    lease._deadline = 0.3
    lease._stop = Mock()
    lease._stop.wait.side_effect = [False, True]
    lease._stop.is_set.return_value = False
    clock = Mock(return_value=0.1)

    def renew(*args, **kwargs):
        clock.return_value = received
        return CommitLockResponse(True, 'writer', 300)

    api.acquire_commit_lock.side_effect = renew
    with patch('pypaimon.catalog.rest.commit_lease.time') as timer:
        timer.monotonic = clock
        lease._renew()
        if valid:
            lease.check_valid()
            assert lease._deadline == pytest.approx(0.4)
        else:
            with pytest.raises(RuntimeError, match='renewal failed'):
                lease.check_valid()


def test_redirected_release_warns_without_retrying_commit(table, caplog):
    from pypaimon.api.client import HttpClient
    from pypaimon.tests.rest.client_test import flaky_server

    headers = {'Location': '/redirected-release', 'x-request-id': 'lease-redirect'}
    with flaky_server([307, 200], headers) as (uri, received):
        api = RESTApi.__new__(RESTApi)
        api.client = HttpClient(uri)
        api.resource_paths = ResourcePaths('warehouse')
        api.rest_auth_function = lambda params: {}
        api.acquire_commit_lock = lambda identifier, uuid, user, **kwargs: CommitLockResponse(True, user, 60000)
        catalog = Mock(rest_api=api)
        catalog.commit_snapshot.side_effect = [False, True]
        callback = Mock()
        try:
            publish(table.copy({'commit.timeout': '5 s'}), catalog, callback)
        finally:
            api.client.session.close()

    assert received == [('/v1/warehouse/databases/default/tables/t/commit-lock/release', None)]
    assert 'Failed to release REST commit lease' in caplog.text
    assert 'HTTP 307' in caplog.text
    assert 'requestId:lease-redirect' in caplog.text
    assert catalog.commit_snapshot.call_count == 2
    callback.call.assert_called_once()
