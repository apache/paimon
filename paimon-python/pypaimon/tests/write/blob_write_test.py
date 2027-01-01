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

"""Blob Arrow writes must retain row identity across physical file rolls."""

import io
from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import is_native_writer, message_files
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.row.blob import Blob, BlobDescriptor
from pypaimon.table.row.generic_row import GenericRow

pytestmark = pytest.mark.execution_defaults


_SCHEMA = pa.schema([('id', pa.int32()), ('large', pa.large_binary()), ('small', pa.large_binary())])


def _table(tmp_path, options=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('db', True)
    settings = {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                'target-file-row-num': '2',
                'blob.target-file-size': '32 B', 'file-index.bloom-filter.columns': 'id',
                'file-index.bloom-filter.id.items': '10', 'file-index.in-manifest-threshold': '0 B'}
    settings.update(options or {})
    fields = [DataField(0, 'id', AtomicType('INT')),
              DataField(1, 'large', AtomicType('BLOB')), DataField(2, 'small', AtomicType('BLOB'))]
    catalog.create_table('db.t', Schema(fields=fields, options=settings), False)
    return catalog.get_table('db.t')


def _data(start=0):
    return pa.table({'id': [start, start + 1],
                     'large': [bytes([start + 1]) * 40, None],
                     'small': [b'', b'abc']}, schema=_SCHEMA)


def _read(table):
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                side_effect=AssertionError('Python read fallback')
            ))
        return sorted(read.to_arrow(plan.splits()).to_pylist(), key=lambda row: row['id'])


@pytest.mark.parametrize('native', [False, True])
def test_payload_with_blob_view_prefix_is_opaque(tmp_path, native):
    if native:
        pytest.importorskip('pypaimon_rust.datafusion')
    from pypaimon.common.identifier import Identifier
    from pypaimon.table.row.blob import BlobViewStruct

    _table(tmp_path, {'blob-as-descriptor': 'false'})
    table = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse'),
                                   'native.enabled': native}).get_table('db.t')
    view = BlobViewStruct(Identifier.from_string('db.source'), 7, 15).serialize()
    data = pa.table({'id': [1, 2], 'large': [view, view[:9]], 'small': [None, b'']}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    read = table.new_read_builder().with_projection(['large', 'id', 'large'])
    result = {row.get_field(1): (row.get_blob(0).to_data(), row.get_blob(2).to_data())
              for row in read.new_read().to_iterator(read.new_scan().plan())}
    assert result == {1: (view, view), 2: (view[:9], view[:9])}


def test_native_view_without_catalog_preserves_unresolved_references(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    from contextlib import closing
    from pypaimon.common.identifier import Identifier
    from pypaimon.table.row.blob import BlobViewStruct
    from pypaimon.table.table import Table

    table = _table(tmp_path, {'blob-view-field': 'large'})
    view = BlobViewStruct(Identifier.from_string('db.source'), 7, 15)
    data = pa.table({'id': [1], 'large': [view.serialize()], 'small': [None]}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    standalone = Table.from_path(table.location(), {'native.enabled': True})
    for descriptor in ('true', 'false'):
        read = standalone.copy({'blob-as-descriptor': descriptor}).new_read_builder()
        read.with_projection(['large', 'id', 'large'])
        with closing(read.new_read().to_iterator(read.new_scan().plan())) as rows:
            row = next(rows)
            assert row.get_blob(0).view_struct == row.get_blob(2).view_struct == view


@pytest.mark.parametrize('method_name', ['to_arrow', 'to_arrow_batch_reader'])
@pytest.mark.parametrize('split_count, blob_parallelism', [
    (1, None), (16, None), (128, None), (1, 1), (16, 8),
])
def test_blob_default_and_overrides_reach_core(
        tmp_path, method_name, split_count, blob_parallelism):
    from unittest.mock import Mock

    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(_data())
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    read_builder = table.new_read_builder()
    splits = read_builder.new_scan().plan().splits()
    assert len(splits) == 1
    # Repeated real splits exercise Core grouping with fewer/more splits than
    # its BLOB worker budget, without manufacturing storage metadata.
    splits = splits * split_count
    read = read_builder.new_read()
    execution = Mock(wraps=read._execution)
    with patch.object(read, '_execution', execution), \
            patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                  side_effect=AssertionError('Python fallback')):
        result = getattr(read, method_name)(
            splits, parallelism=128, blob_parallelism=blob_parallelism)
        if method_name != 'to_arrow':
            result = result.read_all()
    expected = _data().to_pylist() * split_count
    assert sorted(result.to_pylist(), key=lambda row: row['id']) == sorted(
        expected, key=lambda row: row['id'])
    execution.read_arrow.assert_called_once()
    assert execution.read_arrow.call_args[1]['blob_parallelism'] == blob_parallelism


def _physical_files(tmp_path):
    return {path for path in tmp_path.rglob('*')
            if path.is_file() and path.suffix in ('.parquet', '.blob', '.index')}


@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('optimize', [False, True])
def test_blob_stream_rolls_and_reuses_writer(tmp_path, external, optimize):
    options = {'data-evolution.write-cols-optimization.enabled': str(optimize).lower()}
    if external:
        options.update({'data-file.external-paths': (tmp_path / 'external').as_uri(),
                        'data-file.external-paths.strategy': 'entropy-inject'})
    table = _table(tmp_path, options)
    builder = table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    expected = []
    try:
        assert is_native_writer(writer)
        for identifier in (1, 2):
            for start in range((identifier - 1) * 6, identifier * 6, 2):
                data = _data(start)
                writer.write_arrow(data)
                expected.extend(data.to_pylist())
            messages = writer.prepare_commit(identifier)
            files = [file for message in messages for file in message_files(message)]
            normal = [file for file in files if file.file_name.endswith('.parquet')]
            assert len(normal) == 3
            assert all(file.row_count == 2 and file.extra_files for file in normal)
            assert all(file.write_cols == (None if optimize else ['id']) for file in normal)
            assert all((file.min_sequence_number, file.max_sequence_number) == (0, file.row_count - 1)
                       for file in files)
            assert all(bool(file.external_path) == external for file in files)
            # Each normal file owns the following Blob files until the next normal file.
            groups = []
            for file in files:
                if file.file_name.endswith('.parquet'):
                    groups.append({'large': [], 'small': []})
                else:
                    groups[-1][file.write_cols[0]].append(file.row_count)
            assert groups == [{'large': [1, 1], 'small': [2]}] * 3
            commit.commit(messages, identifier)
            assert is_native_writer(writer)
            assert _read(table) == expected
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('action', ['abort', 'close', 'failed-write'])
def test_blob_cleanup_includes_completed_groups(tmp_path, external, action):
    options = {}
    if external:
        options.update({'data-file.external-paths': (tmp_path / 'external').as_uri(),
                        'data-file.external-paths.strategy': 'entropy-inject'})
    table = _table(tmp_path, options)
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(_data())
        completed = _physical_files(tmp_path)
        assert {path.suffix for path in completed} == {'.parquet', '.blob', '.index'}
        if action == 'failed-write':
            missing = BlobDescriptor(str(tmp_path / 'missing'), 0, 40).serialize()
            with pytest.raises(Exception, match='missing'):
                writer.write_arrow(pa.table({'id': [2], 'large': [missing], 'small': [b'ok']},
                                            schema=_SCHEMA))
        else:
            # Leave another normal group open when aborting/closing.
            writer.write_arrow(_data(2).slice(0, 1))
            getattr(writer, action)()
        assert not _physical_files(tmp_path)
        assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        writer.close()


@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('stream', [False, True])
def test_blob_abort_preserves_prepared_and_removes_outstanding_files(tmp_path, external, stream):
    options = {'data-file.path-directory': 'data/nested'}
    if external:
        options['data-file.external-paths'] = (tmp_path / 'external').as_uri()
    table = _table(tmp_path, options)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        assert is_native_writer(writer)
        for identifier in range(1, 3 if stream else 2):
            writer.write_arrow(_data(identifier * 2))
            messages = writer.prepare_commit(identifier) if stream else writer.prepare_commit()
            assert messages
        prepared = _physical_files(tmp_path)
        assert {path.suffix for path in prepared} == {'.parquet', '.blob', '.index'}
        writer.write_arrow(_data(6))
        assert _physical_files(tmp_path) > prepared
        writer.abort()
        writer.abort()
        assert _physical_files(tmp_path) == prepared
        assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        writer.close()


@pytest.mark.parametrize('external', [False, True])
def test_blob_close_releases_prepared_files_to_committer(tmp_path, external):
    options = {'data-file.external-paths': (tmp_path / 'external').as_uri()} if external else {}
    table = _table(tmp_path, options)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(_data())
        messages = writer.prepare_commit()
        prepared = _physical_files(tmp_path)
        assert prepared
        writer.close()
        writer.abort()
        assert _physical_files(tmp_path) == prepared
        commit.commit(messages)
        assert _read(table) == _data().to_pylist()
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('commit_native_option', [False, True])
def test_blob_stream_abort_preserves_all_prepared_files(tmp_path, external, commit_native_option):
    options = {}
    if external:
        options['data-file.external-paths'] = (tmp_path / 'external').as_uri()
    table = _table(tmp_path, options)
    builder = table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(_data())
        commit.commit(writer.prepare_commit(1), 1)
        submitted = _physical_files(tmp_path)
        writer.write_arrow(_data(2))
        assert writer.prepare_commit(2)
        prepared = _physical_files(tmp_path)
        assert prepared > submitted
        writer.write_arrow(_data(4))
        assert _physical_files(tmp_path) > submitted
        writer.abort()
        assert _physical_files(tmp_path) == prepared
        assert _read(table) == _data().to_pylist()
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('published', [False, True])
def test_blob_abort_preserves_files_after_commit_exception(tmp_path, published):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(_data())
        messages = writer.prepare_commit()
        prepared = _physical_files(tmp_path)
        from pypaimon_rust import BatchTableCommit as RustBatchTableCommit
        original_commit = RustBatchTableCommit.commit

        def fail_commit(*args, **kwargs):
            if published:
                original_commit(*args, **kwargs)
            raise RuntimeError('Commit outcome is unknown')

        with patch.object(RustBatchTableCommit, 'commit', fail_commit):
            with pytest.raises(RuntimeError, match='Commit outcome is unknown'):
                commit.commit(messages)
        writer.abort()
        assert _physical_files(tmp_path) == prepared
        assert (table.snapshot_manager().get_latest_snapshot() is not None) == published
        if published:
            assert _read(table) == _data().to_pylist()
    finally:
        writer.close()
        commit.close()


class _StreamingBlob(Blob):
    def __init__(self, data):
        self.data = data
        self.opened = False

    def to_data(self):
        raise AssertionError('Blob must stay streaming')

    def to_descriptor(self):
        raise RuntimeError('No descriptor')

    def new_input_stream(self):
        self.opened = True
        return io.BytesIO(self.data)


def test_blob_object_rows_keep_native_writer(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    blob = _StreamingBlob(b'stream')
    try:
        assert is_native_writer(writer)
        writer.write_row(GenericRow([0, b'bytes', None], table.fields))
        writer.write_row(GenericRow([1, blob, None], table.fields))
        writer.write_arrow(_data(2))
        assert is_native_writer(writer)
        commit.commit(writer.prepare_commit())
        assert blob.opened
        expected = [{'id': 0, 'large': b'bytes', 'small': None},
                    {'id': 1, 'large': b'stream', 'small': None}] + _data(2).to_pylist()
        assert _read(table) == expected
    finally:
        writer.close()
        commit.close()


def test_blob_object_rows_mix_with_native_arrow_writes(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    blob = _StreamingBlob(b'stream')
    try:
        writer.write_arrow(_data())
        writer.write_row(GenericRow([2, blob, None], table.fields))
        assert blob.opened
        assert is_native_writer(writer)
        commit.commit(writer.prepare_commit())
        assert _read(table) == _data().to_pylist() + [
            {'id': 2, 'large': b'stream', 'small': None}]
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('trailing', [b'', b'padding'])
def test_inline_descriptors_keep_v1_v2_and_null_semantics(tmp_path, trailing):
    source = tmp_path / 'source'
    source.write_bytes(b'prefix-payload-suffix')
    v2 = BlobDescriptor(str(source), 7, 7).serialize()
    v1 = bytes([1]) + v2[9:] + trailing
    v2 += trailing
    table = _table(tmp_path, {'blob-descriptor-field': 'large'})
    data = pa.table({'id': [0, 1, 2], 'large': [v1, v2, None], 'small': [b'a', None, b'']}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert is_native_writer(writer) == isinstance(table, RustTable)
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    expected = data.to_pylist()
    expected[0]['large'] = expected[1]['large'] = b'payload'
    assert _read(table) == expected
    assert _read(table.copy({'blob-as-descriptor': 'true'}))[0]['large'] == v1


@pytest.fixture
def http_blob_uri():
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path == '/large':
                self.send_response(200)
                self.send_header('Content-Length', str(7 + 18 * 1024 * 1024))
                self.end_headers()
                self.wfile.write(b'prefix-')
                for _ in range(18):
                    self.wfile.write(b'x' * 1024 * 1024)
                return
            if self.path in ('/gzip', '/deflate'):
                import gzip
                import zlib
                payload = b'prefix-payload'
                body = gzip.compress(payload) if self.path == '/gzip' else zlib.compress(payload)
                self.send_response(200)
                self.send_header('Content-Encoding', self.path[1:])
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == '/missing':
                self.send_error(404)
                return
            # Deliberately ignore Range and omit Content-Length. Native must
            # stream past the prefix and determine EOF for length=-1.
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'prefix-payload')

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield 'http://127.0.0.1:{}'.format(server.server_port), requests
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


@pytest.mark.parametrize('method_name', ['to_arrow', 'to_arrow_batch_reader'])
def test_blob_default_limit_reads_only_selected_http_payload(
        tmp_path, http_blob_uri, method_name):
    uri, requests = http_blob_uri
    table = _table(tmp_path, {'blob-descriptor-field': 'large'})
    selected = BlobDescriptor(uri + '/payload', 7, 7).serialize()
    missing = BlobDescriptor(uri + '/missing', 0, 7).serialize()
    data = pa.table({'id': [0, 1, 2], 'large': [missing, selected, missing],
                     'small': [None, None, None]}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    builder = table.new_read_builder().with_limit(1)
    builder.with_filter(builder.new_predicate_builder().greater_than('id', 0))
    splits = builder.new_scan().plan().splits()
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
               side_effect=AssertionError('Python fallback')):
        result = getattr(builder.new_read(), method_name)(splits, parallelism=128)
        if method_name != 'to_arrow':
            result = result.read_all()
    assert result.to_pylist() == [{'id': 1, 'large': b'payload', 'small': None}]
    assert requests == ['/payload']


@pytest.fixture
def throttled_http_blob_uri():
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Event, Lock, Thread
    from time import monotonic, sleep

    lock = Lock()
    rejected = Event()
    state = {'active': 0, 'peak': 0, 'throttled': 0, 'requests': {}, 'hold': True}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            with lock:
                state['requests'].setdefault(self.path, []).append(monotonic())
                if state['active'] >= 4:
                    state['throttled'] += 1
                    limited = True
                else:
                    state['active'] += 1
                    state['peak'] = max(state['peak'], state['active'])
                    limited = False
            if limited:
                self.send_response(429)
                self.send_header('Retry-After', '1')
                self.send_header('Content-Length', '0')
                self.end_headers()
                rejected.set()
                return
            try:
                # Hold the first successful requests until another request is
                # throttled, making the concurrency regression deterministic.
                if state['hold'] and not rejected.wait(5):
                    self.send_error(503)
                    return
                if not state['hold']:
                    sleep(0.05)
                body = b'prefix-' + ('img%02d' % int(self.path[1:])).encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            finally:
                with lock:
                    state['active'] -= 1

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        request_queue_size = 32

    server = Server(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield 'http://127.0.0.1:{}'.format(server.server_port), state
    finally:
        rejected.set()
        server.shutdown()
        thread.join()
        server.server_close()


@pytest.mark.parametrize('method_name', ['to_arrow', 'to_arrow_batch_reader', 'scan_serial'])
def test_blob_default_handles_throttled_http_origin(
        tmp_path, throttled_http_blob_uri, method_name):
    uri, state = throttled_http_blob_uri
    state['hold'] = method_name != 'scan_serial'
    table = _table(tmp_path, {'blob-descriptor-field': 'large',
                              'target-file-row-num': '100'})
    data = pa.table({'id': list(range(8)),
                     'large': [BlobDescriptor(uri + '/%d' % i, 7, 5).serialize() for i in range(8)],
                     'small': [None] * 8}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    assert len(splits) == 1
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
               side_effect=AssertionError('Python fallback')):
        if method_name == 'scan_serial':
            from pypaimon.multimodal.query import ScanQuery
            result = ScanQuery(table).to_arrow(blob_parallelism=1)
        else:
            result = getattr(builder.new_read(), method_name)(splits)
            if method_name != 'to_arrow':
                result = result.read_all()
    assert result.to_pylist() == [
        {'id': i, 'large': ('img%02d' % i).encode(), 'small': None} for i in range(8)]
    if method_name == 'scan_serial':
        assert state['throttled'] == 0
        assert all(len(times) == 1 for times in state['requests'].values())
        return
    assert state['peak'] == 4
    assert state['throttled'] > 0
    retries = [times for times in state['requests'].values() if len(times) > 1]
    assert retries
    assert all(times[1] - times[0] >= 1 for times in retries)


@pytest.mark.parametrize('encoding', ['payload', 'gzip', 'deflate'])
@pytest.mark.parametrize('inline', [False, True])
@pytest.mark.parametrize('length', [3, -1])
def test_http_descriptors_follow_uri_scheme(tmp_path, http_blob_uri, inline, length, encoding):
    uri, _ = http_blob_uri
    options = {}
    if inline:
        options['blob-descriptor-field'] = 'large'
    table = _table(tmp_path, options)
    descriptor = BlobDescriptor(uri + '/' + encoding, 7, length).serialize()
    data = pa.table({'id': [0], 'large': [descriptor], 'small': [None]}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert is_native_writer(writer) == isinstance(table, RustTable)
        # Write a preceding local payload to ensure HTTP input works after
        # native ownership is established, without any late fallback.
        prior = data if inline else _data(1)
        writer.write_arrow(prior)
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
        if isinstance(table, RustTable):
            assert is_native_writer(writer)
        expected = [{'id': 0, 'large': b'pay' if length == 3 else b'payload', 'small': None}]
        expected += expected if inline else prior.to_pylist()
        assert _read(table) == expected
    finally:
        writer.close()
        commit.close()


def test_http_descriptor_failure_cleans_native_files(tmp_path, http_blob_uri):
    uri, _ = http_blob_uri
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(_data())
        descriptor = BlobDescriptor(uri + '/missing', 0, 5).serialize()
        with pytest.raises(Exception, match='404'):
            writer.write_arrow(pa.table({'id': [2], 'large': [descriptor], 'small': [None]}, schema=_SCHEMA))
        assert not _physical_files(tmp_path)
    finally:
        writer.close()


def test_large_http_descriptor_uses_one_stream_for_all_copy_chunks(tmp_path, http_blob_uri):
    uri, requests = http_blob_uri
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    length = 18 * 1024 * 1024  # More than two native 8 MiB copy buffers.
    descriptor = BlobDescriptor(uri + '/large', 7, length).serialize()
    try:
        writer.write_arrow(pa.table({'id': [0], 'large': [descriptor], 'small': [None]}, schema=_SCHEMA))
        commit.commit(writer.prepare_commit())
        assert requests == ['/large']
        assert _read(table) == [{'id': 0, 'large': b'x' * length, 'small': None}]
    finally:
        writer.close()
        commit.close()


def test_blob_row_target_rolls_normal_files_at_batch_boundaries(tmp_path):
    table = _table(tmp_path, {'target-file-row-num': '3', 'blob.target-file-size': '10 MB'})
    data = pa.table({'id': list(range(7)), 'large': [b'a'] * 7, 'small': [None] * 7}, schema=_SCHEMA)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        messages = writer.prepare_commit()
        files = [file for message in messages for file in message_files(message)]
        assert [file.row_count for file in files if file.file_name.endswith('.parquet')] == [7]
        for name in ('large', 'small'):
            assert [file.row_count for file in files if file.write_cols == [name]] == [3, 3, 1]
        commit.commit(messages)
        assert _read(table) == data.to_pylist()
    finally:
        writer.close()
        commit.close()


def test_iterator_blob_keeps_table_storage_after_reader_closes(tmp_path):
    from contextlib import closing

    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
        writer.write_arrow(_data())
        commit.commit(writer.prepare_commit())

    table = table.copy({'blob-as-descriptor': 'true'})
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    with closing(builder.new_read().to_iterator(splits)) as rows:
        blob = next(rows).get_blob(1)
    assert blob.to_descriptor().length == 40
    from pypaimon.execution.native.file_io import RustFileIO
    assert isinstance(blob.uri_reader.file_io, RustFileIO)
    with patch.object(RustFileIO, 'open_blob', autospec=True,
                      side_effect=RustFileIO.open_blob) as open_blob:
        assert blob.to_data() == bytes([1]) * 40
        descriptor = blob.to_descriptor()
        open_blob.assert_called_once_with(blob.uri_reader.file_io, descriptor)
        with blob.uri_reader.new_input_stream(descriptor.uri) as stream:
            stream.seek(descriptor.offset)
            assert stream.read(40) == bytes([1]) * 40
        with blob.new_input_stream() as stream:
            stream.seek(38)
            assert stream.read() == bytes([1, 1])
