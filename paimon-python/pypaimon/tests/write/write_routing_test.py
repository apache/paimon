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

"""Existing writer APIs stay native without changing query-read policies."""

import json
import os
from contextlib import ExitStack, nullcontext
from types import ModuleType
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.rust_table import RustTable
from pypaimon.execution.python.rest.api_response import AuthTableQueryResponse, ErrorResponse
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.execution.native.write.native_commit import create_native_write_table
from pypaimon.execution.native.write.native_write import (
    NativeBatchTableWrite, NativePostponeFixedBucketTableWrite, NativeTableWrite,
)
from pypaimon.write.postpone_bucket import PostponeBucketPlan

native = pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
SCHEMA = pa.schema([('id', pa.int64()), ('pt', pa.string()), ('value', pa.string())])


def _writer_table(tmp_path, mode='append'):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    return _table(catalog, mode)


def _table(catalog, mode='append', guarded=False):
    catalog.create_database('default', True)
    options = {
        'query-auth.enabled': str(guarded).lower(),
    }
    if mode == 'data-evolution':
        options.update({'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    if mode == 'postpone':
        options.update({'bucket': '-2', 'postpone.default-bucket-num': '2'})
    elif mode in ('fixed', 'dynamic'):
        options['bucket'] = '1' if mode == 'fixed' else '-1'
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, partition_keys=['pt'], primary_keys=['pt', 'id']
        if mode in ('fixed', 'dynamic', 'postpone') else [], options=options), False)
    return catalog.get_table('default.t')


def _writer(table, native_writer, partition=None):
    return NativeBatchTableWrite(table, 'job', partition, native_writer)


@native
@pytest.mark.parametrize('impl,missing', [
    (None, False), ('legacy', False), ('jindo', True), ('cpp', True), ('jindo', False), ('cpp', False)
])
@pytest.mark.parametrize('guarded', [False, True])
@pytest.mark.execution_defaults
def test_oss_write_and_commit_reuse_the_read_table(rest_catalog, guarded, impl, missing, tmp_path):
    import time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    from urllib.parse import unquote

    from pypaimon.execution.python.rest.rest_token import RESTToken
    from pypaimon.execution.native.table import _native_table

    sdk = impl in ('jindo', 'cpp')
    if sdk:
        env = 'PAIMON_JINDO_SDK_LIBRARY' if impl == 'jindo' else 'OSS_CPP_BRIDGE_LIBRARY'
        library = str(tmp_path / 'missing.so') if missing else os.getenv(env)
        if not library:
            pytest.skip(f'Set {env} to test OSS uploads')
    uploads = {}

    class Store(BaseHTTPRequestHandler):
        def do_PUT(self):
            data = self.rfile.read(int(self.headers['Content-Length']))
            uploads[unquote(self.path)] = (self.headers.get('x-oss-security-token'), data)
            self.send_response(200)
            self.send_header('ETag', '"test"')
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, *args):
            pass

    catalog, server = rest_catalog
    original = _table(catalog, 'data-evolution', guarded=guarded)
    # OpenDAL prepends the bucket to the endpoint, forming 127.0.0.1.
    # Native SDKs use path-style access, making a backend switch observable.
    bucket, host = ('bucket', '127.0.0.1') if sdk else ('127', '0.0.1')
    server.table_path_overrides[original.identifier.get_full_name()] = f'oss://{bucket}/segment'
    options = dict(catalog.context.options.to_map(), **{'data-token.enabled': 'true'})
    if impl is not None:
        options['fs.oss.impl'] = impl
    if impl == 'jindo':
        options.update({'fs.jindo.library.path': library, 'fs.oss.second.level.domain.enable': 'true'})
    elif impl == 'cpp':
        options.update({'fs.oss.cpp.library.path': library, 'fs.oss.cpp.path-style': 'true'})
    with ThreadingHTTPServer(('127.0.0.1', 0), Store) as store, \
            patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit.commit',
                  side_effect=AssertionError('Python commit')):
        server.set_table_token(original.identifier, RESTToken({
            'fs.oss.endpoint': f'http://{host}:{store.server_port}',
            'fs.oss.accessKeyId': 'test-ak', 'fs.oss.accessKeySecret': 'test-sk',
            'fs.oss.securityToken': 'test-token', 'fs.oss.region': 'cn-hangzhou',
        }, int(time.time() * 1000) + 7_200_000))
        table = CatalogFactory.create(options).get_table(original.identifier).copy({'write-only': 'true'})
        if guarded:
            table = table._copy_with_snapshot(None)
        handle = _native_table(table)
        assert handle is table._native
        assert create_native_write_table(table) is handle
        thread = Thread(target=store.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        try:
            expected = 'Jindo' if impl == 'jindo' else 'fs.oss.cpp.library.path'
            with pytest.raises(ValueError, match=expected) if missing else nullcontext():
                builder = table.new_batch_write_builder()
                writer, commit = builder.new_write(), builder.new_commit()
                try:
                    assert isinstance(writer, NativeTableWrite)
                    writer.write_arrow(pa.Table.from_pylist([dict(id=1, pt='p', value='test')], schema=SCHEMA))
                    commit.commit(writer.prepare_commit())
                finally:
                    writer.close()
                    commit.close()
        finally:
            store.shutdown()
            thread.join()
        assert table.catalog_environment.catalog_loader.context().options.to_map().get('fs.oss.impl') == impl
        assert _native_table(table) is handle
        if missing:
            assert not uploads
            return
        assert original.snapshot_manager().get_latest_snapshot().id == 1
        assert any(path.endswith('.parquet') and body.startswith(b'PAR1') for path, (_, body) in uploads.items())
        prefix = '/bucket/segment/' if sdk else '/segment/'
        assert all(path.startswith(prefix) for path in uploads)
        assert any(path.startswith(prefix + 'manifest/') for path in uploads)
        assert all(token == 'test-token' for token, _ in uploads.values())


@pytest.mark.parametrize('mode', ['append', 'fixed'])
@pytest.mark.parametrize('staged', [False, True])
@pytest.mark.parametrize('partition', [None, {'pt': 'a'}, {}])
def test_write_ray_reuses_coordination_without_switching_local_writer(tmp_path, mode, staged, partition):
    table = _writer_table(tmp_path, mode)
    underlying = Mock()
    writer = _writer(table, underlying, {'pt': 'builder'})
    if staged:
        writer.write_arrow_batch(pa.RecordBatch.from_pylist(
            [{'id': 1, 'pt': 'a', 'value': 'local'}], schema=SCHEMA))
    module = ModuleType('pypaimon.write.ray_datasink')
    module.write_paimon_dataset = Mock()
    dataset = object()
    with patch.dict('sys.modules', {'pypaimon.write.ray_datasink': module}), \
            patch('pypaimon.execution.python.write.builder.new_writer', side_effect=AssertionError('Python writer')):
        assert writer.write_ray(dataset, overwrite=True, concurrency=3,
                                ray_remote_args={'num_cpus': 2}, hash_fixed_precluster='map_groups',
                                static_partition=partition) is None
    module.write_paimon_dataset.assert_called_once_with(
        dataset, table, overwrite=True, concurrency=3, ray_remote_args={'num_cpus': 2},
        hash_fixed_precluster='map_groups', static_partition={'pt': 'builder'} if partition is None else partition)
    assert writer._native_writer is not None
    underlying.close.assert_not_called()


@pytest.mark.parametrize('plan', [None, PostponeBucketPlan({('a',): 4})])
@pytest.mark.parametrize('overwrite', [False, True])
def test_postpone_ray_preserves_fixed_bucket_planner(tmp_path, plan, overwrite):
    table = _writer_table(tmp_path, 'postpone')
    writer = NativePostponeFixedBucketTableWrite(table, 'job', {} if overwrite else None, plan, Mock())
    module = ModuleType('pypaimon.write.ray_datasink')
    module.write_paimon_dataset = Mock()
    with patch.dict('sys.modules', {'pypaimon.write.ray_datasink': module}):
        writer.write_ray(object(), hash_fixed_precluster='off')
    options = module.write_paimon_dataset.call_args[1]
    planner = options['postpone_bucket_planner']
    assert planner.current_plan().as_dict() == ({} if plan is None else {('a',): 4})
    assert options['static_partition'] == ({} if overwrite else None)
    assert writer._native_writer is not None


@pytest.mark.parametrize('mode', ['append', 'builder-overwrite', 'call-overwrite', 'call-partition', 'call-empty'])
@pytest.mark.parametrize('explicit_plan', [False, True])
def test_ray_postpone_plans_use_effective_overwrite(tmp_path, mode, explicit_plan):
    from pypaimon.execution.native.write.postpone_bucket import NativePostponeBucketPlanner
    from pypaimon.execution.python.write.postpone_bucket import PythonPostponeBucketPlanner

    table = _table(CatalogFactory.create({'warehouse': str(tmp_path)}), 'postpone')
    planner = NativePostponeBucketPlanner if isinstance(table, RustTable) else PythonPostponeBucketPlanner
    plan = PostponeBucketPlan({('a',): 8}) if explicit_plan else None
    partition = {} if mode == 'builder-overwrite' else None
    module = ModuleType('pypaimon.write.ray_datasink')
    module.write_paimon_dataset = Mock()
    with patch.object(planner, '_load_bucket_metadata', return_value={('a',): 4}), \
            patch.dict('sys.modules', {'pypaimon.write.ray_datasink': module}):
        builder = table.new_postpone_fixed_bucket_write_builder()
        if partition is not None:
            builder.overwrite(partition)
        if plan is not None:
            builder.with_bucket_plan(plan)
        writer = builder.new_write()
        try:
            writer.write_ray(object(), overwrite=mode == 'call-overwrite', static_partition=(
                {'pt': 'a'} if mode == 'call-partition' else {} if mode == 'call-empty' else None))
        finally:
            writer.close()
    actual = module.write_paimon_dataset.call_args[1]['postpone_bucket_planner'].current_plan().as_dict()
    assert actual == ({('a',): 8} if explicit_plan else {('a',): 4} if mode == 'append' else {})


@pytest.mark.parametrize('mode', ['append', 'fixed', 'data-evolution'])
def test_non_video_group_boundaries_validate_without_switching(tmp_path, mode):
    underlying = Mock()
    writer = _writer(_writer_table(tmp_path, mode), underlying)
    for staged in (False, True):
        if staged:
            writer.write_arrow_batch(pa.RecordBatch.from_pylist(
                [{'id': 1, 'pt': 'a', 'value': 'x'}], schema=SCHEMA))
        for count in (1, 1000):
            assert writer.roll_before_group_if_needed(count) is None
        for count in (True, False, 0, -1, 1.0, '1', None):
            with pytest.raises(ValueError, match='positive integer'):
                writer.roll_before_group_if_needed(count)
    assert writer._native_writer is not None
    underlying.close.assert_not_called()


@pytest.mark.parametrize('names', [SCHEMA.names, list(reversed(SCHEMA.names))])
def test_pk_complete_write_type_keeps_table_order_and_native_writer(tmp_path, names):
    underlying = Mock()
    writer = _writer(_writer_table(tmp_path, 'fixed'), underlying)
    assert writer.with_write_type(iter(names)) is writer
    writer.write_arrow_batch(pa.RecordBatch.from_pylist(
        [{'id': 1, 'pt': 'a', 'value': 'x'}], schema=SCHEMA))
    assert underlying.write_arrow.call_args[0][0].schema.names == SCHEMA.names
    underlying.with_write_type.assert_not_called()
    assert writer._native_writer is not None


@pytest.mark.parametrize('full_input', [False, True])
def test_append_write_type_preserves_input_routing_columns_for_core(tmp_path, full_input):
    underlying = Mock()
    writer = _writer(_writer_table(tmp_path), underlying).with_write_type(['value'])
    data = pa.Table.from_pylist([{'id': 1, 'pt': 'a', 'value': 'x'}], schema=SCHEMA)
    if not full_input:
        data = data.select(['value'])
    writer.write_arrow(data)
    actual, bucket = underlying.write_arrow.call_args[0]
    assert actual.schema.names == data.schema.names
    assert actual.to_pylist() == data.to_pylist()
    assert bucket is None
    assert writer._native_writer is not None


def test_stream_new_bucket_restores_sequences_after_a_checkpoint(rest_catalog):
    catalog, _ = rest_catalog
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=['id'], options={'bucket': '2'}), False)
    table = catalog.get_table('default.t')
    builder = table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite) == isinstance(table, RustTable)
        writer.write_arrow(pa.Table.from_pylist([dict(id=1, pt='a', value='first')], schema=SCHEMA), bucket=0)
        commit.commit(writer.prepare_commit(1), 1)

        # A new bucket is first seen after the long-lived writer's checkpoint.
        other_builder = table.new_batch_write_builder()
        other_writer, other_commit = other_builder.new_write(), other_builder.new_commit()
        try:
            other_writer.write_arrow(pa.Table.from_pylist([
                dict(id=2, pt='a', value=str(value)) for value in (20, 21, 22)
            ], schema=SCHEMA), bucket=1)
            other_commit.commit(other_writer.prepare_commit())
        finally:
            other_writer.close()
            other_commit.close()

        writer.write_arrow(pa.Table.from_pylist([dict(id=2, pt='a', value='latest')], schema=SCHEMA), bucket=1)
        messages = writer.prepare_commit(2)
        new_bucket = [file for message in messages if message.bucket == 1 for file in message.new_files]
        assert len(new_bucket) == 1
        assert new_bucket[0].min_sequence_number == 3
        commit.commit(messages, 2)
        assert _rows(table) == [dict(id=1, pt='a', value='first'), dict(id=2, pt='a', value='latest')]

        # Refreshing restore state must not reset an already-open bucket's counter.
        writer.write_arrow(pa.Table.from_pylist([dict(id=1, pt='a', value='retained')], schema=SCHEMA), bucket=0)
        messages = writer.prepare_commit(3)
        assert messages[0].new_files[0].min_sequence_number == 1
        commit.commit(messages, 3)
        assert _rows(table) == [dict(id=1, pt='a', value='retained'), dict(id=2, pt='a', value='latest')]
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('query_auth', ['true', 'on'])
@pytest.mark.parametrize('invalid', [None, 'captured-uuid', 'captured-path', 'captured-branch'])
@pytest.mark.execution_defaults
def test_standard_rest_query_auth_write_table_keeps_native_publication(rest_catalog, query_auth, invalid):
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_change import SchemaChange

    catalog, _ = rest_catalog
    table = _table(catalog, guarded=True).copy({'query-auth.enabled': query_auth})
    catalog.alter_table('default.t', [SchemaChange.add_column('extra', AtomicType('INT'))])
    assert table.table_schema.id != catalog.get_table('default.t').table_schema.id
    captured = Mock(spec=['location', 'uuid', 'branch', 'copy_with_resolved_schema'])
    captured.location.return_value = '/different' if invalid == 'captured-path' else table.table_path
    captured.uuid.return_value = (
        'replacement-uuid' if invalid == 'captured-uuid' else table.catalog_environment.uuid)
    captured.branch.return_value = 'dev' if invalid == 'captured-branch' else 'main'
    captured.copy_with_resolved_schema.return_value = captured
    loader = table.catalog_environment.catalog_loader
    with patch.object(loader, 'native_catalog', side_effect=AssertionError('reopen')), \
            patch('pypaimon.execution.native.table._native_table', return_value=captured) as restore:
        if invalid is not None:
            with pytest.raises(NotImplementedError, match='native.enabled=false'):
                create_native_write_table(table)
        else:
            assert create_native_write_table(table) is captured
    restore.assert_called_once_with(table)
    captured.copy_with_resolved_schema.assert_not_called()
    if invalid is not None:
        return
    from pypaimon.execution.native.table import _native_table
    assert _native_table(table).schema().options()['query-auth.enabled'] == 'true'


@pytest.mark.execution_defaults
def test_read_based_updates_delegate_standard_rest_authorization_to_core(rest_catalog):
    from pypaimon.execution.native.write.native_update import create_native_update

    catalog, _ = rest_catalog
    table = _table(catalog, 'data-evolution', guarded=True)
    with patch('pypaimon.execution.native.write.native_update.create_native_write_table') as create:
        create_native_update(table, 'test', ['value'])
    create.assert_called_once_with(table)


def _rows(table):
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by(
        [('id', 'ascending'), ('value', 'ascending')]).to_pylist()


@pytest.mark.parametrize('mode', ['append', 'fixed', 'dynamic', 'postpone', 'data-evolution'])
def test_query_auth_writes_do_not_require_select_and_reads_still_authorize(rest_catalog, mode):
    catalog, server = rest_catalog
    table = _table(catalog, mode, guarded=True)
    denied = server._mock_response(ErrorResponse('TABLE', 't', 'SELECT denied', 403), 403)
    with patch.object(server, '_table_query_auth_handle', return_value=denied) as query:
        for rows in ([{'id': 1, 'pt': 'a', 'value': 'before'}, {'id': 2, 'pt': 'b', 'value': 'hidden'}],
                     [{'id': 1, 'pt': 'a', 'value': 'after'}]):
            builder = (table.new_postpone_fixed_bucket_write_builder()
                       if mode == 'postpone' else table.new_batch_write_builder())
            writer, commit = builder.new_write(), builder.new_commit()
            with ExitStack() as stack:
                if isinstance(table, RustTable):
                    assert isinstance(writer, NativeTableWrite)
                    stack.enter_context(patch('pypaimon.execution.python.write.file_store_commit.'
                                              'FileStoreCommit.commit',
                                              side_effect=AssertionError('Python commit')))
                try:
                    writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
                    commit.commit(writer.prepare_commit())
                finally:
                    writer.close()
                    commit.close()
        query.assert_not_called()
        with pytest.raises((TableNoPermissionException, ValueError), match='No permission|SELECT denied'):
            _rows(table)

    # Row policies apply only when the newly stored rows are read, including
    # masking stored values; hidden rows were still written normally.
    field = {'name': 'id', 'type': 'BIGINT', 'index': 0}
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[json.dumps({'kind': 'LEAF', 'transform': {'name': 'FIELD_REF', 'fieldRef': field},
                            'function': 'EQUAL', 'literals': [1]})],
        column_masking={'value': json.dumps({'name': 'CONCAT', 'inputs': ['masked']})})
    visible = _rows(table)
    count = 2 if mode in ('append', 'data-evolution') else 1
    assert visible == [{'id': 1, 'pt': 'a', 'value': 'masked'}] * count


@pytest.mark.parametrize('restore_id', [0, 1])
def test_guarded_dynamic_restore_keeps_explicit_snapshot_baseline(rest_catalog, restore_id):
    catalog, server = rest_catalog
    table = _table(catalog, 'dynamic', guarded=True).copy({'dynamic-bucket.target-row-num': '1'})
    denied = server._mock_response(ErrorResponse('TABLE', 't', 'SELECT denied', 403), 403)
    with patch.object(server, '_table_query_auth_handle', return_value=denied) as query:
        for rows in ([{'id': 1, 'pt': 'a', 'value': 'base'}], [
                {'id': 1, 'pt': 'a', 'value': 'future-1'}, {'id': 1, 'pt': 'a', 'value': 'future-2'},
                {'id': 2, 'pt': 'a', 'value': 'new-bucket'}]):
            builder = table.new_batch_write_builder()
            writer, commit = builder.new_write(), builder.new_commit()
            try:
                writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
                commit.commit(writer.prepare_commit())
            finally:
                writer.close()
                commit.close()
        assert table.snapshot_manager().get_latest_snapshot().id == 2
        builder = table.new_batch_write_builder().with_restore_snapshot(restore_id)
        writer = builder.new_write()
        assert isinstance(writer, NativeTableWrite) == isinstance(table, RustTable)
        try:
            writer.write_arrow(pa.Table.from_pylist([
                {'id': 1, 'pt': 'a', 'value': 'restored'}, {'id': 3, 'pt': 'a', 'value': 'another'}], schema=SCHEMA))
            messages = writer.prepare_commit()
            assert {message.bucket for message in messages} == {0, 1}
            files = {message.bucket: message.new_files[0] for message in messages}
            assert files[0].min_sequence_number == restore_id
            assert files[1].min_sequence_number == 0
            # These messages are explicitly abandoned, never submitted for
            # publication. The old snapshots and their HASH files stay intact.
            commit = builder.new_commit()
            try:
                commit.abort(messages)
            finally:
                commit.close()
        finally:
            writer.close()
        query.assert_not_called()
        assert table.snapshot_manager().get_latest_snapshot().id == 2


def test_guarded_overwrite_and_truncate_keep_rest_publication(rest_catalog):
    catalog, server = rest_catalog
    table = _table(catalog, guarded=True)
    denied = server._mock_response(ErrorResponse('TABLE', 't', 'SELECT denied', 403), 403)
    with patch.object(server, '_table_query_auth_handle', return_value=denied) as query:
        for partition, rows in [(None, [
                {'id': 1, 'pt': 'a', 'value': 'old'}, {'id': 2, 'pt': 'b', 'value': 'keep'}]),
                ({'pt': 'a'}, [{'id': 3, 'pt': 'a', 'value': 'replace'}])]:
            builder = table.new_batch_write_builder()
            if partition is not None:
                builder.overwrite(partition)
            writer, commit = builder.new_write(), builder.new_commit()
            with ExitStack() as stack:
                if isinstance(table, RustTable):
                    assert isinstance(writer, NativeTableWrite)
                    stack.enter_context(patch('pypaimon.execution.python.write.file_store_commit.'
                                              'FileStoreCommit.commit',
                                              side_effect=AssertionError('Python commit')))
                    stack.enter_context(patch('pypaimon.execution.python.write.file_store_commit.'
                                              'FileStoreCommit.overwrite',
                                              side_effect=AssertionError('Python overwrite')))
                try:
                    writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
                    commit.commit(writer.prepare_commit())
                finally:
                    writer.close()
                    commit.close()
            assert table.snapshot_manager().get_latest_snapshot().total_record_count == 2
        commit = table.new_batch_write_builder().new_commit()
        with ExitStack() as stack:
            if isinstance(table, RustTable):
                stack.enter_context(patch('pypaimon.execution.python.write.file_store_commit.'
                                          'FileStoreCommit.drop_partitions',
                                          side_effect=AssertionError('Python drop')))
                stack.enter_context(patch('pypaimon.execution.python.write.file_store_commit.'
                                          'FileStoreCommit.truncate_table',
                                          side_effect=AssertionError('Python truncate')))
            try:
                commit.truncate_partitions([{'pt': 'b'}])
                assert table.snapshot_manager().get_latest_snapshot().total_record_count == 1
                commit.truncate_table()
                assert table.snapshot_manager().get_latest_snapshot().total_record_count == 0
            finally:
                commit.close()
        query.assert_not_called()
