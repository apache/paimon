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

import pickle
from types import SimpleNamespace
import threading
from unittest.mock import patch

import pyarrow as pa
import pytest

pytest.importorskip('pymetastore')
from pymetastore.hive_metastore import ThriftHiveMetastore
from pymetastore.hive_metastore.ttypes import NoSuchObjectException, UnknownDBException
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport

from pypaimon import CatalogFactory, Schema
from pypaimon.catalog.catalog_exception import DatabaseNotExistException, TableNotExistException
from pypaimon.execution.python.catalog.hive_catalog import HiveCatalog, HiveReadOnlyTable
from pypaimon.consumer.consumer import Consumer
from pypaimon.filesystem.caching_file_io import CachingInputStream
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.schema.schema_change import SchemaChange


class FakeMetastore:
    def __init__(self, location, properties_location=False):
        self.location = location
        self.properties_location = properties_location
        self.tables = {
            't': self.table('t', True),
            'other': self.table('other', False),
        }

    def table(self, name, paimon):
        sd = SimpleNamespace(
            inputFormat='org.apache.paimon.hive.mapred.PaimonInputFormat' if paimon else 'text',
            outputFormat='org.apache.paimon.hive.mapred.PaimonOutputFormat' if paimon else 'text',
            location='/wrong/path' if self.properties_location else self.location,
        )
        return SimpleNamespace(
            dbName='db', tableName=name, sd=sd,
            parameters={'paimon_location': self.location if self.properties_location else '/wrong/path'})

    def get_all_databases(self):
        return ['db']

    def get_database(self, name):
        if name != 'db':
            raise NoSuchObjectException()
        return SimpleNamespace(
            parameters={'db-option': 'value'}, description='comment',
            ownerName='owner', locationUri='/db-location')

    def get_all_tables(self, database):
        return list(self.tables)

    def get_table(self, database, table):
        if database != 'db' or table not in self.tables:
            raise NoSuchObjectException()
        return self.tables[table]

    def get_table_objects_by_name(self, database, names):
        return [self.get_table(database, name) for name in names]


def fake_connection(self, endpoint):
    class Connection:
        def __enter__(connection):
            return self._test_metastore

        def __exit__(connection, exc_type, exc_value, traceback):
            return False

    return Connection()


def _write(table, data):
    writer_builder = table.new_batch_write_builder()
    writer, committer = writer_builder.new_write(), writer_builder.new_commit()
    try:
        writer.write_arrow(data)
        committer.commit(writer.prepare_commit())
    finally:
        writer.close()
        committer.close()


@pytest.mark.parametrize('option', ['scan.fallback-branch', 'scan.primary-branch'])
def test_hive_catalog_rejects_branch_overlay(tmp_path, option):
    warehouse = str(tmp_path / 'warehouse')
    filesystem = CatalogFactory.create({'warehouse': warehouse, 'native.enabled': 'false'})
    filesystem.create_database('db', False)
    filesystem.create_table('db.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('p', pa.string())]), partition_keys=['p']), False)
    main = filesystem.get_table('db.t')
    main.branch_manager().create_branch('fb')
    _write(main, pa.table({'id': [1], 'p': ['1']}))
    _write(filesystem.get_table('db.t$branch_fb'), pa.table({'id': [2], 'p': ['2']}))

    options = {'metastore': 'hive', 'warehouse': warehouse, 'uri': 'thrift://localhost:9083'}
    with patch.object(HiveCatalog, '_metastore', fake_connection):
        catalog = CatalogFactory.create(options)
        catalog._test_metastore = FakeMetastore(main.table_path)
        for name, expected in [('db.t', 1), ('db.t$branch_fb', 2)]:
            builder = catalog.get_table(name).new_read_builder()
            rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
            assert rows.column('id').to_pylist() == [expected]

        error = f'Unsupported CoreOption.*{option}'
        for source in (catalog, filesystem):
            table = source.get_table('db.t').copy({option: 'fb'})
            with pytest.raises(ValueError, match=error):
                table.new_read_builder()

        main.schema_manager.commit_changes([SchemaChange.set_option(option, 'fb')])
        for source in (catalog, filesystem):
            table = source.get_table('db.t')
            with pytest.raises(ValueError, match=error):
                table.new_read_builder()
            with pytest.raises(ValueError, match=error):
                table.new_stream_read_builder()

        configured = CatalogFactory.create({**options, option: 'fb'})
        configured._test_metastore = catalog._test_metastore
        with pytest.raises(ValueError, match=error):
            configured.get_table('db.t')


@pytest.mark.parametrize('properties_location', [False, True])
@pytest.mark.parametrize('cache_enabled', [False, True])
@pytest.mark.parametrize('file_format', ['parquet', 'avro'])
@pytest.mark.parametrize('resolving_enabled', [False, True])
def test_hive_catalog_reads_registered_table(tmp_path, properties_location, cache_enabled,
                                             file_format, resolving_enabled):
    warehouse = str(tmp_path / 'warehouse')
    filesystem = CatalogFactory.create({'warehouse': warehouse, 'native.enabled': 'false'})
    filesystem.create_database('db', False)
    filesystem.create_table('db.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())]), options={'file.format': file_format}), False)
    source = filesystem.get_table('db.t')
    _write(source, pa.table({'id': pa.array([1, 2], type=pa.int32())}))

    options = {'metastore': 'hive', 'warehouse': str(tmp_path / 'unused'),
               'uri': 'thrift://localhost:9083'}
    if cache_enabled:
        options.update({'local-cache.enabled': 'true', 'local-cache.whitelist': 'meta,structured-data'})
    if resolving_enabled:
        options['resolving-file-io.enabled'] = 'true'
    if properties_location:
        options['location-in-properties'] = 'true'
    with patch.object(HiveCatalog, '_metastore', fake_connection):
        catalog = CatalogFactory.create(options)
        catalog._test_metastore = FakeMetastore(source.table_path, properties_location)
        assert catalog.list_databases() == ['db']
        assert catalog.get_database('db').options == {
            'db-option': 'value', 'comment': 'comment', 'owner': 'owner',
            'location': '/db-location'}
        assert catalog.list_tables('db') == ['t']
        with pytest.raises(DatabaseNotExistException):
            catalog.list_tables('missing')
        table = catalog.get_table('db.t')
        assert isinstance(table, HiveReadOnlyTable)
        assert table.table_path == source.table_path
        assert catalog.get_table_path('db.t') == source.table_path
        assert catalog.get_table_schema('db.t').fields[0].name == 'id'
        if cache_enabled:
            snapshot = source.snapshot_manager().get_latest_snapshot()
            with patch.object(LocalFileIO, 'get_file_size', side_effect=AssertionError('unexpected stat')):
                assert ManifestListManager(table).read_delta(snapshot)
            assert any(path.endswith(snapshot.delta_manifest_list) for path, _ in catalog._cache_manager._cache)
            table = pickle.loads(pickle.dumps(table))
        snapshots = catalog.get_table('db.t$snapshots').new_read_builder()
        rows = snapshots.new_read().to_arrow(snapshots.new_scan().plan().splits())
        assert rows.column('snapshot_id').to_pylist() == [1]
        with pytest.raises(TableNotExistException):
            catalog.get_table('db.t$unknown')
        page = catalog.list_partitions_paged('db.t', max_results=1)
        assert [(p.spec, p.record_count) for p in page.elements] == [({}, 2)]
        assert page.next_page_token is None
        with pytest.raises(NotImplementedError, match='partition name patterns'):
            catalog.list_partitions_paged('db.t', partition_name_pattern='*')
        builder = table.new_read_builder()
        plan = builder.new_scan().plan()
        assert builder.new_read().to_arrow(plan.splits()).to_pydict() == {
            'id': [1, 2]}
        if cache_enabled:
            cache = table.file_io._cache_manager
            with patch.object(cache, 'get_block', wraps=cache.get_block) as lookup, \
                    patch.object(CachingInputStream, '_read_remote', side_effect=AssertionError('cache miss')):
                assert builder.new_read().to_arrow(plan.splits()).to_pydict() == {'id': [1, 2]}
            assert any(args[0].endswith('.' + file_format) for args, _ in lookup.call_args_list)
        with pytest.raises(NotImplementedError, match='read-only'):
            table.file_io.new_output_stream(source.table_path + '/data/check.' + file_format)
        with pytest.raises(NotImplementedError, match='read-only'):
            table.file_io.check_or_mkdirs(source.table_path)
        with pytest.raises(TableNotExistException):
            catalog.get_table('db.other')
        with pytest.raises(TableNotExistException):
            catalog.get_table('db.missing')
        with pytest.raises(NotImplementedError, match='read-only'):
            table.new_batch_write_builder()
        with pytest.raises(NotImplementedError, match='read-only'):
            table.copy({'read.batch-size': '1'}).new_batch_write_builder()
        source.branch_manager().create_branch('dev')
        branch = catalog.get_table('db.t$branch_dev')
        assert branch.current_branch() == 'dev'
        assert branch.schema().fields[0].name == 'id'
        copied_branch = table.copy({'branch': 'dev'})
        assert isinstance(copied_branch, HiveReadOnlyTable)
        assert copied_branch.current_branch() == 'dev'
        with pytest.raises(NotImplementedError, match='read-only'):
            copied_branch.new_batch_write_builder()
        with pytest.raises(NotImplementedError, match='read-only'):
            branch.copy({'read.batch-size': '1'}).new_stream_write_builder()
        with pytest.raises(RuntimeError, match='create branch'):
            table.branch_manager().create_branch('blocked')
        with pytest.raises(RuntimeError, match='delete branch'):
            table.branch_manager().drop_branch('dev')
        assert source.branch_manager().branch_exists('dev')
        assert not source.branch_manager().branch_exists('blocked')
        schema_id = source.schema_manager.latest().id
        with pytest.raises(RuntimeError, match='read-only'):
            table.schema_manager.commit_changes([SchemaChange.set_option('probe.option', 'changed')])
        assert source.schema_manager.latest().id == schema_id
        with pytest.raises(NotImplementedError, match='read-only'):
            table.consumer_manager().reset_consumer('probe', Consumer(2))
        with pytest.raises(NotImplementedError, match='read-only'):
            table.consumer_manager().delete_consumer('probe')
        with pytest.raises(NotImplementedError, match='read-only'):
            table.new_stream_read_builder().with_consumer_id('probe')
        assert source.consumer_manager().consumer('probe') is None
        with pytest.raises(NotImplementedError, match='read-only'):
            catalog.create_table('db.new', Schema.from_pyarrow_schema(pa.schema([('v', pa.int32())])), False)


def test_hive_catalog_uses_warehouse_when_table_location_is_missing(tmp_path):
    warehouse = str(tmp_path / 'warehouse')
    filesystem = CatalogFactory.create({'warehouse': warehouse, 'native.enabled': 'false'})
    filesystem.create_database('db', False)
    filesystem.create_table('db.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32())])), False)

    with patch.object(HiveCatalog, '_metastore', fake_connection):
        catalog = CatalogFactory.create({
            'metastore': 'hive', 'warehouse': warehouse,
            'uri': 'thrift://localhost:9083', 'location-in-properties': 'true'})
        catalog._test_metastore = FakeMetastore(None)
        catalog._test_metastore.tables['t'].parameters = {}
        expected_path = filesystem.get_table('db.t').table_path
        assert catalog.get_table_path('db.t') == expected_path
        assert catalog.get_table('db.t').schema().fields[0].name == 'id'


@pytest.mark.parametrize('enabled, location, expected', [
    (True, None, '/paimon-db'),
    (True, '/hms-db', '/paimon-db'),
    (False, '/hms-db', '/hms-db'),
])
def test_hive_database_location(enabled, location, expected):
    catalog = CatalogFactory.create({
        'metastore': 'hive', 'warehouse': '/tmp/warehouse', 'uri': 'thrift://host',
        'location-in-properties': str(enabled).lower()})
    hms = FakeMetastore(None)
    database = hms.get_database('db')
    database.parameters['paimon_location'] = '/paimon-db'
    database.locationUri = location
    catalog._test_metastore = hms
    with patch.object(HiveCatalog, '_metastore', fake_connection), \
            patch.object(hms, 'get_database', return_value=database):
        assert catalog.get_database('db').location == expected


def test_hive_database_dropped_during_list_tables():
    catalog = CatalogFactory.create({'metastore': 'hive', 'warehouse': '/tmp/warehouse', 'uri': 'thrift://host'})
    catalog._test_metastore = FakeMetastore(None)
    with patch.object(HiveCatalog, '_metastore', fake_connection), \
            patch.object(catalog._test_metastore, 'get_table_objects_by_name', side_effect=UnknownDBException()):
        with pytest.raises(DatabaseNotExistException):
            catalog.list_tables('db')


def test_hive_catalog_rejects_presigning_before_storage_access():
    from pypaimon.execution.python.catalog.hive_catalog import HiveReadOnlyFileIO
    from pypaimon.common.options import Options

    root = 'oss://bucket/table'
    file_io = HiveReadOnlyFileIO(root, Options({'warehouse': '/tmp/warehouse'}), None)
    assert file_io.is_object_store()
    descriptor = SimpleNamespace(uri=root + '/data.blob')
    with patch.object(file_io, '_get_fileio') as resolve:
        with pytest.raises(NotImplementedError, match='read-only'):
            file_io.create_blob_presigned_url(root, descriptor, None)
        with pytest.raises(NotImplementedError, match='read-only'):
            file_io._presign_video_clip(SimpleNamespace(first_frame=descriptor), None)
        resolve.assert_not_called()


def test_hive_catalog_missing_thrift():
    catalog = CatalogFactory.create({
        'metastore': 'hive', 'warehouse': '/tmp/warehouse', 'uri': 'thrift://localhost:9083'})
    with patch.dict('sys.modules', {'thrift.transport.TTransport': None}):
        with pytest.raises(ImportError, match=r'pypaimon\[hive\]'):
            catalog.list_databases()


def test_hive_catalog_validates_options():
    options = {'metastore': 'hive', 'warehouse': '/tmp/warehouse'}
    for key in ('warehouse', 'uri'):
        for value in (None, '', '  '):
            with pytest.raises(ValueError, match=key):
                CatalogFactory.create({**options, 'uri': 'thrift://host', key: value})
    assert CatalogFactory.create(dict(options, uri='thrift://host'))._endpoints == [('host', 9083)]
    for uri in ('http://localhost:9083', 'thrift://', 'thrift://user:pass@host:9083', 'thrift://host:0'):
        with pytest.raises(ValueError, match='URI'):
            CatalogFactory.create(dict(options, uri=uri))


def test_hive_catalog_from_context(tmp_path):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.common.options import Options

    context = CatalogContext.create_from_options(Options({
        'metastore': 'hive', 'warehouse': str(tmp_path), 'uri': 'thrift://localhost:9083'}))
    with patch.dict(CatalogFactory.CATALOG_REGISTRY, {'hive': lambda ctx: ctx}):
        assert CatalogFactory.create_from_context(context) is context
    catalog = CatalogFactory.create_from_context(context)
    assert isinstance(catalog, HiveCatalog)
    assert catalog.catalog_context is context


def test_hive_catalog_uses_thrift_and_fails_over(tmp_path):
    class Handler:
        def get_all_databases(self):
            return ['db']

    server = TSocket.TServerSocket(host='127.0.0.1', port=0)
    server.listen()
    port = server.handle.getsockname()[1]

    def serve():
        client = server.accept()
        transport = TTransport.TBufferedTransport(client)
        protocol = TBinaryProtocol.TBinaryProtocol(transport)
        try:
            ThriftHiveMetastore.Processor(Handler()).process(protocol, protocol)
        finally:
            client.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        catalog = CatalogFactory.create({
            'metastore': 'hive', 'warehouse': str(tmp_path),
            'uri': 'thrift://127.0.0.1:1,thrift://127.0.0.1:{}'.format(port)})
        assert catalog.list_databases() == ['db']
    finally:
        thread.join(timeout=2)
        server.close()


@pytest.mark.parametrize('failure', ['close', 'stall'])
def test_hive_catalog_retries_failed_rpc(tmp_path, failure):
    class Handler:
        def get_all_databases(self):
            return ['db']

    bad = TSocket.TServerSocket(host='127.0.0.1', port=0)
    good = TSocket.TServerSocket(host='127.0.0.1', port=0)
    bad.listen()
    good.listen()
    release = threading.Event()

    def fail_rpc():
        client = bad.accept()
        if failure == 'stall':
            release.wait(timeout=2)
        client.close()

    def serve():
        client = good.accept()
        transport = TTransport.TBufferedTransport(client)
        protocol = TBinaryProtocol.TBinaryProtocol(transport)
        try:
            ThriftHiveMetastore.Processor(Handler()).process(protocol, protocol)
        finally:
            client.close()

    threads = [threading.Thread(target=fn, daemon=True) for fn in (fail_rpc, serve)]
    for thread in threads:
        thread.start()
    try:
        catalog = CatalogFactory.create({
            'metastore': 'hive', 'warehouse': str(tmp_path),
            'hive.metastore.client.socket.timeout': '100ms',
            'uri': 'thrift://127.0.0.1:{},thrift://127.0.0.1:{}'.format(
                bad.handle.getsockname()[1], good.handle.getsockname()[1])})
        assert catalog.list_databases() == ['db']
    finally:
        release.set()
        for thread in threads:
            thread.join(timeout=2)
        bad.close()
        good.close()
