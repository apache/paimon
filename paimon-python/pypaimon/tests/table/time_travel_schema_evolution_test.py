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

from pathlib import Path
from unittest.mock import patch

import pickle
import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.cli.cli_table import table_at_snapshot
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
from pypaimon.ray.split_provider import CatalogSplitProvider
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, PyarrowFieldParser
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.row.blob import BlobDescriptor, BlobViewStruct
from pypaimon.tests.commit_utils import python_commit


class TestTimeTravelSchemaEvolution:

    @pytest.fixture(autouse=True)
    def setup(self, tmp_path):
        self.root = tmp_path
        self.catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
        self.catalog.create_database('test', False)

    def _create(self, fields, options=None, name='test.t'):
        table_options = {
            'bucket': '-1',
            'file.format': 'parquet',
            'file.compression': 'none',
            'row-tracking.enabled': 'true',
            'data-evolution.enabled': 'true',
        }
        table_options.update(options or {})
        self.catalog.create_table(name, Schema(fields=fields, options=table_options), False)
        return self.catalog.get_table(name)

    @staticmethod
    def _write(table, row):
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.Table.from_pylist(
                [row], schema=PyarrowFieldParser.from_paimon_schema(table.fields)))
            messages = writer.prepare_commit()
            commit.commit(messages)
            return messages
        finally:
            writer.close()
            commit.close()

    @staticmethod
    def _read(table):
        builder = table.new_read_builder()
        return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

    def test_snapshot_pinning_and_explicit_time_travel_after_rename(self):
        initial = self._create([DataField(0, 'id', AtomicType('INT'))])
        self._write(initial, {'id': 1})
        self.catalog.alter_table('test.t', [SchemaChange.rename_column('id', 'renamed')])
        current = self.catalog.get_table('test.t')

        snapshot = current.latest_snapshot()
        latest = table_at_snapshot(current, None)
        for view in (current.pin_read_view(), current.copy_with_snapshot(snapshot), latest):
            assert view.field_names == ['renamed']
            assert self._read(view) == [{'renamed': 1}]

        window = current.copy({'scan.file-creation-time-millis': '4102444800000'})
        explicit = table_at_snapshot(window, 1)
        for view in (current.copy({'scan.snapshot-id': '1'}), explicit):
            assert view.field_names == ['id']
            assert self._read(view) == [{'id': 1}]

    def test_cli_reuses_captured_metadata_after_schema_change(self):
        initial = self._create([DataField(0, 'id', AtomicType('INT'))])
        self._write(initial, {'id': 1})
        self.catalog.alter_table('test.t', [SchemaChange.rename_column('id', 'renamed')])
        current = self.catalog.get_table('test.t')
        self._write(current, {'renamed': 2})
        window = current.copy({'incremental-between': '1,2', 'read.batch-size': '7'})
        selected = current.copy_without_time_travel({'scan.mode': 'from-snapshot', 'scan.snapshot-id': '2'})
        explicit = table_at_snapshot(selected, 1)
        assert self._read(explicit) == [{'id': 1}]
        assert selected.options()['scan.snapshot-id'] == '2'
        copy_window = window.copy

        def expire_after_copy(options):
            selected = copy_window(options)
            window.file_io.delete(window.snapshot_manager().get_snapshot_path(1))
            return selected

        with patch.object(window, 'copy', side_effect=expire_after_copy):
            view = table_at_snapshot(window, 1)
        assert view.resolve_snapshot().id == 1
        assert view.field_names == ['id']
        assert 'incremental-between' not in view.options()
        assert view.options()['read.batch-size'] == '7'
        assert window.options()['incremental-between'] == '1,2'
        assert self._read(view) == [{'id': 1}]
        worker = pickle.loads(pickle.dumps(view))
        assert self._read(worker.copy({'read.batch-size': '3'})) == [{'id': 1}]

    def test_explicit_snapshot_and_time_travel_keep_the_same_sequence_order(self):
        self.catalog.create_table('test.t', Schema.from_pyarrow_schema(
            pa.schema([('id', pa.int64()), ('seq', pa.int64())]), primary_keys=['id'],
            options={'bucket': '1', 'sequence.field': 'seq', 'write-only': 'true'}), False)
        table = self.catalog.get_table('test.t')
        self._write(table, {'id': 1, 'seq': 10})
        self._write(table, {'id': 1, 'seq': 20})
        key = 'sequence.field.sort-order'
        self.catalog.alter_table('test.t', [SchemaChange.set_option(key, 'descending')])
        current = self.catalog.get_table('test.t')
        explicit = table_at_snapshot(current, 2)
        for view in [current.copy({'scan.snapshot-id': '2'}), explicit, table.copy_with_latest_schema()]:
            assert view.options()[key] == 'descending'
            assert self._read(view) == [{'id': 1, 'seq': 10}]

    def test_sequence_field_follows_schema_across_rename_and_reuse(self):
        self.catalog.create_table('test.t', Schema.from_pyarrow_schema(
            pa.schema([('id', pa.int64()), ('seq', pa.int64())]), primary_keys=['id'],
            options={'bucket': '1', 'sequence.field': 'seq', 'write-only': 'true'}), False)
        old = self.catalog.get_table('test.t')
        self._write(old, {'id': 1, 'seq': 20})
        self._write(old, {'id': 1, 'seq': 10})
        self.catalog.alter_table('test.t', [SchemaChange.rename_column('seq', 'rev')])
        self.catalog.alter_table('test.t', [SchemaChange.add_column('seq', AtomicType('BIGINT'))])
        current = self.catalog.get_table('test.t')
        self._write(current, {'id': 1, 'rev': 5, 'seq': 500})
        refreshed = old.copy_with_latest_schema()
        assert refreshed.field_names == current.field_names
        assert refreshed.options()['sequence.field'] == 'seq'
        past = table_at_snapshot(current, 2)
        assert past.options()['sequence.field'] == 'seq'
        assert current.options()['sequence.field'] == 'rev'
        view = current.pin_read_view()
        assert view.options()['sequence.field'] == 'rev'
        assert self._read(view) == [{'id': 1, 'rev': 20, 'seq': None}]
        pinned = old.pin_read_view()
        assert pinned.field_names == old.field_names
        assert pinned.options()['sequence.field'] == 'seq'
        assert self._read(pinned) == [{'id': 1, 'seq': 20}]
        historical = current.copy({'scan.snapshot-id': '2'}).pin_read_view()
        assert historical.options()['sequence.field'] == 'seq'
        assert self._read(historical) == [{'id': 1, 'seq': 20}]
        assert old.copy({'sequence.field': 'id'}).copy_with_latest_schema().options()['sequence.field'] == 'id'

    def _create_branched_table(self, fields, row):
        table = self._create(fields, {
            'row-tracking.enabled': 'false',
            'data-evolution.enabled': 'false',
        })
        self._write(table, row)
        table.create_tag('base', 1)
        self.catalog.create_branch('test.t', 'dev', tag_name='base')
        return table

    @pytest.mark.parametrize('evolve_main', [False, True])
    @pytest.mark.parametrize('selector', ['scan.snapshot-id', 'scan.tag-name'])
    def test_branch_time_travel_uses_target_schema(self, selector, evolve_main):
        self._create_branched_table([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', AtomicType('STRING')),
        ], {'id': 1, 'payload': 'base'})
        if evolve_main:
            self.catalog.alter_table('test.t', [
                SchemaChange.add_column('source', AtomicType('STRING'))])
        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.add_column('quality_score', AtomicType('DOUBLE'))])
        main = self.catalog.get_table('test.t')
        dev = self.catalog.get_table('test.t$branch_dev')
        main_row = {'id': 2, 'payload': 'main'}
        if evolve_main:
            main_row['source'] = 'web'
            assert main.table_schema.id == dev.table_schema.id
        self._write(main, main_row)
        self._write(dev, {'id': 3, 'payload': 'dev', 'quality_score': 0.9})
        dev.create_tag('training_v1', 2)
        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.add_column('later_column', AtomicType('STRING'))])
        self._write(self.catalog.get_table('test.t$branch_dev'), {
            'id': 4, 'payload': 'later', 'quality_score': 0.8, 'later_column': 'new'})

        target = {selector: '2' if selector == 'scan.snapshot-id' else 'training_v1'}
        historical = main.copy({'branch': 'dev', **target})
        two_step = main.copy({'branch': 'dev'}).copy(target)
        expected = [
            {'id': 1, 'payload': 'base', 'quality_score': None},
            {'id': 3, 'payload': 'dev', 'quality_score': 0.9},
        ]
        assert historical.field_names == two_step.field_names == ['id', 'payload', 'quality_score']
        assert sorted(self._read(historical), key=lambda row: row['id']) == expected

        provider = CatalogSplitProvider(
            table_identifier='test.t',
            catalog_options={'warehouse': str(self.root / 'warehouse')},
            snapshot_id=2 if selector == 'scan.snapshot-id' else None,
            tag_name='training_v1' if selector == 'scan.tag-name' else None,
            dynamic_options={'branch': 'dev'},
        )
        assert [field.name for field in provider.read_type()] == historical.field_names
        read = provider.table().new_read_builder().new_read()
        assert sorted(read.to_arrow(provider.splits()).to_pylist(), key=lambda row: row['id']) == expected

    def _write_divergent_branches(self, evolve_branch=True):
        self._create_branched_table([DataField(0, 'id', AtomicType('INT'))], {'id': 1})
        self.catalog.alter_table('test.t', [
            SchemaChange.add_column('main_col', AtomicType('STRING'))])
        if evolve_branch:
            self.catalog.alter_table('test.t$branch_dev', [
                SchemaChange.add_column('branch_col', AtomicType('STRING'))])
        main = self.catalog.get_table('test.t')
        dev = self.catalog.get_table('test.t$branch_dev')
        assert main.table_schema.id == 1
        assert dev.table_schema.id == (1 if evolve_branch else 0)
        self._write(main, {'id': 2, 'main_col': 'historical value'})
        self._write(dev, {'id': 2})
        return main, dev

    @staticmethod
    def _expire_through(table, last_id):
        snapshots = table.snapshot_manager()
        for snapshot_id in range(1, last_id + 1):
            table.file_io.delete(snapshots.get_snapshot_path(snapshot_id))
        assert snapshots.try_get_earliest_snapshot().id == last_id + 1

    @pytest.mark.parametrize('tag_only,evolve_branch', [
        pytest.param(False, True, id='retained-snapshot'),
        pytest.param(True, True, id='retained-tag'),
        pytest.param(False, False, id='main-only-schema'),
    ])
    def test_fast_forward_with_conflicting_historical_schema(self, tag_only, evolve_branch):
        main, dev = self._write_divergent_branches(evolve_branch)
        if tag_only:
            main.create_tag('historical', 2)
        self._write(main, {'id': 3, 'main_col': 'main tip'})
        self._write(dev, {'id': 3})

        # Expire the first two branch snapshots. In the tag case, also expire their
        # main counterparts so only the main tag still needs the old schema.
        self._expire_through(dev, 2)
        if tag_only:
            self._expire_through(main, 2)

        if isinstance(self.catalog, RustCatalog):
            # Java replaces schemas independently of snapshots and tags below EARLIEST.
            retained = Path(main.table_path) / ('tag/tag-historical' if tag_only else 'snapshot/snapshot-2')
            original = retained.read_bytes()
            self.catalog.fast_forward('test.t', 'dev')

            current = self.catalog.get_table('test.t')
            assert current.snapshot_manager().try_get_earliest_snapshot().id == 3
            assert retained.read_bytes() == original
            assert current.table_schema == dev.table_schema
            assert sorted(self._read(current), key=lambda row: row['id']) == sorted(
                self._read(dev), key=lambda row: row['id'])
            return

        def main_metadata():
            root = Path(main.table_path)
            return {path: path.read_bytes() for directory in ('snapshot', 'schema', 'tag')
                    for path in (root / directory).glob('*') if path.is_file()}

        original = main_metadata()
        with pytest.raises(RuntimeError, match=r'schema 1 .*retained'):
            self.catalog.fast_forward('test.t', 'dev')

        assert main_metadata() == original
        selector = {'scan.tag-name': 'historical'} if tag_only else {'scan.snapshot-id': '2'}
        history = self.catalog.get_table('test.t').copy(selector)
        assert history.field_names == ['id', 'main_col']
        assert sorted(self._read(history), key=lambda row: row['id']) == [
            {'id': 1, 'main_col': None}, {'id': 2, 'main_col': 'historical value'}]

    def test_fast_forward_with_retained_snapshot_file_schema(self):
        main, dev = self._write_divergent_branches()
        # Schema 2 has the same fields on both branches, with independent creation times.
        for table, column in ((main, 'main_col'), (dev, 'branch_col')):
            self.catalog.alter_table(table.identifier, [
                SchemaChange.rename_column(column, 'shared_col')])
        main = self.catalog.get_table('test.t')
        dev = self.catalog.get_table('test.t$branch_dev')
        assert JSON.to_dict(main.schema()) == dict(JSON.to_dict(dev.schema()), timeMillis=main.schema().time_millis)
        self._write(main, {'id': 3, 'shared_col': 'main tip'})
        for row_id in (3, 4):
            self._write(dev, {'id': row_id, 'shared_col': 'branch tip'})
        self._expire_through(main, 2)
        self._expire_through(dev, 3)
        retained = main.snapshot_manager().try_get_earliest_snapshot()
        assert (retained.id, retained.schema_id) == (3, 2)

        if isinstance(self.catalog, RustCatalog):
            self.catalog.fast_forward('test.t', 'dev')
            current = self.catalog.get_table('test.t')
            assert current.snapshot_manager().try_get_earliest_snapshot().id == 4
            assert current.schema_manager.get_schema(1) == dev.schema_manager.get_schema(1)

            history = self.catalog.get_table('test.t').copy({'scan.snapshot-id': '3'})
            # The old snapshot is retained but its file-level schema 1 was replaced.
            assert sorted(row['id'] for row in self._read(history)) == [1, 2, 3]
            assert sorted(self._read(current), key=lambda row: row['id']) == sorted(
                self._read(dev), key=lambda row: row['id'])
            return

        with pytest.raises(RuntimeError, match=r'schema 1 .*retained'):
            self.catalog.fast_forward('test.t', 'dev')

        history = self.catalog.get_table('test.t').copy({'scan.snapshot-id': '3'})
        assert sorted(self._read(history), key=lambda row: row['id']) == [
            {'id': 1, 'shared_col': None}, {'id': 2, 'shared_col': 'historical value'},
            {'id': 3, 'shared_col': 'main tip'}]

    def test_branch_time_travel_preserves_bigint_values(self):
        main = self._create_branched_table([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'count', AtomicType('INT')),
        ], {'id': 1, 'count': 1})
        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.update_column_type('count', AtomicType('BIGINT'))])
        self._write(main, {'id': 2, 'count': 2})
        self._write(self.catalog.get_table('test.t$branch_dev'), {'id': 3, 'count': 3000000000})

        historical = main.copy({'branch': 'dev', 'scan.snapshot-id': '2'})

        assert sorted(self._read(historical), key=lambda row: row['id']) == [
            {'id': 1, 'count': 1}, {'id': 3, 'count': 3000000000}]

    @pytest.mark.parametrize('branch', ['main', None])
    def test_branch_time_travel_back_to_main(self, branch):
        self._create_branched_table([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', AtomicType('STRING')),
        ], {'id': 1, 'payload': 'base'})
        self.catalog.alter_table('test.t', [
            SchemaChange.add_column('source', AtomicType('STRING'))])
        main = self.catalog.get_table('test.t')
        dev = self.catalog.get_table('test.t$branch_dev')
        self._write(main, {'id': 2, 'payload': 'main', 'source': 'web'})
        self._write(dev, {'id': 3, 'payload': 'dev'})

        historical = dev.copy({'branch': branch, 'scan.snapshot-id': '2'})

        assert historical.current_branch() == 'main'
        assert historical.field_names == ['id', 'payload', 'source']
        assert sorted(self._read(historical), key=lambda row: row['id']) == [
            {'id': 1, 'payload': 'base', 'source': None},
            {'id': 2, 'payload': 'main', 'source': 'web'},
        ]

    def test_branch_copy_reads_latest_schema(self):
        self._create_branched_table([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'count', AtomicType('INT')),
        ], {'id': 1, 'count': 1})
        self.catalog.alter_table('test.t', [
            SchemaChange.add_column('source', AtomicType('STRING'))])
        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.update_column_type('count', AtomicType('BIGINT'))])
        main = self.catalog.get_table('test.t')
        dev = self.catalog.get_table('test.t$branch_dev')
        assert main.table_schema.id == dev.table_schema.id
        self._write(dev, {'id': 2, 'count': 3000000000})

        switched = main.copy({'branch': 'dev'})
        assert sorted(self._read(switched), key=lambda row: row['id']) == [
            {'id': 1, 'count': 1}, {'id': 2, 'count': 3000000000}]
        assert switched.copy({'branch': None}).fields == main.fields

        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.add_column('quality', AtomicType('STRING'))])
        latest = main.copy({'branch': 'dev'})
        assert latest.field_names == ['id', 'count', 'quality']
        assert self._read(latest.copy({'scan.tag-name': 'base'})) == [{'id': 1, 'count': 1}]
        row = {'id': 3, 'count': 4000000000, 'quality': 'verified'}
        self._write(latest, row)
        assert row in self._read(self.catalog.get_table('test.t$branch_dev'))
        assert self._read(main) == [{'id': 1, 'count': 1, 'source': None}]

    def test_branch_copy_applies_dynamic_options_to_branch_defaults(self):
        main = self._create_branched_table([DataField(0, 'id', AtomicType('INT'))], {'id': 1})
        self.catalog.alter_table('test.t$branch_dev', [
            SchemaChange.set_option('file.compression', 'zstd'),
            SchemaChange.set_option('read.batch-size', '17'),
            SchemaChange.set_option('read.parallelism', '3')])

        configured = main.copy({'read.batch-size': '7', 'read.parallelism': None})
        switched = configured.copy({'branch': 'dev'})
        assert switched.table_schema.options['file.compression'] == 'zstd'
        assert switched.table_schema.options['read.batch-size'] == '7'
        assert 'read.parallelism' not in switched.table_schema.options
        assert main.table_schema.options['file.compression'] == 'none'

    @pytest.mark.parametrize('external', [False, True])
    def test_branch_copy_loads_rest_branch_metadata(self, rest_client, external):
        from pypaimon.common.file_io import FileIO
        from pypaimon.execution.python.schema_manager import SchemaManager

        catalog = rest_client
        name = 'default.branch_copy'
        fields = [DataField(0, 'id', AtomicType('INT'))]
        options = {}
        if external:
            path = (self.root / 'warehouse' / 'default' / 'branch_copy').as_uri()
            SchemaManager(FileIO.get(path), path).create_table(Schema(fields=fields))
            options['path'] = path
        catalog.create_table(name, Schema(fields=fields, options=options), False)
        main = catalog.get_table(name)
        if isinstance(catalog, RustCatalog):
            with pytest.raises(ValueError, match='dev.*does not exist'):
                main.copy({'branch': 'dev'})
        else:
            assert main.copy({'branch': 'dev'}).current_branch() == 'dev'
        catalog.create_branch(name, 'dev')
        catalog.alter_table(name + '$branch_dev', [
            SchemaChange.add_column('quality', AtomicType('STRING'))])

        direct = catalog.get_table(name + '$branch_dev')
        switched = main.copy({'branch': 'dev'})
        assert switched.fields == direct.fields
        assert switched.table_schema.options['path'] == direct.table_schema.options['path']
        assert switched.file_io is main.file_io
        assert switched.identifier == direct.identifier
        if isinstance(catalog, RustCatalog):
            assert switched._native.branch() == 'dev'
            assert switched.uuid() == direct.uuid()
        else:
            assert switched.catalog_environment.identifier == direct.identifier
            assert switched.catalog_environment.uuid is None
            assert switched.catalog_environment.rest_table_response == main.catalog_environment.rest_table_response

    def test_branch_copy_rejects_relocated_rest_table(self, rest_client):
        catalog = rest_client
        name = 'default.relocated'
        fields = [DataField(0, 'id', AtomicType('INT'))]
        catalog.create_table(name, Schema(fields=fields), False)
        catalog.create_branch(name, 'dev')
        dev = catalog.get_table(name + '$branch_dev')

        catalog.drop_table(name)
        location = (self.root / 'replacement').as_uri()
        catalog.create_table(name, Schema(fields=fields, options={'path': location}), False)
        assert catalog.get_table(name).table_path == location
        with pytest.raises(ValueError, match='different table location'):
            dev.copy({'branch': 'main'})

    def test_commit_retry_refreshes_snapshot_schema(self, monkeypatch):
        # Retry injection patches the Python snapshot publisher.
        self.catalog = CatalogFactory.create({'warehouse': str(self.root / 'warehouse'), 'native.enabled': False})
        original = self._create([DataField(0, 'id', AtomicType('INT'))])
        self._write(original, {'id': 1})
        builder = original.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        snapshot_commit = python_commit(commit).snapshot_commit
        publish = snapshot_commit.commit
        attempted_schemas = []

        def publish_after_schema_change(*args):
            attempted_schemas.append(args[1].schema_id)
            if len(attempted_schemas) == 1:
                self.catalog.alter_table('test.t', [
                    SchemaChange.add_column('new_column', AtomicType('STRING'))])
                return False
            return publish(*args)

        monkeypatch.setattr(snapshot_commit, 'commit', publish_after_schema_change)
        try:
            writer.write_arrow(pa.Table.from_pylist([{'id': 2}], schema=pa.schema([('id', pa.int32())])))
            messages = writer.prepare_commit()
            commit.commit(messages)
        finally:
            writer.close()
            commit.close()

        current = self.catalog.get_table('test.t')
        snapshot = current.snapshot_manager().get_latest_snapshot()
        assert attempted_schemas == [0, 1]
        assert snapshot.schema_id == current.table_schema.id == 1
        historical = current.copy({'scan.snapshot-id': str(snapshot.id)})
        assert sorted(self._read(historical), key=lambda row: row['id']) == [
            {'id': 1, 'new_column': None}, {'id': 2, 'new_column': None}]
        assert all(file.schema_id == 0
                   for split in current.new_read_builder().new_scan().plan().splits()
                   for file in split.files)

    @pytest.mark.parametrize('key,directive,field_type', [
        ('vector-field', '__VECTOR_FIELD;3', ArrayType(True, AtomicType('FLOAT'))),
        ('blob-field', '__BLOB_FIELD', AtomicType('BYTES')),
        ('blob-descriptor-field', '__BLOB_DESCRIPTOR_FIELD', AtomicType('BYTES')),
        ('blob-view-field', '__BLOB_VIEW_FIELD', AtomicType('BYTES')),
    ])
    def test_added_field_options_follow_historical_schema(self, key, directive, field_type):
        original = self._create([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', field_type, directive),
        ])
        historical_options = dict(original.table_schema.options)
        payload = [1.0, 0.0, 0.0] if key == 'vector-field' else None
        self._write(original, {'id': 1, 'payload': payload})
        original.create_tag('before_change', 1)
        self.catalog.alter_table('test.t', [
            SchemaChange.add_column('payload_v2', field_type, directive)])
        current = self.catalog.get_table('test.t')
        current_options = dict(current.table_schema.options)
        assert current_options[key] == 'payload,payload_v2'
        self._write(current, {'id': 2, 'payload': payload, 'payload_v2': payload})

        historical = current.copy({'read.batch-size': '7'}).copy({
            'scan.tag-name': 'before_change'})

        assert historical.field_names == ['id', 'payload']
        assert historical.table_schema.options[key] == 'payload'
        assert historical.table_schema.options['read.batch-size'] == '7'
        assert self._read(historical) == [{'id': 1, 'payload': payload}]
        assert current.table_schema.options == current_options
        assert current.schema_manager.get_schema(original.table_schema.id).options == historical_options

    @pytest.mark.parametrize('key,directive', [
        ('blob-descriptor-field', '__BLOB_DESCRIPTOR_FIELD'),
        ('blob-view-field', '__BLOB_VIEW_FIELD'),
    ])
    def test_dropped_reference_field_reads_original_payload(self, key, directive):
        payload = b'original-payload'
        if key == 'blob-descriptor-field':
            path = self.root / 'payload.bin'
            path.write_bytes(payload)
            reference = BlobDescriptor(str(path), 0, len(payload)).serialize()
        else:
            upstream = self._create([
                DataField(0, 'id', AtomicType('INT')),
                DataField(1, 'payload', AtomicType('BYTES'), '__BLOB_FIELD'),
            ], name='test.upstream')
            self._write(upstream, {'id': 1, 'payload': payload})
            reference = BlobViewStruct('test.upstream', 1, 0).serialize()

        original = self._create([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', AtomicType('BYTES'), directive),
        ])
        self._write(original, {'id': 1, 'payload': reference})
        assert self._read(original) == [{'id': 1, 'payload': payload}]
        self.catalog.alter_table('test.t', [SchemaChange.drop_column('payload')])
        current = self.catalog.get_table('test.t')
        assert key not in current.table_schema.options
        self._write(current, {'id': 2})

        historical = current.copy({'scan.snapshot-id': '1'})

        # Non-null references catch a missing decoder that would otherwise return raw bytes.
        assert self._read(historical) == [{'id': 1, 'payload': payload}]
        assert historical.table_schema.options[key] == 'payload'

    def test_first_vector_field_is_absent_from_historical_options(self):
        original = self._create([DataField(0, 'id', AtomicType('INT'))])
        self._write(original, {'id': 1})
        self.catalog.alter_table('test.t', [SchemaChange.add_column(
            'embedding', ArrayType(True, AtomicType('FLOAT')), '__VECTOR_FIELD;3')])
        current = self.catalog.get_table('test.t')

        historical = current.copy({'scan.snapshot-id': '1'})

        assert historical.field_names == ['id']
        assert 'vector-field' not in historical.table_schema.options
        assert self._read(historical) == [{'id': 1}]

    def test_descriptor_fallback_keeps_historical_inline_layout(self):
        legacy_key = 'blob.stored-descriptor-fields'
        original = self._create([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', AtomicType('BLOB')),
        ], {legacy_key: 'payload'})
        source = self.root / 'blob-source'
        payload = b'blob-payload'
        source.write_bytes(payload)
        messages = self._write(original, {'id': 1, 'payload': BlobDescriptor(
            source.as_uri(), 0, len(payload)).serialize()})
        assert all(f.file_name.endswith('.parquet') for msg in messages for f in msg.written_files())
        self.catalog.alter_table('test.t', [
            SchemaChange.drop_column('payload'),
            SchemaChange.add_column('reference', AtomicType('BYTES'), '__BLOB_DESCRIPTOR_FIELD'),
        ])
        current = self.catalog.get_table('test.t')

        historical = current.copy({'scan.snapshot-id': '1'})

        assert historical.table_schema.options[legacy_key] == 'payload'
        assert 'blob-descriptor-field' not in historical.table_schema.options
        assert historical.options.blob_descriptor_fields() == {'payload'}
        assert self._read(historical) == [{'id': 1, 'payload': payload}]

    def test_explicit_field_overrides_survive_repeated_copies(self):
        original = self._create([
            DataField(0, 'id', AtomicType('INT')),
            DataField(1, 'payload', ArrayType(True, AtomicType('FLOAT')), '__VECTOR_FIELD;3'),
        ])
        self._write(original, {'id': 1, 'payload': [1.0, 0.0, 0.0]})
        self.catalog.alter_table('test.t', [SchemaChange.add_column(
            'payload_v2', ArrayType(True, AtomicType('FLOAT')), '__VECTOR_FIELD;3')])
        current = self.catalog.get_table('test.t')

        for value in ('payload_v2', None):
            configured = current.copy({'vector-field': value})
            pinned = configured.copy_with_snapshot(current.snapshot(1))
            worker = pickle.loads(pickle.dumps(pinned))
            for source in (configured, worker):
                captured = table_at_snapshot(source, 1)
                assert captured.table_schema.options.get('vector-field') == value
            historical = configured.copy({'scan.snapshot-id': '1'})
            repeated = historical.copy({'read.batch-size': '7'})
            assert repeated.table_schema.options.get('vector-field') == value
            assert repeated._applied_dynamic_options == {
                'vector-field': value, 'scan.snapshot-id': '1', 'read.batch-size': '7'}

        historical = current.copy({'scan.snapshot-id': '1'})
        assert historical._applied_dynamic_options == {'scan.snapshot-id': '1'}

    def test_descriptor_fallback_override_keeps_canonical_group(self):
        original = self._create([
            DataField(0, 'id', AtomicType('INT')), DataField(1, 'payload', AtomicType('BLOB')),
        ], {'blob.stored-descriptor-fields': 'payload'})
        self._write(original, {'id': 1, 'payload': None})
        self.catalog.alter_table('test.t', [SchemaChange.add_column(
            'reference', AtomicType('BYTES'), '__BLOB_DESCRIPTOR_FIELD')])
        current = self.catalog.get_table('test.t')
        historical = current.copy({'blob.stored-descriptor-fields': None}).copy({'scan.snapshot-id': '1'})
        repeated = historical.copy({'read.batch-size': '1'})
        for table in (historical, repeated):
            assert table.table_schema.options['blob-descriptor-field'] == 'payload,reference'
            assert 'blob.stored-descriptor-fields' not in table.table_schema.options
