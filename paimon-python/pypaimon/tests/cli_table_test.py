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
import os
import shutil
import tempfile
import unittest
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.cli.cli import main
from pypaimon.common.json_util import JSON
from pypaimon.data.timestamp import Timestamp
from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.manifest.manifest_entry import ManifestEntry
from pypaimon.execution.python.manifest.manifest_file_meta import ManifestFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.schema.data_types import DataField
from pypaimon.execution.python.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.execution.python.snapshot_manager import SnapshotManager
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.tests.table_utils import schema_file_path


class CliTableTest(unittest.TestCase):
    """Integration tests for CLI with real catalog and table operations."""

    @classmethod
    def setUpClass(cls):
        """Set up test catalog, database, and table with sample data."""
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        
        # Create catalog
        cls.catalog = CatalogFactory.create({
            'warehouse': cls.warehouse
        })
        cls.catalog.create_database('test_db', True)
        
        # Create test table with sample data
        cls._create_test_table()
        
        # Create catalog config file
        cls.config_file = os.path.join(cls.tempdir, 'paimon.yaml')
        with open(cls.config_file, 'w') as f:
            f.write(f"metastore: filesystem\nwarehouse: {cls.warehouse}\n")

    @classmethod
    def tearDownClass(cls):
        """Clean up temporary directory."""
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    @classmethod
    def _create_test_table(cls):
        """Create a test table and insert sample data."""
        # Define schema
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
            ('age', pa.int32()),
            ('city', pa.string())
        ])
        
        schema = Schema.from_pyarrow_schema(pa_schema)
        cls.catalog.create_table('test_db.users', schema, False)
        
        # Get table and write data
        table = cls.catalog.get_table('test_db.users')
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        
        # Create sample data
        data = {
            'id': [1, 2, 3, 4, 5],
            'name': ['Alice', 'Bob', 'Charlie', 'David', 'Eve'],
            'age': [25, 30, 35, 28, 32],
            'city': ['Beijing', 'Shanghai', 'Guangzhou', 'Shenzhen', 'Hangzhou']
        }
        
        table_data = pa.Table.from_pydict(data, schema=pa_schema)
        table_write.write_arrow(table_data)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

    @staticmethod
    def _snapshot(snapshot_id, **overrides):
        values = dict(version=3, id=snapshot_id, schema_id=0,
                      base_manifest_list='base-{}'.format(snapshot_id),
                      delta_manifest_list='delta-{}'.format(snapshot_id),
                      total_record_count=3, delta_record_count=3,
                      commit_user='user-{}'.format(snapshot_id), commit_identifier=100,
                      commit_kind='APPEND', time_millis=1700000000123, uuid=None)
        values.update(overrides)
        return Snapshot(**values)

    def _create_snapshot_table(self, snapshots=None, primary_keys=None, options=None, suffix='snapshots'):
        """Create isolated metadata in the shared catalog without manifest or data files."""
        identifier = 'test_db.{}_{}'.format(self._testMethodName, suffix)
        fields = [DataField.from_dict({'id': 0, 'name': 'id', 'type': 'INT NOT NULL'})]
        self.catalog.create_table(identifier, Schema(fields=fields, primary_keys=primary_keys, options=options), False)
        table = self.catalog.get_table(identifier)
        manager = table.snapshot_manager()
        if snapshots is None:
            # Deliberately unordered, non-contiguous IDs distinguish numeric ordering
            # from lexical ordering. Referenced manifests/data files do not exist.
            snapshots = [
                self._snapshot(10, schema_id=2, total_record_count=9007199254740993,
                               next_row_id=9007199254740993, properties={'job': 'test'},
                               writer_version='test-writer', watermark=0),
                self._snapshot(2, schema_id=1, commit_kind='COMPACT', delta_record_count=0,
                               changelog_record_count=0, changelog_manifest_list='changelog-2'),
                self._snapshot(1, total_record_count=0, delta_record_count=0),
            ]
        if snapshots:
            table.file_io.mkdirs(manager.snapshot_dir)
            for snapshot in snapshots:
                table.file_io.try_to_write_atomic(manager.get_snapshot_path(snapshot.id), JSON.to_json(snapshot))
            table.file_io.try_to_write_atomic(manager.latest_file, str(max(s.id for s in snapshots)))
        return identifier, table

    def _create_schema_table(self):
        """Create schema history whose snapshots reference different field definitions."""
        identifier, table = self._create_snapshot_table(
            snapshots=[self._snapshot(4, schema_id=0), self._snapshot(5, schema_id=2),
                       self._snapshot(6, schema_id=10)], suffix='schemas')
        definitions = [
            {'id': 0, 'name': 'id', 'type': 'BIGINT NOT NULL', 'description': 'Identifier'},
            {'id': 1, 'name': 'region', 'type': 'STRING'},
            {'id': 2, 'name': 'profile', 'type': {'type': 'ROW', 'fields': [
                {'id': 3, 'name': 'city', 'type': 'STRING', 'description': '城市'}]}},
            {'id': 4, 'name': 'age', 'type': 'INT'},
        ]
        for schema_id, field_count in ((10, 4), (0, 2), (2, 3)):
            schema = TableSchema.from_schema(schema_id, Schema(
                fields=[DataField.from_dict(f) for f in definitions[:field_count]],
                partition_keys=['region'], options={'bucket': '-1', 'custom': '值'},
                comment='Schema {}'.format(schema_id)))
            schema.time_millis = 1700000000123 + schema_id
            with open(schema_file_path(table, schema_id), 'w') as f:
                f.write(JSON.to_json(schema))
        return identifier, table

    def _create_manifest_table(self, primary_keys=None, options=None, suffix='manifests'):
        """Write real Avro metadata without creating the referenced data files."""
        identifier, table = self._create_snapshot_table(
            snapshots=[self._snapshot(1), self._snapshot(2, changelog_manifest_list='change-2')],
            primary_keys=primary_keys, options=options, suffix=suffix)
        empty = GenericRow([], [])
        key = GenericRow([7] if primary_keys else [], table.trimmed_primary_keys_fields)
        stats = SimpleStats(GenericRow([7], table.fields), GenericRow([8], table.fields), [0])
        entry = ManifestEntry(0, empty, 0, table.total_buckets, DataFileMeta(
            file_name='data-test.parquet', file_size=1024, row_count=2,
            min_key=key, max_key=key, key_stats=SimpleStats(key, key, [0] if primary_keys else []),
            value_stats=stats, min_sequence_number=9007199254740993, max_sequence_number=9007199254740994,
            schema_id=0, level=0, extra_files=[], creation_time=Timestamp.from_epoch_millis(1700000000123),
            file_source=0))
        file_manager = ManifestFileManager(table)
        table.file_io.mkdirs(file_manager.manifest_path)
        metas = []
        for name in ('manifest-base', 'manifest-delta', 'manifest-change'):
            file_manager.write(name, [entry])
            metas.append(ManifestFileMeta(
                name, os.path.getsize(os.path.join(file_manager.manifest_path, name)), 1, 0,
                SimpleStats(empty, empty, []), 0))
        manager = ManifestListManager(table)
        for name, files in (('base-1', [metas[0]]), ('delta-1', []),
                            ('base-2', [metas[0]]), ('delta-2', [metas[1]]), ('change-2', [metas[2]])):
            manager.write(name, files)
        return identifier, table, entry

    @staticmethod
    def _replace_manifest(table, name, entries):
        manager = ManifestFileManager(table)
        manager.write(name, entries)
        size = os.path.getsize(os.path.join(manager.manifest_path, name))
        lists = ManifestListManager(table)
        for manifest_list in (('base-1', 'base-2') if name == 'manifest-base' else ('delta-2',)):
            metas = lists.read(manifest_list)
            lists.write(manifest_list, [replace(meta, file_size=size) if meta.file_name == name else meta
                                        for meta in metas])

    def _use_python_metadata(self):
        # Use the same backend for fault injection and the CLI under test.
        self.catalog = CatalogFactory.create({'warehouse': self.warehouse, 'native.enabled': False})
        self.config_file = os.path.join(self.tempdir, 'python-metadata.yaml')
        with open(self.config_file, 'w') as f:
            f.write(f"warehouse: {self.warehouse}\nnative.enabled: false\n")

    def _run_table_command(self, *argv, config=None):
        """Run a table command and capture stdout, stderr and the exit code."""
        out, err = StringIO(), StringIO()
        code = 0
        with patch('sys.argv', ['paimon', '-c', config or self.config_file, 'table'] + list(argv)):
            with patch('sys.stdout', out), patch('sys.stderr', err):
                try:
                    main()
                except SystemExit as e:
                    code = e.code
        return out.getvalue(), err.getvalue(), code

    def _run_table_command_success(self, *argv, config=None):
        out, err, code = self._run_table_command(*argv, config=config)
        self.assertEqual(0, code, err)
        self.assertEqual('', err)
        return out

    def test_full_text_search_reads_ranking_snapshot_after_overwrite(self):
        from pypaimon.globalindex.global_index_result import GlobalIndexResult
        from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilderImpl
        from pypaimon.utils.range import Range

        identifier = 'test_db.full_text_snapshot'
        schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64()), ('content', pa.string())]))
        schema.options.update({
            'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        })
        self.catalog.create_table(identifier, schema, False)
        self._append_table_row(identifier, id=1, content='apache paimon')
        table = self.catalog.get_table(identifier)
        row_id = table.snapshot_manager().get_latest_snapshot().next_row_id - 1

        def search_and_overwrite(_):
            result = GlobalIndexResult.from_range(Range(row_id, row_id))
            overwrite = table.new_batch_write_builder().overwrite()
            writer, commit = overwrite.new_write(), overwrite.new_commit()
            try:
                writer.write_arrow(pa.table({'id': [9], 'content': ['later content']}))
                commit.commit(writer.prepare_commit())
            finally:
                writer.close()
                commit.close()
            return result

        with patch.object(FullTextSearchBuilderImpl, 'execute_local', search_and_overwrite):
            output = self._run_table_command_success(
                'full-text-search', identifier, '--column', 'content', '--query', 'paimon',
                '--select', 'id', '--format', 'json')

        self.assertEqual([{'id': 1}], json.loads(output))

    def _append_table_row(self, identifier, **values):
        builder = self.catalog.get_table(identifier).new_batch_write_builder()
        writer = builder.new_write()
        commit = builder.new_commit()
        try:
            columns = {
                name: pa.array([value.as_py()], type=value.type) if isinstance(value, pa.Scalar) else [value]
                for name, value in values.items()
            }
            writer.write_arrow(pa.Table.from_pydict(columns))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()

    def test_cli_table_read_explain_snapshot_schema(self):
        from pypaimon.schema.data_types import AtomicType
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.snapshot_schema_reads'
        schema = pa.schema([('id', pa.int64()), ('message', pa.string())])
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema), False)
        self._append_table_row(identifier, id=1, message='old')
        self.catalog.alter_table(identifier, [SchemaChange.rename_column('message', 'body')])
        self._append_table_row(identifier, id=2, body='new')
        self._append_table_row(identifier, id=3, body='later')

        def read(*args):
            return json.loads(self._run_table_command_success('read', identifier, *args, '-f', 'json'))

        self.assertEqual([{'id': 1, 'message': 'old'}], read('--snapshot-id', '1'))
        self.assertEqual([{'id': 1}], read('--snapshot-id', '1', '--s', 'id', '-w', "message = 'old'", '-l', '1'))
        self.assertCountEqual([{'id': 1, 'body': 'old'}, {'id': 2, 'body': 'new'}], read('--snapshot-id', '2'))
        self.assertCountEqual([{'id': 1}, {'id': 2}, {'id': 3}], read('-s', 'id'))
        self.assertEqual(1, len(read('--snapshot-id', '2', '-l', '1')))
        plan = json.loads(self._run_table_command_success(
            'explain', identifier, '--snapshot-id', '1', '--s', 'id', '-w', "message = 'old'",
            '-l', '1', '-f', 'json'))
        self.assertEqual((1, 0, ['id'], 1), (plan['snapshot_id'], plan['schema_id'], plan['projection'], plan['limit']))
        self.assertIn('message', plan['predicate'])
        verbose_plan = self._run_table_command_success('explain', identifier, '--snapshot-id', '2', '--verbose')
        self.assertRegex(verbose_plan, r'Snapshot:\s+2\s+\(schema 1\)')
        self.assertRegex(verbose_plan, r'(?m)^ +file: \S')
        self.assertIn('old', self._run_table_command_success('read', identifier, '--snapshot-id', '1', '-s', 'message'))

        for command in ('read', 'explain'):
            for option, value in (('--select', 'body'), ('--where', "body = 'new'")):
                with self.subTest(command=command, option=option):
                    out, err, code = self._run_table_command(command, identifier, '--snapshot-id', '1', option, value)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn('body', err)

        # Reusing a name gets a new field ID, even before a fourth data snapshot exists.
        self.catalog.alter_table(identifier, [SchemaChange.drop_column('body'),
                                              SchemaChange.add_column('message', AtomicType('STRING'))])
        self.assertEqual([{'message': 'old'}], read('--snapshot-id', '1', '-s', 'message'))
        self.assertEqual([{'message': None}] * 3, read('-s', 'message'))

    def test_cli_table_read_snapshot_aggregation(self):
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.snapshot_aggregation'
        schema = pa.schema([('id', pa.int64()), ('v', pa.int64())])
        options = {'bucket': '1', 'merge-engine': 'aggregation', 'fields.v.aggregate-function': 'sum',
                   'write-only': 'true'}
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, primary_keys=['id'], options=options),
                                  False)
        self._append_table_row(identifier, id=1, v=4)
        self._append_table_row(identifier, id=1, v=6)
        before = json.loads(self._run_table_command_success('read', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertEqual([{'id': 1, 'v': 10}], before)
        self.catalog.alter_table(identifier, [SchemaChange.set_option('fields.v.aggregate-function', 'max')])
        self._append_table_row(identifier, id=2, v=3)

        rows = json.loads(self._run_table_command_success('read', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertEqual([{'id': 1, 'v': 6}], rows)
        latest = json.loads(self._run_table_command_success('read', identifier, '-f', 'json'))
        self.assertCountEqual([{'id': 1, 'v': 6}, {'id': 2, 'v': 3}], latest)
        table = self.catalog.get_table(identifier)
        for override, expected in (('min', 4), (None, 6)):
            view = table.copy_without_time_travel({'fields.v.aggregate-function': override})
            with self.subTest(override=override), patch.object(type(self.catalog), 'get_table', return_value=view):
                rows = json.loads(self._run_table_command_success(
                    'read', identifier, '--snapshot-id', '2', '-f', 'json'))
                self.assertEqual([{'id': 1, 'v': expected}], rows)

    def test_cli_table_read_snapshot_sequence_field(self):
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.snapshot_sequence'
        schema = pa.schema([('id', pa.int64()), ('seq', pa.int64())])
        options = {'bucket': '1', 'sequence.field': 'seq', 'write-only': 'true'}
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, primary_keys=['id'], options=options),
                                  False)
        self._append_table_row(identifier, id=1, seq=20)
        self._append_table_row(identifier, id=1, seq=10)
        before = json.loads(self._run_table_command_success('read', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertEqual([{'id': 1, 'seq': 20}], before)
        self.catalog.alter_table(identifier, [SchemaChange.rename_column('seq', 'rev'),
                                              SchemaChange.set_option('sequence.field.sort-order', 'descending')])

        rows = json.loads(self._run_table_command_success('read', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertEqual([{'id': 1, 'seq': 10}], rows)

    def test_cli_table_read_explain_snapshot_deletion_vectors_merge_on_read(self):
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.snapshot_deletion_vectors'
        key = 'deletion-vectors.merge-on-read'
        schema = pa.schema([('id', pa.int64())])
        options = {'bucket': '1', 'deletion-vectors.enabled': 'true', 'write-only': 'true'}
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, primary_keys=['id'], options=options),
                                  False)

        # The snapshot selects the files. The current merge-on-read option controls visibility.
        for snapshot_id, change, expected in (
                (1, SchemaChange.set_option(key, 'true'), [{'id': 1}]),
                (2, SchemaChange.remove_option(key), [])):
            self._append_table_row(identifier, id=snapshot_id)
            self.catalog.alter_table(identifier, [change])
            args = (identifier, '--snapshot-id', str(snapshot_id), '-f', 'json')
            with self.subTest(snapshot_id=snapshot_id):
                rows = json.loads(self._run_table_command_success('read', *args))
                plan = json.loads(self._run_table_command_success('explain', *args))
                self.assertCountEqual(expected, rows)
                self.assertEqual(len(expected), plan['file_count'])

    def test_cli_table_read_explain_snapshot_partition_paths(self):
        from contextlib import closing

        from pypaimon.schema.schema_change import SchemaChange

        for suffix, pt, option, value, names in (
                ('null', pa.scalar(None, pa.string()), 'partition.default-name', 'EMPTY',
                 ('__DEFAULT_PARTITION__', 'EMPTY')),
                ('date', pa.scalar(date(1970, 1, 2), pa.date32()), 'partition.legacy-name', 'false',
                 ('1', '1970-01-02'))):
            identifier = 'test_db.snapshot_partition_' + suffix
            schema = pa.schema([('id', pa.int64()), ('pt', pt.type)])
            self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, partition_keys=['pt']), False)
            self._append_table_row(identifier, id=1, pt=pt)
            self.catalog.alter_table(identifier, [SchemaChange.set_option(option, value)])
            table = self.catalog.get_table(identifier)
            # Replace the old data so each snapshot uses a single partition layout.
            with closing(table.new_batch_write_builder().new_commit()) as commit:
                commit.truncate_table()
            self._append_table_row(identifier, id=2, pt=pt)

            # Time travel preserves the current partition options, including overrides.
            _, historical = table.snapshot_view(1)
            assert historical.table_schema.options[option] == value
            assert table.copy({'scan.snapshot-id': '1'}).table_schema.options[option] == value

            # Select the old layout explicitly to read files written before the ALTER.
            old = table.copy_without_time_travel({option: None})
            for snapshot_id, row_id, name, source in ((1, 1, names[0], old), (3, 2, names[1], table)):
                with self.subTest(option=option, snapshot=snapshot_id), patch.object(
                        type(self.catalog), 'get_table', return_value=source):
                    args = (identifier, '--snapshot-id', str(snapshot_id))
                    plan = self._run_table_command_success('explain', *args, '--verbose')
                    planned = [Path(line.split('file: ', 1)[1]) for line in plan.splitlines()
                               if line.lstrip().startswith('file: ')]
                    path = next((Path(table.table_path) / ('pt=' + name)).rglob('*.parquet'))
                    self.assertEqual([path], planned)
                    read_args = ('read', *args, '-s', 'id', '-f', 'json')
                    rows = json.loads(self._run_table_command_success(*read_args))
                    self.assertEqual([{'id': row_id}], rows)

    def test_cli_table_read_explain_snapshot_branch_and_selectors(self):
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.snapshot_branch_reads'
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
        self._append_table_row(identifier, id=1)
        self.catalog.get_table(identifier).create_tag('base')
        self.catalog.create_branch(identifier, 'dev', 'base')
        branch = identifier + '$branch_dev'
        self._append_table_row(branch, id=20)
        self._append_table_row(identifier, id=2)

        for name, extra_id in ((branch, 20), (identifier, 2)):
            rows = json.loads(self._run_table_command_success('read', name, '--snapshot-id', '2', '-f', 'json'))
            self.assertCountEqual([{'id': 1}, {'id': extra_id}], rows)
            plan = json.loads(self._run_table_command_success('explain', name, '--snapshot-id', '2', '-f', 'json'))
            self.assertEqual((name, 2), (plan['table_identifier'], plan['snapshot_id']))

        # Only the incremental window can be stored in the schema.
        self.catalog.alter_table(identifier, [SchemaChange.set_option('incremental-between', '1,2')])
        self.assertEqual([{'id': 2}], json.loads(self._run_table_command_success(
            'read', identifier, '-f', 'json')))
        rows = json.loads(self._run_table_command_success(
            'read', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertCountEqual([{'id': 1}, {'id': 2}], rows)
        plan = json.loads(self._run_table_command_success(
            'explain', identifier, '--snapshot-id', '2', '-f', 'json'))
        self.assertEqual((2, 2), (plan['snapshot_id'], plan['estimated_row_count']))
        self.catalog.alter_table(identifier, [SchemaChange.remove_option('incremental-between')])

        # The tag still retains snapshot 1 after its numbered snapshot file expires.
        table = self.catalog.get_table(identifier)
        os.remove(table.snapshot_manager().get_snapshot_path(1))
        for command in ('read', 'explain'):
            out, err, code = self._run_table_command(command, identifier, '--snapshot-id', '1')
            self.assertEqual(('', 1), (out, code))
            self.assertIn('Snapshot 1 not found', err)

    def test_cli_table_read_explain_snapshot_query_auth(self):
        from pypaimon.schema.schema_change import SchemaChange

        self._use_python_metadata()
        self.catalog = CatalogFactory.create({'warehouse': self.warehouse, 'native.enabled': False})
        identifier = 'test_db.snapshot_authorized_reads'
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
        self._append_table_row(identifier, id=1)
        self.catalog.alter_table(identifier, [SchemaChange.set_option('query-auth.enabled', 'true')])
        for command in ('read', 'explain'):
            denial = PermissionError('catalog denied SELECT')
            with self.subTest(command=command), patch.object(
                    type(self.catalog), 'auth_table_query', side_effect=denial) as auth:
                out, err, code = self._run_table_command(command, identifier, '--snapshot-id', '1')
                self.assertEqual(('', 1), (out, code))
                self.assertIn('catalog denied SELECT', err)
                auth.assert_called_once()

    def test_cli_table_read_explain_snapshot_errors(self):
        self._use_python_metadata()
        identifier, _ = self._create_snapshot_table([
            self._snapshot(3, schema_id=99), self._snapshot(4, schema_id=None)])
        empty, _ = self._create_snapshot_table([], suffix='empty')
        for command in ('read', 'explain'):
            for target, snapshot_id, message in (
                    (empty, '1', 'not found'), (identifier, '2', 'not found'), (identifier, '3', 'Schema 99'),
                    (identifier, '4', 'does not contain a schema ID'),
                    (identifier + '$snapshots', '3', 'does not support')):
                with self.subTest(command=command, target=target, snapshot_id=snapshot_id):
                    out, err, code = self._run_table_command(command, target, '--snapshot-id', snapshot_id)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(target, err)
                    self.assertIn(snapshot_id, err)
                    self.assertIn(message, err)
            with patch.object(SnapshotManager, 'get_snapshot_by_id', side_effect=OSError('metadata unavailable')):
                out, err, code = self._run_table_command(command, identifier, '--snapshot-id', '3')
                self.assertEqual(('', 1), (out, code))
                self.assertIn('metadata unavailable', err)
                self.assertIn(identifier, err)
                self.assertIn('3', err)
            for invalid in ('0', '-1', 'abc'):
                with self.subTest(command=command, invalid=invalid):
                    out, err, code = self._run_table_command(command, identifier, '--snapshot-id', invalid)
                    self.assertEqual(('', 2), (out, code))
                    self.assertIn('positive integer', err)
            help_text = self._run_table_command_success(command, '--help')
            self.assertIn('--snapshot-id', help_text)
            self.assertNotRegex(help_text, r'--s\b')

    def test_cli_table_read_basic(self):
        """Test basic table read via CLI."""
        # Simulate CLI command: paimon -c <config> table read test_db.users
        with patch('sys.argv', ['paimon', '-c', self.config_file, 'table', 'read', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                
                # Verify output contains data
                self.assertIn('Alice', output)
                self.assertIn('Bob', output)
                self.assertIn('Beijing', output)
                self.assertIn('Shanghai', output)
                # Verify header
                self.assertIn('id', output.lower())
                self.assertIn('name', output.lower())

    def test_cli_table_read_with_limit(self):
        """Test table read with max results limit via CLI."""
        # Simulate CLI command: paimon table read test_db.users -n 2
        with patch('sys.argv', ['paimon', '-c', self.config_file, 'table', 'read', 'test_db.users', '-l', '2']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                
                # Verify output contains limited data (only first 2 rows)
                lines = [line for line in output.split('\n') if line.strip()]
                # Should have header + 2 data rows
                self.assertLessEqual(len(lines), 4)  # header + 2 data rows + possible empty lines

    def test_cli_table_read_with_select(self):
        """Test table read with column selection via CLI."""
        # Simulate CLI command: paimon table read test_db.users --select id,name
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '--select', 'id,name']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                
                # Verify output contains selected columns
                self.assertIn('id', output.lower())
                self.assertIn('name', output.lower())
                # Verify selected data is present
                self.assertIn('Alice', output)
                self.assertIn('Bob', output)

    def test_cli_table_read_with_invalid_select(self):
        """Test table read with invalid column selection via CLI."""
        # Simulate CLI command: paimon table read test_db.users --select invalid_column
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '--select', 'invalid_col1,invalid_col2']):
            with patch('sys.stderr', new_callable=StringIO) as mock_stderr:
                try:
                    main()
                except SystemExit:
                    pass
                
                error_output = mock_stderr.getvalue()
                
                # Verify error message contains information about invalid column
                self.assertIn("Column(s) ['invalid_col1', 'invalid_col2'] do not exist in table", error_output)

    def test_cli_with_custom_config_path(self):
        """Test CLI with custom configuration file path."""
        # Create a different config file
        custom_config = os.path.join(self.tempdir, 'custom_catalog.yaml')
        with open(custom_config, 'w') as f:
            f.write(f"metastore: filesystem\nwarehouse: {self.warehouse}\n")
        
        with patch('sys.argv', ['paimon', '-c', custom_config, 'table', 'read', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('Alice', output)

    def test_cli_table_get_basic(self):
        """Test basic table get via CLI."""
        # Simulate CLI command: paimon -c <config> table get test_db.users
        with patch('sys.argv', ['paimon', '-c', self.config_file, 'table', 'get', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                
                # Verify output is valid JSON
                import json
                schema_json = json.loads(output)
                
                # Verify schema structure
                self.assertIn('fields', schema_json)
                self.assertIsInstance(schema_json['fields'], list)
                
                # Verify field names are present
                field_names = [field['name'] for field in schema_json['fields']]
                self.assertIn('id', field_names)
                self.assertIn('name', field_names)
                self.assertIn('age', field_names)
                self.assertIn('city', field_names)

                self.assertEqual({'fields', 'partitionKeys', 'primaryKeys', 'options', 'comment'}, set(schema_json))
                expected = JSON.to_json(self.catalog.get_table('test_db.users').table_schema.to_schema(), indent=2)
                self.assertEqual(expected + '\n', output)

    def test_cli_table_get_schema_versions(self):
        identifier, _ = self._create_schema_table()
        cases = [((), ['id', 'region', 'profile', 'age']),
                 (('--schema-id', '0'), ['id', 'region']),
                 (('--schema-id', '2', '-f', 'json'), ['id', 'region', 'profile']),
                 (('--snapshot-id', '4'), ['id', 'region']),
                 (('--snapshot-id', '5'), ['id', 'region', 'profile'])]
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest snapshot lookup')):
            for options, field_names in cases:
                with self.subTest(options=options):
                    output = self._run_table_command_success('get', identifier, *options)
                    schema = json.loads(output)
                    self.assertEqual({'fields', 'partitionKeys', 'primaryKeys', 'options', 'comment'}, set(schema))
                    self.assertEqual(field_names, [f['name'] for f in schema['fields']])
                    self.assertEqual(field_names, [f.name for f in JSON.from_json(output, Schema).fields])

    def test_cli_table_list_schemas_json(self):
        identifier, _ = self._create_schema_table()
        output = self._run_table_command_success('list-schemas', identifier)
        schemas = json.loads(output)
        self.assertEqual([0, 2, 10], [s['id'] for s in schemas])
        self.assertEqual([2, 3, 4], [len(s['fields']) for s in schemas])
        self.assertEqual([1, 3, 4], [s['highestFieldId'] for s in schemas])
        self.assertEqual(3, schemas[1]['version'])
        self.assertEqual(1700000000125, schemas[1]['timeMillis'])
        self.assertEqual(['region'], schemas[1]['partitionKeys'])
        self.assertEqual([], schemas[1]['primaryKeys'])
        self.assertEqual({'bucket': '-1', 'custom': '值'}, schemas[1]['options'])
        self.assertEqual('Schema 2', schemas[1]['comment'])
        self.assertEqual({'id': 0, 'name': 'id', 'type': 'BIGINT NOT NULL', 'description': 'Identifier'},
                         schemas[1]['fields'][0])
        profile = schemas[1]['fields'][2]
        self.assertEqual(2, profile['id'])
        self.assertTrue(profile['type']['nullable'])
        self.assertEqual([{'id': 3, 'name': 'city', 'type': 'STRING', 'description': '城市'}],
                         profile['type']['fields'])
        self.assertIn('城市', output)
        self.assertEqual(schemas, json.loads(self._run_table_command_success('list-schemas', identifier, '-f', 'json')))

    def test_cli_table_schemas_format_table(self):
        identifier, _ = self._create_schema_table()
        for command in ('get', 'list-schemas'):
            with self.subTest(command=command):
                output = self._run_table_command_success(command, identifier, '--format', 'table')
                for value in ('id', 'region', 'profile', 'city', 'BIGINT NOT NULL', 'Identifier', 'Schema 10', '值'):
                    self.assertIn(value, output)
                if command == 'list-schemas':
                    self.assertEqual(['schema_id', 'fields', 'partition_keys', 'primary_keys',
                                      'options', 'comment', 'update_time'], output.splitlines()[0].split())
                    self.assertIn('2023-11-14T22:13:20.125Z', output)
                    self.assertIn('{"bucket":"-1","custom":"值"}', output)
                    self.assertIn('{"id":3,"name":"city","type":"STRING","description":"城市"}', output)
        output = self._run_table_command_success('list-schemas', 'test_db.users', '--format', 'table')
        self.assertRegex(output, r'-\s+\d{4}-\d{2}-\d{2}')

    def test_cli_table_list_schemas_limit(self):
        identifier, table = self._create_schema_table()
        schemas = json.loads(self._run_table_command_success('list-schemas', identifier, '-l', '2'))
        self.assertEqual([0, 2], [s['id'] for s in schemas])
        # The manager must stop before reading an unselected, corrupt schema.
        with open(schema_file_path(table, 5), 'w') as f:
            f.write('{invalid json')
        schemas = json.loads(self._run_table_command_success('list-schemas', identifier, '-l', '2'))
        self.assertEqual([0, 2], [s['id'] for s in schemas])

    def test_cli_table_list_schemas_skips_missing(self):
        self._use_python_metadata()
        identifier, _ = self._create_schema_table()
        original = SchemaManager.get_schema

        def disappearing_read(manager, schema_id):
            return None if schema_id == 0 else original(manager, schema_id)

        with patch.object(SchemaManager, 'get_schema', autospec=True, side_effect=disappearing_read):
            schemas = json.loads(self._run_table_command_success('list-schemas', identifier, '--limit', '1'))
        self.assertEqual([2], [s['id'] for s in schemas])

    def test_cli_table_schemas_without_snapshots(self):
        identifier, _ = self._create_snapshot_table(snapshots=[], suffix='schemas')
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('snapshot lookup')):
            self.assertEqual([0], [s['id'] for s in json.loads(
                self._run_table_command_success('list-schemas', identifier))])
            schema = json.loads(self._run_table_command_success('get', identifier, '--schema-id', '0'))
        self.assertEqual(['id'], [f['name'] for f in schema['fields']])

    def test_cli_table_list_schemas_empty(self):
        table = self.catalog.get_table('test_db.users')
        with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table):
            with patch.object(type(table.schema_manager), 'list_all', return_value=[]):
                self.assertEqual([], json.loads(self._run_table_command_success('list-schemas', 'test_db.users')))
                self.assertIn('No schemas', self._run_table_command_success(
                    'list-schemas', 'test_db.users', '-f', 'table'))

    def test_cli_table_get_missing_schema_or_snapshot(self):
        identifier, table = self._create_schema_table()
        os.remove(schema_file_path(table, 2))
        for option, value, target in (('--schema-id', '7', '7'), ('--snapshot-id', '99', '99'),
                                      ('--snapshot-id', '5', '2')):
            with self.subTest(option=option, value=value):
                out, err, code = self._run_table_command('get', identifier, option, value)
                self.assertEqual(('', 1), (out, code))
                self.assertIn(identifier, err)
                self.assertIn(target, err)

    def test_cli_table_schema_invalid_selectors(self):
        for command, option, values in (('get', '--schema-id', ('-1', 'bad')),
                                        ('get', '--snapshot-id', ('0', '-1', 'bad')),
                                        ('list-schemas', '--limit', ('0', '-1', 'bad'))):
            for value in values:
                with self.subTest(command=command, option=option, value=value):
                    out, err, code = self._run_table_command(command, 'test_db.users', option, value)
                    self.assertEqual(('', 2), (out, code))
                    self.assertIn(option, err)
        out, err, code = self._run_table_command('get', 'test_db.users', '--schema-id', '0', '--snapshot-id', '1')
        self.assertEqual(('', 2), (out, code))
        self.assertIn('not allowed with argument', err)

    def test_cli_table_get_snapshot_without_schema_id(self):
        identifier, table = self._create_schema_table()
        snapshot = json.loads(JSON.to_json(self._snapshot(5, schema_id=None)))
        for missing in (False, True):
            with self.subTest(missing=missing):
                if missing:
                    del snapshot['schemaId']
                with open(table.snapshot_manager().get_snapshot_path(5), 'w') as f:
                    json.dump(snapshot, f)
                out, err, code = self._run_table_command('get', identifier, '--snapshot-id', '5')
                self.assertEqual(('', 1), (out, code))
                self.assertIn('5', err)
                self.assertIn('schema', err.lower())

    def test_cli_table_schemas_invalid_target(self):
        for command in ('get', 'list-schemas'):
            identifiers = ('db', '.t', 'db.', 'db.t.extra', 'test_db.missing_schema_table', 'test_db.users$schemas')
            for identifier in identifiers:
                with self.subTest(command=command, identifier=identifier):
                    out, err, code = self._run_table_command(command, identifier)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(identifier, err)
            out, err, code = self._run_table_command(
                command, 'test_db.users', config=os.path.join(self.tempdir, 'missing.yaml'))
            self.assertEqual(('', 1), (out, code))
            self.assertIn('missing.yaml', err)

    def test_cli_table_schemas_corrupt_metadata(self):
        identifier, table = self._create_schema_table()
        cases = [(schema_file_path(table, 2),
                  [('get', '--schema-id', '2'), ('get', '--snapshot-id', '5'), ('list-schemas',)]),
                 (table.snapshot_manager().get_snapshot_path(5), [('get', '--snapshot-id', '5')])]
        for path, commands in cases:
            with open(path) as f:
                original = f.read()
            with open(path, 'w') as f:
                f.write('{invalid json')
            for command in commands:
                with self.subTest(path=path, command=command):
                    out, err, code = self._run_table_command(command[0], identifier, *command[1:])
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(identifier, err)
            with open(path, 'w') as f:
                f.write(original)

    def test_cli_table_schemas_permission_error(self):
        self._use_python_metadata()
        identifier, table = self._create_schema_table()
        file_io = table.file_io
        original = type(file_io).read_file_utf8

        def denied_read(io, path):
            if path.endswith('/schema-2'):
                raise PermissionError('access denied')
            return original(io, path)

        with patch.object(type(file_io), 'read_file_utf8', autospec=True, side_effect=denied_read):
            for command in (('get', '--schema-id', '2'), ('get', '--snapshot-id', '5'), ('list-schemas',)):
                with self.subTest(command=command):
                    out, err, code = self._run_table_command(command[0], identifier, *command[1:])
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(identifier, err)

    def test_cli_table_schemas_table_modes(self):
        modes = [('append', [], {'bucket': '-1'}),
                 ('primary_key', ['id'], {'bucket': '1'}),
                 ('data_evolution', [], {'bucket': '-1', 'row-tracking.enabled': 'true',
                                         'data-evolution.enabled': 'true'})]
        for name, primary_keys, options in modes:
            with self.subTest(mode=name):
                identifier, _ = self._create_snapshot_table(
                    snapshots=[], primary_keys=primary_keys, options=options, suffix=name)
                schemas = json.loads(self._run_table_command_success('list-schemas', identifier))
                self.assertEqual([0], [s['id'] for s in schemas])
                self.assertEqual(primary_keys, schemas[0]['primaryKeys'])
                self.assertEqual(options, schemas[0]['options'])
                schema = json.loads(self._run_table_command_success('get', identifier, '--schema-id', '0'))
                self.assertEqual(primary_keys, schema['primaryKeys'])
                self.assertEqual(options, schema['options'])

    def test_cli_table_snapshot_basic(self):
        """Test basic table snapshot via CLI."""
        # Simulate CLI command: paimon -c <config> table snapshot test_db.users
        table = self.catalog.get_table('test_db.users')
        # A second lookup could observe a different concurrent commit.
        with patch.object(type(table), 'latest_snapshot', wraps=table.latest_snapshot) as latest:
            output = self._run_table_command_success('snapshot', 'test_db.users')
        latest.assert_called_once_with()
        
        # Verify output is valid JSON
        snapshot_json = json.loads(output)
        
        # Verify snapshot structure
        self.assertIn('id', snapshot_json)
        self.assertIn('schemaId', snapshot_json)
        self.assertIn('commitKind', snapshot_json)
        self.assertIn('timeMillis', snapshot_json)
        self.assertIn('totalRecordCount', snapshot_json)
        self.assertIn('deltaRecordCount', snapshot_json)
        
        # Verify snapshot has valid data
        self.assertGreater(snapshot_json['id'], 0)
        self.assertGreater(snapshot_json['totalRecordCount'], 0)

    def test_cli_table_list_snapshots_json(self):
        identifier, _ = self._create_snapshot_table()
        snapshots = json.loads(self._run_table_command_success('list-snapshots', identifier, '-f', 'json'))
        self.assertEqual([1, 2, 10], [s['id'] for s in snapshots])
        self.assertEqual([0, 1, 2], [s['schemaId'] for s in snapshots])
        self.assertEqual(0, snapshots[0]['totalRecordCount'])
        self.assertNotIn('changelogRecordCount', snapshots[0])
        self.assertEqual(0, snapshots[1]['changelogRecordCount'])
        self.assertEqual('COMPACT', snapshots[1]['commitKind'])
        self.assertEqual('changelog-2', snapshots[1]['changelogManifestList'])
        self.assertEqual(9007199254740993, snapshots[2]['totalRecordCount'])
        self.assertIsInstance(snapshots[2]['totalRecordCount'], int)
        self.assertEqual({'job': 'test'}, snapshots[2]['properties'])
        self.assertEqual(1700000000123, snapshots[2]['timeMillis'])

    def test_cli_table_list_snapshots_format_table(self):
        identifier, _ = self._create_snapshot_table()
        out = self._run_table_command_success('list-snapshots', identifier)
        for text in ('Schema', 'Commit', 'Total', 'Delta', 'Changelog',
                     'user-2', 'COMPACT', '2023-11-14T22:13:20.123Z', '9007199254740993'):
            self.assertIn(text, out)
        rows = out.strip().splitlines()[1:]
        self.assertEqual(['1', '2', '10'], [row.split()[0] for row in rows])
        self.assertEqual(['0', '0', '-'], rows[0].split()[-3:])
        self.assertEqual(['3', '0', '0'], rows[1].split()[-3:])

    def test_cli_table_list_snapshots_limit(self):
        self._use_python_metadata()
        identifier, _ = self._create_snapshot_table()
        original = SnapshotManager.get_snapshot_by_id
        
        def bounded_read(manager, snapshot_id):
            self.assertIn(snapshot_id, (1, 2), 'read beyond the requested limit')
            return original(manager, snapshot_id)
        
        with patch.object(SnapshotManager, 'get_snapshot_by_id', autospec=True, side_effect=bounded_read):
            snapshots = json.loads(self._run_table_command_success(
                'list-snapshots', identifier, '-l', '2', '-f', 'json'))
        self.assertEqual([1, 2], [s['id'] for s in snapshots])

    def test_cli_table_list_snapshots_skips_expired(self):
        self._use_python_metadata()
        identifier, _ = self._create_snapshot_table()
        original = SnapshotManager.get_snapshot_by_id
        
        def disappearing_read(manager, snapshot_id):
            if snapshot_id == 1:
                return None  # Expired before the existence check.
            if snapshot_id == 2:
                raise FileNotFoundError('expired during read')
            return original(manager, snapshot_id)
        
        with patch.object(SnapshotManager, 'get_snapshot_by_id', autospec=True, side_effect=disappearing_read):
            snapshots = json.loads(self._run_table_command_success(
                'list-snapshots', identifier, '--limit', '1', '-f', 'json'))
        self.assertEqual([10], [s['id'] for s in snapshots])

    def test_cli_table_snapshot_by_id(self):
        identifier, _ = self._create_snapshot_table()
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            snapshot = json.loads(self._run_table_command_success(
                'snapshot', identifier, '--snapshot-id', '2', '--format', 'json'))
        self.assertEqual(2, snapshot['id'])
        self.assertEqual(1, snapshot['schemaId'])
        self.assertEqual(3, snapshot['totalRecordCount'])
        self.assertEqual(0, snapshot['deltaRecordCount'])
        self.assertEqual('base-2', snapshot['baseManifestList'])
        self.assertEqual('delta-2', snapshot['deltaManifestList'])

    def test_cli_table_snapshot_format_table(self):
        identifier, _ = self._create_snapshot_table()
        out = self._run_table_command_success('snapshot', identifier, '-f', 'table')
        for text in ('schemaId', 'baseManifestList', 'base-10', 'deltaManifestList', 'delta-10',
                     'nextRowId', '9007199254740993', 'properties', '{"job": "test"}',
                     'writerVersion', 'test-writer', '2023-11-14T22:13:20.123Z'):
            self.assertIn(text, out)
        self.assertNotIn('changelogManifestList', out)

    def test_cli_table_snapshots_empty(self):
        identifier, _ = self._create_snapshot_table(snapshots=[])
        self.assertEqual([], json.loads(self._run_table_command_success('list-snapshots', identifier, '-f', 'json')))
        self.assertIn('No snapshots', self._run_table_command_success('list-snapshots', identifier))
        out, err, code = self._run_table_command('snapshot', identifier)
        self.assertEqual(('', 1), (out, code))
        self.assertIn('No snapshot', err)

    def test_cli_table_snapshot_missing_id(self):
        identifier, _ = self._create_snapshot_table()
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            out, err, code = self._run_table_command('snapshot', identifier, '--snapshot-id', '9')
        self.assertEqual(('', 1), (out, code))
        self.assertIn('9', err)
        self.assertIn(identifier, err)

    def test_cli_table_snapshot_invalid_numbers(self):
        for command, option in (('list-snapshots', '--limit'), ('snapshot', '--snapshot-id')):
            for value in ('0', '-1', 'bad'):
                with self.subTest(command=command, value=value):
                    out, err, code = self._run_table_command(command, 'test_db.users', option, value)
                    self.assertEqual(('', 2), (out, code))
                    self.assertIn(option, err)

    def test_cli_table_snapshot_invalid_identifiers(self):
        for command in ('snapshot', 'list-snapshots'):
            for table in ('db', '.t', 'db.', 'db.t.extra'):
                with self.subTest(command=command, table=table):
                    out, err, code = self._run_table_command(command, table)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn('Invalid table identifier', err)

    def test_cli_table_snapshot_invalid_table(self):
        for command in ('snapshot', 'list-snapshots'):
            for table in ('test_db.missing_snapshot_table', 'test_db.users$snapshots'):
                with self.subTest(command=command, table=table):
                    out, err, code = self._run_table_command(command, table)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(table, err)

    def test_cli_table_snapshot_config_failure(self):
        for command in ('snapshot', 'list-snapshots'):
            with self.subTest(command=command):
                out, err, code = self._run_table_command(
                    command, 'test_db.users', config=os.path.join(self.tempdir, 'missing.yaml'))
                self.assertEqual(('', 1), (out, code))
                self.assertIn('missing.yaml', err)

    def test_cli_table_snapshot_corrupt_metadata(self):
        identifier, table = self._create_snapshot_table()
        with open(table.snapshot_manager().get_snapshot_path(2), 'w') as f:
            f.write('{invalid json')
        for args in (('snapshot', identifier, '--snapshot-id', '2'), ('list-snapshots', identifier, '-f', 'json')):
            with self.subTest(args=args):
                out, err, code = self._run_table_command(*args)
                self.assertEqual(('', 1), (out, code))
                self.assertIn('snapshot', err.lower())

    def test_cli_table_snapshot_permission_error(self):
        self._use_python_metadata()
        with patch.object(SnapshotManager, 'get_snapshot_by_id', side_effect=PermissionError('access denied')):
            for args in (('snapshot', 'test_db.users', '--snapshot-id', '2'),
                         ('list-snapshots', 'test_db.users', '-f', 'json')):
                with self.subTest(args=args):
                    out, err, code = self._run_table_command(*args)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn('access denied', err)

    def test_cli_table_snapshots_table_modes(self):
        for name, primary_keys, options in (
                ('append', [], {'bucket': '-1'}),
                ('pk', ['id'], {'bucket': '1'}),
                ('evolution', [], {'bucket': '-1', 'row-tracking.enabled': 'true',
                                   'data-evolution.enabled': 'true'})):
            with self.subTest(mode=name):
                identifier, _ = self._create_snapshot_table(
                    snapshots=[self._snapshot(1, next_row_id=3 if name == 'evolution' else None)],
                    primary_keys=primary_keys, options=options, suffix=name)
                snapshot = json.loads(self._run_table_command_success('snapshot', identifier, '--snapshot-id', '1'))
                self.assertEqual(1, snapshot['id'])
                if name == 'evolution':
                    self.assertEqual(3, snapshot['nextRowId'])
                listed = json.loads(self._run_table_command_success('list-snapshots', identifier, '-f', 'json'))
                self.assertEqual([1], [s['id'] for s in listed])

    def test_cli_table_list_manifests(self):
        identifier, table, _ = self._create_manifest_table()
        manager = ManifestListManager(table)
        meta = manager.read('base-2')[0]
        manager.write('base-2', [replace(meta, min_row_id=9007199254740993, max_row_id=9007199254740994),
                                 replace(meta, file_name='manifest-null')])
        latest = table.snapshot_manager().get_latest_snapshot()
        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[latest, AssertionError('resolved twice')]), \
                patch.object(ManifestFileManager, 'read', side_effect=AssertionError('manifest entries read')):
            result = json.loads(self._run_table_command_success('list-manifests', identifier, '-f', 'json'))
        self.assertEqual((identifier, 2), (result['table'], result['snapshot_id']))
        self.assertEqual([('base', 'base-2'), ('base', 'base-2'), ('delta', 'delta-2'), ('changelog', 'change-2')],
                         [(m['type'], m['manifest_list']) for m in result['manifests']])
        self.assertEqual([9007199254740993, None, None, None], [m['min_row_id'] for m in result['manifests']])
        for options, snapshot_id, names in (
                (('--type', 'delta'), 2, ['manifest-delta']),
                (('--snapshot-id', '1'), 1, ['manifest-base']),
                (('--snapshot-id', '1', '--type', 'changelog'), 1, []),
                (('-l', '1'), 2, ['manifest-base'])):
            with self.subTest(options=options):
                result = json.loads(self._run_table_command_success(
                    'list-manifests', identifier, *options, '-f', 'json'))
                self.assertEqual(snapshot_id, result['snapshot_id'])
                self.assertEqual(names, [m['file_name'] for m in result['manifests']])
        output = self._run_table_command_success('list-manifests', identifier, '--limit', '3')
        header = next(line.split() for line in output.splitlines() if 'num_added_files' in line)
        self.assertEqual(['file_name', 'file_size', 'num_added_files', 'num_deleted_files', 'schema_id',
                          'min_partition_stats', 'max_partition_stats', 'min_row_id', 'max_row_id'], header)
        rows = [line.split() for line in output.splitlines() if line.lstrip().startswith('manifest-')]
        self.assertEqual(['manifest-base', 'manifest-null', 'manifest-delta'], [row[0] for row in rows])
        self.assertEqual(['{}', '{}', '9007199254740993', '9007199254740994'], rows[0][-4:])
        self.assertEqual(['-', '-'], rows[1][-2:])

    def test_cli_table_list_manifests_skips_unrequested_lists(self):
        identifier, table, _ = self._create_manifest_table()
        os.remove(os.path.join(table.table_path, 'manifest', 'delta-2'))
        for args, expected in [(('--limit', '1'), 'base'), (('--type', 'changelog'), 'changelog')]:
            result = json.loads(self._run_table_command_success('list-manifests', identifier, *args, '-f', 'json'))
            self.assertEqual([expected], [row['type'] for row in result['manifests']])

    def test_cli_table_raw_manifests_use_python_catalog_file_io(self):
        self._use_python_metadata()
        identifier, table, _ = self._create_manifest_table()
        with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table), \
                patch.object(table.file_io, 'new_input_stream', wraps=table.file_io.new_input_stream) as opened:
            result = json.loads(self._run_table_command_success(
                'list-manifests', identifier, '--type', 'delta', '-f', 'json'))
            row, = result['manifests']
            self._run_table_command_success('manifest', identifier, '--file', row['file_name'])
        names = [Path(args[0]).name for args, _ in opened.call_args_list if '/manifest/' in str(args[0])]
        self.assertEqual([row['manifest_list'], row['file_name']], names)

    def test_cli_table_native_manifest_diagnostics_match_python_without_python_avro(self):
        from pypaimon.execution.native.runtime import native_runtime_available
        if not native_runtime_available():
            self.skipTest('pypaimon-rust not installed')
        self._use_python_metadata()
        identifier, table, entry = self._create_manifest_table(primary_keys=['id'], options={'bucket': '1'})
        # The Avro union distinguishes missing counts from a present, empty array.
        empty = replace(entry.file.value_stats, null_counts=[])
        missing = replace(SimpleStats.empty_stats(), null_counts=None)
        self._replace_manifest(table, 'manifest-delta', [
            replace(entry, file=replace(entry.file, value_stats=empty)),
            replace(entry, kind=1, file=replace(entry.file, value_stats=missing)),
        ])

        def inspect(table):
            with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table):
                lists = self._run_table_command_success('list-manifests', identifier, '-f', 'json')
                entries = self._run_table_command_success('manifest', identifier, '--file', 'manifest-delta')
                return json.loads(lists), json.loads(entries)

        expected = inspect(table)
        native = CatalogFactory.create({'warehouse': self.warehouse, 'native.enabled': True}).get_table(identifier)
        with patch.object(ManifestListManager, 'read', side_effect=AssertionError('Python manifest list')), \
                patch.object(ManifestFileManager, 'read', side_effect=AssertionError('Python manifest file')), \
                patch.object(native.file_io, 'new_input_stream', side_effect=AssertionError('Python stream')):
            self.assertEqual(expected, inspect(native))

    def test_cli_table_list_manifests_checks_snapshot_list_names(self):
        identifier, _ = self._create_snapshot_table(
            snapshots=[self._snapshot(1, delta_manifest_list='../other')])
        with patch.object(ManifestListManager, 'read') as read:
            out, err, code = self._run_table_command('list-manifests', identifier, '--type', 'delta')
            self.assertEqual(('', 1), (out, code))
            self.assertIn('file name', err)
            read.assert_not_called()

    def test_cli_table_raw_manifests_reject_query_auth(self):
        identifier, table = self._create_snapshot_table(options={'query-auth.enabled': 'true'}, snapshots=[])
        with patch.object(type(table), 'latest_snapshot') as latest, \
                patch.object(ManifestFileManager, 'read') as read:
            for args in (('list-manifests', identifier), ('manifest', identifier, '--file', 'manifest-1')):
                with self.subTest(args=args):
                    out, err, code = self._run_table_command(*args)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn('query-auth', err)
            latest.assert_not_called()
            read.assert_not_called()

    def test_cli_table_list_manifests_partition_stats(self):
        identifier = 'test_db.manifest_partitions'
        schema = pa.schema([('id', pa.int64()), ('pt', pa.string())])
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, partition_keys=['pt']), False)
        self._append_table_row(identifier, id=1, pt='west')
        result = json.loads(self._run_table_command_success('list-manifests', identifier, '-f', 'json'))
        row, = result['manifests']
        self.assertEqual(('{west}', '{west}'), (row['min_partition_stats'], row['max_partition_stats']))
        from pypaimon.cli.cli_table import _read_system_table
        system = _read_system_table(self.catalog.get_table(identifier), 'manifests', None)
        self.assertEqual(system.to_pylist(), [{k: v for k, v in row.items() if k not in ('type', 'manifest_list')}])

    def test_cli_table_list_manifests_empty_and_missing_snapshot(self):
        identifier, _ = self._create_snapshot_table(snapshots=[])
        result = json.loads(self._run_table_command_success('list-manifests', identifier, '-f', 'json'))
        self.assertEqual({'table': identifier, 'snapshot_id': None, 'manifests': []}, result)
        self.assertIn('No manifests', self._run_table_command_success('list-manifests', identifier))
        out, err, code = self._run_table_command('list-manifests', identifier, '--snapshot-id', '99')
        self.assertEqual(('', 1), (out, code))
        self.assertIn('Snapshot 99 not found', err)

    def test_cli_table_manifest_preserves_raw_entries_and_formats(self):
        identifier, table, entry = self._create_manifest_table()
        extra = dict(first_row_id=9007199254740993, write_cols=['id'], write_cols_sequences=[9007199254740994],
                     extra_files=['file.index'], embedded_index=b'\x00\xff', delete_row_count=1, file_source=1,
                     external_path='s3://warehouse/external/data-test.parquet')
        # This file is absent from all snapshot manifest lists; its data file does not exist.
        deleted = replace(entry, kind=1, file=replace(entry.file, **extra))
        ManifestFileManager(table).write('manifest-retained', [entry, deleted])
        root = Path(table.table_path)
        before = {path: path.read_bytes() for path in root.rglob('*') if path.is_file()}
        args = ('manifest', identifier, '--file', 'manifest-retained')
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('snapshot read')):
            result = json.loads(self._run_table_command_success(*args))
        self.assertEqual((identifier, 'manifest-retained', table.table_path + '/manifest/manifest-retained'),
                         (result['table'], result['manifest_file'], result['manifest_path']))
        self.assertEqual([('ADD', {}, 0), ('DELETE', {}, 0)],
                         [(e['kind'], e['partition'], e['bucket']) for e in result['entries']])
        for item in result['entries']:
            self.assertEqual(item['file']['file_path'], item['file']['logical_path'])
        file = result['entries'][0]['file']
        expected = dict(file_name='data-test.parquet', file_format='parquet', file_size=1024, row_count=2,
                        schema_id=0, min_sequence_number=9007199254740993, first_row_id=None, file_source='APPEND',
                        creation_time='2023-11-14T22:13:20.123000',
                        file_path=table.table_path + '/bucket-0/data-test.parquet')
        self.assertEqual(expected, {key: file[key] for key in expected})
        file = result['entries'][1]['file']
        expected = dict(extra, file_source='COMPACT', embedded_index={'encoding': 'base64', 'data': 'AP8='},
                        file_path=extra['external_path'])
        self.assertEqual(expected, {key: file[key] for key in expected})
        output = self._run_table_command_success(*args, '-f', 'table')
        rows = dict(line.split(None, 1) for line in output.splitlines()[1:])
        self.assertEqual(['table', 'manifest_file', 'manifest_path', 'entries'], list(rows))
        self.assertEqual(result, dict(rows, entries=json.loads(rows['entries'])))
        self.assertEqual(before, {path: path.read_bytes() for path in root.rglob('*') if path.is_file()})

    def test_cli_table_manifest_historical_schema(self):
        identifier, table, entry = self._create_manifest_table(primary_keys=['id'], options={'bucket': '1'})
        renamed = [DataField.from_dict({'id': 0, 'name': 'renamed_id', 'type': 'INT NOT NULL'}),
                   DataField.from_dict({'id': 1, 'name': 'new_column', 'type': 'STRING'})]
        schema = TableSchema.from_schema(1, Schema(
            fields=renamed, primary_keys=['renamed_id'], options={'bucket': '1'}))
        with open(schema_file_path(table, 1), 'w') as f:
            f.write(JSON.to_json(schema))
        meta = replace(entry.file, value_stats=replace(entry.file.value_stats, null_counts=None),
                       value_stats_cols=['id'])
        ManifestFileManager(table).write('manifest-old', [replace(entry, file=meta)])
        result = json.loads(self._run_table_command_success('manifest', identifier, '--file', 'manifest-old'))
        file = result['entries'][0]['file']
        self.assertEqual((0, ['id'], {'id': 7}, {'id': 7}),
                         (file['schema_id'], file['value_stats_cols'], file['min_key'], file['max_key']))
        self.assertEqual({'min_values': {'id': 7}, 'max_values': {'id': 7}, 'null_counts': {'id': 0}},
                         file['key_stats'])
        self.assertEqual({'min_values': {'id': 7}, 'max_values': {'id': 8}, 'null_counts': None}, file['value_stats'])

    def test_cli_table_manifest_typed_stats_and_partition(self):
        identifier = 'test_db.typed_manifest'
        definitions = [('pt', 'DATE'), ('amount', 'DECIMAL(30, 9)'), ('payload', 'BYTES'), ('at', 'TIMESTAMP(6)'),
                       ('nan', 'DOUBLE'), ('positive', 'DOUBLE'), ('negative', 'DOUBLE')]
        fields = [DataField.from_dict({'id': i, 'name': name, 'type': type_name})
                  for i, (name, type_name) in enumerate(definitions)]
        self.catalog.create_table(identifier, Schema(fields=fields, partition_keys=['pt']), False)
        table = self.catalog.get_table(identifier)
        empty = GenericRow([], [])
        values = [date(2026, 11, 13), Decimal('123456789012345678.123456789'), b'\x00\xff',
                  datetime(2026, 11, 13, 1, 2, 3, 123456), float('nan'), float('inf'), float('-inf')]
        stats = SimpleStats(GenericRow(values, fields), GenericRow(values, fields), [0, None, 0, 0])
        entry = ManifestEntry(0, GenericRow(values[:1], table.partition_keys_fields), 0, -1, DataFileMeta(
            'typed.parquet', 100, 1, empty, empty, SimpleStats(empty, empty, []), stats, 0, 0, 0, 0, []))
        manager = ManifestFileManager(table)
        table.file_io.mkdirs(manager.manifest_path)
        manager.write('manifest-typed', [entry])
        result = json.loads(self._run_table_command_success('manifest', identifier, '--file', 'manifest-typed'))
        self.assertEqual({'pt': '2026-11-13'}, result['entries'][0]['partition'])
        stats = result['entries'][0]['file']['value_stats']
        expected = {'pt': '2026-11-13', 'amount': '123456789012345678.123456789',
                    'payload': {'encoding': 'base64', 'data': 'AP8='}, 'at': '2026-11-13T01:02:03.123456',
                    'nan': 'NaN', 'positive': 'Infinity', 'negative': '-Infinity'}
        self.assertEqual(expected, stats['min_values'])
        self.assertEqual(expected, stats['max_values'])
        self.assertEqual(
            {'pt': 0, 'amount': None, 'payload': 0, 'at': 0, 'nan': None, 'positive': None, 'negative': None},
            stats['null_counts'])

    def test_cli_table_manifest_empty_entries_and_stats(self):
        identifier, table, entry = self._create_manifest_table()
        manager = ManifestFileManager(table)
        manager.write('manifest-empty', [])
        # Dedicated vector files can store an empty row while retaining schema field definitions.
        meta = replace(entry.file, value_stats=SimpleStats.empty_stats(), value_stats_cols=None)
        manager.write('manifest-empty-stats', [replace(entry, file=meta)])
        for name, count in (('manifest-empty', 0), ('manifest-empty-stats', 1)):
            with self.subTest(file=name):
                args = ('manifest', identifier, '--file', name)
                result = json.loads(self._run_table_command_success(*args, '--format', 'json'))
                self.assertEqual(count, len(result['entries']))
                if count:
                    self.assertEqual({'min_values': {}, 'max_values': {}, 'null_counts': {'id': None}},
                                     result['entries'][0]['file']['value_stats'])
                output = self._run_table_command_success(*args, '--format', 'table')
                rows = dict(line.split(None, 1) for line in output.splitlines()[1:])
                self.assertEqual(result['entries'], json.loads(rows['entries']))

    def test_cli_table_manifest_invalid_arguments(self):
        cases = [('manifest', 'test_db.users'), ('manifest', 'test_db.users', '--file', 'manifest-test', '-f', 'csv')]
        cases.extend(('list-manifests', 'test_db.users', option, value)
                     for option, value in (('--snapshot-id', '0'), ('--limit', '-1'), ('--type', 'invalid')))
        for args in cases:
            with self.subTest(args=args):
                out, err, code = self._run_table_command(*args)
                self.assertEqual(('', 2), (out, code))
                self.assertIn('error:', err)
        for name in ('../manifest-test', 'dir\\manifest-test', '..', '', '\x00'):
            with self.subTest(file=name):
                out, err, code = self._run_table_command('manifest', 'test_db.users', '--file', name)
                self.assertEqual(('', 1), (out, code))
                self.assertIn('file name', err.lower())

    def test_cli_table_manifest_metadata_errors(self):
        identifier, table, _ = self._create_manifest_table()
        os.remove(os.path.join(table.table_path, 'manifest', 'base-2'))
        with open(os.path.join(table.table_path, 'manifest', 'manifest-corrupt'), 'wb') as f:
            f.write(b'not avro')
        for args, message in (
                (('list-manifests', identifier), 'Failed to list manifests'),
                (('manifest', identifier, '--file', 'manifest-missing'), 'Failed to read manifest'),
                (('manifest', identifier, '--file', 'manifest-corrupt'), 'Failed to read manifest'),
                (('list-manifests', identifier + '$snapshots'), 'does not support'),
                (('manifest', identifier + '$snapshots', '--file', 'manifest-base'), 'does not support')):
            with self.subTest(args=args):
                out, err, code = self._run_table_command(*args)
                self.assertEqual(('', 1), (out, code))
                self.assertIn(message, err)

    def test_cli_table_list_files_live_snapshots_and_limits(self):
        identifier, table, entry = self._create_manifest_table()
        added = replace(entry, file=replace(entry.file, file_name='data-added.parquet',
                                            delete_row_count=0, first_row_id=9007199254740993))
        bucket = replace(added, bucket=1, file=replace(added.file, file_name='data-bucket.parquet', first_row_id=None))
        self._replace_manifest(table, 'manifest-delta', [replace(entry, kind=1), added, bucket])
        latest = table.snapshot_manager().get_latest_snapshot()
        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[latest, AssertionError('resolved twice')]):
            result = json.loads(self._run_table_command_success('list-files', identifier, '-f', 'json'))
        self.assertEqual((identifier, 2), (result['table'], result['snapshot_id']))
        files = result['files']
        self.assertEqual(['data-added.parquet', 'data-bucket.parquet'],
                         [os.path.basename(row['file_path']) for row in files])
        expected = dict(snapshot_id=2, file_format='parquet', delete_row_count=0,
                        creation_time='2023-11-14T22:13:20.123000', file_source='APPEND',
                        first_row_id=9007199254740993, write_cols=None)
        self.assertEqual(expected, {key: files[0][key] for key in expected})
        self.assertEqual([2, 2], [row['snapshot_id'] for row in files])
        self.assertNotIn('deleteRowCount', files[0])
        for options, names in ((('-l', '1'), ['data-added.parquet']),
                               (('--bucket', '1', '-l', '1'), ['data-bucket.parquet']),
                               (('--bucket', '9'), [])):
            with self.subTest(options=options):
                result = json.loads(self._run_table_command_success('list-files', identifier, *options, '-f', 'json'))
                self.assertEqual(names, [os.path.basename(row['file_path']) for row in result['files']])
                self.assertEqual(2, result['snapshot_id'])
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            result = json.loads(self._run_table_command_success(
                'list-files', identifier, '--snapshot-id', '1', '-f', 'json'))
        self.assertEqual((1, 'data-test.parquet'),
                         (result['snapshot_id'], os.path.basename(result['files'][0]['file_path'])))
        output = self._run_table_command_success('list-files', identifier)
        self.assertEqual(list(files[0]), output.splitlines()[0].split())
        self.assertRegex(output, r'9007199254740993\s+-\n')
        self.assertIn(files[0]['creation_time'], output)
        self.assertRegex(output, r'\s-\s+-\s*$')

    def test_cli_table_list_files_rejects_query_auth(self):
        identifier, table = self._create_snapshot_table(snapshots=[], options={'query-auth.enabled': 'true'})
        with patch.object(type(table), 'snapshot_manager', side_effect=AssertionError('snapshot accessed')) as manager:
            out, err, code = self._run_table_command('list-files', identifier)
        self.assertEqual(('', 1), (out, code))
        self.assertIn('not supported on a query-auth table', err)
        manager.assert_not_called()

    def test_cli_table_list_files_snapshot_schema(self):
        from pypaimon.schema.data_types import AtomicType
        from pypaimon.schema.schema_change import SchemaChange

        identifier, _, _ = self._create_manifest_table()
        for changes, current_min in (
                ([SchemaChange.rename_column('id', 'renamed')], '{renamed=7}'),
                ([SchemaChange.add_column('keep', AtomicType('INT')), SchemaChange.drop_column('renamed'),
                  SchemaChange.add_column('id', AtomicType('INT'))], '{id=null, keep=null}')):
            with self.subTest(current_min=current_min):
                self.catalog.alter_table(identifier, changes)
                history = json.loads(self._run_table_command_success(
                    'list-files', identifier, '--snapshot-id', '1', '-f', 'json'))
                file, = history['files']
                self.assertEqual(('{id=7}', '{id=8}', '{id=0}'),
                                 (file['min_value_stats'], file['max_value_stats'], file['null_value_counts']))

                latest = json.loads(self._run_table_command_success('list-files', identifier, '-f', 'json'))
                self.assertEqual(current_min, latest['files'][0]['min_value_stats'])

    def test_cli_table_list_files_arrow6_compatibility(self):
        from pypaimon.execution.python.read.system import files

        class Arrow6Table:
            """Expose the Arrow 6 Table interface, which has no to_pylist method."""

            def __init__(self, table):
                self.table = table

            def rename_columns(self, names):
                return Arrow6Table(self.table.rename_columns(names))

            def __getattr__(self, name):
                if name == 'to_pylist':
                    raise AttributeError('Arrow 6 Table has no to_pylist')
                return getattr(self.table, name)

        identifier, _, _ = self._create_manifest_table()
        build = files.build_rows
        with patch.object(files, 'build_rows', lambda *args: Arrow6Table(build(*args))):
            result = json.loads(self._run_table_command_success(
                'list-files', identifier, '--snapshot-id', '1', '-f', 'json'))
        self.assertEqual(1, len(result['files']))
        self.assertEqual(9007199254740993, result['files'][0]['min_sequence_number'])

    def test_cli_table_list_files_empty_and_errors(self):
        identifier, _ = self._create_snapshot_table(snapshots=[])
        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[None, AssertionError('resolved twice')]):
            result = json.loads(self._run_table_command_success('list-files', identifier, '-f', 'json'))
        self.assertEqual(dict(table=identifier, snapshot_id=None, files=[]), result)
        self.assertIn('No files found', self._run_table_command_success('list-files', identifier))
        identifier, table, _ = self._create_manifest_table()
        os.remove(os.path.join(table.table_path, 'manifest', 'manifest-base'))
        for args, message in (((identifier, '--snapshot-id', '99'), 'Snapshot 99 not found'),
                              ((identifier, '--snapshot-id', '1'), 'Failed to list files'),
                              ((identifier + '$snapshots',), 'does not support')):
            with self.subTest(args=args):
                out, err, code = self._run_table_command('list-files', *args)
                self.assertEqual(('', 1), (out, code))
                self.assertIn(message, err)

    def test_cli_table_list_indexes(self):
        from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
        from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
        from pypaimon.index.deletion_vector_meta import DeletionVectorMeta
        from pypaimon.index.index_file_meta import IndexFileMeta
        from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry
        from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
        from pypaimon.schema.data_types import AtomicType
        from pypaimon.schema.schema_change import SchemaChange

        identifier, table = self._create_snapshot_table(snapshots=[self._snapshot(1), self._snapshot(2)])
        self.catalog.alter_table(identifier, [SchemaChange.add_column('region', AtomicType('STRING'))])
        manifest = IndexManifestFile(table)
        dv = DeletionVectorMeta('data.parquet', 4, 12, None)
        counted_dv = DeletionVectorMeta('other.parquet', 16, 12, 3)
        start = 9007199254740993
        global_index = IndexManifestEntry(0, GenericRow([], []), 0, IndexFileMeta(
            'btree', 'btree-1', 25, 2, global_index_meta=GlobalIndexMeta(start, start + 1, 0)))
        multi_field_index = replace(global_index, index_file=IndexFileMeta(
            'btree', 'btree-2', 25, 2, global_index_meta=GlobalIndexMeta(
                start, start + 1, 1, extra_field_ids=[0], source_meta=DataEvolutionIndexSourceMeta(1).serialize())))
        hash_index = replace(global_index, index_file=IndexFileMeta('HASH', 'hash-1', 12, 3))
        dv_index = replace(global_index, index_file=IndexFileMeta(
            'DELETION_VECTORS', 'dv-1', 28, 2,
            dv_ranges={dv.data_file_name: dv, counted_dv.data_file_name: counted_dv}))
        manager = table.snapshot_manager()
        for snapshot_id, schema_id, entries in (
                (1, 0, [global_index]), (2, 1, [hash_index, dv_index, multi_field_index])):
            snapshot = self._snapshot(snapshot_id, schema_id=schema_id, index_manifest=manifest.write(entries))
            table.file_io.overwrite_file_utf8(manager.get_snapshot_path(snapshot_id), JSON.to_json(snapshot))

        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[manager.get_latest_snapshot(), AssertionError('resolved twice')]):
            result = json.loads(self._run_table_command_success('list-indexes', identifier, '-f', 'json'))
        self.assertEqual((identifier, 2), (result['table'], result['snapshot_id']))
        hash_row, dv_row, global_row = result['indexes']
        self.assertEqual([2, 2, 2], [row['snapshot_id'] for row in result['indexes']])
        self.assertEqual((1, 'region,id'), (global_row['index_field_id'], global_row['index_field_name']))
        self.assertEqual(dict(snapshot_id=2, partition='{}', bucket=0, index_type='HASH', file_name='hash-1',
                              file_size=12, row_count=3, dv_ranges=None, row_range_start=None, row_range_end=None,
                              index_field_id=None, index_field_name=None, scan_snapshot_id=None), hash_row)
        self.assertEqual(1, global_row['scan_snapshot_id'])
        self.assertCountEqual([{'f0': 'data.parquet', 'f1': 4, 'f2': 12, '_CARDINALITY': None},
                               {'f0': 'other.parquet', 'f1': 16, 'f2': 12, '_CARDINALITY': 3}], dv_row['dv_ranges'])
        limited = json.loads(self._run_table_command_success('list-indexes', identifier, '-l', '1', '-f', 'json'))
        self.assertEqual([hash_row], limited['indexes'])

        self.catalog.alter_table(identifier, [SchemaChange.rename_column('id', 'new_id')])
        historical = json.loads(self._run_table_command_success('list-indexes', identifier, '--snapshot-id', '2',
                                                                '-f', 'json'))
        self.assertEqual(result, historical)
        current = json.loads(self._run_table_command_success('list-indexes', identifier, '-f', 'json'))
        self.assertEqual([hash_row, dv_row, dict(global_row, index_field_name='region,new_id')], current['indexes'])
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            history = json.loads(self._run_table_command_success('list-indexes', identifier, '--snapshot-id', '1',
                                                                 '--format', 'json'))
        self.assertEqual(1, history['snapshot_id'])
        self.assertEqual([dict(hash_row, snapshot_id=1, index_type='btree', file_name='btree-1', file_size=25,
                               row_count=2, row_range_start=start, row_range_end=start + 1, index_field_id=0,
                               index_field_name='id')], history['indexes'])
        output = self._run_table_command_success('list-indexes', identifier, '--snapshot-id', '1')
        header, line = output.splitlines()
        self.assertEqual(list(history['indexes'][0]), header.split())
        self.assertEqual(('snapshot_id', '1'), (header.split()[0], line.split()[0]))
        self.assertIn(str(start), output)

    def test_cli_table_list_file_indexes(self):
        from pypaimon.tests.system.file_indexes_table_test import V1, V2

        identifier, table, entry = self._create_manifest_table()
        embedded = replace(entry, file=replace(entry.file, embedded_index=V1))
        external = replace(entry, file=replace(entry.file, file_name='data-new.parquet',
                                               extra_files=['data-new.index']))
        self._replace_manifest(table, 'manifest-base', [embedded])
        self._replace_manifest(table, 'manifest-delta', [replace(embedded, kind=1), external])
        bucket = Path(table.table_path) / 'bucket-0'
        bucket.mkdir()
        (bucket / 'data-new.index').write_bytes(V2)

        snapshot = table.snapshot_manager().get_latest_snapshot()
        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[snapshot, AssertionError('resolved twice')]):
            latest = json.loads(self._run_table_command_success('list-file-indexes', identifier, '-f', 'json'))
        path = bucket.as_posix() + '/'
        expected = [
            dict(snapshot_id=2, partition='{}', bucket=0, file_path=path + 'data-new.parquet',
                 file_size_in_bytes=1024, record_count=2, schema_id=0, column_name=column, index_type=kind,
                 storage_type='FILE', index_file_path=path + 'data-new.index', index_size_in_bytes=size,
                 index_container_size_in_bytes=len(V2), is_empty=empty)
            for column, kind, size, empty in [
                ('id', 'bitmap', 3, False), ('id', 'bloom-filter', 2, False),
                ('列🙂', 'bitmap', 0, True), ('列🙂', 'custom', 0, False)]]
        self.assertEqual(dict(table=identifier, snapshot_id=2, indexes=expected), latest)
        limited = json.loads(self._run_table_command_success('list-file-indexes', identifier, '-l', '1', '-f', 'json'))
        self.assertEqual(expected[:1], limited['indexes'])

        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            history = json.loads(self._run_table_command_success('list-file-indexes', identifier, '--snapshot-id', '1',
                                                                 '--format', 'json'))
        self.assertEqual(1, history['snapshot_id'])
        self.assertEqual([dict(row, snapshot_id=1, file_path=path + 'data-test.parquet', storage_type='EMBEDDED',
                               index_file_path=None, index_container_size_in_bytes=len(V1)) for row in expected],
                         history['indexes'])
        output = self._run_table_command_success('list-file-indexes', identifier, '--snapshot-id', '1', '--limit', '1')
        header, line = output.splitlines()
        self.assertEqual(list(expected[0]), header.split())
        self.assertEqual('1', line.split()[0])
        self.assertEqual(['EMBEDDED', '-', '3', str(len(V1)), 'False'], line.split()[-5:])

    def test_cli_table_list_file_indexes_empty_and_unreadable(self):
        identifier, table, entry = self._create_manifest_table()
        result = json.loads(self._run_table_command_success('list-file-indexes', identifier, '--snapshot-id', '1',
                                                            '-f', 'json'))
        self.assertEqual(dict(table=identifier, snapshot_id=1, indexes=[]), result)
        self.assertEqual(f"No indexes found for table '{identifier}' (snapshot 1).\n",
                         self._run_table_command_success('list-file-indexes', identifier, '--snapshot-id', '1'))

        indexed = replace(entry, file=replace(entry.file, file_name='data-new.parquet',
                                              extra_files=['data-new.index']))
        self._replace_manifest(table, 'manifest-delta', [indexed])
        index = Path(table.table_path) / 'bucket-0' / 'data-new.index'
        index.parent.mkdir()
        for content in (None, b'broken'):
            with self.subTest(content=content):
                if content is not None:
                    index.write_bytes(content)
                out, err, code = self._run_table_command('list-file-indexes', identifier, '-f', 'json')
                self.assertEqual(('', 1), (out, code))
                self.assertIn('data-new.index', err)
                if content is not None:
                    self.assertIn('truncated file index', err.lower())

    def test_cli_table_list_file_key_ranges(self):
        identifier, table, entry = self._create_manifest_table(primary_keys=['id'], options={'bucket': '1'})
        replacement = replace(entry, file=replace(entry.file, file_name='data-new.parquet'))
        additional = replace(entry, file=replace(entry.file, file_name='data-other.parquet'))
        self._replace_manifest(table, 'manifest-delta', [replace(entry, kind=1), replacement, additional])
        snapshot = table.snapshot_manager().get_latest_snapshot()
        with patch.object(SnapshotManager, 'get_latest_snapshot',
                          side_effect=[snapshot, AssertionError('resolved twice')]):
            latest = json.loads(self._run_table_command_success('list-file-key-ranges', identifier, '-f', 'json'))
        self.assertEqual((identifier, 2), (latest['table'], latest['snapshot_id']))
        self.assertEqual([2, 2], [row['snapshot_id'] for row in latest['file_key_ranges']])
        self.assertEqual(['data-new.parquet', 'data-other.parquet'],
                         [os.path.basename(row['file_path']) for row in latest['file_key_ranges']])
        limited = json.loads(self._run_table_command_success('list-file-key-ranges', identifier, '--limit', '1',
                                                             '--format', 'json'))
        self.assertEqual(latest['file_key_ranges'][:1], limited['file_key_ranges'])
        with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=AssertionError('latest lookup')):
            history = json.loads(self._run_table_command_success(
                'list-file-key-ranges', identifier, '--snapshot-id', '1', '-f', 'json'))
        self.assertEqual(1, history['snapshot_id'])
        path = table.table_path.rstrip('/') + '/bucket-0/data-test.parquet'
        self.assertEqual([dict(snapshot_id=1, partition='{}', bucket=0, file_path=path, file_format='parquet',
                               schema_id=0, level=0, record_count=2, file_size_in_bytes=1024,
                               min_key='[7]', max_key='[7]', first_row_id=None)], history['file_key_ranges'])

        identifier, table, entry = self._create_manifest_table(options={'row-tracking.enabled': 'true'}, suffix='rows')
        start = 9007199254740993
        tracked = replace(entry, file=replace(entry.file, first_row_id=start))
        self._replace_manifest(table, 'manifest-base', [tracked])
        result = json.loads(self._run_table_command_success('list-file-key-ranges', identifier, '--snapshot-id', '1',
                                                            '-f', 'json'))
        row, = result['file_key_ranges']
        self.assertEqual((None, None, start), (row['min_key'], row['max_key'], row['first_row_id']))
        output = self._run_table_command_success('list-file-key-ranges', identifier, '--snapshot-id', '1')
        header, line = output.splitlines()
        self.assertEqual(list(row), header.split())
        self.assertEqual(('snapshot_id', '1'), (header.split()[0], line.split()[0]))
        self.assertIn(str(start), output)

    def test_cli_table_list_file_key_ranges_snapshot_partition_path(self):
        from pypaimon.schema.schema_change import SchemaChange

        identifier = 'test_db.file_key_ranges_snapshot_partition'
        schema = pa.schema([('id', pa.int64()), ('pt', pa.string())])
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema, partition_keys=['pt']), False)
        self._append_table_row(identifier, id=1, pt=pa.scalar(None, pa.string()))
        table_path = Path(self.catalog.get_table(identifier).table_path)
        data_file, = (table_path / 'pt=__DEFAULT_PARTITION__').rglob('*.parquet')
        for partition in ('__DEFAULT_PARTITION__', 'EMPTY'):
            if partition == 'EMPTY':
                self.catalog.alter_table(identifier, [SchemaChange.set_option('partition.default-name', partition)])
            # File names come from the manifest. The current options determine the partition directory.
            expected = table_path / ('pt=' + partition) / data_file.relative_to(table_path / 'pt=__DEFAULT_PARTITION__')
            for selector in (('--snapshot-id', '1'), ()):
                with self.subTest(partition=partition, selector=selector):
                    result = json.loads(self._run_table_command_success(
                        'list-file-key-ranges', identifier, *selector, '-f', 'json'))
                    self.assertEqual(1, result['snapshot_id'])
                    row, = result['file_key_ranges']
                    self.assertEqual(expected, Path(row['file_path']))

    def test_cli_table_list_row_ranges(self):
        identifier, table, entry = self._create_manifest_table(
            options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
        start = 9007199254740993
        first = replace(entry, file=replace(entry.file, first_row_id=start))
        second = replace(entry, file=replace(entry.file, file_name='data-next.parquet', first_row_id=start + 2))
        update = replace(first, file=replace(first.file, file_name='data-update.parquet', file_size=512))
        self._replace_manifest(table, 'manifest-base', [first, second])
        self._replace_manifest(table, 'manifest-delta', [update])

        latest = json.loads(self._run_table_command_success('list-row-ranges', identifier, '-f', 'json'))
        self.assertEqual((identifier, 2), (latest['table'], latest['snapshot_id']))
        self.assertEqual([
            dict(snapshot_id=2, partition='{}', start_row_id=start, end_row_id=start + 1,
                 file_count=2, file_size_in_bytes=1536),
            dict(snapshot_id=2, partition='{}', start_row_id=start + 2, end_row_id=start + 3,
                 file_count=1, file_size_in_bytes=1024),
        ], latest['row_ranges'])
        history = json.loads(self._run_table_command_success(
            'list-row-ranges', identifier, '--snapshot-id', '1', '-l', '1', '--format', 'json'))
        self.assertEqual(1, history['snapshot_id'])
        self.assertEqual([dict(snapshot_id=1, partition='{}', start_row_id=start, end_row_id=start + 1,
                               file_count=1, file_size_in_bytes=1024)], history['row_ranges'])
        output = self._run_table_command_success('list-row-ranges', identifier, '--limit', '1')
        header, line = output.splitlines()
        self.assertEqual(['snapshot_id', 'partition', 'start_row_id', 'end_row_id', 'file_count', 'file_size_in_bytes'],
                         header.split())
        self.assertEqual(['2', '{}', str(start), str(start + 1), '2', '1536'], line.split())

    def test_cli_table_list_row_ranges_requires_data_evolution(self):
        out, err, code = self._run_table_command('list-row-ranges', 'test_db.users')
        self.assertEqual(('', 1), (out, code))
        self.assertIn('requires a Data Evolution table', err)

    def test_cli_table_index_inspection_empty_and_invalid_arguments(self):
        empty, _ = self._create_snapshot_table(snapshots=[])
        evolution, _ = self._create_snapshot_table(
            snapshots=[], options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}, suffix='rows')
        for command, key, identifier in (('list-indexes', 'indexes', empty), ('list-file-indexes', 'indexes', empty),
                                         ('list-file-key-ranges', 'file_key_ranges', empty),
                                         ('list-row-ranges', 'row_ranges', evolution)):
            with self.subTest(command=command):
                with patch.object(SnapshotManager, 'get_latest_snapshot', side_effect=[None, AssertionError()]):
                    result = json.loads(self._run_table_command_success(command, identifier, '-f', 'json'))
                self.assertEqual({'table': identifier, 'snapshot_id': None, key: []}, result)
                self.assertEqual(f"No {key.replace('_', ' ')} found for table '{identifier}' (snapshot -).\n",
                                 self._run_table_command_success(command, identifier))
                for options, code, message in ((['--snapshot-id', '99'], 1, 'Snapshot 99 not found'),
                                               (['--snapshot-id', '0'], 2, 'positive integer'),
                                               (['--limit', '-1'], 2, 'positive integer')):
                    out, err, actual_code = self._run_table_command(command, identifier, *options)
                    self.assertEqual(('', code), (out, actual_code))
                    self.assertIn(message, err)

    def test_cli_table_index_inspection_metadata_errors(self):
        snapshots = [self._snapshot(1), self._snapshot(2, index_manifest='missing-index-manifest')]
        identifier, table = self._create_snapshot_table(snapshots=snapshots)
        # Base and delta can be read concurrently. Only the base should be missing.
        manifests = ManifestListManager(table)
        table.file_io.mkdirs(manifests.manifest_path)
        manifests.write('delta-2', [])
        history = json.loads(self._run_table_command_success('list-indexes', identifier, '--snapshot-id', '1',
                                                             '-f', 'json'))
        self.assertEqual(dict(table=identifier, snapshot_id=1, indexes=[]), history)
        self.assertEqual(f"No indexes found for table '{identifier}' (snapshot 1).\n",
                         self._run_table_command_success('list-indexes', identifier, '--snapshot-id', '1'))
        for command, missing in (('list-indexes', 'missing-index-manifest'), ('list-file-indexes', 'base-2'),
                                 ('list-file-key-ranges', 'base-2')):
            for target, message in ((identifier, missing), (identifier + '$snapshots', 'does not support')):
                with self.subTest(command=command, table=target):
                    out, err, code = self._run_table_command(command, target)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(message, err)
        table.file_io.overwrite_file_utf8(table.table_path + '/manifest/missing-index-manifest', 'broken')
        out, err, code = self._run_table_command('list-indexes', identifier, '-f', 'json')
        self.assertEqual(('', 1), (out, code))
        self.assertIn('missing-index-manifest', err)

        identifier, table = self._create_snapshot_table(snapshots=[self._snapshot(1)], suffix='protected',
                                                        options={'query-auth.enabled': 'true'})
        result = json.loads(self._run_table_command_success('list-indexes', identifier, '-f', 'json'))
        self.assertEqual([], result['indexes'])
        with patch.object(type(table), 'snapshot_manager', side_effect=AssertionError('snapshot accessed')) as manager:
            for command in ('list-file-indexes', 'list-file-key-ranges', 'list-row-ranges'):
                for selector in ((), ('--snapshot-id', '1')):
                    with self.subTest(command=command, selector=selector):
                        out, err, code = self._run_table_command(command, identifier, *selector)
                        self.assertEqual(('', 1), (out, code))
                        self.assertIn('query-auth', err)
            manager.assert_not_called()

    def test_cli_table_file_rejects_query_auth(self):
        identifier, _ = self._create_snapshot_table(snapshots=[], options={'query-auth.enabled': 'true'})
        with patch('pypaimon.cli.cli_table._table_file_paths',
                   side_effect=AssertionError('file path resolved')) as paths:
            for table_name in (identifier, identifier + '$snapshots'):
                with self.subTest(table=table_name):
                    out, err, code = self._run_table_command('file', table_name, '--file', 'missing.parquet')
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn('not supported on a query-auth table', err)
        paths.assert_not_called()

    def test_cli_table_file_parquet_metadata_and_formats(self):
        import pyarrow.parquet as pq

        identifier, table = self._create_snapshot_table(snapshots=[])
        label = 'east\u2028west\u2029south'
        path = Path(self.tempdir) / f'standalone file%2F#{label}.PARQUET'
        schema = pa.schema([('id', pa.int64()), ('payload', pa.binary()), ('unknown', pa.int32()),
                            ('label', pa.string())],
                           metadata={b'author': b'test'})
        data = pa.Table.from_pydict(dict(id=[9007199254740993, 9007199254740994],
                                         payload=[b'\x00\xff', None], unknown=[None, None],
                                         label=[label, 'north']), schema=schema)
        pq.write_table(data, path, row_group_size=1, compression='zstd', write_statistics=['id', 'payload', 'label'])
        with patch.object(type(table), 'snapshot_manager', side_effect=AssertionError('snapshot read')), \
                patch.object(pq.ParquetFile, 'read', side_effect=AssertionError('data read')), \
                patch.object(pq.ParquetFile, 'iter_batches', side_effect=AssertionError('data read')):
            result = json.loads(self._run_table_command_success('file', identifier, '--file', str(path)))
            output = self._run_table_command_success('file', identifier, '--file', str(path), '-f', 'table')
            uri = json.loads(self._run_table_command_success('file', identifier, '--file', path.as_uri()))
        self.assertEqual((identifier, str(path), 'parquet', path.stat().st_size),
                         (result['table'], result['file_path'], result['file_format'], result['file_size_in_bytes']))
        self.assertNotIn('snapshot_id', result)
        metadata = result['metadata']
        self.assertEqual((2, 4, 2), (metadata['num_rows'], metadata['num_columns'], metadata['num_row_groups']))
        self.assertIn('id: int64', result['schema']['arrow'])
        self.assertEqual(('id', 'INT64'),
                         (result['schema']['parquet'][0]['path'], result['schema']['parquet'][0]['physical_type']))
        columns = metadata['row_groups'][0]['columns']
        self.assertEqual((9007199254740993, 'ZSTD'), (columns[0]['statistics']['min'], columns[0]['compression']))
        self.assertEqual({'encoding': 'base64', 'data': 'AP8='}, columns[1]['statistics']['min'])
        self.assertEqual(1, metadata['row_groups'][1]['columns'][1]['statistics']['null_count'])
        self.assertIsNone(columns[2]['statistics'])
        self.assertEqual(label, columns[3]['statistics']['min'])
        self.assertNotIn('key_value_metadata', metadata)
        lines = output.rstrip('\n').split('\n')
        self.assertEqual(['Field', 'Value'], lines[0].split())
        value_start = lines[0].index('Value')
        rows = {}
        field = None
        for line in lines[1:]:
            if line[:value_start].strip():
                field = line[:value_start].strip()
                rows[field] = line[value_start:]
            else:
                rows[field] += '\n' + line[value_start:]
        self.assertTrue(rows['schema'].startswith('{\n'))
        self.assertTrue(rows['metadata'].startswith('{\n'))
        self.assertEqual(result, dict(rows, file_size_in_bytes=int(rows['file_size_in_bytes']),
                                      schema=json.loads(rows['schema']), metadata=json.loads(rows['metadata'])))
        self.assertEqual(dict(result, file_path=path.as_uri()), uri)

    def test_cli_table_file_metadata_path_round_trip(self):
        pa_schema = pa.schema([('id', pa.int32()), ('pt', pa.string())])
        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['pt'], options={'bucket': '-1'})
        warehouse_uri = Path(self.warehouse).as_uri()
        for index, warehouse in enumerate((self.warehouse, warehouse_uri,
                                           warehouse_uri.replace('file:///', 'file://localhost/'))):
            with self.subTest(warehouse=warehouse):
                name = '{}_{}'.format(self._testMethodName, index)
                identifier = 'test_db.' + name
                # Write through the local catalog; URI handling is exercised by the CLI below.
                self.catalog.create_table(identifier, schema, False)
                table = self.catalog.get_table(identifier)
                builder = table.new_batch_write_builder()
                writer, commit = builder.new_write(), builder.new_commit()
                try:
                    writer.write_arrow(pa.Table.from_pydict(
                        {'id': [1, 2, 3], 'pt': ['a/b', 'a%2Fb', 'a b?#']}, schema=pa_schema))
                    commit.commit(writer.prepare_commit())
                finally:
                    writer.close()
                    commit.close()
                config = Path(self.tempdir) / ('file-path-{}.yaml'.format(index))
                config.write_text('metastore: filesystem\nwarehouse: {}\n'.format(warehouse))
                files = json.loads(self._run_table_command_success(
                    'list-files', identifier, '-f', 'json', config=str(config)))['files']
                self.assertEqual(3, len(files))
                paths = {row['file_path'] for row in files}
                self.assertTrue(any('/pt=a%2Fb/' in path for path in paths))
                if index:
                    self.assertTrue(all(path.startswith('file:') for path in paths))
                manifests = json.loads(self._run_table_command_success(
                    'list-manifests', identifier, '--type', 'delta', '-f', 'json', config=str(config)))
                manifest_paths = set()
                for manifest in manifests['manifests']:
                    entries = json.loads(self._run_table_command_success(
                        'manifest', identifier, '--file', manifest['file_name'], config=str(config)))['entries']
                    manifest_paths.update(entry['file']['file_path'] for entry in entries)
                self.assertEqual(paths, manifest_paths)
                physical_files = list((Path(self.warehouse) / 'test_db.db' / name).rglob('*.parquet'))
                for row in files:
                    with self.subTest(file=row['file_path']):
                        physical = next(path for path in physical_files
                                        if row['file_path'].endswith(path.relative_to(self.warehouse).as_posix()))
                        expected = json.loads(self._run_table_command_success(
                            'file', identifier, '--file', str(physical), config=str(config)))
                        self.assertEqual(row['record_count'], expected['metadata']['num_rows'])
                        self.assertEqual(row['file_size_in_bytes'], expected['file_size_in_bytes'])
                        for path in (row['file_path'], physical.as_uri()):
                            actual = json.loads(self._run_table_command_success(
                                'file', identifier, '--file', path, config=str(config)))
                            self.assertEqual(dict(expected, file_path=path), actual)

    def test_cli_table_file_literal_paths_and_encoded_uris(self):
        import pyarrow.parquet as pq

        literal = Path(self.tempdir) / 'literal%20file.parquet'
        decoded = Path(self.tempdir) / 'literal file.parquet'
        literal_only = Path(self.tempdir) / 'literal%2Fonly.parquet'
        uri_only = Path(self.tempdir) / 'encoded only.parquet'
        for path, rows in ((literal, [1]), (decoded, [2, 3]), (literal_only, [4]), (uri_only, [5, 6])):
            pq.write_table(pa.table({'id': rows}), path)
        linked_literal = Path(self.tempdir) / 'linked%20file.parquet'
        linked_decoded = Path(self.tempdir) / 'linked file.parquet'
        os.link(literal, linked_literal)
        os.link(literal, linked_decoded)
        for path, expected, rows in ((str(literal), literal, 1), (literal.as_uri(), literal, 1),
                                     (str(decoded), decoded, 2), (linked_decoded.as_uri(), linked_literal, 1),
                                     ('file:///' + literal_only.as_posix().lstrip('/'), literal_only, 1),
                                     (uri_only.as_uri(), uri_only, 2),
                                     (uri_only.as_uri().replace('file:', 'FILE:'), uri_only, 2),
                                     (uri_only.as_uri().replace('file:', 'FiLe:'), uri_only, 2),
                                     (uri_only.as_uri().replace('file:///', 'file:/'), uri_only, 2),
                                     (uri_only.as_uri().replace('file:///', 'file://localhost/'), uri_only, 2)):
            with self.subTest(path=path):
                result = json.loads(self._run_table_command_success('file', 'test_db.users', '--file', path))
                self.assertEqual(path, result['file_path'])
                self.assertEqual(rows, result['metadata']['num_rows'])
                self.assertEqual(expected.stat().st_size, result['file_size_in_bytes'])

    def test_cli_table_file_uri_with_directory_candidate(self):
        import pyarrow.parquet as pq

        path = Path(self.tempdir) / 'day 1.parquet'
        (path.parent / 'day%201.parquet').mkdir()
        pq.write_table(pa.table({'id': [7, 9]}), path)

        result = json.loads(self._run_table_command_success('file', 'test_db.users', '--file', path.as_uri()))
        self.assertEqual(2, result['metadata']['num_rows'])

    def test_cli_table_file_ambiguous_paths(self):
        import pyarrow.parquet as pq

        literal = Path(self.tempdir) / 'collision%20file.parquet'
        decoded = Path(self.tempdir) / 'collision file.parquet'
        for path, rows in ((literal, [1]), (decoded, [2, 3])):
            pq.write_table(pa.table({'id': rows}), path)
        table = self.catalog.get_table('test_db.users')
        for prefix in ('file://localhost/', 'file:/', 'file:///',
                       'FILE://localhost/', 'FILE:/', 'FILE:///',
                       'FiLe://localhost/', 'FiLe:/', 'FiLe:///'):
            with self.subTest(prefix=prefix):
                uri = decoded.as_uri().replace('file:///', prefix)
                with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table), \
                        patch.object(table.file_io, 'new_input_stream',
                                     wraps=table.file_io.new_input_stream) as stream:
                    out, err, code = self._run_table_command('file', 'test_db.users', '--file', uri)
                self.assertEqual(('', 1), (out, code))
                self.assertIn('Ambiguous --file', err)
                self.assertIn(literal.as_posix(), err)
                self.assertIn(decoded.as_posix(), err)
                self.assertIn('plain filesystem path', err)
                stream.assert_not_called()

    def test_cli_table_file_io_errors_do_not_retry_uri(self):
        table = self.catalog.get_table('test_db.users')
        path = Path(self.tempdir) / 'unreadable%20file.parquet'
        path.write_bytes(b'not parquet')
        for operation, error in (('get_file_status', PermissionError('access denied')),
                                 ('new_input_stream', PermissionError('access denied')),
                                 ('new_input_stream', FileNotFoundError('file disappeared'))):
            with self.subTest(operation=operation, error=error):
                with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table), \
                        patch.object(table.file_io, operation, side_effect=error) as call:
                    out, err, code = self._run_table_command(
                        'file', 'test_db.users', '--file', 'file:/' + path.as_posix().lstrip('/'))
                self.assertEqual(('', 1), (out, code))
                self.assertIn(str(error), err)
                call.assert_called_once()
                self.assertEqual(path, Path(call.call_args[0][0]))

        uri = 'file:' + path.as_posix()
        get_status = table.file_io.get_file_status

        def deny_uri(candidate):
            if candidate == uri:
                raise PermissionError('cannot check URI candidate')
            return get_status(candidate)

        with patch('pypaimon.cli.cli_table._open_schema_table', return_value=table), \
                patch.object(table.file_io, 'get_file_status', side_effect=deny_uri), \
                patch.object(table.file_io, 'new_input_stream',
                             wraps=table.file_io.new_input_stream) as stream:
            out, err, code = self._run_table_command('file', 'test_db.users', '--file', uri)
        self.assertEqual(('', 1), (out, code))
        self.assertIn('cannot check URI candidate', err)
        stream.assert_not_called()

        missing = (Path(self.tempdir) / 'missing file.parquet').as_uri()
        out, err, code = self._run_table_command('file', 'test_db.users', '--file', missing)
        self.assertEqual(('', 1), (out, code))
        self.assertIn('Failed to inspect file', err)
        self.assertNotIn('Ambiguous --file', err)

    def test_cli_table_file_empty_and_invalid_files(self):
        import pyarrow.parquet as pq

        path = Path(self.tempdir) / 'empty.parquet'
        pq.write_table(pa.table({'id': pa.array([], type=pa.int64())}), path)
        result = json.loads(self._run_table_command_success('file', 'test_db.users', '--file', str(path)))
        self.assertEqual(0, result['metadata']['num_rows'])
        renamed = Path(self.tempdir) / 'renamed.avro'
        renamed.write_bytes(path.read_bytes())
        corrupt = Path(self.tempdir) / 'corrupt.parquet'
        corrupt.write_bytes(b'invalid footer')
        for candidate, message in ((Path(self.tempdir) / 'missing.parquet', 'Failed to inspect file'),
                                   (Path(self.tempdir), 'regular file'),
                                   (renamed, 'Only Parquet'),
                                   (corrupt, 'Failed to inspect file')):
            with self.subTest(path=candidate):
                out, err, code = self._run_table_command('file', 'test_db.users', '--file', str(candidate))
                self.assertEqual(('', 1), (out, code))
                self.assertIn(message, err)
                if candidate == corrupt:
                    self.assertNotIn('Unsupported file format', err)

    def test_cli_table_files_invalid_arguments(self):
        for command, args in (
                ('list-files', ('--snapshot-id', '0')), ('list-files', ('--limit', '-1')),
                ('list-files', ('--bucket', 'bad')), ('list-files', ('--partition', 'dt=2024-01-01')),
                ('file', ()), ('file', ('--file', 'data.parquet', '--snapshot-id', '1')),
                ('file', ('--file', 'data.parquet', '--limit', '1')),
                ('file', ('--file', 'data.parquet', '--bucket', '0'))):
            with self.subTest(command=command, args=args):
                out, err, code = self._run_table_command(command, 'test_db.users', *args)
                self.assertEqual(('', 2), (out, code))
                option = args[2] if len(args) > 2 else args[0] if args else '--file'
                self.assertIn(option, err)

    def test_cli_table_create_with_json_schema(self):
        """Test table create with JSON schema file."""
        import json
        
        schema_file = os.path.join(self.tempdir, 'test_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'order_id', 'type': 'BIGINT'},
                {'id': 1, 'name': 'customer_id', 'type': 'INT'},
                {'id': 2, 'name': 'amount', 'type': 'DOUBLE'}
            ],
            'partitionKeys': ['customer_id'],
            'options': {'bucket': '3'}
        }
        
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)
        
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'create', 'test_db.orders', '-s', schema_file]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('created successfully', output)
        
        # Verify table was created with correct schema
        table = self.catalog.get_table('test_db.orders')
        schema = table.table_schema
        self.assertEqual(len(schema.fields), 3)
        self.assertIn('customer_id', schema.partition_keys)

    def test_cli_table_import_csv(self):
        """Test table import from CSV file via CLI."""
        import pandas as pd
        
        # Create a CSV file with test data
        csv_file = os.path.join(self.tempdir, 'test_import.csv')
        df = pd.DataFrame({
            'id': [10, 11, 12],
            'name': ['Frank', 'Grace', 'Henry'],
            'age': [40, 45, 50],
            'city': ['Tokyo', 'Seoul', 'Singapore']
        })
        df.to_csv(csv_file, index=False)
        
        # Simulate CLI command: paimon table import test_db.users --input test_import.csv
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'import', 'test_db.users', '-i', csv_file]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('Successfully imported', output)
                self.assertIn('3 rows', output)
        
        # Verify data was imported by reading the table
        with patch('sys.argv', ['paimon', '-c', self.config_file, 'table', 'read', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                # Check that new data is present
                self.assertIn('Frank', output)
                self.assertIn('Grace', output)
                self.assertIn('Henry', output)

    def test_cli_table_import_json(self):
        """Test table import from JSON file via CLI."""
        import pandas as pd
        
        # Create a JSON file with test data
        json_file = os.path.join(self.tempdir, 'test_import.json')
        df = pd.DataFrame({
            'id': [20, 21],
            'name': ['Ivy', 'Jack'],
            'age': [55, 60],
            'city': ['Sydney', 'Melbourne']
        })
        df.to_json(json_file, orient='records')
        
        # Simulate CLI command: paimon table import test_db.users --input test_import.json
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'import', 'test_db.users', '-i', json_file]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('Successfully imported', output)
                self.assertIn('2 rows', output)
        
        # Verify data was imported by reading the table
        with patch('sys.argv', ['paimon', '-c', self.config_file, 'table', 'read', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                # Check that new data is present
                self.assertIn('Ivy', output)
                self.assertIn('Jack', output)

    def _import_rows(self, filename, contents, fields):
        identifier = 'test_db.' + self._testMethodName
        schema = Schema.from_pyarrow_schema(pa.schema(fields))
        self.catalog.create_table(identifier, schema, False)
        source = Path(self.tempdir) / filename
        source.write_text(contents, encoding='utf-8')
        self._run_table_command_success('import', identifier, '-i', str(source))
        reader = self.catalog.get_table(identifier).new_read_builder()
        return reader.new_read().to_arrow(reader.new_scan().plan()).to_pylist()

    def test_cli_table_import_csv_preserves_ids_and_strings(self):
        rows = self._import_rows(
            'ids.csv', 'code,reply_to\n00123,1412494765889401333\nNA,\n',
            [('reply_to', pa.int64()), ('code', pa.string())])
        self.assertCountEqual(rows, [{'reply_to': 1412494765889401333, 'code': '00123'},
                                     {'reply_to': None, 'code': 'NA'}])

    def test_cli_table_import_csv_typed_values(self):
        rows = self._import_rows(
            'typed.csv', 'day,ts,amount\n2024-01-02,2024-01-02 03:04:05.123456,12.34\n',
            [('day', pa.date32()), ('ts', pa.timestamp('us')), ('amount', pa.decimal128(10, 2))])
        self.assertEqual(rows, [{'day': date(2024, 1, 2), 'ts': datetime(2024, 1, 2, 3, 4, 5, 123456),
                                 'amount': Decimal('12.34')}])

    def test_cli_table_import_json_preserves_integers(self):
        rows = self._import_rows(
            'records.json', '[{"created_at":1700000000,"reply_to":1412494765889401333},'
                            '{"created_at":1700000001,"reply_to":null}]',
            [('created_at', pa.int64()), ('reply_to', pa.int64())])
        self.assertCountEqual(rows, [{'created_at': 1700000000, 'reply_to': 1412494765889401333},
                                     {'created_at': 1700000001, 'reply_to': None}])

    def test_cli_table_import_column_oriented_json(self):
        rows = self._import_rows(
            'columns.json', '{"id":{"0":1412494765889401333,"1":null},'
                            '"price":{"1":0.05,"0":12345678901234567.89}}',
            [('id', pa.int64()), ('price', pa.decimal128(20, 2))])
        self.assertCountEqual(rows, [{'id': 1412494765889401333, 'price': Decimal('12345678901234567.89')},
                                     {'id': None, 'price': Decimal('0.05')}])

    def test_cli_table_import_json_retains_map_type(self):
        rows = self._import_rows(
            'map.json', '[{"scores":{"a":1.9},"weight":1.9}]',
            [('scores', pa.map_(pa.string(), pa.float64())), ('weight', pa.float64())])
        self.assertEqual(rows, [{'scores': [('a', 1.9)], 'weight': 1.9}])

    def test_cli_table_import_empty_file(self):
        """Test table import warns with formatted input file path when file has no rows."""
        empty_csv = os.path.join(self.tempdir, 'empty_import.csv')
        with open(empty_csv, 'w', encoding='utf-8') as f:
            f.write('id,name,age,city\n')

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'import', 'test_db.users', '-i', empty_csv]):
            with patch('sys.stderr', new_callable=StringIO) as mock_stderr:
                try:
                    main()
                except SystemExit:
                    pass

                err_output = mock_stderr.getvalue()
                self.assertIn(f"Warning: No data found in file '{empty_csv}'.", err_output)
                self.assertNotIn('{input_file}', err_output)

    def test_cli_table_drop_basic(self):
        """Test basic table drop via CLI."""
        import json
        
        # Create a table to drop
        schema_file = os.path.join(self.tempdir, 'drop_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'name', 'type': 'STRING'}
            ],
            'primaryKeys': ['id']
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)
        
        # Create the table first
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'create', 'test_db.table_to_drop', '-s', schema_file]):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass
        
        # Verify table exists
        table = self.catalog.get_table('test_db.table_to_drop')
        self.assertIsNotNone(table)
        
        # Drop the table
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'drop', 'test_db.table_to_drop']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('dropped successfully', output)
        
        # Verify table no longer exists
        with self.assertRaises(Exception):
            self.catalog.get_table('test_db.table_to_drop')

    def test_cli_table_alter_set_option(self):
        """Test table alter set-option via CLI."""
        # Create test table
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_set_opt',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_set_opt',
                    'set-option', '-k', 'snapshot.num-retained-max', '-v', '10']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)
        
        # Verify option was set
        table = self.catalog.get_table('test_db.alter_set_opt')
        self.assertEqual(table.table_schema.options.get('snapshot.num-retained-max'), '10')

    def test_cli_table_alter_remove_option(self):
        """Test table alter remove-option via CLI."""
        # Create test table
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_rm_opt',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # First set an option
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_rm_opt',
                    'set-option', '-k', 'test.option', '-v', 'test_value']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass
        
        # Then remove it
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_rm_opt',
                    'remove-option', '-k', 'test.option']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)
        
        # Verify option was removed
        table = self.catalog.get_table('test_db.alter_rm_opt')
        self.assertNotIn('test.option', table.table_schema.options)

    def test_cli_table_alter_add_column(self):
        """Test table alter add-column via CLI."""
        # Create test table
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_add_col',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_add_col',
                    'add-column', '-n', 'email', '-t', 'STRING']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)
        
        # Verify column was added
        table = self.catalog.get_table('test_db.alter_add_col')
        field_names = [f.name for f in table.table_schema.fields]
        self.assertIn('email', field_names)

    def test_cli_table_alter_drop_column(self):
        """Test table alter drop-column via CLI."""
        # Create test table
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_drop_col',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # First add a column to drop
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_drop_col',
                    'add-column', '-n', 'temp_col', '-t', 'INT']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass
        
        # Drop the column
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_drop_col',
                    'drop-column', '-n', 'temp_col']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)
        
        # Verify column was dropped
        table = self.catalog.get_table('test_db.alter_drop_col')
        field_names = [f.name for f in table.table_schema.fields]
        self.assertNotIn('temp_col', field_names)

    def test_cli_table_alter_rename_column(self):
        """Test table alter rename-column via CLI."""
        # Create test table
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_rename_col',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # First add a column to rename
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_rename_col',
                    'add-column', '-n', 'rename_me', '-t', 'STRING']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass
        
        # Rename the column
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_rename_col',
                    'rename-column', '-n', 'rename_me', '-m', 'renamed_col']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass
                
                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)
        
        # Verify column was renamed
        table = self.catalog.get_table('test_db.alter_rename_col')
        field_names = [f.name for f in table.table_schema.fields]
        self.assertNotIn('rename_me', field_names)
        self.assertIn('renamed_col', field_names)

    def test_cli_table_alter_column_type(self):
        """Test table alter alter-column to change column type via CLI."""
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'score', 'type': 'INT'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_col_type',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_col_type',
                    'alter-column', '-n', 'score', '-t', 'BIGINT']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_col_type')
        score_field = table.field_dict['score']
        self.assertEqual(score_field.type.type, 'BIGINT')

    def test_cli_table_alter_column_comment(self):
        """Test table alter alter-column to change column comment via CLI."""
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'name', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_col_comment',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_col_comment',
                    'alter-column', '-n', 'name', '-c', 'User full name']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_col_comment')
        name_field = [f for f in table.table_schema.fields if f.name == 'name'][0]
        self.assertEqual(name_field.description, 'User full name')

    def test_cli_table_alter_column_position(self):
        """Test table alter alter-column to change column position via CLI."""
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'name', 'type': 'STRING'},
                {'id': 2, 'name': 'age', 'type': 'INT'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_col_pos',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # Move 'age' to first position
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_col_pos',
                    'alter-column', '-n', 'age', '--first']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_col_pos')
        field_names = [f.name for f in table.table_schema.fields]
        self.assertEqual(field_names[0], 'age')

        # Move 'age' after 'name'
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_col_pos',
                    'alter-column', '-n', 'age', '--after', 'name']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_col_pos')
        field_names = [f.name for f in table.table_schema.fields]
        name_idx = field_names.index('name')
        age_idx = field_names.index('age')
        self.assertEqual(age_idx, name_idx + 1)

    def test_cli_table_alter_update_comment(self):
        """Test table alter update-comment via CLI."""
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ],
            'comment': 'original comment'
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_comment',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_comment',
                    'update-comment', '-c', 'Updated table comment']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_comment')
        self.assertEqual(table.table_schema.comment, 'Updated table comment')

    def test_cli_table_alter_add_column_with_position(self):
        """Test table alter add-column with position options via CLI."""
        import json
        schema_file = os.path.join(self.tempdir, 'alter_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'name', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon',
                    '-c',
                    self.config_file,
                    'table',
                    'create',
                    'test_db.alter_add_pos',
                    '-s',
                    schema_file,
                    '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # Add column as first
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_add_pos',
                    'add-column', '-n', 'first_col', '-t', 'INT', '--first']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_add_pos')
        field_names = [f.name for f in table.table_schema.fields]
        self.assertEqual(field_names[0], 'first_col')

        # Add column after 'id'
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'alter', 'test_db.alter_add_pos',
                    'add-column', '-n', 'after_id_col', '-t', 'STRING', '--after', 'id']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('altered successfully', output)

        table = self.catalog.get_table('test_db.alter_add_pos')
        field_names = [f.name for f in table.table_schema.fields]
        id_idx = field_names.index('id')
        after_id_idx = field_names.index('after_id_col')
        self.assertEqual(after_id_idx, id_idx + 1)

    def test_cli_table_read_with_where_equal(self):
        """Test table read with --where equal filter via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '--where', "name = 'Alice'"]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Alice', output)
                self.assertNotIn('Bob', output)
                self.assertNotIn('Charlie', output)

    def test_cli_table_read_with_where_greater_than(self):
        """Test table read with --where greater-than filter via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '-w', 'age > 30']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                # age > 30: Charlie(35), Eve(32)
                self.assertIn('Charlie', output)
                self.assertIn('Eve', output)
                self.assertNotIn('Alice', output)
                self.assertNotIn('Bob', output)

    def test_cli_table_read_with_where_timestamp(self):
        identifier = 'test_db.where_timestamp'
        pa_schema = pa.schema([pa.field('id', pa.int64(), nullable=False), ('ts', pa.timestamp('us'))])
        schema = Schema.from_pyarrow_schema(pa_schema, primary_keys=['id'], options={'bucket': '1'})
        self.catalog.create_table(identifier, schema, False)
        self._append_table_row(identifier, id=1, ts=datetime(2020, 1, 1, microsecond=123456))

        output = self._run_table_command_success(
            'read', identifier, '--snapshot-id', '1', '--select', 'id', '--format', 'json',
            '--where', "ts = '2020-01-01 00:00:00.123456'")
        self.assertEqual([{'id': 1}], json.loads(output))

    def test_cli_table_read_with_where_and(self):
        """Test table read with --where AND condition via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '--where', 'age >= 28 AND age <= 32']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                # age >= 28 AND age <= 32: Bob(30), David(28), Eve(32)
                self.assertIn('Bob', output)
                self.assertIn('David', output)
                self.assertIn('Eve', output)
                self.assertNotIn('Alice', output)
                self.assertNotIn('Charlie', output)

    def test_cli_table_read_with_where_in(self):
        """Test table read with --where IN filter via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users',
                    '--where', "city IN ('Beijing', 'Shanghai')"]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Alice', output)
                self.assertIn('Bob', output)
                self.assertNotIn('Charlie', output)

    def test_cli_table_read_with_where_and_select(self):
        """Test table read with both --where and --select via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users',
                    '--select', 'name,age',
                    '--where', 'age > 30']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Charlie', output)
                self.assertIn('Eve', output)
                self.assertNotIn('Alice', output)

    def test_cli_table_read_with_constant_and_column_names(self):
        from pypaimon.table.row.blob import BlobDescriptor

        identifier = 'test_db.constant_names'
        schema = Schema.from_pyarrow_schema(
            pa.schema([('id', pa.int64()), ('TRUE', pa.large_binary()), ('FALSE', pa.int64())]),
            options={'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'blob-descriptor-field': 'TRUE'})
        self.catalog.create_table(identifier, schema, False)
        # Reading the TRUE column instead of the constant would open a missing file.
        blob = BlobDescriptor(Path(self.tempdir, 'missing.bin').as_uri(), 0, 4)
        self._append_table_row(identifier, id=7, TRUE=pa.scalar(blob.serialize(), type=pa.large_binary()), FALSE=1)

        for where, expected in [('TRUE', [{'id': 7}]), ('FALSE', []), ('TRUE AND FALSE = 1', [{'id': 7}]),
                                ('FALSE = 2', [])]:
            with self.subTest(where=where):
                output = self._run_table_command_success('read', identifier, '--select', 'id', '--where', where,
                                                         '--format', 'json')
                self.assertEqual(expected, json.loads(output))

    def test_cli_table_read_where_field_not_in_select(self):
        """Test that where filter works even when the filtered field is not in select."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users',
                    '--select', 'name,city',
                    '--where', 'age > 30']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                # age > 30: Charlie(35,Guangzhou), Eve(32,Hangzhou)
                # Filter should work even though 'age' is not in select
                self.assertIn('Charlie', output)
                self.assertIn('Eve', output)
                self.assertIn('Guangzhou', output)
                self.assertIn('Hangzhou', output)
                # Excluded rows should not appear
                self.assertNotIn('Alice', output)
                self.assertNotIn('Bob', output)
                self.assertNotIn('David', output)
                # The 'age' column should NOT appear in output (it was only needed for filtering)
                self.assertNotIn(' 35', output)
                self.assertNotIn(' 32', output)
                self.assertNotIn(' 25', output)

    def test_cli_table_read_with_where_and_limit(self):
        """Test that where + limit returns correct filtered results without limit push-down.

        Writes data in two batches to produce multiple splits, so that limit
        push-down would actually take effect and potentially miss matching rows
        in later splits.
        """

        # Create a dedicated table for this test with two batches of data
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('val', pa.string()),
            ('score', pa.int32()),
        ])
        # Important: multiple splits are required for the limit to take effect
        schema = Schema.from_pyarrow_schema(pa_schema, options={'source.split.target-size': '1b'})
        self.catalog.create_table('test_db.limit_test', schema, True)
        table = self.catalog.get_table('test_db.limit_test')

        def write_batch():
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            batch = pa.Table.from_pydict({
                'id': [1, 2, 3],
                'val': ['a', 'b', 'c'],
                'score': [10, 20, 30],
            }, schema=pa_schema)
            table_write.write_arrow(batch)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        write_batch()
        write_batch()
        write_batch()

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.limit_test',
                    '--where', 'score = 20',
                    '--limit', '2']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                lines = [line for line in output.strip().split('\n') if line.strip()]
                self.assertEqual(len(lines), 3)
                self.assertNotIn(' a ', output)
                self.assertNotIn(' c ', output)

    def test_cli_table_read_with_invalid_where(self):
        """Test table read with invalid --where clause via CLI."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users',
                    '--where', 'age INVALID 30']):
            with patch('sys.stderr', new_callable=StringIO) as mock_stderr:
                try:
                    main()
                except SystemExit:
                    pass

                error_output = mock_stderr.getvalue()
                self.assertIn('Error', error_output)

        out, err, code = self._run_table_command('read', 'test_db.users', '--select', 'id', '--where', 'id = !')
        self.assertEqual(('', 1), (out, code))
        self.assertIn("Error: Invalid WHERE clause: Unexpected character '!'", err)

    def test_cli_table_rename_basic(self):
        """Test basic table rename via CLI."""
        import json

        # Create a table to rename
        schema_file = os.path.join(self.tempdir, 'rename_schema.json')
        schema_data = {
            'fields': [
                {'id': 0, 'name': 'id', 'type': 'INT'},
                {'id': 1, 'name': 'value', 'type': 'STRING'}
            ]
        }
        with open(schema_file, 'w') as f:
            json.dump(schema_data, f)

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'create',
                    'test_db.rename_source', '-s', schema_file, '-i']):
            with patch('sys.stdout', new_callable=StringIO):
                try:
                    main()
                except SystemExit:
                    pass

        # Verify source table exists
        table = self.catalog.get_table('test_db.rename_source')
        self.assertIsNotNone(table)

        # Rename the table
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'rename',
                    'test_db.rename_source', 'test_db.rename_target']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('renamed', output)
                self.assertIn('successfully', output)

        # Verify target table exists
        table = self.catalog.get_table('test_db.rename_target')
        self.assertIsNotNone(table)

        # Verify source table no longer exists
        with self.assertRaises(Exception):
            self.catalog.get_table('test_db.rename_source')

    @classmethod
    def _create_partitioned_table(cls):
        """Create a partitioned test table and insert sample data."""
        pa_schema = pa.schema([
            ('dt', pa.string()),
            ('region', pa.string()),
            ('id', pa.int32()),
            ('value', pa.string())
        ])

        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['dt', 'region'])
        cls.catalog.create_table('test_db.partitioned', schema, True)

        table = cls.catalog.get_table('test_db.partitioned')

        # Write data for partition dt=2024-01-01, region=us
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data = pa.Table.from_pydict({
            'dt': ['2024-01-01', '2024-01-01'],
            'region': ['us', 'us'],
            'id': [1, 2],
            'value': ['a', 'b'],
        }, schema=pa_schema)
        table_write.write_arrow(data)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        # Write data for partition dt=2024-01-02, region=eu
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data = pa.Table.from_pydict({
            'dt': ['2024-01-02', '2024-01-02', '2024-01-02'],
            'region': ['eu', 'eu', 'eu'],
            'id': [3, 4, 5],
            'value': ['c', 'd', 'e'],
        }, schema=pa_schema)
        table_write.write_arrow(data)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

    def test_cli_table_list_partitions(self):
        """Test list-partitions command with real partitioned table."""
        self._create_partitioned_table()

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'list-partitions', 'test_db.partitioned']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                # Verify header columns
                self.assertIn('Partition', output)
                self.assertIn('RecordCount', output)
                self.assertIn('FileSizeInBytes', output)
                self.assertIn('FileCount', output)
                # Verify partition specs
                self.assertIn('dt=2024-01-01,region=us', output)
                self.assertIn('dt=2024-01-02,region=eu', output)

    def test_cli_filesystem_list_partitions_rejects_pattern(self):
        with patch('sys.argv', ['paimon', '-c', self.config_file,
                                'table', 'list-partitions', 'test_db.partitioned',
                                '--pattern', 'dt=2024-01-01*']):
            with patch('sys.stderr', new_callable=StringIO) as stderr:
                with self.assertRaises(SystemExit) as error:
                    main()
                self.assertEqual(error.exception.code, 1)
                self.assertIn('does not support partition name patterns', stderr.getvalue())

    def test_cli_table_read_format_json(self):
        """Test table read with --format json output."""
        import json
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users', '--format', 'json']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                rows = json.loads(output)
                self.assertIsInstance(rows, list)
                self.assertGreaterEqual(len(rows), 5)
                names = {r['name'] for r in rows}
                self.assertIn('Alice', names)
                self.assertIn('Bob', names)
                for r in rows:
                    self.assertIn('id', r)
                    self.assertIn('name', r)
                    self.assertIn('age', r)
                    self.assertIn('city', r)

    def test_cli_table_read_json_typed_values(self):
        identifier = 'test_db.orders_json'
        amount_type = pa.decimal128(20, 2)
        schema = pa.schema([('id', pa.int64()), ('ordered_on', pa.date32()), ('amount', amount_type)])
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema), False)
        self._append_table_row(identifier, id=9007199254740993, ordered_on=pa.scalar(date(2024, 1, 2)),
                               amount=pa.scalar(Decimal('1234567890123456.70'), amount_type))
        self._append_table_row(identifier, id=pa.scalar(None, pa.int64()), ordered_on=pa.scalar(None, pa.date32()),
                               amount=pa.scalar(None, amount_type))

        def read(*args):
            return json.loads(self._run_table_command_success('read', identifier, '--format', 'json', *args))

        order = {'id': 9007199254740993, 'ordered_on': '2024-01-02', 'amount': '1234567890123456.70'}
        self.assertEqual([order], read('--snapshot-id', '1'))
        self.assertCountEqual([order, {'id': None, 'ordered_on': None, 'amount': None}], read())
        self.assertEqual([{'amount': order['amount']}], read('-s', 'amount', '-w', 'id IS NOT NULL', '-l', '1'))
        self.assertEqual([], read('-s', 'amount', '-w', 'id = 0'))

    def test_cli_table_read_format_json_nullable_values(self):
        identifier = 'test_db.nullable_values'
        tags = pa.list_(pa.int32())
        schema = pa.schema([('id', pa.int64()), ('tags', tags)])
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(schema), False)
        empty = self._run_table_command_success('read', identifier, '--select', 'tags,id')
        self.assertIn('Columns: [tags, id]', empty)
        self.assertEqual([], json.loads(self._run_table_command_success('read', identifier, '--format', 'json')))

        self._append_table_row(identifier, id=9007199254740993, tags=pa.scalar([1, None], type=tags))
        self._append_table_row(identifier, id=pa.scalar(None, type=pa.int64()), tags=pa.scalar(None, type=tags))

        for limit in ('0', '2'):
            with self.subTest(limit=limit):
                output = self._run_table_command_success('read', identifier, '--limit', limit, '--format', 'json')
                self.assertCountEqual(json.loads(output), [
                    {'id': 9007199254740993, 'tags': [1, None]}, {'id': None, 'tags': None}])
        self.assertIn('9007199254740993', self._run_table_command_success('read', identifier, '--select', 'id'))

    def test_cli_table_read_format_json_values(self):
        from pypaimon.common.file_io import FileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.table.format import Format
        from pypaimon.execution.python.table.format.format_table import FormatTable

        schema = Schema.from_pyarrow_schema(pa.schema([
            ('id', pa.int64()), ('tags', pa.list_(pa.int32())), ('price', pa.decimal128(18, 2)),
            ('d', pa.date32()), ('t', pa.time32('ms')), ('v', pa.float64()), ('samples', pa.list_(pa.float64()))]))
        location = Path(self.tempdir) / 'format_json'
        location.mkdir()
        (location / 'a.json').write_text(
            '{"id":1}\n{"id":2,"tags":[1,null],"price":1000000000000000.01,"d":"2024-01-01","t":"01:02:03"}\n')
        (location / 'b.json').write_text('{"id":3,"v":"NaN","samples":[1.5,"Infinity","-Infinity",null]}\n')
        table = FormatTable(FileIO.get(str(location)), Identifier('test_db', 'format_json'),
                            TableSchema.from_schema(0, schema), str(location), Format.JSON)
        with patch('pypaimon.cli.cli.create_catalog') as create_catalog:
            create_catalog.return_value.get_table.return_value = table
            output = self._run_table_command_success(
                'read', 'test_db.format_json', '--where', 'id = 2', '--select', 'tags,price,d,t',
                '--limit', '1', '--format', 'json')
            self.assertEqual(json.loads(output), [
                {'tags': [1, None], 'price': '1000000000000000.01', 'd': '2024-01-01', 't': '01:02:03'}])
            output = self._run_table_command_success(
                'read', 'test_db.format_json', '--where', 'id = 3', '--select', 'v,samples', '--format', 'json')
            self.assertEqual(json.loads(output, parse_constant=self.fail), [
                {'v': 'NaN', 'samples': [1.5, 'Infinity', '-Infinity', None]}])
            rows = self._run_table_command_success(
                'read', 'test_db.format_json', '--select', 'id,tags', '--limit', '0', '--format', 'json')
            self.assertEqual(sorted(json.loads(rows), key=lambda r: r['id']), [
                {'id': 1, 'tags': None}, {'id': 2, 'tags': [1, None]}, {'id': 3, 'tags': None}])

    def test_cli_table_read_format_split_limit(self):
        from pypaimon.common.file_io import FileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.table.format import Format
        from pypaimon.execution.python.table.format.format_table import FormatTable
        from pypaimon.execution.python.table.format.format_table_scan import FormatTableScan

        schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64()), ('v', pa.float64())]))
        location = Path(self.tempdir) / 'format_csv'
        location.mkdir()
        # The first split is filtered out. Without the declared DOUBLE type the next splits infer int64 and double.
        for name, rows in [('a', '0,0'), ('b', '1,1'), ('c', '2,2.5\n3,3.5'), ('d', '4,4.5')]:
            (location / f'{name}.csv').write_text(f'id,v\n{rows}\n')
        table = FormatTable(FileIO.get(str(location)), Identifier('test_db', 'format_csv'),
                            TableSchema.from_schema(0, schema), str(location), Format.CSV)
        plan = table.new_read_builder().new_scan().plan()
        plan.splits().sort(key=lambda split: split.file_path)
        args = ['read', 'test_db.format_csv', '--where', 'id > 0', '--select', 'v']
        with patch('pypaimon.cli.cli.create_catalog') as create_catalog, \
                patch.object(FormatTableScan, 'plan', return_value=plan), \
                patch.object(table.file_io, 'new_input_stream', wraps=table.file_io.new_input_stream) as stream:
            create_catalog.return_value.get_table.return_value = table
            rows = self._run_table_command_success(*args, '--limit', '2', '--format', 'json')
            values = json.loads(rows)
            self.assertEqual(values, [{'v': 1.0}, {'v': 2.5}])
            self.assertIsInstance(values[0]['v'], float)
            self.assertEqual(stream.call_count, 3)
            rows = self._run_table_command_success(*args, '--limit', '0', '--format', 'json')
            self.assertEqual(json.loads(rows), [{'v': 1.0}, {'v': 2.5}, {'v': 3.5}, {'v': 4.5}])
            output = self._run_table_command_success(*args, '--limit', '0')
            header, *values = output.split()
            self.assertEqual(header, 'v')
            self.assertEqual([float(v) for v in values], [1.0, 2.5, 3.5, 4.5])

    def test_cli_table_read_format_json_with_select(self):
        """Test table read with --format json and --select."""
        import json
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'read', 'test_db.users',
                    '--select', 'name,age', '--format', 'json']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                rows = json.loads(output)
                self.assertIsInstance(rows, list)
                for r in rows:
                    self.assertIn('name', r)
                    self.assertIn('age', r)
                    self.assertNotIn('id', r)
                    self.assertNotIn('city', r)

    def test_cli_table_list_partitions_format_json(self):
        """Test list-partitions with --format json output."""
        import json
        self._create_partitioned_table()

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'list-partitions', 'test_db.partitioned',
                    '--format', 'json']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                rows = json.loads(output)
                self.assertIsInstance(rows, list)
                self.assertEqual(len(rows), 2)
                for r in rows:
                    self.assertIn('Partition', r)
                    self.assertIn('RecordCount', r)
                    self.assertIn('FileSizeInBytes', r)
                    self.assertIn('FileCount', r)
                partitions = {r['Partition'] for r in rows}
                self.assertIn('dt=2024-01-01,region=us', partitions)
                self.assertIn('dt=2024-01-02,region=eu', partitions)

    def test_cli_table_list_partitions_empty(self):
        """Test list-partitions on non-partitioned table (no snapshot = empty)."""
        # Create a table with no data
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('val', pa.string())
        ])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.catalog.create_table('test_db.empty_part', schema, True)

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'list-partitions', 'test_db.empty_part']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('No partitions found', output)

    def test_cli_table_drop_partition(self):
        """Test drop-partition command drops a partition from a table."""
        # Create a partitioned table for drop-partition test
        pa_schema = pa.schema([
            ('dt', pa.string()),
            ('id', pa.int32()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['dt'])
        self.catalog.create_table('test_db.drop_part_cli', schema, True)
        table = self.catalog.get_table('test_db.drop_part_cli')

        # Write data for two partitions
        for dt_val in ['2024-01-01', '2024-01-02', '2024-01-03']:
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({
                'dt': [dt_val],
                'id': [1],
            }, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Drop one partition via CLI
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'drop-partition', 'test_db.drop_part_cli',
                    '--partition', 'dt=2024-01-02']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Successfully dropped', output)

        # Verify partition was dropped
        result = self.catalog.list_partitions_paged('test_db.drop_part_cli')
        specs = sorted(p.spec['dt'] for p in result.elements)
        self.assertEqual(specs, ['2024-01-01', '2024-01-03'])

    def test_cli_table_drop_partition_multiple(self):
        """Test drop-partition command with multiple --partition flags."""
        # Create a partitioned table
        pa_schema = pa.schema([
            ('dt', pa.string()),
            ('id', pa.int32()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['dt'])
        self.catalog.create_table('test_db.drop_multi_cli', schema, True)
        table = self.catalog.get_table('test_db.drop_multi_cli')

        for dt_val in ['2024-01-01', '2024-01-02', '2024-01-03']:
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({
                'dt': [dt_val],
                'id': [1],
            }, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Drop multiple partitions via CLI
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'drop-partition', 'test_db.drop_multi_cli',
                    '--partition', 'dt=2024-01-01',
                    '--partition', 'dt=2024-01-03']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Successfully dropped', output)

        # Verify only the middle partition remains
        result = self.catalog.list_partitions_paged('test_db.drop_multi_cli')
        self.assertEqual(len(result.elements), 1)
        self.assertEqual(result.elements[0].spec['dt'], '2024-01-02')

    def test_cli_table_explain_basic(self):
        """Basic `table explain` prints the render anchors and no data."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.users']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()

                # render_explain anchors
                self.assertIn('== PyPaimon Scan Plan ==', output)
                self.assertIn('Table:', output)
                self.assertIn('Snapshot:', output)
                self.assertIn('Splits:', output)
                self.assertIn('Files:', output)
                # No data rows: row data ('Alice'/'Bob') should not appear
                self.assertNotIn('Alice', output)
                self.assertNotIn('Bob', output)

    def test_cli_table_explain_with_select_and_limit(self):
        """`--select` and `--limit` are reflected in the Projection / Limit lines."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.users',
                    '--select', 'id,name',
                    '--limit', '3']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()

                self.assertIn('Projection:', output)
                self.assertIn('[id, name]', output)
                self.assertIn('Limit:', output)
                self.assertIn('3', output)

    def test_cli_table_explain_verbose_lists_splits(self):
        """`--verbose` triggers a Splits[] section listing each split."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.users',
                    '--verbose']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                self.assertIn('Splits[]', output)
                # The per-split bullet uses "[0] partition=" as a prefix
                self.assertIn('[0] partition=', output)

    @pytest.mark.python_only
    def test_cli_table_explain_where_partition_pruning(self):
        """A partition predicate fires the partition-pruning funnel."""
        self._create_partitioned_table()

        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.partitioned',
                    '--where', "dt = '2024-01-01' AND region = 'us'"]):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()

                # Predicate is rendered
                self.assertIn('Predicate:', output)
                self.assertIn('dt', output)
                # Partition pruning funnel shows before -> after  (pruned N>0)
                self.assertIn('Partition pruning:', output)
                self.assertRegex(output, r'Partition pruning:\s+\d+ -> \d+\s+\(pruned [1-9]\d*\)')

    def test_cli_table_explain_format_json(self):
        """`--format json` is valid JSON with stringified level_histogram keys."""
        import json
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.users',
                    '--format', 'json']):
            with patch('sys.stdout', new_callable=StringIO) as mock_stdout:
                try:
                    main()
                except SystemExit:
                    pass

                output = mock_stdout.getvalue()
                payload = json.loads(output)

                # Top-level identity / snapshot / split aggregates
                self.assertEqual(payload['table_identifier'], 'test_db.users')
                self.assertIn('snapshot_id', payload)
                self.assertIn('split_count', payload)
                self.assertIn('level_histogram', payload)
                self.assertIn('partition_pruning', payload)

                # level_histogram keys must be strings (json-safe). When the
                # table has data, at least one level entry exists.
                for key in payload['level_histogram'].keys():
                    self.assertIsInstance(key, str)

                # Non-verbose => splits is null
                self.assertIsNone(payload['splits'])

    def test_cli_table_explain_invalid_table(self):
        """Unknown table identifier produces a clean error on stderr."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.does_not_exist']):
            with patch('sys.stderr', new_callable=StringIO) as mock_stderr:
                with self.assertRaises(SystemExit) as ctx:
                    main()
                self.assertEqual(ctx.exception.code, 1)
                self.assertIn("Failed to get table", mock_stderr.getvalue())

    def test_cli_table_explain_invalid_where(self):
        """Malformed WHERE produces a clean error on stderr."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file,
                    'table', 'explain', 'test_db.users',
                    '--where', 'this is not a valid clause']):
            with patch('sys.stderr', new_callable=StringIO) as mock_stderr:
                with self.assertRaises(SystemExit) as ctx:
                    main()
                self.assertEqual(ctx.exception.code, 1)
                self.assertIn("Invalid WHERE clause", mock_stderr.getvalue())

    def test_cli_table_rollback_to_snapshot(self):
        """table rollback restores an earlier snapshot with each accepted spelling."""
        pa_schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        schema = Schema.from_pyarrow_schema(pa_schema)

        def _write(identifier, row_id, name):
            table = self.catalog.get_table(identifier)
            wb = table.new_batch_write_builder()
            w = wb.new_write()
            c = wb.new_commit()
            w.write_arrow(pa.Table.from_pydict(
                {'id': [row_id], 'name': [name]}, schema=pa_schema))
            c.commit(w.prepare_commit())
            w.close()
            c.close()

        def _latest_id(identifier):
            fresh = CatalogFactory.create({'warehouse': self.warehouse})
            return fresh.get_table(identifier).snapshot_manager().get_latest_snapshot().id

        for option in ('--snapshot-id', '--snapshot', '--snap'):
            with self.subTest(option=option):
                identifier = 'test_db.rollback_' + option.lstrip('-').replace('-', '_')
                self.catalog.create_table(identifier, schema, True)
                _write(identifier, 1, 'a')   # snapshot 1
                _write(identifier, 2, 'b')   # snapshot 2
                self.assertEqual(_latest_id(identifier), 2)

                out = self._run_table_command_success('rollback', identifier, option, '1')
                self.assertIn('Rolled back', out)

                # The latest snapshot is back to 1 (snapshot 2 was rolled back).
                self.assertEqual(_latest_id(identifier), 1)

    def test_cli_table_rollback_requires_a_target(self):
        """table rollback without any target selector exits with an error."""
        with patch('sys.argv',
                   ['paimon', '-c', self.config_file, 'table', 'rollback',
                    'test_db.users']):
            with patch('sys.stderr', new_callable=StringIO):
                with self.assertRaises(SystemExit) as ctx:
                    main()
                # argparse rejects the missing mutually-exclusive group.
                self.assertNotEqual(ctx.exception.code, 0)

    def test_cli_table_invalid_identifiers(self):
        """All table commands reject malformed database.table identifiers consistently."""
        invalid_identifiers = (
            'db',
            '.t',
            'db.',
            ' .t',
            'db. ',
            'db.t.extra',
            'test_db. $snapshots',
            'test_db.$snapshots',
            'test_db.users$',
            'test_db.users$branch_',
            'test_db.users$ ',
            'test_db.users$branch_ ',
            'test_db.` `',
            'test_db.``',
            '` `.t',
            '``.t',
            'test_db.` `$snapshots',
            'test_db.`unclosed',
            '`a`.`b`.`c`',
            'test_db.`a`.',
        )
        commands = (
            lambda ident: ('read', ident),
            lambda ident: ('explain', ident),
            lambda ident: ('get', ident),
            lambda ident: ('list-schemas', ident),
            lambda ident: ('snapshot', ident),
            lambda ident: ('list-snapshots', ident),
            lambda ident: ('list-manifests', ident),
            lambda ident: ('list-files', ident),
            lambda ident: ('rollback', ident, '--snapshot-id', '1'),
            lambda ident: ('create', ident, '--schema', 'schema.json'),
            lambda ident: ('import', ident, '--input', 'data.json'),
            lambda ident: ('drop', ident),
            lambda ident: ('rename', ident, 'test_db.target'),
            lambda ident: ('rename', 'test_db.users', ident),
            lambda ident: ('alter', ident, 'set-option', '-k', 'k', '-v', 'v'),
            lambda ident: ('list-partitions', ident),
            lambda ident: ('drop-partition', ident, '--partition', 'dt=2024-01-01'),
            lambda ident: ('full-text-search', ident, '--column', 'c', '--query', 'q'),
        )
        for make_args in commands:
            for table in invalid_identifiers:
                argv = make_args(table)
                with self.subTest(argv=argv):
                    out, err, code = self._run_table_command(*argv)
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn("Expected format: 'database.table'", err)
                    self.assertIn(table, err)

    def test_cli_table_quoted_identifiers(self):
        """Quoted blank/empty names fail before catalog lookup, while valid quoted names work."""
        from pypaimon.execution.python.catalog.filesystem_catalog import FileSystemCatalog

        with patch.object(FileSystemCatalog, 'get_table', side_effect=AssertionError('catalog lookup')):
            for command, ident in (('get', 'test_db.` `'), ('get', 'test_db.``'),
                                   ('read', 'test_db. $snapshots')):
                with self.subTest(command=command, ident=ident):
                    out, err, code = self._run_table_command(command, ident, '-f', 'json')
                    self.assertEqual(('', 1), (out, code))
                    self.assertIn(f"Invalid table identifier '{ident}'", err)
                    self.assertIn("Expected format: 'database.table'", err)

        out = self._run_table_command_success('get', '`test_db`.`users`')
        payload = json.loads(out)
        self.assertEqual([field['name'] for field in payload['fields']], ['id', 'name', 'age', 'city'])


if __name__ == '__main__':
    unittest.main()
