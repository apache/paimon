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
from unittest.mock import Mock, patch

from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.manifest.schema.manifest_entry import ManifestEntry
from pypaimon.manifest.schema.manifest_file_meta import ManifestFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.execution.python.read.scanner.file_scanner import (FileScanner)
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.row.offset_row import OffsetRow
from pypaimon.execution.python.write.commit.commit_scanner import CommitScanner
from pypaimon.write.commit_message import CommitMessage
from pypaimon.execution.python.write.file_store_commit import FileStoreCommit

PARTITION_FIELDS = [
    DataField(0, 'dt', AtomicType('STRING')),
    DataField(1, 'region', AtomicType('STRING')),
]

TABLE_FIELDS = [
    DataField(0, 'dt', AtomicType('STRING')),
    DataField(1, 'id', AtomicType('INT')),
    DataField(2, 'name', AtomicType('STRING')),
    DataField(3, 'region', AtomicType('STRING')),
]

_partition_builder = PredicateBuilder(PARTITION_FIELDS)


def _mock_table():
    table = Mock()
    table.field_names = ['dt', 'id', 'name', 'region']
    table.fields = TABLE_FIELDS
    table.partition_keys = ['dt', 'region']
    table.partition_keys_fields = PARTITION_FIELDS
    table.options.options.get = Mock(return_value="__DEFAULT_PARTITION__")
    return table


def _mock_scanner_table():
    table = _mock_table()
    table.trimmed_primary_keys = []
    table.is_primary_key_table = False
    table.options.source_split_target_size.return_value = 128 * 1024 * 1024
    table.options.source_split_open_file_cost.return_value = 4 * 1024 * 1024
    table.options.bucket.return_value = -1
    table.options.data_evolution_enabled.return_value = False
    table.options.deletion_vectors_enabled.return_value = False
    table.options.scan_manifest_parallelism.return_value = 1
    table.table_schema = Mock(id=0, fields=TABLE_FIELDS)
    table.schema_manager = Mock()
    table.schema_manager.get_schema.return_value = Mock(fields=TABLE_FIELDS)
    return table


def _manifest_file_meta(partition_min, partition_max):
    return ManifestFileMeta(
        file_name='manifest-test',
        file_size=1024,
        num_added_files=1,
        num_deleted_files=0,
        partition_stats=SimpleStats(
            min_values=GenericRow(partition_min, PARTITION_FIELDS),
            max_values=GenericRow(partition_max, PARTITION_FIELDS),
            null_counts=[0, 0],
        ),
        schema_id=0,
    )


def _manifest_entry(partition_values):
    return ManifestEntry(
        kind=0,
        partition=GenericRow(partition_values, PARTITION_FIELDS),
        bucket=0,
        total_buckets=1,
        file=Mock(),
    )


def _index_manifest_entry(partition_values, index_type):
    return IndexManifestEntry(
        kind=0,
        partition=GenericRow(partition_values, PARTITION_FIELDS),
        bucket=0,
        index_file=IndexFileMeta(index_type, 'index-file', 1, 0),
    )


@patch('pypaimon.execution.python.read.scanner.file_scanner.ManifestFileManager')
@patch('pypaimon.execution.python.read.scanner.file_scanner.ManifestListManager')
class TestFileScannerPartitionPredicate(unittest.TestCase):

    def _scanner(self, predicate=None, partition_predicate=None):
        return FileScanner(
            _mock_scanner_table(), lambda: ([], None),
            predicate=predicate, partition_predicate=partition_predicate,
        )

    def test_partition_predicate_already_partition_layout_is_idempotent(self, *_):
        # Already partition-layout: rebind is a no-op on the index.
        pred = _partition_builder.equal('dt', '2024-01-15')
        scanner = self._scanner(partition_predicate=pred)

        self.assertEqual(scanner.partition_key_predicate.field, 'dt')
        self.assertEqual(scanner.partition_key_predicate.index, 0)
        self.assertIsNone(scanner.predicate)
        self.assertIsNone(scanner.predicate_for_stats)
        self.assertIsNone(scanner.primary_key_predicate)

    def test_full_schema_partition_predicate_rewritten_to_partition_index(self, *_):
        # Full-schema 'region' index is 3; partition row [dt, region] needs 1.
        full_pred = PredicateBuilder(TABLE_FIELDS).equal('region', 'us-east-1')
        self.assertEqual(full_pred.index, 3)
        scanner = self._scanner(partition_predicate=full_pred)
        self.assertEqual(scanner.partition_key_predicate.index, 1)

        self.assertTrue(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-east-1'])))
        self.assertFalse(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-west-2'])))
        self.assertTrue(scanner._filter_manifest_file(
            _manifest_file_meta(['2024-01-15', 'us-east-1'], ['2024-01-15', 'us-east-1'])))
        self.assertFalse(scanner._filter_manifest_file(
            _manifest_file_meta(['2024-01-15', 'us-west-2'], ['2024-01-15', 'us-west-2'])))

    def test_partition_predicate_drops_non_partition_leaves(self, *_):
        # Mixed filter: keep+rebind the partition leaf ('region'), drop the
        # non-partition leaf ('name') instead of raising.
        builder = PredicateBuilder(TABLE_FIELDS)
        mixed = builder.and_predicates([
            builder.equal('region', 'us-east-1'),
            builder.equal('name', 'foo'),
        ])
        scanner = self._scanner(partition_predicate=mixed)
        self.assertEqual(scanner.partition_key_predicate.field, 'region')
        self.assertEqual(scanner.partition_key_predicate.index, 1)
        self.assertTrue(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-east-1'])))
        self.assertFalse(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-west-2'])))

    def test_reordered_partition_keys_keep_matching_partition(self, *_):
        # Partition keys reordered vs schema: 'region' is schema field 0 but
        # partition-row field 1. Full-schema index 0 would silently test 'dt'
        # (in-range wrong field) and DROP matching rows -> data loss. Rebind fixes it.
        table_fields = [
            DataField(0, 'region', AtomicType('STRING')),
            DataField(1, 'dt', AtomicType('STRING')),
            DataField(2, 'id', AtomicType('INT')),
        ]
        partition_fields = [
            DataField(0, 'dt', AtomicType('STRING')),
            DataField(1, 'region', AtomicType('STRING')),
        ]
        table = _mock_scanner_table()
        table.field_names = ['region', 'dt', 'id']
        table.fields = table_fields
        table.partition_keys = ['dt', 'region']
        table.partition_keys_fields = partition_fields
        table.table_schema = Mock(id=0, fields=table_fields)

        full_pred = PredicateBuilder(table_fields).equal('region', 'us-east-1')
        self.assertEqual(full_pred.index, 0)
        scanner = FileScanner(table, lambda: ([], None),
                              predicate=None, partition_predicate=full_pred)
        self.assertEqual(scanner.partition_key_predicate.index, 1)

        def entry(vals):
            return ManifestEntry(kind=0, partition=GenericRow(vals, partition_fields),
                                 bucket=0, total_buckets=1, file=Mock())

        # region matches -> MUST keep (guards against the silent drop)
        self.assertTrue(scanner._filter_manifest_entry(entry(['2024-01-15', 'us-east-1'])))
        # region differs (but dt equals the literal) -> MUST drop
        self.assertFalse(scanner._filter_manifest_entry(entry(['us-east-1', 'us-west-2'])))

    def test_no_partition_predicate_derives_from_predicate(self, *_):
        full_pred = PredicateBuilder(TABLE_FIELDS).equal('dt', '2024-01-15')
        scanner = self._scanner(predicate=full_pred)

        self.assertIsNotNone(scanner.partition_key_predicate)
        self.assertEqual(scanner.partition_key_predicate.field, 'dt')

    def test_neither_predicate_means_no_filtering(self, *_):
        scanner = self._scanner()

        self.assertIsNone(scanner.partition_key_predicate)
        self.assertTrue(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-east-1'])))

    def test_filters_manifest_file_by_stats(self, *_):
        scanner = self._scanner(
            partition_predicate=_partition_builder.equal('dt', '2024-01-15'))

        self.assertTrue(scanner._filter_manifest_file(
            _manifest_file_meta(['2024-01-15', 'us-east-1'], ['2024-01-15', 'us-west-2'])))
        self.assertFalse(scanner._filter_manifest_file(
            _manifest_file_meta(['2024-01-16', 'us-east-1'], ['2024-01-16', 'us-west-2'])))

    def test_filters_manifest_entry_by_partition(self, *_):
        scanner = self._scanner(
            partition_predicate=_partition_builder.and_predicates([
                _partition_builder.equal('dt', '2024-01-15'),
                _partition_builder.equal('region', 'us-east-1'),
            ]))

        self.assertTrue(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-east-1'])))
        self.assertFalse(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-16', 'us-east-1'])))
        self.assertFalse(scanner._filter_manifest_entry(
            _manifest_entry(['2024-01-15', 'us-west-2'])))


@patch('pypaimon.execution.python.write.file_store_commit.ManifestFileManager')
@patch('pypaimon.execution.python.write.file_store_commit.ManifestListManager')
class TestOverwritePartitionPredicate(unittest.TestCase):

    _TARGET = {'dt': '2024-01-15', 'region': 'us-east-1'}

    def setUp(self):
        self.table = _mock_table()

    def _create_commit(self, stub_commit=True):
        commit = FileStoreCommit(Mock(), self.table, 'test_user')
        if stub_commit:
            commit._try_commit = Mock()
        return commit

    @staticmethod
    def _msg(partition):
        return CommitMessage(partition=partition, bucket=0, new_files=[Mock(row_count=10)])

    def _extract_partition_predicate(self, commit):
        entries_plan = commit._try_commit.call_args[1]['commit_entries_plan']
        with patch('pypaimon.execution.python.write.commit.overwrite_changes_provider.FileScanner') as mock_cls:
            mock_cls.return_value.read_manifest_entries.return_value = []
            commit.manifest_list_manager.read_all.return_value = []
            entries_plan(Mock(id=1, index_manifest=None))
            return mock_cls.call_args[1]['partition_predicate']

    def test_overwrite_rejects_mismatched_partition(self, *_):
        commit = self._create_commit()
        with self.assertRaises(RuntimeError) as ctx:
            commit._create_static_partition_filter(self._TARGET, [self._msg(('2024-01-15', 'us-west-2'))])
        self.assertIn('does not belong to this partition', str(ctx.exception))

    def test_overwrite_passes_partition_scoped_predicate(self, *_):
        commit = self._create_commit()
        commit.overwrite(self._TARGET, [self._msg(('2024-01-15', 'us-east-1'))], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', 'us-west-2'), 0, 2)))

    def test_drop_partitions_passes_or_predicate(self, *_):
        commit = self._create_commit()
        commit.drop_partitions([
            {'dt': '2024-01-15', 'region': 'us-east-1'},
            {'dt': '2024-01-16', 'region': 'us-west-2'},
        ], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))
        self.assertTrue(evaluate(pred, OffsetRow(('2024-01-16', 'us-west-2'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-17', 'eu-west-1'), 0, 2)))

    def test_overwrite_null_partition_value(self, *_):
        """Test that overwrite with None partition value uses isNull predicate."""
        commit = self._create_commit()
        target = {'dt': None, 'region': 'us-east-1'}
        commit.overwrite(target, [self._msg((None, 'us-east-1'))], 1)

        pred = self._extract_partition_predicate(commit)
        # Should match rows where dt is None and region is 'us-east-1'
        self.assertTrue(evaluate(pred, OffsetRow((None, 'us-east-1'), 0, 2)))
        # Should not match rows where dt has a value
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))
        # Should not match rows where region differs
        self.assertFalse(evaluate(pred, OffsetRow((None, 'us-west-2'), 0, 2)))

    def test_overwrite_default_partition_name_treated_as_null(self, *_):
        """Test that overwrite with default partition name string is treated as null."""
        commit = self._create_commit()
        target = {'dt': '__DEFAULT_PARTITION__', 'region': 'us-east-1'}
        commit.overwrite(target, [self._msg((None, 'us-east-1'))], 1)

        pred = self._extract_partition_predicate(commit)
        # __DEFAULT_PARTITION__ should be treated like None (isNull)
        self.assertTrue(evaluate(pred, OffsetRow((None, 'us-east-1'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))

    def test_overwrite_all_null_partition_values(self, *_):
        """Test overwrite where all partition values are None."""
        commit = self._create_commit()
        target = {'dt': None, 'region': None}
        commit.overwrite(target, [self._msg((None, None))], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow((None, None), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow((None, 'us-east-1'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', None), 0, 2)))

    def test_overwrite_null_partition_rejects_mismatched(self, *_):
        """Test that overwrite with null partition rejects rows that don't match."""
        commit = self._create_commit()
        target = {'dt': None, 'region': 'us-east-1'}
        # Trying to overwrite null dt partition with data that has a non-null dt
        with self.assertRaises(RuntimeError) as ctx:
            commit._create_static_partition_filter(target, [self._msg(('2024-01-15', 'us-east-1'))])
        self.assertIn('does not belong to this partition', str(ctx.exception))

    def test_dynamic_overwrite_null_partition_value(self, *_):
        """Test dynamic partition overwrite with None partition values."""
        commit = self._create_commit()
        self.table.options.dynamic_partition_overwrite.return_value = True
        commit.overwrite({}, [self._msg((None, 'us-east-1'))], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow((None, 'us-east-1'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))

    def test_dynamic_overwrite_mixed_null_and_nonnull(self, *_):
        """Test dynamic partition overwrite with both null and non-null partitions."""
        commit = self._create_commit()
        self.table.options.dynamic_partition_overwrite.return_value = True
        commit.overwrite({}, [
            self._msg(('2024-01-15', 'us-east-1')),
            self._msg((None, 'us-west-2')),
        ], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))
        self.assertTrue(evaluate(pred, OffsetRow((None, 'us-west-2'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-16', 'eu-west-1'), 0, 2)))

    def test_drop_partitions_null_partition_value(self, *_):
        """Test drop_partitions with default partition name string representing null."""
        commit = self._create_commit()
        commit.drop_partitions([
            {'dt': '__DEFAULT_PARTITION__', 'region': 'us-east-1'},
            {'dt': '2024-01-16', 'region': 'us-west-2'},
        ], 1)

        pred = self._extract_partition_predicate(commit)
        self.assertTrue(evaluate(pred, OffsetRow((None, 'us-east-1'), 0, 2)))
        self.assertTrue(evaluate(pred, OffsetRow(('2024-01-16', 'us-west-2'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow(('2024-01-15', 'us-east-1'), 0, 2)))
        self.assertFalse(evaluate(pred, OffsetRow((None, 'us-west-2'), 0, 2)))


class TestCommitScannerPartitionPredicate(unittest.TestCase):

    def _scanner(self):
        return CommitScanner(_mock_table(), Mock())

    def test_filter_uses_partition_key_index(self):
        scanner = self._scanner()
        pred = scanner._build_partition_filter_from_entries([
            _manifest_entry(['2024-01-15', 'us-east-1']),
            _manifest_entry(['2024-01-16', 'us-west-2']),
        ])

        self.assertTrue(evaluate(pred, GenericRow(['2024-01-15', 'us-east-1'], PARTITION_FIELDS)))
        self.assertTrue(evaluate(pred, GenericRow(['2024-01-16', 'us-west-2'], PARTITION_FIELDS)))
        self.assertFalse(evaluate(pred, GenericRow(['2024-01-17', 'eu-west-1'], PARTITION_FIELDS)))

    def test_filter_includes_deletion_vector_index_partitions(self):
        scanner = self._scanner()
        pred = scanner._build_partition_filter_from_changes(
            [],
            [_index_manifest_entry(
                ['2024-01-15', 'us-east-1'],
                IndexManifestFile.DELETION_VECTORS_INDEX,
            )],
        )

        self.assertTrue(evaluate(pred, GenericRow(['2024-01-15', 'us-east-1'], PARTITION_FIELDS)))
        self.assertFalse(evaluate(pred, GenericRow(['2024-01-16', 'us-west-2'], PARTITION_FIELDS)))

    def test_filter_handles_null_partition_values(self):
        scanner = self._scanner()
        pred = scanner._build_partition_filter_from_entries([
            _manifest_entry([None, 'us-east-1']),
            _manifest_entry(['2024-01-16', 'us-west-2']),
        ])

        self.assertTrue(evaluate(pred, GenericRow([None, 'us-east-1'], PARTITION_FIELDS)))
        self.assertTrue(evaluate(pred, GenericRow(['2024-01-16', 'us-west-2'], PARTITION_FIELDS)))
        self.assertFalse(evaluate(pred, GenericRow(['2024-01-15', 'us-east-1'], PARTITION_FIELDS)))
        self.assertFalse(evaluate(pred, GenericRow([None, 'us-west-2'], PARTITION_FIELDS)))

    def test_filter_none_without_partition_keys(self):
        scanner = CommitScanner(Mock(partition_keys=[]), Mock())

        pred = scanner._build_partition_filter_from_entries(
            [_manifest_entry(['2024-01-15', 'us-east-1'])])
        self.assertIsNone(pred)

    @patch('pypaimon.execution.python.write.commit.commit_scanner.FileScanner')
    def test_passes_partition_predicate_to_file_scanner(self, mock_scanner_cls):
        mock_scanner_cls.return_value.read_manifest_entries.return_value = []
        entries = [_manifest_entry(['2024-01-15', 'us-east-1'])]

        cases = [
            ('read_all_entries_from_changed_partitions', 'read_all', []),
            ('read_incremental_entries_from_changed_partitions', 'read_delta', [Mock()]),
        ]
        for method, setup_attr, setup_return in cases:
            with self.subTest(method=method):
                mock_scanner_cls.reset_mock()
                scanner = self._scanner()
                getattr(scanner.manifest_list_manager, setup_attr).return_value = setup_return
                getattr(scanner, method)(Mock(), entries)

                kwargs = mock_scanner_cls.call_args[1]
                self.assertIn('partition_predicate', kwargs)
                self.assertIsNotNone(kwargs['partition_predicate'])
                self.assertNotIn('predicate', kwargs)

    @patch('pypaimon.execution.python.write.commit.commit_scanner.ManifestFileManager')
    def test_raw_entries_preserve_delete_kind(self, mock_mfm_cls):
        added = ManifestEntry(
            kind=0, partition=GenericRow(['p1', 'us'], PARTITION_FIELDS),
            bucket=0, total_buckets=1, file=Mock())
        deleted = ManifestEntry(
            kind=1, partition=GenericRow(['p1', 'us'], PARTITION_FIELDS),
            bucket=0, total_buckets=1, file=Mock())
        mock_mfm_cls.return_value.read.return_value = [added, deleted]

        scanner = self._scanner()
        scanner.manifest_list_manager.read_delta.return_value = [Mock(file_name='m1')]
        result = scanner.read_incremental_raw_entries_from_changed_partitions(
            Mock(), [_manifest_entry(['p1', 'us'])])

        self.assertEqual([e.kind for e in result], [0, 1])

    @patch('pypaimon.execution.python.write.commit.commit_scanner.ManifestFileManager')
    def test_raw_entries_filter_unmatched_partition(self, mock_mfm_cls):
        in_part = ManifestEntry(
            kind=1, partition=GenericRow(['p1', 'us'], PARTITION_FIELDS),
            bucket=0, total_buckets=1, file=Mock())
        out_part = ManifestEntry(
            kind=1, partition=GenericRow(['p2', 'eu'], PARTITION_FIELDS),
            bucket=0, total_buckets=1, file=Mock())
        mock_mfm_cls.return_value.read.return_value = [in_part, out_part]

        scanner = self._scanner()
        scanner.manifest_list_manager.read_delta.return_value = [Mock(file_name='m1')]
        result = scanner.read_incremental_raw_entries_from_changed_partitions(
            Mock(), [_manifest_entry(['p1', 'us'])])

        self.assertEqual(len(result), 1)
        self.assertEqual(tuple(result[0].partition.values), ('p1', 'us'))


class ReadBuilderPartitionFilterTest(unittest.TestCase):
    def test_public_selector_rejects_non_partition_fields_without_changing_state(self):
        from types import SimpleNamespace
        from pypaimon.read.read_builder import ReadBuilder

        builder = ReadBuilder(SimpleNamespace(partition_keys=['dt', 'region']))
        predicates = PredicateBuilder(TABLE_FIELDS)
        selector = predicates.equal('region', 'us-east-1')
        builder.with_partition_filter(selector)
        for invalid in [predicates.equal('name', 'x'),
                        predicates.and_predicates([selector, predicates.equal('name', 'x')]),
                        predicates.or_predicates([selector, predicates.equal('name', 'x')])]:
            with self.assertRaisesRegex(ValueError, 'only partition keys'):
                builder.with_partition_filter(invalid)
            self.assertIs(builder._partition_filter, selector)
        self.assertIs(builder.with_partition_filter(None), builder)
        self.assertIsNone(builder._partition_filter)
        unpartitioned = ReadBuilder(SimpleNamespace(partition_keys=[]))
        with self.assertRaisesRegex(ValueError, 'partitioned table'):
            unpartitioned.with_partition_filter(selector)
