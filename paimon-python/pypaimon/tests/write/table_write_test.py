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

from pypaimon.table.source.split import split_files
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.tests.commit_utils import bucket_plan, message_files, plan_counts, python_commit, python_messages
import datetime
import glob
import os
import shutil
import tempfile
import unittest
from contextlib import contextmanager
from unittest.mock import Mock, patch

from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.python.write.postpone_bucket import PythonPostponeBucketPlanner
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon import CatalogFactory, Schema
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.schema.schema_change import SchemaChange
import pyarrow as pa
import pytest
from parameterized import parameterized

from pypaimon.build_info import full_version as build_full_version
from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
from pypaimon.execution.python.write.table_write import PythonTableWrite
from pypaimon.execution.python.write.row_key_extractor import create_row_key_extractor
from pypaimon.execution.python.write.writer.append_only_data_writer import AppendOnlyDataWriter


class TableWriteTest(unittest.TestCase):
    def test_large_string_compatibility_rejects_other_type_changes(self):
        writer = object.__new__(PythonTableWrite)
        writer.file_store_write = Mock(write_cols=None)
        writer.table_pyarrow_schema = pa.schema([
            ('id', pa.int32()),
            ('nested', pa.struct([pa.field('text', pa.string(), nullable=False)])),
        ])
        valid = pa.schema([
            ('id', pa.int32()),
            ('nested', pa.struct([pa.field('text', pa.large_string(), nullable=False)])),
        ])
        writer._validate_pyarrow_schema(valid)
        invalid = [
            valid.set(0, pa.field('id', pa.int64())),
            pa.schema(list(reversed(list(valid)))),
            valid.set(1, pa.field('nested', pa.struct([
                pa.field('text', pa.large_string(), nullable=True)]))),
            valid.set(1, pa.field('nested', pa.struct([
                pa.field('renamed', pa.large_string(), nullable=False)]))),
        ]
        for schema in invalid:
            with self.subTest(schema=schema):
                with self.assertRaisesRegex(ValueError, 'consistent'):
                    writer._validate_pyarrow_schema(schema)

    @parameterized.expand([('append', False, '-1'), ('primary', True, '1'), ('postpone', True, '-2')])
    def test_large_string_input_roundtrip(self, mode, primary_key, bucket):
        name = 'default.large_strings_' + mode

        def arrow_schema(string_type):
            return pa.schema([
                pa.field('id', pa.int64(), nullable=False),
                pa.field('text', string_type),
                pa.field('nested', pa.struct([
                    pa.field('labels', pa.list_(string_type)),
                    pa.field('mapping', pa.map_(string_type, string_type)),
                ])),
            ])

        self.catalog.create_table(name, Schema.from_pyarrow_schema(
            arrow_schema(pa.large_string()),
            primary_keys=['id'] if primary_key else [],
            options={'bucket': bucket},
        ), False)
        table = self.catalog.get_table(name)
        builder = (table.new_postpone_fixed_bucket_write_builder()
                   if mode == 'postpone' else table.new_batch_write_builder())
        write, commit = builder.new_write(), builder.new_commit()
        expected = []
        try:
            for index, (dtype, text) in enumerate([
                    (pa.string(), '抓笔'), (pa.large_string(), ''),
                    (pa.string(), None), (pa.large_string(), 'x' * 100)]):
                row = {'id': index, 'text': text, 'nested': {
                    'labels': [text, None], 'mapping': [('任务', text)],
                }}
                expected.append(row)
                write.write_arrow(pa.Table.from_pylist([row], schema=arrow_schema(dtype)))
            commit.commit(write.prepare_commit())
        finally:
            write.close()
            commit.close()
        actual = self._read_sorted(table, [('id', 'ascending')])
        self.assertEqual(actual.to_pylist(), expected)
        expected_schema = read_arrow_schema(Schema.from_pyarrow_schema(arrow_schema(pa.string())).fields)
        self.assertEqual(actual.schema.remove_metadata(), expected_schema)

    @parameterized.expand([
        (mode, writer, reader) for mode in ('append', 'primary')
        for writer in ('python', 'native') for reader in ('python', 'native')])
    def test_avro_map_roundtrip_between_engines(self, mode, writer, reader):
        if 'native' in (writer, reader) and not native_runtime_available():
            self.skipTest('pypaimon-rust not installed')
        catalogs = {engine: CatalogFactory.create({
            'warehouse': self.warehouse, 'native.enabled': engine == 'native'}) for engine in (writer, reader)}
        by_name, by_id = pa.map_(pa.string(), pa.int64()), pa.map_(pa.int32(), pa.string())
        arrow_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            ('by_name', by_name),
            ('by_id', by_id),
            ('list', pa.list_(by_id)),
            ('nested', pa.struct([('m', pa.map_(pa.string(), by_id))])),
        ])
        name = 'default.avro_map_{}_{}_{}'.format(mode, writer, reader)
        options = {'file.format': 'avro', 'bucket': '1' if mode == 'primary' else '-1'}
        catalogs[writer].create_table(name, Schema.from_pyarrow_schema(
            arrow_schema, primary_keys=['id'] if mode == 'primary' else [], options=options), False)

        first = [
            {'id': 1, 'by_name': [('a', 1)], 'by_id': [(1, 'x'), (2, None)], 'list': [[(1, 'x')], None, []],
             'nested': {'m': [('a', [(1, 'x')])]}},
            {'id': 2, 'by_name': None, 'by_id': None, 'list': None, 'nested': None},
            {'id': 3, 'by_name': [], 'by_id': [], 'list': [], 'nested': {'m': None}},
        ]
        second = [{'id': 1 if mode == 'primary' else 4, 'by_name': [('b', None)], 'by_id': [(3, 'y')],
                   'list': [[(4, None)]], 'nested': {'m': [('b', None)]}}]
        table = catalogs[writer].get_table(name)
        for rows in (first, second):
            builder = table.new_batch_write_builder()
            write, commit = builder.new_write(), builder.new_commit()
            try:
                write.write_arrow(pa.Table.from_pylist(rows, schema=arrow_schema))
                commit.commit(write.prepare_commit())
            finally:
                write.close()
                commit.close()

        expected = {row['id']: row for row in first + second}
        actual = self._read_sorted(catalogs[reader].get_table(name), [('id', 'ascending')])
        self.assertEqual(actual.to_pylist(), [expected[key] for key in sorted(expected)])

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({
            'warehouse': cls.warehouse
        })
        cls.catalog.create_database('default', True)

        cls.pa_schema = pa.schema([
            ('user_id', pa.int32()),
            ('item_id', pa.int64()),
            ('behavior', pa.string()),
            ('dt', pa.string())
        ])
        cls.pk_pa_schema = pa.schema([
            pa.field('user_id', pa.int32(), nullable=False),
            ('item_id', pa.int64()),
            ('behavior', pa.string()),
            pa.field('dt', pa.string(), nullable=False)
        ])
        cls.postpone_pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            pa.field('dt', pa.string(), nullable=False),
            ('value', pa.string()),
        ])
        cls.expected = pa.Table.from_pydict({
            'user_id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            'item_id': [1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010],
            'behavior': ['a', 'b', 'c', None, 'e', 'f', 'g', 'h', 'i', 'j'],
            'dt': ['p1', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p2', 'p2', 'p1']
        }, schema=cls.pa_schema)
        cls.pk_expected = pa.Table.from_pydict({
            'user_id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            'item_id': [1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010],
            'behavior': ['a', 'b', 'c', None, 'e', 'f', 'g', 'h', 'i', 'j'],
            'dt': ['p1', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p2', 'p2', 'p1']
        }, schema=cls.pk_pa_schema)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    @staticmethod
    def _commit_rows(table, rows):
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        for row in rows:
            table_write.write_row(row)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

    @staticmethod
    def _read_sorted(table, sort_keys):
        read_builder = table.new_read_builder()
        return read_builder.new_read().to_arrow(
            read_builder.new_scan().plan().splits()).sort_by(sort_keys)

    def _create_postpone_table(
            self, identifier, pa_schema=None, partition_keys=None,
            primary_keys=None, options=None):
        options = dict(options or {})
        options['bucket'] = -2
        schema = Schema.from_pyarrow_schema(
            pa_schema if pa_schema is not None else self.pk_pa_schema,
            partition_keys=partition_keys or [],
            primary_keys=primary_keys or [],
            options=options,
        )
        self.catalog.create_table(identifier, schema, False)
        return self.catalog.get_table(identifier)

    @staticmethod
    def _commit_arrow(table, data, fixed_bucket=False):
        builder = (
            table.new_postpone_fixed_bucket_write_builder()
            if fixed_bucket else table.new_batch_write_builder()
        )
        write = builder.new_write()
        commit = builder.new_commit()
        try:
            write.write_arrow(data)
            messages = write.prepare_commit()
            commit.commit(messages)
            return messages
        finally:
            write.close()
            commit.close()

    @staticmethod
    @contextmanager
    def _postpone_write(table, overwrite=None):
        builder = table.new_postpone_fixed_bucket_write_builder()
        if overwrite is not None:
            builder.overwrite(overwrite)
        write = builder.new_write()
        commit = builder.new_commit()
        try:
            yield write, commit
        finally:
            write.close()
            commit.close()

    @staticmethod
    def _groups_from_rows(partitions, buckets, num_rows):
        """Mirror RowKeyExtractor.extract_partition_bucket_groups' contract from
        per-row (partition, bucket) values: list of (partition, bucket,
        row_indices) with row_indices None when the whole batch is one group."""
        grouped = {}
        for i in range(num_rows):
            grouped.setdefault((tuple(partitions[i]), buckets[i]), []).append(i)
        out = []
        for (partition, bucket), idxs in grouped.items():
            row_indices = None if len(idxs) == num_rows \
                else pa.array(idxs, type=pa.int64())
            out.append((partition, bucket, row_indices))
        return out

    @staticmethod
    def _mock_table_write(partitions, buckets, schema):
        table_write = object.__new__(PythonTableWrite)
        table_write.table = Mock(
            is_primary_key_table=False, options=CoreOptions(Options({})),
            fields=Schema.from_pyarrow_schema(schema).fields)
        table_write.table_pyarrow_schema = schema
        table_write.row_key_extractor = Mock()
        table_write.file_store_write = Mock(write_cols=None)
        table_write.row_key_extractor.extract_partition_bucket_groups.side_effect = (
            lambda data: TableWriteTest._groups_from_rows(
                partitions, buckets, data.num_rows))
        return table_write

    def test_write_arrow_batch_reuses_full_batch(self):
        data = pa.RecordBatch.from_pydict({
            'id': [0, 1],
            'payload': [b'a', b'b'],
        })
        table_write = self._mock_table_write(
            [('p1',), ('p1',)], [0, 0], data.schema)

        with patch.object(pa.compute, 'take', wraps=pa.compute.take) as take:
            table_write.write_arrow_batch(data)

        take.assert_not_called()
        written = table_write.file_store_write.write.call_args[0][2]
        self.assertIs(data, written)

    def test_write_arrow_batch_uses_zero_copy_for_contiguous_groups(self):
        data = pa.RecordBatch.from_pydict({
            'id': [0, 1, 2, 3],
            'payload': [b'a', b'b', b'c', b'd'],
        })
        table_write = self._mock_table_write(
            [('p1',), ('p1',), ('p2',), ('p2',)],
            [0, 0, 1, 1], data.schema)
        with patch.object(pa.compute, 'take', wraps=pa.compute.take) as take:
            table_write.write_arrow_batch(data)

        take.assert_not_called()
        calls = table_write.file_store_write.write.call_args_list
        self.assertEqual(2, len(calls))
        self.assertEqual({'id': [0, 1], 'payload': [b'a', b'b']},
                         calls[0][0][2].to_pydict())
        self.assertEqual({'id': [2, 3], 'payload': [b'c', b'd']},
                         calls[1][0][2].to_pydict())
        self.assertEqual(
            data.column(1).buffers()[2].address,
            calls[0][0][2].column(1).buffers()[2].address)

    def test_write_arrow_batch_uses_take_for_non_contiguous_groups(self):
        data = pa.RecordBatch.from_pydict({
            'id': [0, 1, 2, 3],
            'payload': [b'a', b'b', b'c', b'd'],
        })
        table_write = self._mock_table_write(
            [('p1',), ('p2',), ('p1',), ('p2',)],
            [0, 1, 0, 1], data.schema)

        with patch.object(pa.compute, 'take', wraps=pa.compute.take) as take:
            table_write.write_arrow_batch(data)

        self.assertEqual(2, take.call_count)
        calls = table_write.file_store_write.write.call_args_list
        self.assertEqual({'id': [0, 2], 'payload': [b'a', b'c']},
                         calls[0][0][2].to_pydict())
        self.assertEqual({'id': [1, 3], 'payload': [b'b', b'd']},
                         calls[1][0][2].to_pydict())

    def test_write_arrow_batch_noncontiguous_group_uses_take(self):
        # The extractor delivers each group's indices in ascending input order.
        # A non-contiguous group (endpoints span more than len(group)) must be
        # gathered via take and keep input order. Here ('p1',) = rows [0, 2, 3]:
        # endpoints 0..3 span 4 != 3 == len -> take, not a contiguous slice.
        data = pa.RecordBatch.from_pydict({
            'id': [0, 1, 2, 3],
            'payload': [b'a', b'b', b'c', b'd'],
        })
        table_write = object.__new__(PythonTableWrite)
        table_write.table = Mock(
            is_primary_key_table=False, options=CoreOptions(Options({})),
            fields=Schema.from_pyarrow_schema(data.schema).fields)
        table_write.table_pyarrow_schema = data.schema
        table_write.file_store_write = Mock(write_cols=None)
        table_write.row_key_extractor = Mock()
        table_write.row_key_extractor.extract_partition_bucket_groups.return_value = [
            (('p1',), 0, pa.array([0, 2, 3], type=pa.int64())),
            (('p2',), 0, pa.array([1], type=pa.int64())),
        ]

        table_write.write_arrow_batch(data)

        calls = table_write.file_store_write.write.call_args_list
        self.assertEqual(2, len(calls))
        # Order-sensitive: sequence numbers are assigned in the delivered order.
        self.assertEqual([0, 2, 3], calls[0][0][2].column('id').to_pylist())
        self.assertEqual([1], calls[1][0][2].column('id').to_pylist())

    def test_write_arrow_batch_contiguous_group_uses_zero_copy_slice(self):
        # A contiguous group (ascending endpoints span exactly len(group)) takes
        # the zero-copy slice path instead of allocating a copy via take.
        data = pa.RecordBatch.from_pydict({
            'id': [0, 1, 2, 3],
            'payload': [b'a', b'b', b'c', b'd'],
        })
        table_write = object.__new__(PythonTableWrite)
        table_write.table = Mock(
            is_primary_key_table=False, options=CoreOptions(Options({})),
            fields=Schema.from_pyarrow_schema(data.schema).fields)
        table_write.table_pyarrow_schema = data.schema
        table_write.file_store_write = Mock(write_cols=None)
        table_write.row_key_extractor = Mock()
        table_write.row_key_extractor.extract_partition_bucket_groups.return_value = [
            (('p0',), 0, pa.array([0], type=pa.int64())),
            (('p1',), 0, pa.array([1, 2, 3], type=pa.int64())),
        ]

        with patch.object(pa.compute, 'take', wraps=pa.compute.take) as take:
            table_write.write_arrow_batch(data)

        take.assert_not_called()
        calls = table_write.file_store_write.write.call_args_list
        self.assertEqual([1, 2, 3], calls[1][0][2].column('id').to_pylist())

    def _unaware_partitioned_extractor(self, name, partition_keys):
        schema = Schema.from_pyarrow_schema(
            self.pa_schema, partition_keys=partition_keys,
            options={'bucket': '-1'})
        self.catalog.create_table(name, schema, False)
        return create_row_key_extractor(self.catalog.get_table(name))

    def test_extract_partition_bucket_groups_multi_partition(self):
        ex = self._unaware_partitioned_extractor(
            'default.t_groups_multi', ['dt'])
        data = pa.RecordBatch.from_pydict({
            'user_id': [1, 2, 3, 4],
            'item_id': [1, 2, 3, 4],
            'behavior': ['a', 'b', 'c', 'd'],
            'dt': ['p1', 'p2', 'p1', 'p2'],   # interleaved -> non-contiguous
        }, schema=self.pa_schema)

        groups = ex.extract_partition_bucket_groups(data)
        # Within-group indices must be in ascending input order (the extractor
        # sorts Arrow's threaded aggregation output) so the writer's
        # sequence-number assignment stays latest-wins correct.
        self.assertEqual(
            {(('p1',), 0): [0, 2], (('p2',), 0): [1, 3]},
            {(p, b): idx.to_pylist() for p, b, idx in groups})

    def test_extract_partition_bucket_groups_single_group_is_none(self):
        ex = self._unaware_partitioned_extractor(
            'default.t_groups_single', ['dt'])
        data = pa.RecordBatch.from_pydict({
            'user_id': [1, 2, 3],
            'item_id': [1, 2, 3],
            'behavior': ['a', 'b', 'c'],
            'dt': ['p1', 'p1', 'p1'],   # one partition -> whole batch
        }, schema=self.pa_schema)

        groups = ex.extract_partition_bucket_groups(data)
        self.assertEqual(1, len(groups))
        partition, bucket, row_indices = groups[0]
        self.assertEqual(('p1',), partition)
        self.assertEqual(0, bucket)
        # None signals "reuse the original batch" (no BLOB copy via take).
        self.assertIsNone(row_indices)

    def test_extract_partition_bucket_groups_arrow_matches_fallback(self):
        ex = self._unaware_partitioned_extractor(
            'default.t_groups_equiv', ['behavior', 'dt'])
        data = pa.RecordBatch.from_pydict({
            'user_id': [1, 2, 3, 4, 5],
            'item_id': [1, 2, 3, 4, 5],
            'behavior': ['a', 'b', 'a', 'b', 'a'],
            'dt': ['p1', 'p1', 'p2', 'p1', 'p2'],
        }, schema=self.pa_schema)
        buckets = ex._extract_buckets_batch(data)

        def norm(groups):
            # Both paths must return within-group indices in ascending input
            # order (arrow sorts its threaded aggregation; python appends in
            # row order), so compare order-sensitively.
            return {
                (p, b): (None if idx is None else idx.to_pylist())
                for p, b, idx in groups
            }

        self.assertEqual(
            norm(ex._group_indices_arrow(data, buckets)),
            norm(ex._group_indices_python(data, buckets)))

    def test_extract_partition_bucket_groups_without_arrow_group_by(self):
        # pyarrow < 7.0.0 (e.g. 6.0.1 on the Python 3.6 lane) has no
        # Table.group_by; extract_partition_bucket_groups must transparently use
        # the per-row fallback instead of raising AttributeError.
        ex = self._unaware_partitioned_extractor(
            'default.t_groups_no_group_by', ['dt'])
        data = pa.RecordBatch.from_pydict({
            'user_id': [1, 2, 3, 4],
            'item_id': [1, 2, 3, 4],
            'behavior': ['a', 'b', 'c', 'd'],
            'dt': ['p1', 'p2', 'p1', 'p2'],
        }, schema=self.pa_schema)

        with patch('pypaimon.execution.python.write.row_key_extractor._ARROW_GROUP_BY_SUPPORTED',
                   False):
            groups = ex.extract_partition_bucket_groups(data)

        self.assertEqual(
            {(('p1',), 0): [0, 2], (('p2',), 0): [1, 3]},
            {(p, b): sorted(idx.to_pylist()) for p, b, idx in groups})

    def test_group_indices_arrow_sorts_unordered_aggregation(self):
        # Arrow's threaded hash_list can return a group's row indices out of
        # input order (reproduced upstream: a group whose last input index was
        # 2,999,988 ended at 1,048,575). Out-of-order indices would make the
        # writer assign sequence numbers in the wrong order, letting an earlier
        # input row with a repeated primary key wrongly win latest-wins dedup.
        # _group_indices_arrow must sort each group back to ascending input order.
        ex = self._unaware_partitioned_extractor(
            'default.t_groups_sorted', ['dt'])
        data = pa.RecordBatch.from_pydict({
            'user_id': [1, 2, 3, 4, 5],
            'item_id': [1, 2, 3, 4, 5],
            'behavior': ['a', 'b', 'c', 'd', 'e'],
            'dt': ['p1', 'p2', 'p1', 'p2', 'p1'],
        }, schema=self.pa_schema)
        buckets = ex._extract_buckets_batch(data)
        # Force Arrow's aggregation to report each group's indices out of order.
        unordered = pa.table({
            '__p0': pa.array(['p1', 'p2']),
            '__bucket': pa.array([0, 0], type=pa.int32()),
            '__idx_list': pa.array([[4, 0, 2], [3, 1]],
                                   type=pa.list_(pa.int64())),
        })
        with patch.object(pa.TableGroupBy, 'aggregate', return_value=unordered):
            groups = ex._group_indices_arrow(data, buckets)

        by_part = {p: idx.to_pylist() for p, b, idx in groups}
        self.assertEqual([0, 2, 4], by_part[('p1',)])
        self.assertEqual([1, 3], by_part[('p2',)])

    def test_probe_arrow_group_by_false_when_hash_list_missing(self):
        # pyarrow 7 has Table.group_by but not the hash_list aggregate kernel
        # (added in Arrow 8); it raises ArrowKeyError, and pyarrow>=7,<13 is
        # still allowed on the Python 3.7 lane. The capability probe must treat
        # that as unsupported so writes fall back instead of failing every
        # write_arrow_batch.
        from pypaimon.execution.python.write import row_key_extractor as rk

        def raise_missing_kernel(self, *args, **kwargs):
            raise pa.ArrowKeyError("No function registered with name: hash_list")

        with patch.object(pa.TableGroupBy, 'aggregate', raise_missing_kernel):
            self.assertFalse(rk._probe_arrow_group_by())

    @pytest.mark.usefixtures("python_catalog")
    def test_write_snapshot(self):
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['dt'])
        self.catalog.create_table('default.test_write_snapshot', schema, False)
        table = self.catalog.get_table('default.test_write_snapshot')
        write_builder = table.new_batch_write_builder()

        # write
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(self.expected)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        # read
        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits).sort_by('user_id')
        self.assertEqual(self.expected, actual)

        # snapshot
        snapshot = table.snapshot_manager().get_latest_snapshot()
        snapshot_json: str = JSON.to_json(snapshot)
        self.assertEqual(True, snapshot_json.__contains__("baseManifestList"))
        self.assertEqual(build_full_version(), snapshot.writer_version)
        self.assertEqual(True, snapshot_json.__contains__("writerVersion"))
        self.assertEqual(False, snapshot_json.__contains__("nextRowId"))

    @parameterized.expand([
        ('incremental-between', '1,2'),
        ('incremental-between-timestamp', '0,9999999999999'),
        ('incremental-to-auto-tag', 'end'),
    ])
    def test_write_through_incremental_copy_restores_latest_sequence(self, selector, value):
        name = 'default.write_' + selector.replace('-', '_')
        schema = pa.schema([pa.field('id', pa.int64(), nullable=False), ('value', pa.int64())])
        self.catalog.create_table(name, Schema.from_pyarrow_schema(
            schema, primary_keys=['id'], options={'bucket': '1'}), False)
        table = self.catalog.get_table(name)
        for number in range(3):
            self._commit_arrow(table, pa.Table.from_pydict({'id': [1], 'value': [number]}, schema=schema))

        selected = table.copy({selector: value})
        self._commit_arrow(selected, pa.Table.from_pydict({'id': [1], 'value': [3]}, schema=schema))

        self.assertEqual([{'id': 1, 'value': 3}], self._read_sorted(table, 'id').to_pylist())
        splits = table.new_read_builder().new_scan().plan().splits()
        self.assertEqual(3, max(file.max_sequence_number for split in splits for file in split_files(split)))
        self.assertEqual(value, selected.table_schema.options[selector])

    def test_write_row_append_only_partitioned_table(self):
        from pypaimon.table.row.generic_row import GenericRow

        schema = Schema.from_pyarrow_schema(
            self.pa_schema, partition_keys=['dt'])
        self.catalog.create_table(
            'default.test_write_row_append_only_partitioned', schema, False)
        table = self.catalog.get_table(
            'default.test_write_row_append_only_partitioned')

        reordered_fields = [
            table.field_dict['dt'],
            table.field_dict['behavior'],
            table.field_dict['item_id'],
            table.field_dict['user_id'],
        ]
        rows = [
            GenericRow(['p1', 'a', 1001, 1], reordered_fields),
            GenericRow(['p2', 'b', 1002, 2], reordered_fields),
        ]
        self._commit_rows(table, rows)

        expected = pa.Table.from_pydict({
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p2'],
        }, schema=self.pa_schema)
        actual = self._read_sorted(table, 'user_id')
        self.assertEqual(expected, actual)

    def test_write_row_fixed_bucket_primary_key_table(self):
        from pypaimon.table.row.generic_row import GenericRow

        schema = Schema.from_pyarrow_schema(
            self.pk_pa_schema,
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={'bucket': '2'},
        )
        self.catalog.create_table(
            'default.test_write_row_fixed_bucket_pk', schema, False)
        table = self.catalog.get_table(
            'default.test_write_row_fixed_bucket_pk')

        rows = [
            GenericRow([1, 1001, 'a', 'p1'], table.fields),
            GenericRow([2, 1002, 'b', 'p2'], table.fields),
        ]
        self._commit_rows(table, rows)

        expected = pa.Table.from_pydict({
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p2'],
        }, schema=read_arrow_schema(table.fields))
        sort_keys = [('user_id', 'ascending'), ('dt', 'ascending')]
        self.assertEqual(
            expected.sort_by(sort_keys), self._read_sorted(table, sort_keys))

    def test_write_row_dynamic_bucket_primary_key_table(self):
        from pypaimon.table.row.generic_row import GenericRow

        schema = Schema.from_pyarrow_schema(
            self.pk_pa_schema,
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={'bucket': '-1'},
        )
        self.catalog.create_table(
            'default.test_write_row_dynamic_bucket_pk', schema, False)
        table = self.catalog.get_table(
            'default.test_write_row_dynamic_bucket_pk')

        rows = [
            GenericRow([1, 1001, 'a', 'p1'], table.fields),
            GenericRow([2, 1002, 'b', 'p2'], table.fields),
        ]
        self._commit_rows(table, rows)

        expected = pa.Table.from_pydict({
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p2'],
        }, schema=read_arrow_schema(table.fields))
        sort_keys = [('user_id', 'ascending'), ('dt', 'ascending')]
        self.assertEqual(
            expected.sort_by(sort_keys), self._read_sorted(table, sort_keys))

    @parameterized.expand([
        ('table', [], False, 2, 4), ('partition', ['dt'], False, 2, 4),
        ('overwrite', ['dt'], True, 2, 4), ('fewer_buckets', ['dt'], False, 4, 2),
    ])
    @pytest.mark.usefixtures("python_catalog")
    def test_write_bucket_count(self, name, partition_keys, overwrite, previous, new):
        identifier = 'default.bucket_count_' + name
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(
            self.postpone_pa_schema, partition_keys=partition_keys,
            primary_keys=['id'] + partition_keys, options={'bucket': str(previous)}), False)
        table = self.catalog.get_table(identifier)
        data = pa.Table.from_pydict({
            'id': list(range(8)), 'dt': ['p'] * 8, 'value': ['old'] * 8,
        }, schema=self.postpone_pa_schema)
        self._commit_arrow(table, data)
        self.catalog.alter_table(identifier, [SchemaChange.set_option('bucket', str(new))], False)
        table = self.catalog.get_table(identifier)
        rows_to_write = [data]
        if not overwrite and new > previous:
            buckets = create_row_key_extractor(table).extract_partition_bucket_batch(data.to_batches()[0])[1]
            # Rows of buckets that have no files yet.
            new_bucket_rows = data.filter(pa.array([bucket >= previous for bucket in buckets]))
            self.assertGreater(new_bucket_rows.num_rows, 0)
            rows_to_write.append(new_bucket_rows)
        for rows in rows_to_write:
            builder = table.new_batch_write_builder()
            if overwrite:
                builder.overwrite({'dt': 'p'})
            writer, commit = builder.new_write(), builder.new_commit()
            try:
                if overwrite:
                    writer.write_arrow(rows)
                    commit.commit(writer.prepare_commit())
                else:
                    with self.assertRaises(RuntimeError) as error:
                        writer.write_arrow(rows)
                    self.assertEqual(
                        'Try to write {} with a new bucket num {}, but the previous bucket num is {}. '
                        'Please switch to batch mode, and perform INSERT OVERWRITE to rescale '
                        'current data layout first.'.format(
                            'partition {dt=p}' if partition_keys else 'table', new, previous),
                        str(error.exception))
            finally:
                writer.close()
                commit.close()
        if overwrite:
            self._commit_arrow(table, data)
        expected = data
        if partition_keys and not overwrite:
            # A new partition uses the new bucket count.
            new_partition = pa.Table.from_pydict({
                'id': list(range(8)), 'dt': ['q'] * 8, 'value': ['new'] * 8,
            }, schema=self.postpone_pa_schema)
            self._commit_arrow(table, new_partition)
            expected = pa.concat_tables([data, new_partition])
        sort_keys = [('dt', 'ascending'), ('id', 'ascending')]
        self.assertEqual(expected.to_pylist(), self._read_sorted(table, sort_keys).to_pylist())

    @pytest.mark.usefixtures("python_catalog")
    def test_write_bucket_count_with_blob_writer(self):
        from pypaimon.execution.python.write.file_store_write import FileStoreWrite

        identifier = 'default.bucket_count_blob_writer'
        self.catalog.create_table(identifier, Schema.from_pyarrow_schema(
            self.postpone_pa_schema, partition_keys=['dt'], options={'bucket': '2', 'bucket-key': 'id'}), False)
        data = pa.Table.from_pydict({
            'id': list(range(8)), 'dt': ['p'] * 8, 'value': ['old'] * 8,
        }, schema=self.postpone_pa_schema)
        self._commit_arrow(self.catalog.get_table(identifier), data)
        self.catalog.alter_table(identifier, [SchemaChange.set_option('bucket', '4')], False)
        writer = self.catalog.get_table(identifier).new_batch_write_builder().new_write()
        try:
            # Writers that do not restore sequence numbers, such as Blob writers, are checked too.
            with patch.object(FileStoreWrite, '_has_blob_columns', return_value=True):
                with self.assertRaisesRegex(RuntimeError, 'new bucket num 4, but the previous bucket num is 2'):
                    writer.write_arrow(data)
        finally:
            writer.close()

    @pytest.mark.usefixtures("python_catalog")
    def test_multi_prepare_commit_ao(self):
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['dt'])
        self.catalog.create_table('default.test_append_only_parquet', schema, False)
        table = self.catalog.get_table('default.test_append_only_parquet')
        write_builder = table.new_stream_write_builder()

        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        # write 1
        data1 = {
            'user_id': [1, 2, 3, 4],
            'item_id': [1001, 1002, 1003, 1004],
            'behavior': ['a', 'b', 'c', None],
            'dt': ['p1', 'p1', 'p2', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data1, schema=self.pa_schema)
        table_write.write_arrow(pa_table)
        cm = table_write.prepare_commit(0)
        # write 2
        data2 = {
            'user_id': [5, 6, 7, 8],
            'item_id': [1005, 1006, 1007, 1008],
            'behavior': ['e', 'f', 'g', 'h'],
            'dt': ['p2', 'p1', 'p2', 'p2'],
        }
        pa_table = pa.Table.from_pydict(data2, schema=self.pa_schema)
        table_write.write_arrow(pa_table)
        cm.extend(table_write.prepare_commit(1))
        # write 3
        data3 = {
            'user_id': [9, 10],
            'item_id': [1009, 1010],
            'behavior': ['i', 'j'],
            'dt': ['p2', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data3, schema=self.pa_schema)
        table_write.write_arrow(pa_table)
        cm.extend(table_write.prepare_commit(2))
        # commit
        table_commit.commit(cm, 2)
        table_write.close()
        table_commit.close()
        self.assertEqual(2, table_write.file_store_write.commit_identifier)

        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits).sort_by('user_id')
        self.assertEqual(self.expected, actual)

    @parameterized.expand([
        ('default', None, None),
        ('not_write_only_default', 'false', None),
        ('write_only_default', 'true', None),
        ('skip_enabled', None, 'true'),
        ('not_write_only_skip_enabled', 'false', 'true'),
        ('write_only_skip_enabled', 'true', 'true'),
        ('skip_disabled', None, 'false'),
        ('not_write_only_skip_disabled', 'false', 'false'),
        ('write_only_skip_disabled', 'true', 'false'),
    ])
    def test_commit_preserves_existing_manifests(self, name, write_only, skip_on_write_only):
        # Shared tables may still carry Java manifest maintenance options.
        options = {'manifest.merge-min-count': '2'}
        if write_only is not None:
            options['write-only'] = write_only
        if skip_on_write_only is not None:
            options['manifest.merge.skip-on-write-only'] = skip_on_write_only
        schema = Schema.from_pyarrow_schema(
            self.pa_schema,
            partition_keys=['dt'],
            options=options,
        )
        identifier = 'default.test_manifest_merge_' + name
        self.catalog.create_table(identifier, schema, False)
        table = self.catalog.get_table(identifier)
        manifest_list_manager = ManifestListManager(table)
        previous_manifests = []

        expected_data = {
            'user_id': [],
            'item_id': [],
            'behavior': [],
            'dt': [],
        }
        for i in range(3):
            row = {
                'user_id': [i + 1],
                'item_id': [1000 + i],
                'behavior': ['click'],
                'dt': ['p1'],
            }
            for key, values in row.items():
                expected_data[key].extend(values)

            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            table_write.write_arrow(pa.Table.from_pydict(row, schema=self.pa_schema))
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()
            if i == 1:
                previous_manifests = manifest_list_manager.read_all(
                    table.snapshot_manager().get_latest_snapshot())

        snapshot = table.snapshot_manager().get_latest_snapshot()
        base_manifests = manifest_list_manager.read(snapshot.base_manifest_list)
        delta_manifests = manifest_list_manager.read(snapshot.delta_manifest_list)

        self.assertEqual(len(base_manifests), 2)
        self.assertEqual(
            [manifest.file_name for manifest in previous_manifests],
            [manifest.file_name for manifest in base_manifests],
        )
        self.assertEqual(len(delta_manifests), 1)

        expected = pa.Table.from_pydict(expected_data, schema=self.pa_schema)
        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits).sort_by('user_id')
        self.assertEqual(expected, actual)

    @pytest.mark.usefixtures("python_catalog")
    def test_multi_prepare_commit_pk(self):
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['dt'], primary_keys=['user_id', 'dt'],
                                            options={'bucket': '2'})
        self.catalog.create_table('default.test_primary_key_parquet', schema, False)
        table = self.catalog.get_table('default.test_primary_key_parquet')
        write_builder = table.new_stream_write_builder()

        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        # write 1
        data1 = {
            'user_id': [1, 2, 3, 4],
            'item_id': [1001, 1002, 1003, 1004],
            'behavior': ['a', 'b', 'c', None],
            'dt': ['p1', 'p1', 'p2', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data1, schema=self.pk_pa_schema)
        table_write.write_arrow(pa_table)
        cm = table_write.prepare_commit(0)
        # write 2
        data2 = {
            'user_id': [5, 6, 7, 8],
            'item_id': [1005, 1006, 1007, 1008],
            'behavior': ['e', 'f', 'g', 'h'],
            'dt': ['p2', 'p1', 'p2', 'p2'],
        }
        pa_table = pa.Table.from_pydict(data2, schema=self.pk_pa_schema)
        table_write.write_arrow(pa_table)
        cm.extend(table_write.prepare_commit(1))
        # write 3
        data3 = {
            'user_id': [9, 10],
            'item_id': [1009, 1010],
            'behavior': ['i', 'j'],
            'dt': ['p2', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data3, schema=self.pk_pa_schema)
        table_write.write_arrow(pa_table)
        cm.extend(table_write.prepare_commit(2))
        # commit
        table_commit.commit(cm, 2)
        table_write.close()
        table_commit.close()
        self.assertEqual(2, table_write.file_store_write.commit_identifier)

        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits).sort_by('user_id')
        self.assertEqual(self.pk_expected.cast(read_arrow_schema(table.fields)), actual)

    def test_postpone_read_write(self):
        table = self._create_postpone_table(
            'default.test_postpone',
            pa_schema=self.pa_schema,
            partition_keys=['user_id'],
            primary_keys=['user_id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 2,
            },
        )
        data = {
            'user_id': [1, 2, 3, 4],
            'item_id': [1001, 1002, 1003, 1004],
            'behavior': ['a', 'b', 'c', None],
            'dt': ['p1', 'p1', 'p2', 'p1'],
        }
        expect = pa.Table.from_pydict(data, schema=self.pk_pa_schema)

        write_builder = table.new_postpone_fixed_bucket_write_builder()
        table_write = write_builder.new_write()
        from pypaimon.table.sink import BatchTableWrite, BatchWriteBuilder
        self.assertIsInstance(write_builder, BatchWriteBuilder)
        self.assertIsInstance(table_write, BatchTableWrite)
        table_commit = write_builder.new_commit()
        table_write.write_arrow(expect)
        commit_messages = table_write.prepare_commit()
        table_commit.commit(commit_messages)
        table_write.close()
        table_commit.close()

        self.assertTrue(os.path.exists(self.warehouse + "/default.db/test_postpone/snapshot/LATEST"))
        self.assertTrue(os.path.exists(self.warehouse + "/default.db/test_postpone/snapshot/snapshot-1"))
        self.assertTrue(os.path.exists(self.warehouse + "/default.db/test_postpone/manifest"))
        self.assertEqual(len(glob.glob(self.warehouse + "/default.db/test_postpone/manifest/*")), 3)
        self.assertEqual({2}, {message.total_buckets for message in python_messages(commit_messages)})
        self.assertEqual(
            1,
            len(glob.glob(
                self.warehouse
                + "/default.db/test_postpone/user_id=2/bucket-[01]/*.parquet"
            )),
        )
        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits).sort_by('user_id')
        self.assertEqual(expect.cast(read_arrow_schema(table.fields)), actual)

    def test_postpone_file_store_write_validates_runtime_bucket_count(self):
        from pypaimon.execution.python.write.file_store_write import (
            PostponeFixedBucketFileStoreWrite,
        )

        table = self._create_postpone_table(
            'default.test_postpone_runtime_bucket_validation',
            pa_schema=self.pa_schema,
            partition_keys=['user_id'],
            primary_keys=['user_id', 'dt'],
        )
        write = PostponeFixedBucketFileStoreWrite(table, 'test-user')
        try:
            with self.assertRaisesRegex(ValueError, 'must be positive'):
                write.write((1,), 0, self.pk_expected.to_batches()[0], 0)
            with self.assertRaisesRegex(ValueError, 'out of range'):
                write.write((1,), 2, self.pk_expected.to_batches()[0], 2)

            write._check_runtime_bucket((1,), 0, 2)
            with self.assertRaisesRegex(RuntimeError, 'new bucket num 3'):
                write._check_runtime_bucket((1,), 0, 3)
        finally:
            write.abort()

    @pytest.mark.usefixtures("python_catalog")
    def test_write_fixed_bucket_after_postpone(self):
        table = self._create_postpone_table(
            'default.fixed_bucket_after_postpone', self.postpone_pa_schema,
            partition_keys=['dt'], primary_keys=['id', 'dt'])
        data = pa.Table.from_pydict({
            'id': list(range(8)), 'dt': ['p'] * 8, 'value': ['old'] * 8,
        }, schema=self.postpone_pa_schema)
        self._commit_arrow(table, data)
        self.catalog.alter_table(
            'default.fixed_bucket_after_postpone', [SchemaChange.set_option('bucket', '2')], False)
        # Postpone files do not count, as in Java.
        self._commit_arrow(self.catalog.get_table('default.fixed_bucket_after_postpone'), data)
        self.catalog.alter_table(
            'default.fixed_bucket_after_postpone', [SchemaChange.set_option('bucket', '4')], False)
        # Nor do they exempt the fixed bucket files of the same partition.
        with self.assertRaisesRegex(RuntimeError, 'new bucket num 4, but the previous bucket num is 2'):
            self._commit_arrow(self.catalog.get_table('default.fixed_bucket_after_postpone'), data)

    @pytest.mark.usefixtures("python_catalog")
    def test_postpone_checks_restored_bucket_count(self):
        from pypaimon.execution.python.write.file_store_write import PostponeFixedBucketFileStoreWrite

        table = self._create_postpone_table(
            'default.postpone_restored_bucket_count', self.postpone_pa_schema,
            partition_keys=['dt'], primary_keys=['id', 'dt'], options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': '2',
            })
        data = pa.Table.from_pydict({
            'id': list(range(8)), 'dt': ['p'] * 8, 'value': ['old'] * 8,
        }, schema=self.postpone_pa_schema)
        self._commit_arrow(table, data, fixed_bucket=True)
        writer = PostponeFixedBucketFileStoreWrite(table, 'test-user')
        try:
            with patch.object(writer, '_load_seq_number_stats', wraps=writer._load_seq_number_stats) as restore:
                for bucket in (3, 0):
                    with self.assertRaisesRegex(RuntimeError, 'new bucket num 4, but the previous bucket num is 2'):
                        writer.write(('p',), bucket, data.to_batches()[0], 4)
                restore.assert_called_once_with(('p',))
        finally:
            writer.abort()
        # Overwrite ignores the existing layout.
        writer = PostponeFixedBucketFileStoreWrite(table, 'test-user')
        writer.restore_snapshot_id = 0
        try:
            writer.write(('p',), 0, data.to_batches()[0], 4)
        finally:
            writer.abort()

    def test_postpone_batch_write_builder_keeps_postpone_mode(self):
        table = self._create_postpone_table(
            'default.test_postpone_default_builder',
            pa_schema=self.pa_schema,
            partition_keys=['user_id'],
            primary_keys=['user_id', 'dt'],
        )
        expected = pa.Table.from_pydict({
            'user_id': [1],
            'item_id': [1001],
            'behavior': ['a'],
            'dt': ['p1'],
        }, schema=self.pk_pa_schema)

        messages = self._commit_arrow(table, expected)
        self.assertEqual({-2}, {message.bucket for message in python_messages(messages)})
        files = [file for message in messages for file in message_files(message)]
        self.assertEqual(1, len(files))
        self.assertIn('/bucket-postpone/', files[0].file_path)
        self.assertTrue(table.file_io.exists(files[0].file_path))
        splits = table.new_read_builder().new_scan().plan().splits()
        self.assertTrue(not table.new_read_builder().new_read().to_arrow(splits))

    def test_postpone_batch_infers_bucket_num_from_input_size(self):
        table = self._create_postpone_table(
            'default.test_postpone_size_inference',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '100 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 3,
            },
        )
        data = pa.Table.from_pydict({
            'id': [1, 2],
            'dt': ['small', 'large'],
            'value': ['x', 'x' * 500],
        }, schema=self.postpone_pa_schema)

        with self._postpone_write(table) as (write, commit):
            write.write_arrow(data)
            messages = write.prepare_commit()
            total_buckets = {
                tuple(message.partition): message.total_buckets
                for message in python_messages(messages)
            }
            self.assertEqual(1, total_buckets[('small',)])
            self.assertEqual(3, total_buckets[('large',)])
            commit.commit(messages)

        self.assertEqual(
            [1, 2], self._read_sorted(table, 'id').column('id').to_pylist()
        )

    def test_postpone_size_inference_matches_java_binary_row(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            pa.field('key', pa.string(), nullable=False),
            pa.field('value', pa.string(), nullable=False),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_java_size_fixture',
            pa_schema,
            primary_keys=['id'],
            options={
                'postpone.target-size-per-bucket': '20 kb',
                'postpone.batch-write-fixed-bucket.max-parallelism': 3,
            },
        )
        data = pa.RecordBatch.from_pydict({
            'id': list(range(1000)),
            'key': ['k'] * 1000,
            'value': ['v'] * 1000,
        }, schema=pa_schema)

        planner = PythonPostponeBucketPlanner(
            table, known_num_buckets={})
        stats = planner.input_partition_stats(data)
        self.assertEqual((1000, 32000), stats[()])
        self.assertEqual(2, planner.plan(stats)[()])

    def test_postpone_stats_skip_known_partitions(self):
        table = self._create_postpone_table(
            'default.test_postpone_skip_known_stats',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
        )
        data = pa.RecordBatch.from_pydict({
            'id': [1, 2],
            'dt': ['known', 'new'],
            'value': ['x', 'y'],
        }, schema=self.postpone_pa_schema)
        planner = PythonPostponeBucketPlanner(
            table,
            known_num_buckets={('known',): 2}
        )

        self.assertEqual(
            {('new',)}, set(planner.input_partition_stats(data)))

    def test_postpone_size_inference_supports_java_type_surface(self):
        from pypaimon.data.generic_variant import GenericVariant

        variant = GenericVariant.from_python(None)
        variant_type = pa.struct([
            pa.field('value', pa.binary(), nullable=False),
            pa.field('metadata', pa.binary(), nullable=False),
        ])
        pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            ('items', pa.list_(pa.int32())),
            ('attributes', pa.map_(pa.string(), pa.int32())),
            ('nested', pa.struct([('label', pa.string())])),
            ('embedding', pa.list_(pa.float32(), 2)),
            ('payload', variant_type),
            ('event_time', pa.timestamp('us', tz='UTC')),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_java_type_surface',
            pa_schema,
            primary_keys=['id'],
        )
        data = pa.RecordBatch.from_pydict({
            'id': [1],
            'items': [[1, 2, 3]],
            'attributes': [[('a', 1)]],
            'nested': [{'label': 'x'}],
            'embedding': [[1.0, 2.0]],
            'payload': [{'value': variant.value(), 'metadata': variant.metadata()}],
            'event_time': [datetime.datetime(
                2026, 1, 1, tzinfo=datetime.timezone.utc
            )],
        }, schema=pa_schema)

        planner = PythonPostponeBucketPlanner(
            table, known_num_buckets={})
        self.assertEqual((1, 176), planner.input_partition_stats(data)[()])

    def test_postpone_size_inference_supports_nested_vector(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            ('embeddings', pa.list_(pa.list_(pa.float32(), 2))),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_nested_vector_size',
            pa_schema,
            primary_keys=['id'],
        )
        data = pa.RecordBatch.from_pydict({
            'id': [1],
            'embeddings': [[[1.0, 2.0], [3.0, 4.0]]],
        }, schema=pa_schema)

        planner = PythonPostponeBucketPlanner(
            table, known_num_buckets={})
        self.assertEqual((1, 80), planner.input_partition_stats(data)[()])

    def test_postpone_default_bucket_function_matches_java(self):
        from pypaimon.execution.python.write.row_key_extractor import (
            PostponeFixedBucketRowKeyExtractor,
        )

        pa_schema = pa.schema([
            pa.field('key', pa.string(), nullable=False),
            pa.field('value', pa.string(), nullable=False),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_java_bucket_fixture',
            pa_schema,
            primary_keys=['key'],
        )
        extractor = PostponeFixedBucketRowKeyExtractor(
            table, {(): 4})
        data = pa.RecordBatch.from_pydict({
            'key': ['hello-java'],
            'value': ['v'],
        }, schema=pa_schema)

        # Java BinaryRow hash -201703277 maps to bucket 1 of 4.
        self.assertEqual([1], extractor.extract_partition_bucket_batch(data)[1])

    def test_postpone_bucket_key_hashes_match_java(self):
        from pypaimon.schema.data_types import (
            AtomicType,
            DataField,
        )
        from pypaimon.execution.python.write.row_key_extractor import RowKeyExtractor

        cases = [
            (
                'timestamp_ltz',
                datetime.datetime(
                    2026, 1, 2, 11, 4, 5, 123456,
                    tzinfo=datetime.timezone(datetime.timedelta(hours=8))),
                AtomicType('TIMESTAMP_LTZ(6)'),
                1245041971,
            ),
            (
                'variant',
                {'value': b'\x00', 'metadata': b'\x01'},
                AtomicType('VARIANT'),
                -1501111295,
            ),
        ]

        for name, value, data_type, expected in cases:
            with self.subTest(name=name):
                actual = RowKeyExtractor._binary_row_hash_code(
                    (value,), [DataField(0, 'key', data_type)])
                if actual >= 0x80000000:
                    actual -= 0x100000000
                self.assertEqual(expected, actual)

    @parameterized.expand([
        ('compact', 'ms', 123000),
        ('non_compact', 'us', 123456),
    ])
    def test_postpone_ltz_key_reopens_and_filters(
            self, name, unit, microsecond):
        identifier = 'default.test_postpone_ltz_' + name
        pa_schema = pa.schema([
            pa.field('key', pa.timestamp(unit, tz='UTC'), nullable=False),
            pa.field('value', pa.string()),
        ])
        table = self._create_postpone_table(
            identifier, pa_schema, primary_keys=['key'])
        key = datetime.datetime(
            2026, 1, 2, 3, 4, 5, microsecond,
            tzinfo=datetime.timezone.utc)
        self._commit_arrow(table, pa.Table.from_pydict({
            'key': [key], 'value': ['v'],
        }, schema=pa_schema), fixed_bucket=True)

        reopened = self.catalog.get_table(identifier)
        read_builder = reopened.new_read_builder()
        read_builder.with_filter(
            read_builder.new_predicate_builder().equal('key', key))
        splits = read_builder.new_scan().plan().splits()
        result = read_builder.new_read().to_arrow(splits)
        self.assertEqual(1, result.num_rows)

    def test_postpone_rejects_variant_primary_key(self):
        from pypaimon.data.generic_variant import GenericVariant

        identifier = 'default.test_postpone_variant_key'
        variant = GenericVariant.from_python(-1)
        variant_array = GenericVariant.to_arrow_array([variant])
        pa_schema = pa.schema([
            pa.field('key', variant_array.type, nullable=False),
            pa.field('value', pa.string()),
        ])
        with self.assertRaisesRegex(ValueError, "VARIANT type of primary key field 'key' is unsupported"):
            self._create_postpone_table(identifier, pa_schema, primary_keys=['key'])
        self.assertNotIn('test_postpone_variant_key', self.catalog.list_tables('default'))

    @parameterized.expand([('mod',), ('hive',)])
    @pytest.mark.usefixtures("python_catalog")
    def test_postpone_rejects_unsupported_bucket_function(
            self, bucket_function):
        pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            pa.field('value', pa.string(), nullable=False),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_bucket_function_' + bucket_function,
            pa_schema,
            primary_keys=['id'],
            options={'bucket-function.type': bucket_function},
        )

        with self.assertRaisesRegex(
                ValueError, 'only support bucket-function.type=default'):
            table.new_postpone_fixed_bucket_write_builder().new_write()

    def test_postpone_batch_plans_all_record_batches(self):
        table = self._create_postpone_table(
            'default.test_postpone_multi_batch_plan',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '100 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 3,
            },
        )

        with self._postpone_write(table) as (write, commit):
            write.write_arrow_batch(pa.RecordBatch.from_pydict({
                'id': [1],
                'dt': ['p'],
                'value': ['x'],
            }, schema=self.postpone_pa_schema))
            write.write_arrow_batch(pa.RecordBatch.from_pydict({
                'id': [2],
                'dt': ['p'],
                'value': ['x' * 500],
            }, schema=self.postpone_pa_schema))
            messages = write.prepare_commit()
            self.assertEqual({3}, {message.total_buckets for message in python_messages(messages)})
            commit.commit(messages)

        self.assertEqual(
            [1, 2], self._read_sorted(table, 'id').column('id').to_pylist()
        )

    def test_postpone_batch_prefers_target_row_num(self):
        table = self._create_postpone_table(
            'default.test_postpone_row_num_plan',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-row-num-per-bucket': 1,
                'postpone.target-size-per-bucket': '1 gb',
                'postpone.batch-write-fixed-bucket.max-parallelism': 8,
            },
        )

        with self._postpone_write(table) as (write, commit):
            write.write_arrow(pa.Table.from_pydict({
                'id': list(range(8)),
                'dt': ['p'] * 8,
                'value': ['x'] * 8,
            }, schema=self.postpone_pa_schema))
            messages = write.prepare_commit()
            self.assertEqual({8}, {message.total_buckets for message in python_messages(messages)})
            commit.commit(messages)

        self.assertEqual(
            list(range(8)),
            self._read_sorted(table, 'id').column('id').to_pylist(),
        )

    def test_postpone_batch_plans_write_rows_with_arrow_input(self):
        from pypaimon.table.row.generic_row import GenericRow

        table = self._create_postpone_table(
            'default.test_postpone_write_row_plan',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-row-num-per-bucket': 1,
                'postpone.target-size-per-bucket': '1 gb',
                'postpone.batch-write-fixed-bucket.max-parallelism': 8,
            },
        )

        with self._postpone_write(table) as (write, commit):
            for row_id in range(8):
                write.write_row(
                    GenericRow([row_id, 'rows', 'x'], table.fields)
                )
            write.write_row(GenericRow([8, 'mixed', 'x'], table.fields))
            write.write_arrow(pa.Table.from_pydict({
                'id': list(range(9, 16)),
                'dt': ['mixed'] * 7,
                'value': ['x'] * 7,
            }, schema=self.postpone_pa_schema))

            messages = write.prepare_commit()
            total_buckets = {
                tuple(message.partition): message.total_buckets
                for message in python_messages(messages)
            }
            self.assertEqual(8, total_buckets[('rows',)])
            self.assertEqual(8, total_buckets[('mixed',)])
            commit.commit(messages)

        self.assertEqual(16, self._read_sorted(table, 'id').num_rows)

    def test_postpone_target_row_num_uses_only_new_input(self):
        table = self._create_postpone_table(
            'default.test_postpone_existing_row_count',
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={
                'postpone.target-row-num-per-bucket': 2,
                'postpone.batch-write-fixed-bucket.max-parallelism': 8,
            },
        )
        # Old staged rows must not influence the current batch's bucket count.
        staged = self.pk_expected.set_column(
            self.pk_expected.schema.get_field_index('dt'), self.pk_expected.schema.field('dt'),
            pa.array(['p'] * self.pk_expected.num_rows))
        pending = self._commit_arrow(table, staged)
        self.assertEqual({-2}, {message.bucket for message in python_messages(pending)})
        for overwrite in (False, True):
            planner = table._write.create_postpone_bucket_planner(table, overwrite=overwrite)
            stats = planner.input_statistics(staged.slice(0, 1))
            plan = planner.plan(pa.RecordBatchReader.from_batches(stats.schema, [stats]))
            self.assertEqual({('p',): 1}, plan_counts(plan))

    def test_postpone_worker_bucket_plan_mismatch_fails_commit(self):
        table = self._create_postpone_table(
            'default.test_postpone_worker_plan_mismatch',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '100 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 3,
            },
        )
        small_builder = table.new_postpone_fixed_bucket_write_builder()
        large_builder = table.new_postpone_fixed_bucket_write_builder()
        small_write = small_builder.new_write()
        large_write = large_builder.new_write()
        commit = small_builder.new_commit()
        try:
            small_write.write_arrow(pa.Table.from_pydict({
                'id': [1], 'dt': ['p'], 'value': ['x'],
            }, schema=self.postpone_pa_schema))
            large_write.write_arrow(pa.Table.from_pydict({
                'id': [2], 'dt': ['p'], 'value': ['x' * 500],
            }, schema=self.postpone_pa_schema))
            small_messages = small_write.prepare_commit()
            large_messages = large_write.prepare_commit()
            self.assertEqual({1}, {m.total_buckets for m in python_messages(small_messages)})
            self.assertEqual({3}, {m.total_buckets for m in python_messages(large_messages)})
            with self.assertRaisesRegex(RuntimeError, 'Total buckets'):
                commit.commit(small_messages + large_messages)
        finally:
            small_write.close()
            large_write.close()
            commit.close()

    def test_postpone_overwrite_bucket_plan_mismatch_fails_commit(self):
        table = self._create_postpone_table(
            'default.test_postpone_overwrite_plan_mismatch',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '100 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 3,
            },
        )
        small_builder = table.new_postpone_fixed_bucket_write_builder()
        large_builder = table.new_postpone_fixed_bucket_write_builder()
        small_builder.overwrite({'dt': 'p'})
        large_builder.overwrite({'dt': 'p'})
        small_write = small_builder.new_write()
        large_write = large_builder.new_write()
        commit = small_builder.new_commit()
        try:
            small_write.write_arrow(pa.Table.from_pydict({
                'id': [1], 'dt': ['p'], 'value': ['x'],
            }, schema=self.postpone_pa_schema))
            large_write.write_arrow(pa.Table.from_pydict({
                'id': [2], 'dt': ['p'], 'value': ['x' * 500],
            }, schema=self.postpone_pa_schema))
            messages = (
                small_write.prepare_commit() + large_write.prepare_commit())
            self.assertEqual({1, 3}, {m.total_buckets for m in python_messages(messages)})
            paths = [
                file.external_path or file.file_path
                for message in messages
                for file in message_files(message)
            ]

            with self.assertRaisesRegex(RuntimeError, 'Total buckets'):
                commit.commit(messages)
            self.assertTrue(all(
                table.file_io.exists(path) for path in paths))
        finally:
            small_write.close()
            large_write.close()
            commit.close()

    def test_postpone_overwrite_allows_bucket_rescale(self):
        table = self._create_postpone_table(
            'default.test_postpone_overwrite_rescale',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 2,
            },
        )
        self._commit_arrow(table, pa.Table.from_pydict({
            'id': [1], 'dt': ['p'], 'value': ['old'],
        }, schema=self.postpone_pa_schema), fixed_bucket=True)

        builder = table._write.postpone_write_builder(table, bucket_plan(table, {('p',): 3}))
        builder.overwrite({'dt': 'p'})
        write = builder.new_write()
        commit = builder.new_commit()
        try:
            write.write_arrow(pa.Table.from_pydict({
                'id': [2], 'dt': ['p'], 'value': ['new'],
            }, schema=self.postpone_pa_schema))
            messages = write.prepare_commit()
            self.assertEqual({3}, {m.total_buckets for m in python_messages(messages)})
            commit.commit(messages)
        finally:
            write.close()
            commit.close()

        self.assertEqual(
            [2], self._read_sorted(table, 'id').column('id').to_pylist())

    @pytest.mark.usefixtures("python_catalog")
    def test_postpone_batch_fixed_bucket_reuses_existing_bucket_num(self):
        table = self._create_postpone_table(
            'default.test_postpone_reuse',
            pa_schema=self.pa_schema,
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 2,
            },
        )
        expected = pa.Table.from_pydict({
            'user_id': [1],
            'item_id': [1001],
            'behavior': ['a'],
            'dt': ['p1'],
        }, schema=self.pk_pa_schema)

        self._commit_arrow(table, expected, fixed_bucket=True)

        copied_table = table.copy({
            'postpone.batch-write-fixed-bucket.max-parallelism': 3,
        })
        planner = PythonPostponeBucketPlanner(copied_table)
        plan = planner.plan({('p2',): (1, 10)})
        copied_write = copied_table._write.postpone_write_builder(copied_table, plan).new_write()
        self.assertEqual(2, copied_write.row_key_extractor.num_buckets(('p1',)))
        self.assertEqual(3, copied_write.row_key_extractor.num_buckets(('p2',)))
        copied_write.close()

    def test_postpone_reuses_bucket_num_for_int_date_partition(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int32(), nullable=False),
            pa.field('part', pa.int32(), nullable=False),
            pa.field('day', pa.date32(), nullable=False),
            ('value', pa.string()),
        ])
        table = self._create_postpone_table(
            'default.test_postpone_typed_partition_reuse',
            pa_schema,
            partition_keys=['part', 'day'],
            primary_keys=['id', 'part', 'day'],
            options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 2,
            },
        )
        identifier = 'default.test_postpone_typed_partition_reuse'
        day = datetime.date(2026, 8, 1)

        self._commit_arrow(table, pa.Table.from_pydict({
            'id': [1],
            'part': [7],
            'day': [day],
            'value': ['first'],
        }, schema=pa_schema), fixed_bucket=True)

        # Reopen to load the existing bucket count from manifests.
        reopened = self.catalog.get_table(identifier).copy({
            'postpone.batch-write-fixed-bucket.max-parallelism': 3,
        })
        with self._postpone_write(reopened) as (second_write, second_commit):
            second_write.write_arrow(pa.Table.from_pydict({
                'id': [2, 3],
                'part': [7, 8],
                'day': [day, day],
                'value': ['existing', 'new'],
            }, schema=pa_schema))
            messages = second_write.prepare_commit()
            total_buckets = {
                tuple(message.partition): message.total_buckets
                for message in python_messages(messages)
            }
            self.assertEqual(2, total_buckets[(7, day)])
            self.assertEqual(3, total_buckets[(8, day)])
            second_commit.commit(messages)

        actual = self._read_sorted(reopened, 'id')
        self.assertEqual([1, 2, 3], actual.column('id').to_pylist())

    def test_postpone_legacy_partition_migrates_to_fixed_bucket(self):
        identifier = 'default.test_postpone_legacy_partition_migration'
        legacy = self._create_postpone_table(
            identifier,
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={'postpone.batch-write-fixed-bucket': False},
        )
        self._commit_arrow(legacy, pa.Table.from_pydict({
            'user_id': [1],
            'item_id': [1001],
            'behavior': ['legacy'],
            'dt': ['p1'],
        }, schema=self.pk_pa_schema))

        fixed = self.catalog.get_table(identifier).copy({
            'postpone.batch-write-fixed-bucket': True,
            'postpone.target-size-per-bucket': '1 b',
            'postpone.batch-write-fixed-bucket.max-parallelism': 2,
        })
        with self._postpone_write(fixed) as (fixed_write, fixed_commit):
            fixed_write.write_arrow(pa.Table.from_pydict({
                'user_id': [2],
                'item_id': [1002],
                'behavior': ['fixed'],
                'dt': ['p1'],
            }, schema=self.pk_pa_schema))
            messages = fixed_write.prepare_commit()
            # Legacy -2 files do not define a real bucket count.
            self.assertEqual({2}, {m.total_buckets for m in python_messages(messages)})
            fixed_commit.commit(messages)

        scanner = PythonTableScan(fixed)._file_scanner()
        manifests, _ = scanner.manifest_scanner()
        entries = scanner.manifest_file_manager.read_entries_parallel(
            manifests, drop_stats=False
        )
        partition_entries = [
            entry for entry in entries
            if tuple(entry.partition.values) == ('p1',)
        ]
        self.assertEqual({-2, 2}, {
            entry.total_buckets for entry in partition_entries
        })
        self.assertIn(-2, {entry.bucket for entry in partition_entries})
        self.assertTrue(any(entry.bucket >= 0 for entry in partition_entries))

        actual = self._read_sorted(fixed, 'user_id')
        self.assertEqual([2], actual.column('user_id').to_pylist())

    @pytest.mark.usefixtures("python_catalog")
    def test_postpone_overwrite_updates_catalog_bucket_count(self):
        table = self._create_postpone_table(
            'default.test_postpone_overwrite_bucket_statistics',
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
        )
        self._commit_arrow(table, pa.Table.from_pydict({
            'user_id': [1],
            'item_id': [1001],
            'behavior': ['legacy'],
            'dt': ['p1'],
        }, schema=self.pk_pa_schema))

        fixed = table.copy({
            'postpone.target-size-per-bucket': '1 b',
            'postpone.batch-write-fixed-bucket.max-parallelism': 2,
        })
        captured_statistics = []
        with self._postpone_write(
                fixed, overwrite={'dt': 'p1'}) as (write, commit):
            write.write_arrow(pa.Table.from_pydict({
                'user_id': [2],
                'item_id': [1002],
                'behavior': ['fixed'],
                'dt': ['p1'],
            }, schema=self.pk_pa_schema))
            messages = write.prepare_commit()
            real_commit = python_commit(commit).snapshot_commit.commit

            def capture_statistics(base_snapshot_uuid, snapshot, statistics):
                captured_statistics.extend(statistics)
                return real_commit(base_snapshot_uuid, snapshot, statistics)

            python_commit(commit).snapshot_commit.commit = capture_statistics
            commit.commit(messages)

        self.assertEqual(2, captured_statistics[0].total_buckets)
        self.assertEqual(
            [2], self._read_sorted(fixed, 'user_id').column('user_id').to_pylist()
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_postpone_concurrent_new_partition_bucket_num_conflict(self):
        table_two_buckets = self._create_postpone_table(
            'default.test_postpone_concurrent_bucket_num',
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={
                'postpone.target-size-per-bucket': '1 b',
                'postpone.batch-write-fixed-bucket.max-parallelism': 2,
            },
        )
        table_three_buckets = table_two_buckets.copy({
            'postpone.batch-write-fixed-bucket.max-parallelism': 3,
        })

        builder_two = (
            table_two_buckets.new_postpone_fixed_bucket_write_builder())
        builder_three = (
            table_three_buckets.new_postpone_fixed_bucket_write_builder())
        write_two = builder_two.new_write()
        write_three = builder_three.new_write()
        commit_two = builder_two.new_commit()
        commit_three = builder_three.new_commit()
        try:
            write_two.write_arrow(pa.Table.from_pydict({
                'user_id': [1],
                'item_id': [1001],
                'behavior': ['a'],
                'dt': ['new-partition'],
            }, schema=self.pk_pa_schema))
            write_three.write_arrow(pa.Table.from_pydict({
                'user_id': [2],
                'item_id': [1002],
                'behavior': ['b'],
                'dt': ['new-partition'],
            }, schema=self.pk_pa_schema))

            messages_two = write_two.prepare_commit()
            messages_three = write_three.prepare_commit()
            self.assertEqual({2}, {m.total_buckets for m in python_messages(messages_two)})
            self.assertEqual({3}, {m.total_buckets for m in python_messages(messages_three)})

            losing_paths = [
                file.external_path or file.file_path
                for message in messages_three
                for file in message_files(message)
            ]
            self.assertTrue(all(
                table_three_buckets.file_io.exists(path)
                for path in losing_paths
            ))
            concurrent_commit = {'done': False}

            def fail_cas_after_concurrent_commit(*_):
                if not concurrent_commit['done']:
                    concurrent_commit['done'] = True
                    commit_two.commit(messages_two)
                    return False
                raise AssertionError('Bucket conflict should precede another CAS')

            python_commit(commit_three).snapshot_commit.commit = (
                fail_cas_after_concurrent_commit)
            with self.assertRaisesRegex(RuntimeError, "Total buckets"):
                commit_three.commit(messages_three)
            self.assertTrue(concurrent_commit['done'])
            self.assertTrue(all(
                table_three_buckets.file_io.exists(path)
                for path in losing_paths
            ))
        finally:
            write_two.close()
            write_three.close()
            commit_two.close()
            commit_three.close()

    @pytest.mark.usefixtures("python_catalog")
    def test_uncertain_commit_with_unavailable_snapshot_fails_closed(self):
        table = self._create_postpone_table(
            'default.test_uncertain_commit_with_unavailable_snapshot',
            pa_schema=self.postpone_pa_schema,
            partition_keys=['dt'],
            primary_keys=['id', 'dt'],
        )
        builder = table.new_postpone_fixed_bucket_write_builder()
        write = builder.new_write()
        commit = builder.new_commit()
        try:
            write.write_arrow(pa.Table.from_pydict({
                'id': [1], 'dt': ['p'], 'value': ['v'],
            }, schema=self.postpone_pa_schema))
            messages = write.prepare_commit()
            data_paths = [
                file.external_path or file.file_path
                for message in messages
                for file in message_files(message)
            ]
            uncertain_error = TimeoutError('lost commit response')
            file_store_commit = python_commit(commit)
            file_store_commit.commit_max_retries = 1
            snapshot_commit = file_store_commit.snapshot_commit
            real_commit = snapshot_commit.commit
            attempts = 0

            def uncertain_then_cas_failure(base_uuid, snapshot, statistics):
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    self.assertTrue(real_commit(base_uuid, snapshot, statistics))
                    self._commit_arrow(
                        table,
                        pa.Table.from_pydict({
                            'id': [2], 'dt': ['p'], 'value': ['v2'],
                        }, schema=self.postpone_pa_schema),
                        fixed_bucket=True,
                    )
                    raise uncertain_error
                return False

            real_get_snapshot = file_store_commit.snapshot_manager.get_snapshot_by_id

            def hide_first_snapshot(snapshot_id):
                return None if snapshot_id == 1 else real_get_snapshot(snapshot_id)

            with patch.object(
                snapshot_commit,
                'commit',
                side_effect=uncertain_then_cas_failure,
            ), patch.object(
                file_store_commit.snapshot_manager,
                'get_snapshot_by_id',
                side_effect=hide_first_snapshot,
            ), patch.object(
                file_store_commit.conflict_detection,
                'check_conflicts',
                return_value=None,
            ) as check_conflicts, patch.object(
                file_store_commit,
                '_commit_retry_wait',
            ):
                with self.assertRaisesRegex(
                        RuntimeError, 'snapshot 1 cannot be found'):
                    commit.commit(messages)

            self.assertEqual(1, attempts)
            check_conflicts.assert_called_once()
            self.assertTrue(all(table.file_io.exists(path) for path in data_paths))
            self.assertEqual(
                [1, 2], self._read_sorted(
                    table, 'id').column('id').to_pylist()
            )
        finally:
            write.close()
            commit.close()

    def test_data_file_prefix_postpone(self):
        """Test that generated data file names follow the expected prefix format."""
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['user_id'], primary_keys=['user_id', 'dt'],
                                            options={'bucket': -2, 'postpone.batch-write-fixed-bucket': False})
        self.catalog.create_table('default.test_file_prefix_postpone', schema, False)
        table = self.catalog.get_table('default.test_file_prefix_postpone')

        # Write some data to generate files
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()

        data = {
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data, schema=self.pk_pa_schema)
        table_write.write_arrow(pa_table)

        commit_messages = table_write.prepare_commit()
        table_commit.commit(commit_messages)
        table_write.close()
        table_commit.close()

        # Find generated data files
        table_path = os.path.join(self.warehouse, 'default.db', 'test_file_prefix_postpone')
        data_files = []
        for root, dirs, files in os.walk(table_path):
            for file in files:
                if file.endswith('.parquet') or file.endswith('.avro') or file.endswith('.orc'):
                    data_files.append(file)

        # Verify at least one data file was created
        self.assertGreater(len(data_files), 0, "No data files were generated")

        # Verify file name format: {table_prefix}-u-{commit_user}-s-{random_number}-w--{uuid}-0.{format}
        # Expected pattern: data--u-{user}-s-{random}-w--{uuid}-0.{format}
        # Native postpone writes use Parquet; the Python writer may select Avro.
        expected_pattern = r'^data--u-.+-s-\d+-w-.+-0\.(avro|parquet)$'

        for file_name in data_files:
            self.assertRegex(file_name, expected_pattern,
                             f"File name '{file_name}' does not match expected prefix format")

            # Additional checks for specific components
            parts = file_name.split('-')
            self.assertEqual('data', parts[0], f"File prefix should start with 'data', got '{parts[0]}'")
            self.assertEqual('u', parts[2], f"Second part should be 'u', got '{parts[2]}'")
            self.assertEqual('s', parts[8], f"Fourth part should be 's', got '{parts[8]}'")
            self.assertEqual('w', parts[10], f"Sixth part should be 'w', got '{parts[10]}'")

    def test_data_file_prefix_default(self):
        """Test that generated data file names follow the expected prefix format."""
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['user_id'])
        self.catalog.create_table('default.test_file_prefix_default', schema, False)
        table = self.catalog.get_table('default.test_file_prefix_default')

        # Write some data to generate files
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()

        data = {
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data, schema=self.pa_schema)
        table_write.write_arrow(pa_table)

        commit_messages = table_write.prepare_commit()
        table_commit.commit(commit_messages)
        table_write.close()
        table_commit.close()

        # Find generated data files
        table_path = os.path.join(self.warehouse, 'default.db', 'test_file_prefix_default')
        data_files = []
        for root, dirs, files in os.walk(table_path):
            for file in files:
                if file.endswith('.parquet') or file.endswith('.avro') or file.endswith('.orc'):
                    data_files.append(file)

        # Verify at least one data file was created
        self.assertGreater(len(data_files), 0, "No data files were generated")

        expected_pattern = r'^data-.+-0\.parquet$'

        for file_name in data_files:
            self.assertRegex(file_name, expected_pattern,
                             f"File name '{file_name}' does not match expected prefix format")

            # Additional checks for specific components
            parts = file_name.split('-')
            self.assertEqual('data', parts[0], f"File prefix should start with 'data', got '{parts[0]}'")

    def test_data_file_prefix(self):
        """Test that generated data file names follow the expected prefix format."""
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['user_id'],
                                            options={'data-file.prefix': 'test_prefix'})
        self.catalog.create_table('default.test_file_prefix', schema, False)
        table = self.catalog.get_table('default.test_file_prefix')

        # Write some data to generate files
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()

        data = {
            'user_id': [1, 2],
            'item_id': [1001, 1002],
            'behavior': ['a', 'b'],
            'dt': ['p1', 'p1'],
        }
        pa_table = pa.Table.from_pydict(data, schema=self.pa_schema)
        table_write.write_arrow(pa_table)

        commit_messages = table_write.prepare_commit()
        table_commit.commit(commit_messages)
        table_write.close()
        table_commit.close()

        # Find generated data files
        table_path = os.path.join(self.warehouse, 'default.db', 'test_file_prefix')
        data_files = []
        for root, dirs, files in os.walk(table_path):
            for file in files:
                if file.endswith('.parquet') or file.endswith('.avro') or file.endswith('.orc'):
                    data_files.append(file)

        # Verify at least one data file was created
        self.assertGreater(len(data_files), 0, "No data files were generated")

        expected_pattern = r'^test_prefix.+-0\.parquet$'

        for file_name in data_files:
            self.assertRegex(file_name, expected_pattern,
                             f"File name '{file_name}' does not match expected prefix format")

    def test_dynamic_bucket_write(self):
        schema = Schema.from_pyarrow_schema(
            self.pa_schema,
            partition_keys=['dt'],
            primary_keys=['user_id', 'dt'],
            options={'bucket': '-1'}
        )
        self.catalog.create_table(
            'default.test_dynamic_bucket', schema, False)
        table = self.catalog.get_table(
            'default.test_dynamic_bucket')
        expected = pa.Table.from_pydict({
            'user_id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            'item_id': [1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010],
            'behavior': ['a', 'b', 'c', None, 'e', 'f', 'g', 'h', 'i', 'j'],
            'dt': ['p1', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p2', 'p2', 'p1']
        }, schema=self.pk_pa_schema)
        write_builder = table.new_batch_write_builder()

        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(expected)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits)
        sort_keys = [('user_id', 'ascending'), ('dt', 'ascending')]
        self.assertEqual(
            self.pk_expected.cast(read_arrow_schema(table.fields)).sort_by(sort_keys),
            actual.sort_by(sort_keys),
        )

    def test_column_subset_write_rejects_int64_for_int32(self):
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.catalog.create_table(
            'default.test_column_subset_reject_int64', schema, False)
        table = self.catalog.get_table(
            'default.test_column_subset_reject_int64')

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write().with_write_type(['id'])
        with self.assertRaises(ValueError) as e:
            table_write.write_arrow(pa.Table.from_pydict(
                {'id': [1]}))
        self.assertTrue(str(e.exception).startswith(
            "Input schema isn't consistent with table schema and write cols."))

    def test_write_pandas_respects_write_cols(self):
        import pandas as pd

        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
            ('score', pa.int64()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.catalog.create_table(
            'default.test_write_pandas_write_cols', schema, False)
        table = self.catalog.get_table(
            'default.test_write_pandas_write_cols')

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write().with_write_type(['id', 'name'])
        table_commit = write_builder.new_commit()
        # DataFrame only carries the written subset; missing ``score`` is
        # padded with null on read.
        table_write.write_pandas(pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
        }))
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        expected = pa.Table.from_pydict({
            'id': [1, 2],
            'name': ['a', 'b'],
            'score': [None, None],
        }, schema=pa_schema)
        actual = self._read_sorted(table, 'id')
        self.assertEqual(expected, actual)

    def test_write_pandas_full_columns_unchanged(self):
        import pandas as pd

        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.catalog.create_table(
            'default.test_write_pandas_full', schema, False)
        table = self.catalog.get_table('default.test_write_pandas_full')

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_pandas(pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
        }))
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        expected = pa.Table.from_pydict({
            'id': [1, 2],
            'name': ['a', 'b'],
        }, schema=pa_schema)
        actual = self._read_sorted(table, 'id')
        self.assertEqual(expected, actual)

    @pytest.mark.usefixtures("python_catalog")
    def test_validate_schema_allows_binary_family_for_write_cols(self):
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('payload', pa.binary()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.catalog.create_table(
            'default.test_validate_binary_family', schema, False)
        table = self.catalog.get_table('default.test_validate_binary_family')

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_write._validate_pyarrow_schema(pa.schema([
            ('id', pa.int32()),
            ('payload', pa.binary(4)),
        ]))

        table_write.with_write_type(['payload'])
        table_write._validate_pyarrow_schema(pa.schema([
            ('payload', pa.binary(4)),
        ]))

    @parameterized.expand([('parquet',), ('orc',), ('avro',)])
    def test_write_time_type(self, file_format):
        time_schema = pa.schema([
            ('id', pa.int32()),
            ('t', pa.time32('ms'))
        ])
        expected = pa.Table.from_pydict({
            'id': [1, 2, 3],
            't': [datetime.time(0, 0, 1), datetime.time(0, 0, 2), datetime.time(0, 0, 3)]
        }, schema=time_schema)

        table_name = 'default.test_write_time_' + file_format
        schema = Schema.from_pyarrow_schema(time_schema, options={'file.format': file_format})
        self.catalog.create_table(table_name, schema, False)
        table = self.catalog.get_table(table_name)

        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(expected)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        read_builder = table.new_read_builder()
        table_read = read_builder.new_read()
        splits = read_builder.new_scan().plan().splits()
        actual = table_read.to_arrow(splits)
        self.assertEqual(expected, actual)

    def test_rolling(self):
        pa_schema = pa.schema([('name', pa.string())])
        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=[])
        self.catalog.create_table('default.test_rolling_recursion', schema, True)
        from pypaimon.tests.table_utils import python_table
        table = python_table(self.catalog.get_table('default.test_rolling_recursion'))

        row_value = 'x' * 100
        sample = pa.Table.from_batches([
            pa.RecordBatch.from_pydict({'name': pa.array([row_value], type=pa.string())})
        ])
        # Set target just above single chunk nbytes so best_split=1 every time
        target = sample.nbytes + 1

        options = CoreOptions(table.options.copy())
        options.set(py_options.TARGET_FILE_SIZE, str(target))
        writer = AppendOnlyDataWriter(
            table=table, partition=(), bucket=0,
            max_seq_number=0, options=options,
        )

        num_rows = 1500
        big_batch = pa.RecordBatch.from_pydict(
            {'name': pa.array([row_value] * num_rows, type=pa.string())}
        )
        writer.write(big_batch)

        pending_rows = writer.pending_row_count
        committed_rows = sum(f.row_count for f in writer.committed_files)
        self.assertEqual(committed_rows + pending_rows, num_rows)
        self.assertGreater(len(writer.committed_files), 0)
        if pending_rows > 0:
            self.assertLessEqual(writer._buffer.materialize().nbytes, target)
