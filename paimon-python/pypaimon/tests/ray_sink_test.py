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

import datetime
import os
import tempfile
import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

import numpy as np
import pyarrow as pa
import pytest
from ray.data._internal.execution.interfaces import TaskContext
from ray.data.datasource import datasink as ray_datasink
from ray.data.extensions import ArrowTensorArray

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.data_types import AtomicType, DataField, MultisetType
from pypaimon.tests.commit_utils import message_files, python_messages
from pypaimon.write.ray_datasink import PaimonDatasink
from pypaimon.ray.write import _consume_write_results
from pypaimon.ray.write_schema import _cast_to_table_schema
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.table_write import TableWrite


def _write_result(write_returns):
    if not hasattr(ray_datasink, 'WriteResult'):
        return write_returns
    return ray_datasink.WriteResult(num_rows=0, size_bytes=0, write_returns=write_returns)


@pytest.mark.execution_defaults
def test_native_multiset_write_through_ray_sink(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema([
        DataField(0, 'bag', MultisetType(False, AtomicType('STRING', False))),
    ]), False)
    table = catalog.get_table('default.t')
    builder = table.new_read_builder()
    block = pa.table({'bag': [[('apple', 2)]]}, schema=builder.arrow_schema())
    sink = PaimonDatasink(table)
    sink.on_write_start()
    sink.on_write_complete([sink.write([block], Mock(spec=TaskContext))])
    assert builder.new_read().to_arrow(builder.new_scan().plan()).to_pylist() == block.to_pylist()


class RaySinkTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.warehouse_path = os.path.join(self.temp_dir, "warehouse")
        os.makedirs(self.warehouse_path, exist_ok=True)

        catalog_options = {
            "warehouse": self.warehouse_path
        }
        self.catalog = CatalogFactory.create(catalog_options)
        self.catalog.create_database("test_db", ignore_if_exists=True)

        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('name', pa.string()),
            ('value', pa.float64())
        ])

        schema = Schema.from_pyarrow_schema(
            pa_schema=pa_schema,
            partition_keys=None,
            primary_keys=['id'],
            options={'bucket': '2'},  # Use fixed bucket mode for testing
            comment='test table'
        )

        self.table_identifier = "test_db.test_table"
        self.catalog.create_table(self.table_identifier, schema, ignore_if_exists=False)
        self.table = self.catalog.get_table(self.table_identifier)
        self.pk_pa_schema = pa_schema

    def tearDown(self):
        import shutil
        if os.path.exists(self.temp_dir):
            shutil.rmtree(self.temp_dir)

    @staticmethod
    def _data_files_under(table):
        table_path = table.file_io.to_filesystem_path(table.table_path)
        data_files = []
        for root, _, files in os.walk(table_path):
            for file_name in files:
                if file_name.endswith(('.parquet', '.blob')) or '.vector.' in file_name:
                    data_files.append(os.path.join(root, file_name))
        return data_files

    def test_binary_restoration_uses_table_contract_and_preserves_strings(self):
        batch = pa.table({
            'blob': pa.array([b'x', None], type=pa.binary()),
            'bytes': pa.array([b'y', b'z'], type=pa.large_binary()),
            'text': pa.array(['中文', ''], type=pa.large_string()),
        }).replace_schema_metadata({b'source': b'ray'})
        target = pa.schema([('blob', pa.large_binary()), ('bytes', pa.binary()), ('text', pa.string())])
        result = _cast_to_table_schema(batch, target)
        self.assertEqual(result.to_pydict(), batch.to_pydict())
        self.assertEqual(result.schema.field('blob').type, pa.large_binary())
        self.assertEqual(result.schema.field('bytes').type, pa.binary())
        self.assertEqual(result.schema.field('text').type, pa.large_string())
        self.assertEqual(result.schema.metadata, batch.schema.metadata)

    def _write_blocks(self, name, fields, *blocks):
        """Write blocks through the sink and return the sorted rows."""
        identifier = 'test_db.' + name
        self.catalog.create_table(
            identifier, Schema.from_pyarrow_schema(pa.schema(fields)), ignore_if_exists=False)
        table = self.catalog.get_table(identifier)
        sink = PaimonDatasink(table)
        sink.on_write_start()
        sink.on_write_complete([sink.write(blocks, Mock(spec=TaskContext))])
        builder = table.new_read_builder()
        rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
        return rows.sort_by('id').to_pylist()

    def test_write_restores_types_inferred_by_ray(self):
        date, time = datetime.date(2024, 1, 5), datetime.time(1, 2, 3, 4000)
        midnight, instant = datetime.datetime(2024, 1, 5), datetime.datetime(2024, 1, 5, 1, 2, 3)
        utc = instant.replace(tzinfo=datetime.timezone.utc)
        struct = pa.struct([('a', pa.int64()), ('b', pa.float64())])
        cases = [
            # table type, block column, expected values
            (pa.int32(), pa.array([1, None]), [1, None]),
            (pa.int32(), pa.array([1.0, None]), [1, None]),
            (pa.float64(), pa.array([1, None]), [1.0, None]),
            (pa.float32(), pa.array([0.5, float('inf')]), [0.5, float('inf')]),
            (pa.string(), pa.nulls(2), [None, None]),
            (pa.date32(), pa.nulls(2), [None, None]),
            (pa.list_(pa.float32()), pa.nulls(2), [None, None]),
            (pa.decimal128(10, 2), pa.array([Decimal('1.5'), None]), [Decimal('1.50'), None]),
            (pa.time32('ms'), pa.array([time, None]), [time, None]),
            (pa.date32(), pa.array([midnight, None], pa.timestamp('s')), [date, None]),
            (pa.timestamp('ms'), pa.array([instant, None]), [instant, None]),
            (pa.timestamp('us', 'UTC'), pa.array([utc, None], pa.timestamp('ns', 'Asia/Tokyo')), [utc, None]),
            (pa.list_(pa.float32()), pa.array([[0.5, None], None]), [[0.5, None], None]),
            (pa.list_(pa.float32(), 2), pa.array([[0.5, 1.0], [2.0, 3.0]]), [[0.5, 1.0], [2.0, 3.0]]),
            (pa.struct([('a', pa.int32()), ('b', pa.float32())]),
             pa.array([{'a': 1, 'b': 0.5}, None], struct), [{'a': 1, 'b': 0.5}, None]),
        ]
        for i, (data_type, column, expected) in enumerate(cases):
            with self.subTest(source=str(column.type), target=str(data_type)):
                rows = self._write_blocks(
                    'inferred_%d' % i, [('id', pa.int32()), ('v', data_type)],
                    pa.table({'id': pa.array([0, 1]), 'v': column}))
                self.assertEqual(rows, [{'id': 0, 'v': expected[0]}, {'id': 1, 'v': expected[1]}])

    def test_write_float_narrowing_accepts_nan(self):
        rows = self._write_blocks('nan', [('id', pa.int64()), ('v', pa.float32())],
                                  pa.table({'id': [0], 'v': pa.array([float('nan')])}))
        self.assertTrue(np.isnan(rows[0]['v']))

    def test_write_restores_tensor_columns(self):
        fixed = ArrowTensorArray.from_numpy(np.array([[0.5, 1.0], [2.0, 3.0]], dtype='float32'))
        doubles = ArrowTensorArray.from_numpy(np.array([[0.5, 1.0], [2.0, 3.0]]))
        ragged = np.empty(2, dtype=object)
        ragged[:] = [np.array([0.5], dtype='float32'), np.array([1.0, 2.0], dtype='float32')]
        ragged = ArrowTensorArray.from_numpy(ragged)
        with_null = pa.ExtensionArray.from_storage(
            fixed.type, pa.array([[0.5, 1.0], None], type=fixed.type.storage_type))
        array, vector = pa.list_(pa.float32()), pa.list_(pa.float32(), 2)
        for i, (data_type, column, expected) in enumerate([
                (array, fixed, [[0.5, 1.0], [2.0, 3.0]]),
                (vector, fixed, [[0.5, 1.0], [2.0, 3.0]]),
                (vector, doubles, [[0.5, 1.0], [2.0, 3.0]]),
                (array, ragged, [[0.5], [1.0, 2.0]]),
                (array, with_null, [[0.5, 1.0], None])]):
            block = pa.table({'id': [0, 1], 'v': column})
            for name, part in (('all', block), ('sliced', block.slice(1))):
                with self.subTest(source=str(column.type), target=str(data_type), part=name):
                    rows = self._write_blocks(
                        'tensor_%d_%s' % (i, name), [('id', pa.int64()), ('v', data_type)], part)
                    self.assertEqual([row['v'] for row in rows], expected[-part.num_rows:])

    def test_write_rejects_inexact_or_unrelated_types(self):
        matrix = ArrowTensorArray.from_numpy(np.ones((1, 2, 2), dtype='float32'))
        cube = ArrowTensorArray.from_numpy(np.ones((1, 3), dtype='float32'))
        noon = datetime.datetime(2024, 1, 5, 12)
        cases = [
            (pa.int32(), pa.array([2 ** 31])),
            (pa.int32(), pa.array([1.5])),
            (pa.int64(), pa.array([2.0 ** 63])),
            (pa.float64(), pa.array([2 ** 53 + 1])),
            (pa.float32(), pa.array([0.1])),
            (pa.float32(), pa.array([1e300])),
            (pa.list_(pa.float32()), pa.array([[0.5, 0.1]])),
            (pa.list_(pa.int32()), pa.array([[2 ** 31]])),
            (pa.list_(pa.float32(), 2), pa.array([[0.5]])),
            (pa.list_(pa.float32(), 2), cube),
            (pa.list_(pa.float32()), matrix),
            (pa.struct([('a', pa.float32())]), pa.array([{'a': 0.1}])),
            (pa.struct([('a', pa.int32()), ('b', pa.int32())]), pa.array([{'a': 1}])),
            (pa.decimal128(10, 2), pa.array([Decimal('1.234')])),
            (pa.decimal128(4, 2), pa.array([Decimal('123.45')])),
            (pa.decimal128(10, 2), pa.array([1.5])),
            (pa.date32(), pa.array([noon])),
            (pa.timestamp('ms'), pa.array([noon.replace(microsecond=1)])),
            (pa.timestamp('us', 'UTC'), pa.array([noon])),
            (pa.timestamp('us'), pa.array([noon], pa.timestamp('us', 'UTC'))),
            (pa.int32(), pa.array(['1'])),
            (pa.string(), pa.array([1])),
            (pa.int32(), pa.array([True])),
        ]
        for i, (data_type, column) in enumerate(cases):
            name = 'rejected_%d' % i
            with self.subTest(source=str(column.type), target=str(data_type)):
                with self.assertRaisesRegex(ValueError, "Input schema isn't consistent"):
                    self._write_blocks(name, [('id', pa.int64()), ('v', data_type)],
                                       pa.table({'id': [0], 'v': column}))
                self.assertEqual(self._data_files_under(self.catalog.get_table('test_db.' + name)), [])

    def test_write_conversion_keeps_column_checks(self):
        fields = [('id', pa.int32()), ('v', pa.float32())]
        ids, values = pa.array([1]), pa.array([0.5])
        for name, block in {
                'missing': pa.table({'id': ids}),
                'extra': pa.table({'id': ids, 'v': values, 'other': values}),
                'reordered': pa.table({'v': values, 'id': ids}),
                'duplicate': pa.Table.from_arrays([ids, values, values], names=['id', 'v', 'v'])}.items():
            # The native backend reports some column mismatches in its own words
            with self.subTest(name), self.assertRaisesRegex(
                    ValueError, "Input schema isn't consistent|invalid for write batch"):
                self._write_blocks('columns_' + name, fields, block)

        with self.assertRaisesRegex(ValueError, 'contains NULL|[Nn]on-nullable'):
            self._write_blocks('nested_null', [('id', pa.int32()), (
                'v', pa.struct([pa.field('a', pa.int32(), nullable=False)]))],
                pa.table({'id': ids, 'v': pa.array([{'a': None}], pa.struct([('a', pa.int64())]))}))

        block = pa.table({'id': ids, 'v': values})
        rows = self._write_blocks('empty_blocks', fields, pa.table({}), block.slice(0, 0), block)
        self.assertEqual(rows, [{'id': 1, 'v': 0.5}])

        writer = self.catalog.get_table('test_db.empty_blocks').new_batch_write_builder().new_write()
        with self.assertRaisesRegex(ValueError, "Input schema isn't consistent"):
            writer.write_arrow(block)
        writer.close()

    def test_conversion_leaves_accepted_columns_untouched(self):
        target = pa.schema([('id', pa.int32()), ('text', pa.string()), ('emb', pa.list_(pa.float32())),
                            ('tags', pa.map_(pa.string(), pa.int32()))])
        block = pa.table({
            'id': pa.array([1], pa.int32()), 'text': pa.array(['a'], pa.large_string()),
            'emb': pa.array([[0.1]], pa.list_(pa.float32())),
            'tags': pa.array([[('a', 1)]], pa.map_(pa.string(), pa.int32()))})
        self.assertIs(_cast_to_table_schema(block, target), block)

        converted = _cast_to_table_schema(block.set_column(0, 'id', pa.array([1])), target)
        self.assertEqual(converted.schema, block.schema)
        self.assertIs(_cast_to_table_schema(converted, target), converted)

    def test_init_and_serialization(self):
        """Test initialization, serialization, and table name."""
        datasink = PaimonDatasink(self.table, overwrite=False)
        self.assertEqual(datasink.table, self.table)
        self.assertFalse(datasink.overwrite)
        self.assertIsNone(datasink.static_partition)
        self.assertIsNone(datasink._writer_builder)
        self.assertEqual(datasink._table_name, "test_db.test_table")

        datasink_overwrite = PaimonDatasink(self.table, overwrite=True)
        self.assertTrue(datasink_overwrite.overwrite)

        datasink_partition_overwrite = PaimonDatasink(
            self.table, static_partition={'dt': '2024-01-01'})
        self.assertFalse(datasink_partition_overwrite.overwrite)
        self.assertEqual(
            datasink_partition_overwrite.static_partition,
            {'dt': '2024-01-01'},
        )

        # Test serialization
        datasink._writer_builder = Mock()
        state = datasink.__getstate__()
        self.assertIn('table', state)
        self.assertIn('overwrite', state)
        self.assertIn('static_partition', state)
        self.assertIn('_writer_builder', state)

        new_datasink = PaimonDatasink.__new__(PaimonDatasink)
        new_datasink.__setstate__(state)
        self.assertEqual(new_datasink.table, self.table)
        self.assertFalse(new_datasink.overwrite)
        self.assertIsNone(new_datasink.static_partition)

    def test_table_and_writer_builder_serializable(self):
        import pickle
        try:
            pickled_table = pickle.dumps(self.table)
            unpickled_table = pickle.loads(pickled_table)
            self.assertIsNotNone(unpickled_table)
            builder = unpickled_table.new_batch_write_builder()
            self.assertIsNotNone(builder)
        except Exception as e:
            self.fail(f"Table object is not serializable: {e}")
        
        writer_builder = self.table.new_batch_write_builder()
        try:
            pickled_builder = pickle.dumps(writer_builder)
            unpickled_builder = pickle.loads(pickled_builder)
            self.assertIsNotNone(unpickled_builder)
            table_write = unpickled_builder.new_write()
            self.assertIsNotNone(table_write)
            table_write.close()
        except Exception as e:
            self.fail(f"WriterBuilder is not serializable: {e}")
        
        overwrite_builder = self.table.new_batch_write_builder().overwrite()
        try:
            pickled_overwrite = pickle.dumps(overwrite_builder)
            unpickled_overwrite = pickle.loads(pickled_overwrite)
            self.assertIsNotNone(unpickled_overwrite)
            # static_partition is a dict, empty dict {} means overwrite all partitions
            self.assertIsNotNone(unpickled_overwrite.static_partition)
            self.assertIsInstance(unpickled_overwrite.static_partition, dict)
        except Exception as e:
            self.fail(f"Overwrite WriterBuilder is not serializable: {e}")

    def test_write_builder_new_write_carries_static_partition(self):
        schema = Schema.from_pyarrow_schema(
            pa.schema([('id', pa.int64()), ('dt', pa.string())]), partition_keys=['dt'])
        self.catalog.create_table('test_db.partitioned', schema, False)
        table = self.catalog.get_table('test_db.partitioned')
        batch_write = (
            table
            .new_batch_write_builder()
            .overwrite({'dt': '2024-01-01'})
            .new_write()
        )
        try:
            self.assertEqual(batch_write.static_partition, {'dt': '2024-01-01'})
        finally:
            batch_write.close()

        stream_builder = table.new_stream_write_builder()
        self.assertFalse(hasattr(stream_builder, 'overwrite'))
        stream_write = stream_builder.new_write()
        try:
            self.assertIsNone(stream_write.static_partition)
        finally:
            stream_write.close()

    def test_on_write_start(self):
        """Test on_write_start with normal and overwrite modes."""
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        self.assertIsNotNone(datasink._writer_builder)
        self.assertFalse(datasink._writer_builder.static_partition)

        datasink_overwrite = PaimonDatasink(self.table, overwrite=True)
        datasink_overwrite.on_write_start()
        self.assertIsNotNone(datasink_overwrite._writer_builder.static_partition)

        datasink_partition_overwrite = PaimonDatasink(
            self.table, static_partition={'dt': '2024-01-01'})
        datasink_partition_overwrite.on_write_start()
        self.assertEqual(
            datasink_partition_overwrite._writer_builder.static_partition,
            {'dt': '2024-01-01'},
        )

    def test_write(self):
        """Test write method: empty blocks, multiple blocks, error handling, and resource cleanup."""
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        ctx = Mock(spec=TaskContext)

        # Test empty block
        empty_table = pa.table({
            'id': pa.array([], type=pa.int64()),
            'name': pa.array([], type=pa.string()),
            'value': pa.array([], type=pa.float64())
        }, schema=self.pk_pa_schema)
        result = datasink.write([empty_table], ctx)
        self.assertEqual(result, [])

        # Test single and multiple blocks
        single_block = pa.table({
            'id': [1, 2, 3],
            'name': ['Alice', 'Bob', 'Charlie'],
            'value': [1.1, 2.2, 3.3]
        }, schema=self.pk_pa_schema)
        result = datasink.write([single_block], ctx)
        self.assertIsInstance(result, list)
        if result:
            self.assertEqual(sum(f.row_count for msg in result for f in msg.written_files()), 3)

        block1 = pa.table({
            'id': [4, 5],
            'name': ['David', 'Eve'],
            'value': [4.4, 5.5]
        }, schema=self.pk_pa_schema)
        block2 = pa.table({
            'id': [6, 7],
            'name': ['Frank', 'Grace'],
            'value': [6.6, 7.7]
        }, schema=self.pk_pa_schema)
        result = datasink.write([block1, block2], ctx)
        self.assertIsInstance(result, list)
        if result:
            self.assertEqual(sum(f.row_count for msg in result for f in msg.written_files()), 4)

        # Workers share the driver's commit user and create their own writers.
        builder = datasink._writer_builder
        with patch.object(self.table, 'new_batch_write_builder', side_effect=AssertionError('new commit user')), \
                patch.object(builder, 'new_write', wraps=builder.new_write) as new_write:
            datasink.write([single_block], ctx)
            new_write.assert_called_once_with()

        partition_datasink = PaimonDatasink(
            self.table, static_partition={'dt': '2024-01-01'})
        with patch.object(self.table, 'new_batch_write_builder') as mock_builder:
            mock_write_builder = Mock()
            mock_write_builder.overwrite.return_value = mock_write_builder
            mock_write = Mock()
            mock_write.prepare_commit.return_value = []
            mock_write_builder.new_write.return_value = mock_write
            mock_builder.return_value = mock_write_builder

            data_table = pa.table({
                'id': [1],
                'name': ['Alice'],
                'value': [1.1]
            })
            partition_datasink.write([data_table], ctx)
            mock_write_builder.overwrite.assert_called_once_with(
                {'dt': '2024-01-01'})

        invalid_table = pa.table({
            'wrong_column': [1, 2, 3]
        })
        with self.assertRaises(Exception):
            datasink.write([invalid_table], ctx)

        with patch.object(builder, 'new_write') as new_write:
            writer = new_write.return_value
            writer.write_arrow.side_effect = RuntimeError("Write error")
            with self.assertRaisesRegex(RuntimeError, "Write error"):
                datasink.write([single_block], ctx)
            writer.abort.assert_called_once()
            writer.close.assert_not_called()

        with patch.object(builder, 'new_write') as new_write:
            writer = new_write.return_value
            writer.prepare_commit.return_value = [Mock(spec=CommitMessage)]
            writer.close.side_effect = RuntimeError("Close error")
            with self.assertRaisesRegex(RuntimeError, "Close error"):
                datasink.write([single_block], ctx)
            writer.prepare_commit.assert_called_once()
            writer.abort.assert_called_once()

    def test_postpone_worker_uses_driver_bucket_plan_without_manifest_scan(self):
        from pypaimon.write.postpone_bucket import PostponeBucketPlan

        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('name', pa.string()),
            ('value', pa.float64()),
        ])
        schema = Schema.from_pyarrow_schema(
            pa_schema,
            primary_keys=['id'],
            options={
                'bucket': '-2',
            },
        )
        identifier = 'test_db.test_postpone_worker_plan'
        self.catalog.create_table(identifier, schema, False)
        table = self.catalog.get_table(identifier)
        datasink = PaimonDatasink(
            table,
            postpone_bucket_plan=PostponeBucketPlan({(): 2}),
        )
        data = pa.Table.from_pydict({
            'id': list(range(20)),
            'name': ['name-{}'.format(i) for i in range(20)],
            'value': [float(i) for i in range(20)],
        }, schema=pa_schema)

        with patch.object(
            table._write,
            'create_postpone_bucket_planner',
            side_effect=AssertionError("worker must not scan manifests"),
        ) as load:
            messages = datasink.write([data], Mock(spec=TaskContext))

        load.assert_not_called()
        self.assertEqual({0, 1}, {message.bucket for message in python_messages(messages)})
        self.assertEqual({2}, {message.total_buckets for message in python_messages(messages)})

    @pytest.mark.python_only
    def test_write_failure_preserves_prepared_dedicated_files(self):
        from pypaimon.execution.python.write.writer.dedicated_format_writer import DedicatedFormatWriter

        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('payload', pa.large_binary()),
        ])
        schema = Schema.from_pyarrow_schema(pa_schema, options={
            'row-tracking.enabled': 'true',
            'data-evolution.enabled': 'true',
        })
        table_identifier = "test_db.test_blob_close_failure"
        self.catalog.create_table(table_identifier, schema, False)
        table = self.catalog.get_table(table_identifier)

        datasink = PaimonDatasink(table, overwrite=False)
        datasink.on_write_start()
        ctx = Mock(spec=TaskContext)
        data_table = pa.Table.from_pydict({
            'id': [1, 2, 3],
            'payload': [b'a', b'b', b'c'],
        }, schema=pa_schema)

        original_close_current_writers = DedicatedFormatWriter._close_current_writers
        close_current_calls = {'count': 0}

        def fail_during_close(writer):
            close_current_calls['count'] += 1
            if close_current_calls['count'] == 1:
                return original_close_current_writers(writer)
            raise RuntimeError("Close error")

        with patch.object(DedicatedFormatWriter, '_close_current_writers', fail_during_close):
            with self.assertRaisesRegex(RuntimeError, "Close error"):
                datasink.write([data_table], ctx)

        self.assertEqual(close_current_calls['count'], 2)
        self.assertEqual({'.parquet', '.blob'},
                         {os.path.splitext(path)[1] for path in self._data_files_under(table)})
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())

    def test_on_write_complete(self):
        # Test empty messages
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        write_result = _write_result([[], []])
        datasink.on_write_complete(write_result)

        # Empty overwrite must still reach TableCommit so overwrite semantics
        # can delete the target range.
        datasink = PaimonDatasink(self.table, overwrite=True)
        datasink.on_write_start()
        write_result = _write_result([[], []])
        mock_commit = Mock()
        datasink._writer_builder.new_commit = Mock(return_value=mock_commit)
        datasink.on_write_complete(write_result)

        mock_commit.commit.assert_called_once_with([])
        mock_commit.close.assert_called_once()

        datasink = PaimonDatasink(self.table, static_partition={'dt': '2024-01-01'})
        datasink.on_write_start()
        write_result = _write_result([[], []])
        mock_commit = Mock()
        datasink._writer_builder.new_commit = Mock(return_value=mock_commit)
        datasink.on_write_complete(write_result)

        mock_commit.commit.assert_called_once_with([])
        mock_commit.close.assert_called_once()

        # Test with messages and filtering empty messages
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        commit_msg1 = Mock(spec=CommitMessage)
        commit_msg1.is_empty.return_value = False
        commit_msg2 = Mock(spec=CommitMessage)
        commit_msg2.is_empty.return_value = False
        empty_msg = Mock(spec=CommitMessage)
        empty_msg.is_empty.return_value = True

        write_result = _write_result([[commit_msg1], [commit_msg2], [empty_msg]])

        mock_commit = Mock()
        datasink._writer_builder.new_commit = Mock(return_value=mock_commit)
        datasink.on_write_complete(write_result)

        mock_commit.commit.assert_called_once()
        commit_args = mock_commit.commit.call_args[0][0]
        self.assertEqual(len(commit_args), 2)  # Empty message filtered out
        mock_commit.close.assert_called_once()

        # Test commit failure: abort should not be called
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        commit_msg1 = Mock(spec=CommitMessage)
        commit_msg1.is_empty.return_value = False
        commit_msg2 = Mock(spec=CommitMessage)
        commit_msg2.is_empty.return_value = False

        write_result = _write_result([[commit_msg1], [commit_msg2]])

        mock_commit = Mock()
        mock_commit.commit.side_effect = Exception("Commit failed")
        datasink._writer_builder.new_commit = Mock(return_value=mock_commit)

        with self.assertRaises(Exception):
            datasink.on_write_complete(write_result)

        mock_commit.abort.assert_not_called()
        mock_commit.close.assert_called_once()

        # Test table_commit creation failure
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        commit_msg1 = Mock(spec=CommitMessage)
        commit_msg1.is_empty.return_value = False

        write_result = _write_result([[commit_msg1]])

        mock_new_commit = Mock(side_effect=Exception("Failed to create table_commit"))
        datasink._writer_builder.new_commit = mock_new_commit
        with self.assertRaises(Exception):
            datasink.on_write_complete(write_result)

    def test_on_write_complete_without_on_write_start(self):
        write_result = _write_result([])

        for overwrite, static_partition in [
            (True, None),
            (False, {'dt': '2024-01-01'}),
        ]:
            with self.subTest(
                overwrite=overwrite,
                static_partition=static_partition,
            ):
                table = Mock()
                table.identifier.get_full_name.return_value = 'test_db.test_table'
                writer_builder = table.new_batch_write_builder.return_value
                writer_builder.overwrite.return_value = writer_builder
                table_commit = writer_builder.new_commit.return_value

                datasink = PaimonDatasink(
                    table,
                    overwrite=overwrite,
                    static_partition=static_partition,
                )
                datasink.on_write_complete(write_result)

                table.new_batch_write_builder.assert_called_once_with()
                writer_builder.overwrite.assert_called_once_with(static_partition)
                table_commit.commit.assert_called_once_with([])
                table_commit.close.assert_called_once_with()

    def test_table_write_ray_forwards_static_partition(self):
        dataset = Mock()
        table_write = TableWrite.__new__(TableWrite)
        table_write.table = self.table
        table_write.static_partition = {'dt': '2024-01-01'}

        with patch('pypaimon.ray.shuffle.maybe_apply_repartition') as mock_repartition, \
                patch('pypaimon.write.ray_datasink.PaimonDatasink') as mock_datasink_cls:
            mock_repartition.return_value = dataset
            datasink = mock_datasink_cls.return_value

            table_write.write_ray(dataset, concurrency=2)

            mock_repartition.assert_called_once_with(dataset, self.table, 'auto')
            mock_datasink_cls.assert_called_once_with(
                self.table,
                overwrite=False,
                static_partition={'dt': '2024-01-01'},
            )
            dataset.write_datasink.assert_called_once_with(
                datasink,
                concurrency=2,
                ray_remote_args=None,
            )

    def test_table_write_ray_static_partition_argument_overrides_builder(self):
        dataset = Mock()
        table_write = TableWrite.__new__(TableWrite)
        table_write.table = self.table
        table_write.static_partition = {'dt': '2024-01-01'}

        with patch('pypaimon.ray.shuffle.maybe_apply_repartition') as mock_repartition, \
                patch('pypaimon.write.ray_datasink.PaimonDatasink') as mock_datasink_cls:
            mock_repartition.return_value = dataset

            table_write.write_ray(
                dataset,
                static_partition={'dt': '2024-01-02'},
            )

            mock_datasink_cls.assert_called_once_with(
                self.table,
                overwrite=False,
                static_partition={'dt': '2024-01-02'},
            )

    def test_on_write_failed(self):
        datasink = PaimonDatasink(self.table, overwrite=False)
        datasink.on_write_start()
        datasink._writer_builder.new_commit = Mock()
        error = Exception("Write job failed")
        datasink.on_write_failed(error)

        datasink._writer_builder.new_commit.assert_not_called()

    def test_consume_write_results_reports_late_failure(self):
        import pickle

        message_col = '__messages__'

        class FailingResults:
            def iter_batches(self, batch_format):
                if batch_format != 'pyarrow':
                    raise AssertionError(batch_format)
                yield pa.table({
                    message_col: pa.array(
                        [pickle.dumps(['first'])], type=pa.binary()
                    ),
                })
                raise RuntimeError('late failure')

        coordinator = Mock()
        with self.assertRaisesRegex(RuntimeError, 'late failure'):
            _consume_write_results(
                FailingResults(), coordinator, message_col
            )

        coordinator.on_write_complete.assert_not_called()
        coordinator.on_write_failed.assert_called_once()

    def test_consume_write_results_drains_errors_as_data(self):
        import pickle

        message_col = '__messages__'
        error_col = '__errors__'
        results = Mock()
        results.iter_batches.return_value = iter([
            pa.table({
                message_col: pa.array([
                    pickle.dumps(['first']),
                    pickle.dumps([]),
                    pickle.dumps(['last']),
                ], type=pa.binary()),
                error_col: pa.array(
                    [None, 'worker failure', None], type=pa.string()
                ),
            }),
        ])
        coordinator = Mock()

        with self.assertRaisesRegex(RuntimeError, 'worker failure'):
            _consume_write_results(
                results, coordinator, message_col, error_col
            )

        coordinator.on_write_complete.assert_not_called()
        coordinator.on_write_failed.assert_called_once()

    def test_consume_write_results_failure_preserves_completed_files(self):
        import pickle

        writer = self.table.new_batch_write_builder().new_write()
        writer.write_arrow(pa.Table.from_pydict({
            'id': [1],
            'name': ['Alice'],
            'value': [1.1],
        }, schema=self.pk_pa_schema))
        messages = writer.prepare_commit()
        writer.close()
        paths = [
            file.external_path or file.file_path
            for message in messages
            for file in message_files(message)
        ]

        message_col = '__messages__'
        error_col = '__errors__'
        results = Mock()
        results.iter_batches.return_value = iter([
            pa.table({
                message_col: pa.array([
                    pickle.dumps(messages),
                    pickle.dumps([]),
                ], type=pa.binary()),
                error_col: pa.array([None, 'worker failure'], type=pa.string()),
            }),
        ])
        coordinator = PaimonDatasink(self.table, overwrite=False)
        coordinator.on_write_start()

        with self.assertRaisesRegex(RuntimeError, 'worker failure'):
            _consume_write_results(
                results, coordinator, message_col, error_col
            )

        self.assertTrue(all(self.table.file_io.exists(path) for path in paths))


if __name__ == '__main__':
    unittest.main()
