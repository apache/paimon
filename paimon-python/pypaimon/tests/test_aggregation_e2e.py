################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""End-to-end tests for the ``aggregation`` merge engine.

Each test creates a PK table with ``merge-engine=aggregation`` plus
per-field aggregator configuration, writes two or more commits against
the same PK, and reads back. The aggregation engine must reduce each
non-PK column independently using the configured aggregator (sum / max
/ last_value / ...). Disjoint PKs must remain unmerged. Default
behaviour when no aggregator is configured is ``last_non_null_value``.

The second half of the file exercises the merge-engine-support guard:
tables that configure aggregation with options pypaimon does not yet
implement (sequence-group, out-of-scope aggregator
identifiers) must raise ``NotImplementedError`` at TableRead
construction rather than silently fall back to a wrong answer.
"""

import glob
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema


class AggregationMergeEngineE2ETest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({'warehouse': cls.warehouse})
        cls.catalog.create_database('default', True)

        cls.pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('max_score', pa.int64()),
            ('label', pa.string()),
        ])

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _create_pk_table(self, table_name, field_aggs=None,
                         default_agg=None, extra_options=None):
        # bucket=1 forces all rows for a given PK to land in the same
        # bucket, which routes reads through SortMergeReader where the
        # aggregation merge function lives. Without it, fresh
        # single-snapshot tables take the raw_convertible fast path and
        # bypass the merge function entirely.
        options = {
            'bucket': '1',
            'merge-engine': 'aggregation',
        }
        if field_aggs:
            for field_name, agg_func in field_aggs.items():
                options['fields.{}.aggregate-function'.format(field_name)] = agg_func
        if default_agg:
            options['fields.default-aggregate-function'] = default_agg
        if extra_options:
            options.update(extra_options)
        schema = Schema.from_pyarrow_schema(
            self.pa_schema,
            primary_keys=['id'],
            options=options,
        )
        full = 'default.{}'.format(table_name)
        self.catalog.create_table(full, schema, False)
        return self.catalog.get_table(full)

    def _write(self, table, rows):
        wb = table.new_batch_write_builder()
        w = wb.new_write()
        c = wb.new_commit()
        try:
            w.write_arrow(pa.Table.from_pylist(rows, schema=self.pa_schema))
            c.commit(w.prepare_commit())
        finally:
            w.close()
            c.close()

    def _read(self, table):
        rb = table.new_read_builder()
        splits = rb.new_scan().plan().splits()
        if not splits:
            return []
        return sorted(
            rb.new_read().to_arrow(splits).to_pylist(),
            key=lambda r: r['id'],
        )

    # -- aggregation happy path -----------------------------------------

    def test_sum_aggregator_across_commits(self):
        table = self._create_pk_table(
            'agg_sum',
            field_aggs={'total': 'sum'},
        )
        self._write(table, [{'id': 1, 'total': 10, 'max_score': 5, 'label': 'a'}])
        self._write(table, [{'id': 1, 'total': 20, 'max_score': 3, 'label': 'b'}])
        self._write(table, [{'id': 1, 'total': 30, 'max_score': 8, 'label': 'c'}])

        rows = self._read(table)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['id'], 1)
        # total: 10 + 20 + 30 = 60
        self.assertEqual(row['total'], 60)
        # max_score and label have no aggregator configured → default
        # last_non_null_value: latest non-null wins.
        self.assertEqual(row['max_score'], 8)
        self.assertEqual(row['label'], 'c')

    def test_multiple_aggregators_compose(self):
        table = self._create_pk_table(
            'agg_multi',
            field_aggs={
                'total': 'sum',
                'max_score': 'max',
                'label': 'last_value',
            },
        )
        self._write(table, [{'id': 1, 'total': 10, 'max_score': 5, 'label': 'a'}])
        self._write(table, [{'id': 1, 'total': 7, 'max_score': 12, 'label': 'b'}])
        self._write(table, [{'id': 1, 'total': 3, 'max_score': 1, 'label': 'c'}])

        row = self._read(table)[0]
        self.assertEqual(row['total'], 20)        # sum: 10+7+3
        self.assertEqual(row['max_score'], 12)     # max: max(5,12,1)
        self.assertEqual(row['label'], 'c')        # last_value

    def test_null_inputs_follow_aggregator_semantics(self):
        table = self._create_pk_table(
            'agg_nulls',
            field_aggs={
                'total': 'sum',
                'max_score': 'last_value',
            },
        )
        self._write(table, [{'id': 1, 'total': 5, 'max_score': 7, 'label': 'x'}])
        # null total is absorbed by sum; null max_score replaces under
        # last_value (last_value keeps the last input verbatim,
        # including None).
        self._write(table, [{'id': 1, 'total': None, 'max_score': None, 'label': None}])
        self._write(table, [{'id': 1, 'total': 4, 'max_score': 9, 'label': 'y'}])

        row = self._read(table)[0]
        self.assertEqual(row['total'], 9)          # 5 + 4 (None absorbed)
        self.assertEqual(row['max_score'], 9)      # last_value's last input
        # label: default last_non_null_value, intermediate None ignored,
        # the final 'y' wins.
        self.assertEqual(row['label'], 'y')

    def test_disjoint_keys_remain_unmerged(self):
        table = self._create_pk_table(
            'agg_disjoint',
            field_aggs={'total': 'sum'},
        )
        self._write(table, [
            {'id': 1, 'total': 10, 'max_score': 1, 'label': 'a'},
            {'id': 2, 'total': 20, 'max_score': 2, 'label': 'b'},
            {'id': 3, 'total': 30, 'max_score': 3, 'label': 'c'},
        ])
        # Second commit only touches id=2.
        self._write(table, [{'id': 2, 'total': 5, 'max_score': 7, 'label': 'B'}])

        rows = self._read(table)
        self.assertEqual(rows, [
            {'id': 1, 'total': 10, 'max_score': 1, 'label': 'a'},
            {'id': 2, 'total': 25, 'max_score': 7, 'label': 'B'},
            {'id': 3, 'total': 30, 'max_score': 3, 'label': 'c'},
        ])

    def test_default_aggregator_applies_to_unconfigured_fields(self):
        table = self._create_pk_table(
            'agg_default',
            default_agg='max',
        )
        self._write(table, [{'id': 1, 'total': 3, 'max_score': 5, 'label': 'm'}])
        self._write(table, [{'id': 1, 'total': 7, 'max_score': 2, 'label': 'a'}])
        self._write(table, [{'id': 1, 'total': 1, 'max_score': 9, 'label': 'z'}])

        row = self._read(table)[0]
        # All non-PK fields fall through to fields.default-aggregate-function=max.
        self.assertEqual(row['total'], 7)
        self.assertEqual(row['max_score'], 9)
        self.assertEqual(row['label'], 'z')  # 'z' > 'm' > 'a' lexicographically

    def test_default_behavior_is_last_non_null_value(self):
        # No field-level or default aggregator configured → every non-PK
        # field uses the system default last_non_null_value.
        table = self._create_pk_table('agg_implicit_default')
        self._write(table, [{'id': 1, 'total': 5, 'max_score': 9, 'label': 'a'}])
        self._write(table, [{'id': 1, 'total': None, 'max_score': 3, 'label': None}])
        self._write(table, [{'id': 1, 'total': 7, 'max_score': None, 'label': 'b'}])

        row = self._read(table)[0]
        self.assertEqual(row['total'], 7)       # latest non-null
        self.assertEqual(row['max_score'], 3)   # latest non-null
        self.assertEqual(row['label'], 'b')     # latest non-null

    # -- unsupported-option guards --------------------------------------
    #
    # Tables that opt into behaviour AggregateMergeFunction doesn't
    # implement must surface a NotImplementedError at TableRead
    # construction, not silently produce wrong results.

    def _create_and_expect_unsupported(self, table_name, extra_options,
                                       expected_substring,
                                       error_type=NotImplementedError):
        # These tests exercise Python writer and reader validation. Rust
        # rejects invalid schemas earlier, when creating the table.
        self.catalog = CatalogFactory.create({'warehouse': self.warehouse, 'native.enabled': False})
        table = self._create_pk_table(table_name, extra_options=extra_options)
        with self.assertRaises(error_type) as write_error:
            self._write(table, [
                {'id': 1, 'total': 10, 'max_score': 1, 'label': 'a'},
                {'id': 1, 'total': 20, 'max_score': 2, 'label': 'b'},
            ])
        self.assertIn(expected_substring, str(write_error.exception))
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertEqual(glob.glob(
            os.path.join(table.table_path, '**', '*.parquet'), recursive=True), [])
        rb = table.new_read_builder()
        with self.assertRaises(error_type) as cm:
            rb.new_read()
        msg = str(cm.exception)
        if error_type is NotImplementedError:
            self.assertIn('aggregation', msg)
        self.assertIn(expected_substring, msg)

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_e2e(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('max_score', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_remove_on_delete', pa_schema, {
            'fields.total.aggregate-function': 'sum',
            'fields.max_score.aggregate-function': 'max',
            'aggregation.remove-record-on-delete': 'true',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'max_score': 100, 'op': '+I'},
            {'id': 2, 'total': 20, 'max_score': 50, 'op': '+I'},
        ])
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'max_score': 100, 'op': '-D'},
            {'id': 2, 'total': 20, 'max_score': 50, 'op': '-D'},
            {'id': 3, 'total': 5, 'max_score': 5, 'op': '+I'},
        ])
        self.assertEqual(
            self._read_without_op(table, ['id', 'total', 'max_score']),
            [{'id': 3, 'total': 5, 'max_score': 5}],
        )
        # Re-inserting key 1 starts a fresh aggregate instead of keeping old values.
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 3, 'max_score': 7, 'op': '+I'},
        ])
        self.assertEqual(
            self._read_without_op(table, ['id', 'total', 'max_score']),
            [
                {'id': 1, 'total': 3, 'max_score': 7},
                {'id': 3, 'total': 5, 'max_score': 5},
            ],
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_reinsert_in_same_write_batch(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('max_score', pa.int64()),
            ('op', pa.string()),
        ])
        for mode in ('single_write_arrow', 'two_write_arrows_single_commit'):
            with self.subTest(mode=mode):
                table = self._create_rowkind_table(f'agg_rrod_{mode}', pa_schema, {
                    'fields.total.aggregate-function': 'sum',
                    'fields.max_score.aggregate-function': 'max',
                    'aggregation.remove-record-on-delete': 'true',
                })
                self._write_rows(table, pa_schema, [
                    {'id': 1, 'total': 10, 'max_score': 100, 'op': '+I'},
                    {'id': 2, 'total': 20, 'max_score': 50, 'op': '+I'},
                ])
                wb = table.new_batch_write_builder()
                w, c = wb.new_write(), wb.new_commit()
                try:
                    if mode == 'single_write_arrow':
                        w.write_arrow(pa.Table.from_pylist([
                            {'id': 1, 'total': 10, 'max_score': 100, 'op': '-D'},
                            {'id': 1, 'total': 3, 'max_score': 7, 'op': '+I'},
                            {'id': 2, 'total': 5, 'max_score': 60, 'op': '+I'},
                        ], schema=pa_schema))
                    else:
                        w.write_arrow(pa.Table.from_pylist([
                            {'id': 1, 'total': 10, 'max_score': 100, 'op': '-D'},
                        ], schema=pa_schema))
                        w.write_arrow(pa.Table.from_pylist([
                            {'id': 1, 'total': 3, 'max_score': 7, 'op': '+I'},
                            {'id': 2, 'total': 5, 'max_score': 60, 'op': '+I'},
                        ], schema=pa_schema))
                    c.commit(w.prepare_commit())
                finally:
                    w.close()
                    c.close()

                self.assertEqual(
                    self._read_without_op(table, ['id', 'total', 'max_score']),
                    [
                        {'id': 1, 'total': 3, 'max_score': 7},
                        {'id': 2, 'total': 25, 'max_score': 60},
                    ],
                )

                # Separate-commit delete + reinsert against a previously committed key.
                self._write_rows(table, pa_schema, [
                    {'id': 1, 'total': 3, 'max_score': 7, 'op': '-D'},
                ])
                self._write_rows(table, pa_schema, [
                    {'id': 1, 'total': 4, 'max_score': 9, 'op': '+I'},
                ])
                self.assertEqual(
                    self._read_without_op(table, ['id', 'total', 'max_score']),
                    [
                        {'id': 1, 'total': 4, 'max_score': 9},
                        {'id': 2, 'total': 25, 'max_score': 60},
                    ],
                )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_update_before_still_retracts(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_rrod_update_before', pa_schema, {
            'fields.total.aggregate-function': 'sum',
            'aggregation.remove-record-on-delete': 'true',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'op': '+I'},
        ])
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 4, 'op': '-U'},
        ])
        self.assertEqual(
            self._read_without_op(table, ['id', 'total']),
            [{'id': 1, 'total': 6}],
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_raw_single_file_and_projection(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('max_score', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_rrod_single_file', pa_schema, {
            'fields.total.aggregate-function': 'sum',
            'fields.max_score.aggregate-function': 'max',
            'aggregation.remove-record-on-delete': 'true',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'max_score': 100, 'op': '+I'},
            {'id': 1, 'total': 10, 'max_score': 100, 'op': '-D'},
            {'id': 2, 'total': 7, 'max_score': 9, 'op': '+I'},
        ])
        self.assertEqual(
            self._read_without_op(table, ['id', 'total']),
            [{'id': 2, 'total': 7}],
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_preserves_sequence_positions_across_commits(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('seq', pa.int64()),
            ('total', pa.int64()),
            ('op', pa.string()),
        ])
        for mode in ('single_batch', 'separate_commits'):
            with self.subTest(mode=mode):
                table = self._create_rowkind_table(f'agg_rrod_seq_pos_{mode}', pa_schema, {
                    'sequence.field': 'seq',
                    'fields.total.aggregate-function': 'sum',
                    'aggregation.remove-record-on-delete': 'true',
                })
                self._write_rows(table, pa_schema, [
                    {'id': 1, 'seq': 20, 'total': 0, 'op': '-D'},
                    {'id': 2, 'seq': 10, 'total': 100, 'op': '+I'},
                ])
                if mode == 'single_batch':
                    # Out-of-order arrival and straddling seq=20 must still match separate commits.
                    self._write_rows(table, pa_schema, [
                        {'id': 1, 'seq': 30, 'total': 7, 'op': '+I'},
                        {'id': 1, 'seq': 15, 'total': 5, 'op': '+I'},
                        {'id': 2, 'seq': 20, 'total': 25, 'op': '+I'},
                    ])
                else:
                    self._write_rows(table, pa_schema, [
                        {'id': 1, 'seq': 15, 'total': 5, 'op': '+I'},
                    ])
                    self._write_rows(table, pa_schema, [
                        {'id': 1, 'seq': 30, 'total': 7, 'op': '+I'},
                        {'id': 2, 'seq': 20, 'total': 25, 'op': '+I'},
                    ])
                self.assertEqual(
                    self._read_without_op(table, ['id', 'seq', 'total']),
                    [
                        {'id': 1, 'seq': 30, 'total': 7},
                        {'id': 2, 'seq': 20, 'total': 125},
                    ],
                )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_bounds_files_for_repeated_key(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('seq', pa.int64()),
            ('total', pa.int64()),
            ('op', pa.string()),
        ])
        options = {
            'sequence.field': 'seq',
            'fields.total.aggregate-function': 'sum',
            'aggregation.remove-record-on-delete': 'true',
        }
        # Fresh table with no deletes must collapse repeated-key updates into 1 physical file.
        fresh_table = self._create_rowkind_table(
            'agg_rrod_repeated_key_fresh', pa_schema, options
        )
        batch_rows = [
            {'id': 1, 'seq': i, 'total': 1, 'op': '+I'} for i in range(512)
        ]
        self._write_rows(fresh_table, pa_schema, batch_rows)
        splits = fresh_table.new_read_builder().new_scan().plan().splits()
        file_count = sum(len(s.files) for s in splits)
        self.assertEqual(file_count, 1)
        self.assertEqual(
            self._read_without_op(fresh_table, ['id', 'seq', 'total']),
            [{'id': 1, 'seq': 511, 'total': 512}],
        )

        # With a committed DELETE at seq=20, rows straddling 20 still stay bounded (<= 4 total files)
        # while resetting seq < 20 and keeping seq=20..511 (492 rows) cleanly.
        delete_table = self._create_rowkind_table(
            'agg_rrod_repeated_key_with_delete', pa_schema, options
        )
        self._write_rows(delete_table, pa_schema, [
            {'id': 1, 'seq': 20, 'total': 0, 'op': '-D'},
        ])
        self._write_rows(delete_table, pa_schema, batch_rows)
        del_splits = delete_table.new_read_builder().new_scan().plan().splits()
        del_file_count = sum(len(s.files) for s in del_splits)
        self.assertLessEqual(del_file_count, 4)
        self.assertEqual(
            self._read_without_op(delete_table, ['id', 'seq', 'total']),
            [{'id': 1, 'seq': 511, 'total': 492}],
        )

        # When stats are unavailable on a delete-bearing file, excessive per-key stages fail
        # explicitly rather than creating hundreds of one-row L0 files.
        unbounded_table = self._create_rowkind_table(
            'agg_rrod_unbounded_delete_guard',
            pa_schema,
            dict(options, **{'metadata.stats-mode': 'none'}),
        )
        self._write_rows(unbounded_table, pa_schema, [
            {'id': 1, 'seq': 20, 'total': 0, 'op': '-D'},
        ])
        with self.assertRaisesRegex(NotImplementedError, 'L0 stage limit'):
            self._write_rows(unbounded_table, pa_schema, batch_rows[:64])

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_stream_writer_sees_concurrent_delete(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('q', pa.int64()),
            ('s', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_rrod_stream_concurrent_del', pa_schema, {
            'sequence.field': 'q',
            'fields.s.aggregate-function': 'sum',
            'aggregation.remove-record-on-delete': 'true',
        })
        stream_builder = table.new_stream_write_builder()
        stream_write = stream_builder.new_write()
        stream_commit = stream_builder.new_commit()
        try:
            stream_write.write_arrow(pa.Table.from_pylist(
                [{'id': 1, 'q': 1, 's': 100, 'op': '+I'}], schema=pa_schema
            ))
            stream_commit.commit(stream_write.prepare_commit(1), 1)

            # A second writer commits a DELETE after the stream writer already opened.
            self._write_rows(table, pa_schema, [
                {'id': 1, 'q': 20, 's': 0, 'op': '-D'},
            ])

            stream_write.write_arrow(pa.Table.from_pylist([
                {'id': 1, 'q': 15, 's': 5, 'op': '+I'},
                {'id': 1, 'q': 30, 's': 7, 'op': '+I'},
            ], schema=pa_schema))
            stream_commit.commit(stream_write.prepare_commit(2), 2)
        finally:
            stream_write.close()
            stream_commit.close()

        self.assertEqual(
            self._read_without_op(table, ['id', 'q', 's']),
            [{'id': 1, 'q': 30, 's': 7}],
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_multicolumn_sequence_with_nulls(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('q', pa.int64()),
            ('r', pa.int64()),
            ('s', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_rrod_multi_seq_nulls', pa_schema, {
            'sequence.field': 'q,r',
            'fields.s.aggregate-function': 'sum',
            'aggregation.remove-record-on-delete': 'true',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'q': 5, 'r': 9, 's': 0, 'op': '-D'},
        ])
        self._write_rows(table, pa_schema, [
            {'id': 1, 'q': 5, 'r': None, 's': 5, 'op': '+I'},
            {'id': 1, 'q': 6, 'r': None, 's': 7, 'op': '+I'},
        ])
        self.assertEqual(
            self._read_without_op(table, ['id', 'q', 'r', 's']),
            [{'id': 1, 'q': 6, 'r': None, 's': 7}],
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_remove_record_on_delete_rejects_ignore_retract(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('op', pa.string()),
        ])
        with self.assertRaisesRegex(ValueError, 'have conflicting behavior'):
            self._create_rowkind_table('agg_rrod_ignore_retract_conflict', pa_schema, {
                'fields.total.aggregate-function': 'sum',
                'fields.total.ignore-retract': 'true',
                'aggregation.remove-record-on-delete': 'true',
            })

    @pytest.mark.usefixtures("python_catalog")
    def test_unsupported_stream_write_rejected_at_construction(self):
        table = self._create_pk_table(
            'agg_stream_reject', field_aggs={'total': 'sum'},
            extra_options={'fields.total.aggregate-function': 'rbm64'})
        with self.assertRaisesRegex(
                NotImplementedError, 'rbm64'):
            table.new_stream_write_builder().new_write()
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        self.assertEqual(glob.glob(
            os.path.join(table.table_path, '**', '*.parquet'), recursive=True), [])

    @pytest.mark.usefixtures("python_catalog")
    def test_dynamic_bucket_rejected_before_index_creation(self):
        from pypaimon.write.table_write import BatchTableWrite, StreamTableWrite

        for streaming in (False, True):
            table = self._create_pk_table(
                'agg_dynamic_reject_{}'.format(streaming), extra_options={
                    'bucket': '-1',
                    'fields.total.aggregate-function': 'rbm64',
                })
            builder = (table.new_stream_write_builder() if streaming
                       else table.new_batch_write_builder())
            writer_class = StreamTableWrite if streaming else BatchTableWrite
            # A rejected writer must never create the bucket index maintainer,
            # including callers that construct TableWrite directly.
            with patch('pypaimon.execution.python.write.row_key_extractor.create_row_key_extractor') as extractor:
                for create in (builder.new_write, lambda: writer_class(table, 'test')):
                    with self.subTest(streaming=streaming, create=create):
                        with self.assertRaisesRegex(
                                NotImplementedError, 'rbm64'):
                            create()
                extractor.assert_not_called()
            self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
            self.assertEqual(glob.glob(os.path.join(table.table_path, 'index', '*')), [])
            self.assertEqual(glob.glob(
                os.path.join(table.table_path, '**', '*.parquet'), recursive=True), [])

    @pytest.mark.usefixtures("python_catalog")
    def test_false_retract_options_remain_writable(self):
        table = self._create_pk_table(
            'agg_false_retract', field_aggs={'total': 'sum'}, extra_options={
                'aggregation.remove-record-on-delete': 'false',
                'fields.total.ignore-retract': 'false',
            })
        self._write(table, [{'id': 1, 'total': 10}])
        self._write(table, [{'id': 1, 'total': 20}])
        # This tests write acceptance. Native read support for false-valued
        # retract options is independent of the write-side guard.
        self.assertEqual(table.snapshot_manager().get_latest_snapshot().id, 2)

    def test_sequence_field_supported(self):
        # Top-level sequence.field is honored by the aggregation engine:
        # aggregators fold in sequence-field order, not file order. Here
        # ``last_value`` must pick the value from the highest-``total`` row
        # even though it was written first.
        table = self._create_pk_table(
            'agg_sequence_field',
            field_aggs={'max_score': 'last_value', 'label': 'last_value'},
            extra_options={'sequence.field': 'total'},
        )
        self._write(table, [{'id': 1, 'total': 100, 'max_score': 9, 'label': 'hi'}])
        self._write(table, [{'id': 1, 'total': 50, 'max_score': 1, 'label': 'lo'}])
        self.assertEqual(
            self._read(table),
            [{'id': 1, 'total': 100, 'max_score': 9, 'label': 'hi'}],
        )

    def test_aggregate_function_on_sequence_field_rejected(self):
        # An explicit aggregator on the sequence column is invalid: Java
        # rejects fields.<seq>.aggregate-function in
        # SchemaValidation.validateSequenceField. Rather than silently
        # override 'sum' with last_value, the guard must reject it.
        self._create_and_expect_unsupported(
            'agg_reject_agg_on_seq',
            {'sequence.field': 'total',
             'fields.total.aggregate-function': 'sum'},
            'fields.total.aggregate-function',
            error_type=ValueError,
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_field_sequence_group_rejected(self):
        self._create_and_expect_unsupported(
            'agg_reject_sequence_group',
            {'fields.max_score.sequence-group': 'label'},
            'fields.max_score.sequence-group',
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_out_of_scope_field_aggregator_rejected(self):
        # rbm64 is the aggregator identifier this engine doesn't support
        # yet. The guard must reject the config rather than let the
        # per-field factory build a (silently wrong) fallback.
        self._create_and_expect_unsupported(
            'agg_reject_rbm64',
            {'fields.label.aggregate-function': 'rbm64'},
            'fields.label.aggregate-function',
        )

    @pytest.mark.usefixtures("python_catalog")
    def test_out_of_scope_default_aggregator_rejected(self):
        self._create_and_expect_unsupported(
            'agg_reject_default_rbm64',
            {'fields.default-aggregate-function': 'rbm64'},
            'fields.default-aggregate-function',
        )

    def test_supported_field_aggregator_passes_guard(self):
        # Sanity check: setting one of the supported aggregators does
        # NOT trip the guard introduced for out-of-scope identifiers.
        table = self._create_pk_table(
            'agg_supported_passes',
            field_aggs={'total': 'sum'},
        )
        self._write(table, [{'id': 1, 'total': 1, 'max_score': 1, 'label': 'a'}])
        # If the guard wrongly flagged 'sum', new_read() would raise.
        # Touch it explicitly so the test fails loudly otherwise.
        table.new_read_builder().new_read()

    # -- partition column that is also part of the primary key ----------

    def test_partition_pk_overlap_not_aggregated_by_default(self):
        # When a partition column is also part of the primary key and a
        # table-wide ``fields.default-aggregate-function`` is configured,
        # the partition-PK column must be treated as PK (identity) and
        # not run through the default aggregator. Regression for the
        # split_read bug where the trimmed PK list (which drops
        # partition columns) was passed to ``build_field_aggregators``.
        pa_schema = pa.schema([
            pa.field('p', pa.int64(), nullable=False),
            pa.field('id', pa.int64(), nullable=False),
            pa.field('v', pa.int64()),
        ])
        schema = Schema.from_pyarrow_schema(
            pa_schema,
            primary_keys=['p', 'id'],
            partition_keys=['p'],
            options={
                'bucket': '1',
                'merge-engine': 'aggregation',
                'fields.default-aggregate-function': 'sum',
            },
        )
        self.catalog.create_table(
            'default.agg_partition_pk_overlap', schema, False)
        table = self.catalog.get_table('default.agg_partition_pk_overlap')

        def write(rows):
            wb = table.new_batch_write_builder()
            w = wb.new_write()
            c = wb.new_commit()
            try:
                w.write_arrow(pa.Table.from_pylist(rows, schema=pa_schema))
                c.commit(w.prepare_commit())
            finally:
                w.close()
                c.close()

        write([{'p': 1, 'id': 1, 'v': 10}])
        write([{'p': 1, 'id': 1, 'v': 20}])

        rb = table.new_read_builder()
        splits = rb.new_scan().plan().splits()
        rows = rb.new_read().to_arrow(splits).to_pylist()
        self.assertEqual(rows, [{'p': 1, 'id': 1, 'v': 30}])

    # -- retract rows ---------------------------------------------------

    def _create_rowkind_table(self, table_name, pa_schema, options):
        all_options = {
            'bucket': '1',
            'merge-engine': 'aggregation',
            'rowkind.field': 'op',
            'fields.op.aggregate-function': 'last_value',
        }
        all_options.update(options)
        full = 'default.{}'.format(table_name)
        self.catalog.create_table(full, Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['id'], options=all_options), False)
        return self.catalog.get_table(full)

    @staticmethod
    def _write_rows(table, pa_schema, rows):
        wb = table.new_batch_write_builder()
        w = wb.new_write()
        c = wb.new_commit()
        try:
            w.write_arrow(pa.Table.from_pylist(rows, schema=pa_schema))
            c.commit(w.prepare_commit())
        finally:
            w.close()
            c.close()

    @staticmethod
    def _read_without_op(table, columns):
        rb = table.new_read_builder().with_projection(columns)
        splits = rb.new_scan().plan().splits()
        return sorted(rb.new_read().to_arrow(splits).to_pylist(),
                      key=lambda r: r['id'])

    @pytest.mark.usefixtures("python_catalog")
    def test_retract_rows_fold_into_aggregation(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('total', pa.int64()),
            ('max_score', pa.int64()),
            ('label', pa.string()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_retract_rows', pa_schema, {
            'fields.total.aggregate-function': 'sum',
            'fields.max_score.aggregate-function': 'max',
            'fields.max_score.ignore-retract': 'true',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'max_score': 5, 'label': 'a', 'op': '+I'},
            {'id': 2, 'total': 7, 'max_score': 3, 'label': 'x', 'op': '+I'},
        ])
        self._write_rows(table, pa_schema, [
            {'id': 1, 'total': 10, 'max_score': 5, 'label': 'a', 'op': '-U'},
            {'id': 1, 'total': 25, 'max_score': 4, 'label': 'b', 'op': '+U'},
            {'id': 2, 'total': 7, 'max_score': 3, 'label': 'x', 'op': '-D'},
            {'id': 3, 'total': 1, 'max_score': 1, 'label': 'y', 'op': '-D'},
        ])
        # Same result as Java: sum subtracts, max ignores the retract, and
        # last_non_null_value clears the field on a non-null retract. A key
        # with only a DELETE keeps its row kind and is not read back.
        self.assertEqual(
            self._read_without_op(table, ['id', 'total', 'max_score', 'label']),
            [{'id': 1, 'total': 25, 'max_score': 5, 'label': 'b'},
             {'id': 2, 'total': 0, 'max_score': 3, 'label': None}])

    @pytest.mark.usefixtures("python_catalog")
    def test_retract_on_aggregator_without_retract_fails(self):
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('max_score', pa.int64()),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_retract_max', pa_schema, {
            'fields.max_score.aggregate-function': 'max',
        })
        self._write_rows(table, pa_schema, [
            {'id': 1, 'max_score': 5, 'op': '+I'}])
        self._write_rows(table, pa_schema, [
            {'id': 1, 'max_score': 5, 'op': '-U'}])
        with self.assertRaisesRegex(
                NotImplementedError, "'max' does not support retraction"):
            self._read_without_op(table, ['id', 'max_score'])

    @pytest.mark.usefixtures("python_catalog")
    def test_keyless_nested_update_retract_removes_one_copy(self):
        item = pa.struct([('a', pa.int32()), ('b', pa.string())])
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('items', pa.list_(item)),
            ('op', pa.string()),
        ])
        table = self._create_rowkind_table('agg_retract_nested', pa_schema, {
            'fields.items.aggregate-function': 'nested_update',
        })
        b = {'a': 1, 'b': 'B'}
        c = {'a': 2, 'b': 'C'}
        self._write_rows(table, pa_schema, [{'id': 1, 'items': [b], 'op': '+I'}])
        self._write_rows(table, pa_schema, [{'id': 1, 'items': [b], 'op': '+I'}])
        self._write_rows(table, pa_schema, [{'id': 1, 'items': [c], 'op': '+I'}])
        self._write_rows(table, pa_schema, [{'id': 1, 'items': [b], 'op': '-U'}])
        rows = self._read_without_op(table, ['id', 'items'])
        self.assertEqual(len(rows), 1)
        self.assertCountEqual(rows[0]['items'], [b, c])

if __name__ == '__main__':
    unittest.main()
