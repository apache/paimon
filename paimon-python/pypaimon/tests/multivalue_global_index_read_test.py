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

"""Tests for multivalue global index lookup on ARRAY and ARRAY<ROW> columns."""

from decimal import Decimal
import tempfile
import unittest
from typing import Dict, List, Optional, Sequence, Tuple

import pyarrow as pa

from pypaimon import CatalogFactory, Schema
from pypaimon.common.options.core_options import GlobalIndexSearchMode
from pypaimon.execution.native.read.builder import _predicate_to_native
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BitmapIndexWriter
from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
    DataEvolutionGlobalIndexScanner,
)
from pypaimon.execution.python.globalindex.key_serializer import (
    BinarySerializer,
    create_serializer,
)
from pypaimon.execution.python.globalindex.multivalue.multi_value_bitmap_index_reader import (
    field_key,
)
from pypaimon.execution.python.globalindex.multivalue.multi_value_index_file_meta import (
    MultiValueIndexFileMeta,
)
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
from pypaimon.globalindex.index_types import MULTIVALUE_IDENTIFIER
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, RowType
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.utils.range import Range
from pypaimon.write.commit_message import CommitMessage


def _base_options() -> Dict[str, str]:
    return {
        'bucket': '-1',
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
        'global-index.enabled': 'true',
        'scan.native-plan.enabled': 'false',
        'read.native.enabled': 'false',
        'write.native.enabled': 'false',
        'commit.native.enabled': 'false',
    }


def _write_table_batch(table, pa_table: pa.Table) -> None:
    wb = table.new_batch_write_builder()
    writer = wb.new_write()
    commit = wb.new_commit()
    try:
        writer.write_arrow(pa_table)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _commit_multivalue_shard(
    table,
    field: DataField,
    row_range_start: int,
    row_range_end: int,
    entries_per_file: Sequence[Sequence[Tuple[object, int]]],
    indexed_child_field_ids: Optional[Sequence[int]] = None,
) -> List[IndexFileMeta]:
    """Build authentic multivalue bitmap files and commit them to the table."""
    index_path = table.path_factory().global_index_path_factory().index_path()
    is_row_array = isinstance(field.type, ArrayType) and isinstance(field.type.element, RowType)
    serializer = BinarySerializer() if is_row_array else create_serializer(field.type.element)

    index_files: List[IndexFileMeta] = []
    index_adds: List[IndexManifestEntry] = []
    for file_entries in entries_per_file:
        writer = BitmapIndexWriter(
            file_io=table.file_io,
            index_path=index_path,
            key_serializer=serializer,
        )
        for key, local_row_id in file_entries:
            writer.write(key, local_row_id)
        results = writer.finish()
        assert len(results) == 1
        entry = results[0]
        raw_meta = entry.meta
        if is_row_array:
            assert indexed_child_field_ids is not None
            raw_meta = MultiValueIndexFileMeta(indexed_child_field_ids, raw_meta).serialize()
        file_size = table.file_io.get_file_size(index_path.rstrip('/') + '/' + entry.file_name)
        global_meta = GlobalIndexMeta(
            row_range_start=row_range_start,
            row_range_end=row_range_end,
            index_field_id=field.id,
            extra_field_ids=None,
            index_meta=raw_meta,
        )
        idx_meta = IndexFileMeta(
            index_type=MULTIVALUE_IDENTIFIER,
            file_name=entry.file_name,
            file_size=file_size,
            row_count=row_range_end - row_range_start + 1,
            global_index_meta=global_meta,
        )
        index_files.append(idx_meta)
        index_adds.append(IndexManifestEntry(0, GenericRow([], []), 0, idx_meta))

    wb = table.new_batch_write_builder()
    commit = wb.new_commit()
    try:
        commit.commit([
            CommitMessage(
                partition=(),
                bucket=0,
                new_files=[],
                index_adds=index_adds,
            )
        ])
    finally:
        commit.close()
    return index_files


def _read_ids(table, predicate, projection: Optional[List[str]] = None) -> List[int]:
    rb = table.new_read_builder()
    if projection is not None:
        rb.with_projection(projection)
    if predicate is not None:
        rb.with_filter(predicate)
    splits = rb.new_scan().plan().splits()
    arrow_table = rb.new_read().to_arrow(splits)
    if arrow_table.num_rows == 0:
        return []
    return sorted(arrow_table.column('id').to_pylist())


class MultiValueGlobalIndexReadTest(unittest.TestCase):

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self._catalog = CatalogFactory.create({'warehouse': self._tmpdir.name})
        self._catalog.create_database('default', True)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_multivalue_index_file_meta_roundtrip_and_validation(self):
        bounds = b'\x00\x01\x02bounds-payload'
        meta = MultiValueIndexFileMeta([10, 20, 30], bounds)
        encoded = meta.serialize()

        self.assertTrue(MultiValueIndexFileMeta.contains_child(encoded, 10))
        self.assertTrue(MultiValueIndexFileMeta.contains_child(encoded, 30))
        self.assertFalse(MultiValueIndexFileMeta.contains_child(encoded, 99))

        decoded = MultiValueIndexFileMeta.deserialize(encoded)
        self.assertEqual(decoded.indexed_child_field_ids, (10, 20, 30))
        self.assertEqual(decoded.bounds, bounds)

        with self.assertRaises(ValueError):
            MultiValueIndexFileMeta([], bounds)
        with self.assertRaises(ValueError):
            MultiValueIndexFileMeta.deserialize(None)
        with self.assertRaises(ValueError):
            MultiValueIndexFileMeta.deserialize(b'\x00\x00\x00\x01')
        with self.assertRaises(ValueError):
            # Unsupported version 2
            MultiValueIndexFileMeta.deserialize(b'\x00\x00\x00\x02\x00\x00\x00\x01\x00\x00\x00\x0a\x01')
        with self.assertRaises(ValueError):
            # Zero child count
            MultiValueIndexFileMeta.deserialize(b'\x00\x00\x00\x01\x00\x00\x00\x00\x01')
        with self.assertRaises(ValueError):
            # Missing bounds bytes after child ids
            MultiValueIndexFileMeta.deserialize(b'\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x0a')

    def test_predicate_builder_and_residual_filter_for_array_row(self):
        tags_struct = pa.struct([
            pa.field('tag_id', pa.int64()),
            pa.field('other_id', pa.int64()),
            pa.field('tag_key', pa.string()),
            pa.field('nested', pa.list_(pa.int32())),
        ])
        schema = Schema.from_pyarrow_schema(
            pa.schema([
                pa.field('id', pa.int32()),
                pa.field('tags', pa.list_(tags_struct)),
            ]),
            options=_base_options(),
        )
        self._catalog.create_table('default.t_residual', schema, False)
        table = self._catalog.get_table('default.t_residual')

        pa_table = pa.table({
            'id': pa.array([1, 2, 3, 4, 5], type=pa.int32()),
            'tags': pa.array([
                [
                    {'tag_id': 10, 'other_id': 99, 'tag_key': 'room', 'nested': [1]},
                    {'tag_id': 20, 'other_id': 88, 'tag_key': 'scene', 'nested': [2]},
                ],
                [
                    {'tag_id': 20, 'other_id': 10, 'tag_key': 'room', 'nested': [3]},
                    None,
                    {'tag_id': None, 'other_id': None, 'tag_key': None, 'nested': None},
                ],
                None,
                [],
                [None],
            ], type=pa.list_(tags_struct)),
        })
        _write_table_batch(table, pa_table)

        pb = table.new_read_builder().new_predicate_builder()
        p_tag = pb.array_contains('tags.tag_id', 10)
        p_other = pb.array_contains('tags.other_id', 10)
        self.assertNotEqual(p_tag, p_other)
        self.assertEqual(p_tag.literals, [10])

        # Native backend must decline ARRAY<ROW> predicates cleanly so callers fall back to Python.
        with self.assertRaises(NotImplementedError):
            _predicate_to_native(p_tag)

        # Non-scalar child field is rejected.
        with self.assertRaises(ValueError):
            pb.array_contains('tags.nested', [1])
        # Unknown child field is rejected.
        with self.assertRaises(ValueError):
            pb.array_contains('tags.missing', 1)

        self.assertEqual(_read_ids(table, p_tag), [1])
        self.assertEqual(_read_ids(table, p_tag, projection=['id']), [1])
        self.assertEqual(_read_ids(table, p_other), [2])
        self.assertEqual(_read_ids(table, pb.arrays_overlap('tags.tag_id', [10, 30, None])), [1])
        self.assertEqual(_read_ids(table, pb.arrays_overlap('tags.tag_id', [None])), [])
        self.assertEqual(_read_ids(table, pb.array_contains_all('tags.tag_id', [10, 20])), [1])
        self.assertEqual(_read_ids(table, pb.array_contains_all('tags.tag_id', [20, None])), [])
        # Empty contains_all matches every non-null array (including empty array and [None]), not NULL.
        self.assertEqual(_read_ids(table, pb.array_contains_all('tags.tag_id', [])), [1, 2, 4, 5])
        # Conjunctive predicates across different children match across elements.
        conj = pb.and_predicates([
            pb.array_contains('tags.tag_key', 'room'),
            pb.array_contains('tags.tag_id', 20),
        ])
        self.assertEqual(_read_ids(table, conj), [1, 2])

    def test_scalar_array_multivalue_index_lookup(self):
        schema = Schema.from_pyarrow_schema(
            pa.schema([
                pa.field('id', pa.int32()),
                pa.field('tags', pa.list_(pa.string())),
                pa.field('amounts', pa.list_(pa.decimal128(6, 2))),
            ]),
            options=_base_options(),
        )
        self._catalog.create_table('default.t_scalar_mv', schema, False)
        table = self._catalog.get_table('default.t_scalar_mv')

        # Shard 1: row_ids 0..2; Shard 2: row_ids 3..4 (left unindexed to test coverage).
        _write_table_batch(table, pa.table({
            'id': pa.array([1, 2, 3], type=pa.int32()),
            'tags': pa.array([['blue', 'red'], ['green', 'red'], None], type=pa.list_(pa.string())),
            'amounts': pa.array([
                [Decimal('1.25'), Decimal('2.50')],
                [Decimal('2.50')],
                [],
            ], type=pa.list_(pa.decimal128(6, 2))),
        }))
        _write_table_batch(table, pa.table({
            'id': pa.array([4, 5], type=pa.int32()),
            'tags': pa.array([['blue', 'yellow'], []], type=pa.list_(pa.string())),
            'amounts': pa.array([
                [Decimal('1.25')],
                None,
            ], type=pa.list_(pa.decimal128(6, 2))),
        }))

        tags_field = table.field_dict['tags']
        amounts_field = table.field_dict['amounts']
        # Split keys across two bitmap files in shard 1 so array_contains_all spans files.
        _commit_multivalue_shard(
            table,
            tags_field,
            0,
            2,
            entries_per_file=[
                [('blue', 0), ('green', 1)],
                [('red', 0), ('red', 1)],
            ],
        )
        _commit_multivalue_shard(
            table,
            amounts_field,
            0,
            2,
            entries_per_file=[
                [(Decimal('1.25'), 0), (Decimal('2.50'), 0), (Decimal('2.50'), 1)],
            ],
        )

        pb = table.new_read_builder().new_predicate_builder()
        with DataEvolutionGlobalIndexScanner.create(
            table, predicate=pb.array_contains('tags', 'red')
        ) as scanner:
            self.assertIsNotNone(scanner)
            res = scanner.scan(pb.array_contains('tags', 'red'))
            self.assertEqual(sorted(res.results()), [0, 1])

            res_overlap = scanner.scan(pb.arrays_overlap('tags', ['blue', 'green', None]))
            self.assertEqual(sorted(res_overlap.results()), [0, 1])

            res_all = scanner.scan(pb.array_contains_all('tags', ['blue', 'red', 'blue']))
            self.assertEqual(sorted(res_all.results()), [0])

            res_all_null = scanner.scan(pb.array_contains_all('tags', ['blue', None]))
            self.assertTrue(res_all_null.is_empty())

            # Empty contains_all and IS NULL / IS NOT NULL must decline index evaluation.
            self.assertIsNone(scanner.scan(pb.array_contains_all('tags', [])))
            self.assertIsNone(scanner.scan(pb.is_null('tags')))
            self.assertIsNone(scanner.scan(pb.is_not_null('tags')))

            self.assertEqual(
                scanner.unindexed_ranges(
                    pb.array_contains('tags', 'blue'), search_mode=GlobalIndexSearchMode.FULL
                ),
                [Range(3, 4)],
            )
            self.assertEqual(
                scanner.unindexed_ranges(
                    pb.array_contains('tags', 'blue'), search_mode=GlobalIndexSearchMode.FAST
                ),
                [],
            )

        # Decimal exact match hits index; rounded/overflow literal declines and falls back cleanly.
        with DataEvolutionGlobalIndexScanner.create(
            table, predicate=pb.array_contains('amounts', Decimal('1.25'))
        ) as scanner:
            self.assertEqual(sorted(scanner.scan(pb.array_contains('amounts', Decimal('1.25'))).results()), [0])
            self.assertIsNone(scanner.scan(pb.array_contains('amounts', Decimal('1.254'))))
            self.assertIsNone(scanner.scan(pb.array_contains('amounts', Decimal('9999999.00'))))

        # End-to-end reads in FULL mode combine shard 1 index matches + shard 2 unindexed scan.
        self.assertEqual(_read_ids(table, pb.array_contains('tags', 'blue')), [1, 4])
        self.assertEqual(_read_ids(table, pb.array_contains_all('tags', ['blue', 'red'])), [1])
        self.assertEqual(_read_ids(table, pb.is_null('tags')), [3])
        self.assertEqual(_read_ids(table, pb.is_not_null('tags')), [1, 2, 4, 5])
        self.assertEqual(_read_ids(table, pb.array_contains('amounts', Decimal('1.25'))), [1, 4])
        self.assertEqual(_read_ids(table, pb.array_contains('amounts', Decimal('1.254'))), [])

        # In FAST mode, only indexed shard 1 is scanned.
        fast_table = table.copy({'scalar-index.search-mode': 'fast'})
        self.assertEqual(_read_ids(fast_table, pb.array_contains('tags', 'blue')), [1])

    def test_array_row_multivalue_index_lookup_coverage_and_compounds(self):
        ts_type = pa.timestamp('ns')
        tags_struct = pa.struct([
            pa.field('tag_id', pa.int64()),
            pa.field('tag_key', pa.string()),
            pa.field('raw_bin', pa.binary()),
            pa.field('ts9', ts_type),
            pa.field('unindexed', pa.string()),
        ])
        schema = Schema.from_pyarrow_schema(
            pa.schema([
                pa.field('id', pa.int32()),
                pa.field('score', pa.int32()),
                pa.field('tags', pa.list_(tags_struct)),
            ]),
            options=_base_options(),
        )
        self._catalog.create_table('default.t_array_row_mv', schema, False)
        table = self._catalog.get_table('default.t_array_row_mv')

        ts_a = pa.scalar(100, type=ts_type)
        ts_b = pa.scalar(200, type=ts_type)

        # Shard 1 (row_ids 0..1): indexes ONLY tag_id.
        _write_table_batch(table, pa.table({
            'id': pa.array([1, 2], type=pa.int32()),
            'score': pa.array([100, 200], type=pa.int32()),
            'tags': pa.array([
                [
                    {'tag_id': 10, 'tag_key': 'room', 'raw_bin': b'\x01\x02', 'ts9': ts_a, 'unindexed': 'u1'},
                ],
                [
                    {'tag_id': 20, 'tag_key': 'scene', 'raw_bin': b'\x03\x04', 'ts9': ts_b, 'unindexed': 'u2'},
                ],
            ], type=pa.list_(tags_struct)),
        }))
        # Shard 2 (row_ids 2..3): indexes tag_id, tag_key, raw_bin, ts9.
        _write_table_batch(table, pa.table({
            'id': pa.array([3, 4], type=pa.int32()),
            'score': pa.array([100, 300], type=pa.int32()),
            'tags': pa.array([
                [
                    {'tag_id': 10, 'tag_key': 'scene', 'raw_bin': b'\x01\x02', 'ts9': ts_b, 'unindexed': 'u3'},
                    {'tag_id': 30, 'tag_key': 'room', 'raw_bin': b'\xaa\xbb', 'ts9': ts_a, 'unindexed': 'u4'},
                ],
                None,
            ], type=pa.list_(tags_struct)),
        }))

        # Also build a BTree index on `id` covering all rows (0..3).
        self.assertGreater(table.create_global_index('id', index_type='btree'), 0)

        tags_field = table.field_dict['tags']
        row_fields = {f.name: f for f in tags_field.type.element.fields}
        id_ser = create_serializer(row_fields['tag_id'].type)
        key_ser = create_serializer(row_fields['tag_key'].type)
        bin_ser = create_serializer(row_fields['raw_bin'].type)
        ts_ser = create_serializer(row_fields['ts9'].type)

        # Shard 1: only tag_id indexed.
        _commit_multivalue_shard(
            table,
            tags_field,
            0,
            1,
            entries_per_file=[[
                (field_key(row_fields['tag_id'].id, id_ser.serialize(10)), 0),
                (field_key(row_fields['tag_id'].id, id_ser.serialize(20)), 1),
            ]],
            indexed_child_field_ids=[row_fields['tag_id'].id],
        )
        # Shard 2: tag_id, tag_key, raw_bin, ts9 indexed.
        _commit_multivalue_shard(
            table,
            tags_field,
            2,
            3,
            entries_per_file=[[
                (field_key(row_fields['tag_id'].id, id_ser.serialize(10)), 0),
                (field_key(row_fields['tag_id'].id, id_ser.serialize(30)), 0),
                (field_key(row_fields['tag_key'].id, key_ser.serialize('room')), 0),
                (field_key(row_fields['tag_key'].id, key_ser.serialize('scene')), 0),
                (field_key(row_fields['raw_bin'].id, bin_ser.serialize(b'\x01\x02')), 0),
                (field_key(row_fields['raw_bin'].id, bin_ser.serialize(b'\xaa\xbb')), 0),
                (field_key(row_fields['ts9'].id, ts_ser.serialize(ts_a)), 0),
                (field_key(row_fields['ts9'].id, ts_ser.serialize(ts_b)), 0),
            ]],
            indexed_child_field_ids=[
                row_fields['tag_id'].id,
                row_fields['tag_key'].id,
                row_fields['raw_bin'].id,
                row_fields['ts9'].id,
            ],
        )

        pb = table.new_read_builder().new_predicate_builder()

        # 1. tag_id is indexed in BOTH shards -> full coverage [0..3], zero unindexed ranges.
        p_id10 = pb.array_contains('tags.tag_id', 10)
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_id10) as scanner:
            ev = scanner.scan_with_coverage(p_id10)
            self.assertIsNotNone(ev)
            self.assertEqual(sorted(ev.result.results()), [0, 2])
            self.assertEqual(ev.indexed_ranges, (Range(0, 3),))
            self.assertEqual(
                scanner.unindexed_ranges(
                    p_id10,
                    search_mode=GlobalIndexSearchMode.FULL,
                    indexed_ranges=ev.indexed_ranges,
                ),
                [],
            )
            self.assertEqual(
                scanner.unindexed_ranges(p_id10, search_mode=GlobalIndexSearchMode.FULL), []
            )

        # 2. tag_key is indexed ONLY in Shard 2 -> indexed_ranges=(Range(2, 3),), Shard 1 unindexed!
        p_room = pb.array_contains('tags.tag_key', 'room')
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_room) as scanner:
            ev = scanner.scan_with_coverage(p_room)
            self.assertIsNotNone(ev)
            self.assertEqual(sorted(ev.result.results()), [2])
            self.assertEqual(ev.indexed_ranges, (Range(2, 3),))
            self.assertEqual(
                scanner.unindexed_ranges(
                    p_room,
                    search_mode=GlobalIndexSearchMode.FULL,
                    indexed_ranges=ev.indexed_ranges,
                ),
                [Range(0, 1)],
            )
            self.assertEqual(
                scanner.unindexed_ranges(p_room, search_mode=GlobalIndexSearchMode.FULL),
                [Range(0, 1)],
            )

            # Unindexed child field declines evaluation cleanly.
            p_unindexed = pb.array_contains('tags.unindexed', 'u1')
            self.assertIsNone(scanner.scan_with_coverage(p_unindexed))
            self.assertEqual(
                scanner.unindexed_ranges(p_unindexed, search_mode=GlobalIndexSearchMode.FULL),
                [Range(0, 3)],
            )

            # IS NULL / IS NOT NULL on ARRAY<ROW> column declines cleanly.
            self.assertIsNone(scanner.scan_with_coverage(pb.is_null('tags')))
            self.assertIsNone(scanner.scan_with_coverage(pb.is_not_null('tags')))

        # 3. End-to-end reads must return matching rows from BOTH Shard 1 and Shard 2!
        self.assertEqual(_read_ids(table, p_id10), [1, 3])
        self.assertEqual(_read_ids(table, p_id10, projection=['id']), [1, 3])
        self.assertEqual(_read_ids(table, p_room), [1, 3])
        self.assertEqual(_read_ids(table, pb.array_contains('tags.raw_bin', b'\x01\x02')), [1, 3])
        self.assertEqual(_read_ids(table, pb.array_contains('tags.raw_bin', b'\xaa\xbb')), [3])
        self.assertEqual(_read_ids(table, pb.array_contains('tags.ts9', ts_a)), [1, 3])
        import pandas as pd
        self.assertEqual(
            _read_ids(table, pb.array_contains('tags.ts9', pd.Timestamp(100, unit='ns'))),
            [1, 3],
        )
        self.assertEqual(_read_ids(table, pb.array_contains('tags.unindexed', 'u1')), [1])
        self.assertEqual(_read_ids(table, pb.is_null('tags')), [4])
        self.assertEqual(_read_ids(table, pb.is_not_null('tags')), [1, 2, 3])

        # 4. Compound AND / OR combining ARRAY<ROW> multivalue + BTree + unindexed columns.
        p_and_btree = pb.and_predicates([p_room, pb.equal('id', 1)])
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_and_btree) as scanner:
            ev = scanner.scan_with_coverage(p_and_btree)
            self.assertIsNotNone(ev)
            # In Shard 2 (covered by both), id=1 does not match; Shard 1 stays unindexed -> row 1 preserved!
            self.assertEqual(sorted(ev.result.results()), [])
            self.assertEqual(ev.indexed_ranges, (Range(2, 3),))
        self.assertEqual(_read_ids(table, p_and_btree), [1])

        p_and_unindexed = pb.and_predicates([p_id10, pb.equal('score', 100)])
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_and_unindexed) as scanner:
            ev = scanner.scan_with_coverage(p_and_unindexed)
            self.assertIsNotNone(ev)
            self.assertFalse(ev.result.is_exact())
            self.assertEqual(sorted(ev.result.results()), [0, 2])
        self.assertEqual(_read_ids(table, p_and_unindexed), [1, 3])

        p_or_btree = pb.or_predicates([p_room, pb.equal('id', 4)])
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_or_btree) as scanner:
            ev = scanner.scan_with_coverage(p_or_btree)
            self.assertIsNotNone(ev)
            self.assertEqual(sorted(ev.result.results()), [2, 3])
            self.assertEqual(ev.indexed_ranges, (Range(2, 3),))
        self.assertEqual(_read_ids(table, p_or_btree), [1, 3, 4])

        p_or_unindexed = pb.or_predicates([p_id10, pb.equal('score', 200)])
        with DataEvolutionGlobalIndexScanner.create(table, predicate=p_or_unindexed) as scanner:
            self.assertIsNone(scanner.scan_with_coverage(p_or_unindexed))
        self.assertEqual(_read_ids(table, p_or_unindexed), [1, 2, 3])

        # 5. Multiple ARRAY<ROW> child predicates in AND (matching across distinct elements in row 3).
        p_multi_child = pb.and_predicates([
            pb.array_contains('tags.tag_id', 10),
            pb.array_contains('tags.tag_key', 'room'),
            pb.array_contains_all('tags.tag_id', [10, 30]),
        ])
        self.assertEqual(_read_ids(table, p_multi_child), [3])

        # 6. Verify FileScanner actually prunes splits using the multivalue index!
        rb = table.new_read_builder().with_filter(pb.array_contains('tags.tag_id', 30))
        splits = rb.new_scan().plan().splits()
        total_rows_planned = sum(s.row_count for s in splits)
        self.assertEqual(total_rows_planned, 1)
        self.assertEqual(rb.new_read().to_arrow(splits).column('id').to_pylist(), [3])

    def test_top_level_dotted_column_takes_precedence(self):
        from pypaimon.common.predicate_builder import PredicateBuilder

        fields = [
            DataField(0, 'a.b', ArrayType(True, AtomicType('INT'))),
            DataField(
                1,
                'a',
                ArrayType(True, RowType(True, [DataField(10, 'b', AtomicType('STRING'))])),
            ),
        ]
        pb = PredicateBuilder(fields)
        pred = pb.array_contains('a.b', 42)
        self.assertEqual(pred.field, 'a.b')
        self.assertEqual(pred.index, 0)
        self.assertIsNone(pred.literals.child_field)


if __name__ == '__main__':
    unittest.main()
