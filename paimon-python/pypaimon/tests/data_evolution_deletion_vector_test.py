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
from unittest.mock import Mock

import pyarrow as pa

from pypaimon.execution.python.deletionvectors.apply_deletion_vector_reader import (
    ApplyDeletionVectorReader,
    PositionMappedDeletionVector,
)
from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.execution.python.read.reader.concat_batch_reader import (
    BlobFallbackBatchReader,
    DataEvolutionMergeReader,
    MergeAllBatchReader,
)
from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.table.source.sliced_split import SlicedSplit
from pypaimon.table.source.split import DataSplit
from pypaimon.execution.python.read.split_read import (
    DataEvolutionSplitRead,
    RawFileSplitRead,
    _row_ranges_by_file,
    _split_local_row_ranges_by_file,
)
from pypaimon.table.row.blob import Blob, BlobData
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.utils.range import Range
from pypaimon.execution.python.utils.data_evolution_utils import retrieve_anchor_file


class _OneBatchReader(RecordBatchReader):
    def __init__(self, values):
        self._batch = pa.record_batch([pa.array(values, type=pa.int64())], names=["v"])
        self._returned = False

    def read_arrow_batch(self):
        if self._returned:
            return None
        self._returned = True
        return self._batch

    def close(self):
        pass


class _BlobFallbackBatchReaderForTest(BlobFallbackBatchReader):
    def __init__(
        self, files, values_by_file_name, row_ranges=None, deletion_vector=None,
        batch_size=1024, logical_ranges=None
    ):
        super().__init__(
            [(file, lambda: None) for file in files],
            "blob_col",
            pa.binary(),
            row_ranges=row_ranges,
            blob_as_descriptor=False,
            deletion_vector=deletion_vector,
            batch_size=batch_size,
            logical_ranges=logical_ranges,
        )
        self._values_by_file_name = values_by_file_name

    def _read_blob_values(self, state, batch_row_ids):
        values = self._values_by_file_name[state.file.file_name]
        return {
            row_id: values[pos]
            for pos, row_id in self._selected_positions_and_row_ids(
                state, batch_row_ids
            )
        }


def _file(name, first_row_id, row_count, max_sequence_number):
    empty_row = GenericRow([], [])
    return DataFileMeta(
        file_name=name,
        file_size=1,
        row_count=row_count,
        min_key=empty_row,
        max_key=empty_row,
        key_stats=SimpleStats.empty_stats(),
        value_stats=SimpleStats.empty_stats(),
        min_sequence_number=max_sequence_number,
        max_sequence_number=max_sequence_number,
        schema_id=0,
        level=0,
        extra_files=[],
        first_row_id=first_row_id,
    )


class DataEvolutionDeletionVectorTest(unittest.TestCase):
    def test_dedicated_group_ignores_other_groups_deletion_vector(self):
        reader = object.__new__(DataEvolutionSplitRead)
        reader.deletion_file_readers = {"normal.parquet": BitmapDeletionVector}
        self.assertIsNone(reader._read_deletion_vector([_file("image.blob", 0, 2, 1)]))

    def test_retrieve_anchor_file_uses_oldest_normal_file(self):
        files = [
            _file("field-2.blob", 0, 5, 1),
            _file("normal-b.parquet", 0, 5, 1),
            _file("normal-a.parquet", 0, 5, 1),
            _file("newer.parquet", 0, 5, 2),
        ]

        self.assertEqual("normal-a.parquet", retrieve_anchor_file(files).file_name)

    def test_data_evolution_merged_row_count_subtracts_deletion_vectors(self):
        split = DataSplit(
            files=[
                _file("anchor-0.parquet", 0, 5, 1),
                _file("blob-0.blob", 0, 5, 2),
                _file("anchor-5.parquet", 5, 5, 3),
            ],
            partition=GenericRow([], []),
            bucket=0,
            raw_convertible=False,
            data_deletion_files=[
                DeletionFile("dv", 0, 1, cardinality=2),
                None,
                DeletionFile("dv", 1, 1, cardinality=1),
            ],
        )

        self.assertEqual(7, split.merged_row_count())

    def test_data_evolution_merged_row_count_unknown_without_cardinality(self):
        split = DataSplit(
            files=[_file("anchor.parquet", 0, 5, 1)],
            partition=GenericRow([], []),
            bucket=0,
            raw_convertible=False,
            data_deletion_files=[DeletionFile("dv", 0, 1, cardinality=None)],
        )

        self.assertIsNone(split.merged_row_count())

    def test_apply_deletion_vector_reader_uses_mapped_deletion_vector(self):
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(12)
        mapped_dv = PositionMappedDeletionVector(
            deletion_vector,
            file_offset=10,
            row_positions=[0, 2, 4],
        )

        reader = ApplyDeletionVectorReader(
            _OneBatchReader([0, 2, 4]),
            mapped_dv,
        )

        batch = reader.read_arrow_batch()
        self.assertEqual([0, 4], batch.column(0).to_pylist())
        self.assertTrue(reader.deletion_vector().is_deleted(1))
        self.assertFalse(reader.deletion_vector().is_deleted(2))

    def test_append_sliced_reader_maps_positions_to_original_file_offsets(self):
        file = _file("slice.parquet", 0, 10, 1)
        data_split = DataSplit(
            files=[file],
            partition=GenericRow([], []),
            bucket=0,
            raw_convertible=True,
            data_deletion_files=None,
        )
        sliced_split = SlicedSplit(
            data_split,
            {"slice.parquet": (5, 10)},
        )
        split_read = RawFileSplitRead.__new__(RawFileSplitRead)
        split_read.split = sliced_split
        split_read._get_final_read_data_fields = Mock(return_value=[])
        split_read.file_reader_supplier = Mock(
            return_value=_OneBatchReader([5, 6, 7, 8, 9])
        )
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(7)

        reader = split_read.raw_reader_supplier(
            file,
            dv_factory=lambda: deletion_vector,
        )

        self.assertEqual(
            [5, 6, 8, 9],
            reader.read_arrow_batch().column(0).to_pylist(),
        )
        self.assertIsNone(reader.read_arrow_batch())

    def test_append_indexed_ranges_cross_file_boundary_and_map_dv_positions(self):
        first = _file("first.parquet", None, 5, 1)
        second = _file("second.parquet", None, 4, 1)
        self.assertEqual(
            _split_local_row_ranges_by_file(
                [first, second],
                [Range(3, 4), Range(5, 7)],
            ),
            {
                "first.parquet": [Range(3, 4)],
                "second.parquet": [Range(0, 2)],
            },
        )

        data_split = DataSplit(
            files=[first, second],
            partition=GenericRow([], []),
            bucket=0,
            raw_convertible=True,
            data_deletion_files=None,
        )
        indexed = IndexedSplit(data_split, [Range(3, 4), Range(5, 7)])
        split_read = RawFileSplitRead.__new__(RawFileSplitRead)
        split_read.split = indexed.data_split()
        split_read._physical_row_ranges = _split_local_row_ranges_by_file(
            indexed.files, indexed.row_ranges())
        split_read._get_final_read_data_fields = Mock(return_value=[])
        split_read.file_reader_supplier = Mock(
            return_value=_OneBatchReader([0, 1, 2])
        )
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(1)

        reader = split_read.raw_reader_supplier(
            second,
            dv_factory=lambda: deletion_vector,
        )

        self.assertEqual([0, 2], reader.read_arrow_batch().column(0).to_pylist())
        split_read.file_reader_supplier.assert_called_once_with(
            file=second,
            for_merge_read=False,
            read_fields=[],
            row_tracking_enabled=True,
            physical_row_ranges=[Range(0, 2)],
        )

    def test_row_tracked_append_ranges_map_global_row_ids(self):
        first = _file("first.parquet", 100, 5, 1)
        second = _file("second.parquet", 200, 4, 1)

        self.assertEqual(
            _row_ranges_by_file(
                [first, second],
                [Range(103, 104), Range(200, 202)],
                ranges_use_row_ids=True,
            ),
            {
                "first.parquet": [Range(3, 4)],
                "second.parquet": [Range(0, 2)],
            },
        )

        second.first_row_id = None
        with self.assertRaisesRegex(ValueError, "missing first_row_id"):
            _row_ranges_by_file(
                [first, second],
                [Range(103, 104)],
                ranges_use_row_ids=True,
            )

    def test_data_evolution_merge_reader_handles_fully_deleted_file(self):
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(0)
        deletion_vector.delete(1)

        field_reader = MergeAllBatchReader([
            lambda: ApplyDeletionVectorReader(
                _OneBatchReader([0, 1]),
                deletion_vector,
            )
        ])
        reader = DataEvolutionMergeReader(
            row_offsets=[0],
            field_offsets=[0],
            readers=[field_reader],
            schema=pa.schema([pa.field("v", pa.int64())]),
        )

        self.assertIsNone(reader.read_arrow_batch())

    def test_blob_fallback_batch_reader_applies_deletion_vector(self):
        files = [
            _file("blob-old.blob", 0, 5, 1),
            _file("blob-new.blob", 0, 5, 2),
        ]
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(1)
        deletion_vector.delete(4)

        reader = _BlobFallbackBatchReaderForTest(
            files,
            {
                "blob-old.blob": [
                    BlobData(b"old-0"),
                    BlobData(b"old-1"),
                    BlobData(b"old-2"),
                    BlobData(b"old-3"),
                    BlobData(b"old-4"),
                ],
                "blob-new.blob": [
                    Blob.PLACE_HOLDER,
                    BlobData(b"new-1"),
                    BlobData(b"new-2"),
                    Blob.PLACE_HOLDER,
                    BlobData(b"new-4"),
                ],
            },
            deletion_vector=(Range(0, 4), deletion_vector),
        )

        batch = reader.read_arrow_batch()
        self.assertEqual(
            [b"old-0", b"new-2", b"old-3"],
            batch.column(0).to_pylist(),
        )
        self.assertIsNone(reader.read_arrow_batch())

    def test_blob_fallback_batch_reader_does_not_eof_on_row_id_gap(self):
        reader = _BlobFallbackBatchReaderForTest(
            [
                _file("blob-left.blob", 0, 1, 1),
                _file("blob-right.blob", 2, 1, 1),
            ],
            {
                "blob-left.blob": [BlobData(b"left")],
                "blob-right.blob": [BlobData(b"right")],
            },
            row_ranges=[Range(0, 2)],
            batch_size=1,
        )

        values = []
        for batch in iter(reader.read_arrow_batch, None):
            values.extend(batch.column(0).to_pylist())

        self.assertEqual([b"left", b"right"], values)

    def test_blob_fallback_batch_reader_skips_states_outside_batch(self):
        class _CountingBlobFallbackBatchReader(_BlobFallbackBatchReaderForTest):
            def __init__(self, files, values_by_file_name, batch_size):
                super().__init__(files, values_by_file_name, batch_size=batch_size)
                self.selected_calls = []

            def _selected_positions_and_row_ids(self, state, batch_row_ids):
                self.selected_calls.append(
                    (state.file.file_name, list(batch_row_ids))
                )
                return BlobFallbackBatchReader._selected_positions_and_row_ids(
                    state, batch_row_ids
                )

        reader = _CountingBlobFallbackBatchReader(
            [
                _file("blob-0.blob", 0, 1, 1),
                _file("blob-10.blob", 10, 1, 1),
                _file("blob-20.blob", 20, 1, 1),
            ],
            {
                "blob-0.blob": [BlobData(b"0")],
                "blob-10.blob": [BlobData(b"10")],
                "blob-20.blob": [BlobData(b"20")],
            },
            batch_size=1,
        )
        try:
            self.assertEqual([b"0"], reader.read_arrow_batch().column(0).to_pylist())
            self.assertEqual([("blob-0.blob", [0])], reader.selected_calls)

            self.assertEqual([b"10"], reader.read_arrow_batch().column(0).to_pylist())
            self.assertEqual(
                [("blob-0.blob", [0]), ("blob-10.blob", [10])],
                reader.selected_calls,
            )
        finally:
            reader.close()

    def test_disjoint_blob_sequences_visit_states_linearly(self):
        files = [_file(f"blob-{i}.blob", i * 2, 2, i + 1) for i in range(128)]
        values = {
            file.file_name: [BlobData(str(file.first_row_id + j).encode()) for j in range(2)]
            for file in files
        }
        reader = _BlobFallbackBatchReaderForTest(list(reversed(files)), values, batch_size=2)
        reader._state_overlaps_batch = Mock(wraps=reader._state_overlaps_batch)
        try:
            result = []
            for batch in iter(reader.read_arrow_batch, None):
                result.extend(batch.column(0).to_pylist())
            self.assertEqual([str(i).encode() for i in range(256)], result)
            self.assertLessEqual(reader._state_overlaps_batch.call_count, 2 * len(files))
        finally:
            reader.close()

    def test_disjoint_blob_sequences_preserve_selected_gaps_and_placeholders(self):
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(5)
        reader = _BlobFallbackBatchReaderForTest(
            [_file("right.blob", 5, 2, 3), _file("left.blob", 1, 2, 7)],
            {"left.blob": [BlobData(b"left"), Blob.PLACE_HOLDER],
             "right.blob": [BlobData(b"deleted"), None]},
            row_ranges=[Range(0, 2), Range(4, 7)],
            deletion_vector=(Range(0, 7), deletion_vector),
            batch_size=2,
            logical_ranges=[Range(0, 7)],
        )
        try:
            result = []
            for batch in iter(reader.read_arrow_batch, None):
                result.extend(batch.column(0).to_pylist())
            self.assertEqual([None, b"left", None, None, None, None], result)
        finally:
            reader.close()

    def test_blob_fallback_batch_reader_avoids_full_row_id_materialization(self):
        class _LazyBlobFallbackBatchReaderForTest(BlobFallbackBatchReader):
            def _read_blob_values(self, state, batch_row_ids):
                return {
                    row_id: BlobData(str(row_id).encode("utf-8"))
                    for row_id in batch_row_ids
                }

        reader = _LazyBlobFallbackBatchReaderForTest(
            [(_file("large.blob", 0, 1_000_000, 1), lambda: None)],
            "blob_col",
            pa.binary(),
            batch_size=2,
        )
        try:
            self.assertNotIn("_target_row_ids", reader.__dict__)
            for state in reader._file_states:
                self.assertFalse(hasattr(state, "selected_row_ids"))
                self.assertFalse(hasattr(state, "row_id_to_pos"))
                self.assertFalse(hasattr(state, "reader_uses_selected_positions"))

            batch = reader.read_arrow_batch()
            self.assertEqual([b"0", b"1"], batch.column(0).to_pylist())
        finally:
            reader.close()

    def test_blob_fallback_batch_reader_advances_sparse_range_cursor(self):
        reader = _BlobFallbackBatchReaderForTest(
            [_file("sparse.blob", 0, 100, 1)],
            {
                "sparse.blob": [
                    BlobData(b"0"),
                    BlobData(b"10"),
                    BlobData(b"20"),
                    BlobData(b"30"),
                ],
            },
            row_ranges=[Range(0, 0), Range(10, 10), Range(20, 20), Range(30, 30)],
            batch_size=2,
        )
        try:
            state = reader._file_states[0]

            first = reader.read_arrow_batch()
            self.assertEqual([b"0", b"10"], first.column(0).to_pylist())
            self.assertEqual(1, state.selected_range_index)
            self.assertEqual(1, state.selected_position_base)

            second = reader.read_arrow_batch()
            self.assertEqual([b"20", b"30"], second.column(0).to_pylist())
            self.assertEqual(3, state.selected_range_index)
            self.assertEqual(3, state.selected_position_base)
            self.assertIsNone(reader.read_arrow_batch())
        finally:
            reader.close()

    def test_data_evolution_merge_reader_aligns_blob_with_row_ranges_and_dv(self):
        row_ranges = [Range(1, 4)]
        deletion_vector = BitmapDeletionVector()
        deletion_vector.delete(2)
        deletion_vector.delete(4)

        normal_reader = ApplyDeletionVectorReader(
            _OneBatchReader([1, 2, 3, 4]),
            PositionMappedDeletionVector(
                deletion_vector,
                file_offset=0,
                row_positions=[1, 2, 3, 4],
            ),
        )
        blob_reader = _BlobFallbackBatchReaderForTest(
            [
                _file("blob-old.blob", 0, 6, 1),
                _file("blob-new.blob", 0, 6, 2),
            ],
            {
                "blob-old.blob": [
                    BlobData(b"old-1"),
                    BlobData(b"old-2"),
                    BlobData(b"old-3"),
                    BlobData(b"old-4"),
                ],
                "blob-new.blob": [
                    Blob.PLACE_HOLDER,
                    BlobData(b"new-2"),
                    BlobData(b"new-3"),
                    BlobData(b"new-4"),
                ],
            },
            row_ranges=row_ranges,
            deletion_vector=(Range(0, 5), deletion_vector),
        )
        reader = DataEvolutionMergeReader(
            row_offsets=[0, 1],
            field_offsets=[0, 0],
            readers=[normal_reader, blob_reader],
            schema=pa.schema([pa.field("id", pa.int64()), pa.field("blob_col", pa.binary())]),
        )

        batch = reader.read_arrow_batch()
        self.assertEqual([1, 3], batch.column(0).to_pylist())
        self.assertEqual([b"old-1", b"new-3"], batch.column(1).to_pylist())
        self.assertIsNone(reader.read_arrow_batch())


if __name__ == "__main__":
    unittest.main()
