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

import collections
from itertools import islice
from typing import Callable, Dict, Iterator, List, Optional, Tuple

import pyarrow as pa
from pyarrow import RecordBatch

from pypaimon.execution.python.read.reader.field_bunch import FieldBunch
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.utils.arrow_utils import as_blob_data, is_blob_data, zero_column_batch
from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.table.row.blob import Blob
from pypaimon.table.special_fields import SpecialFields
from pypaimon.utils.range import Range

from pypaimon.execution.python.read.batches import _MAX_ARROW_OFFSET, _batch_offset_usage


class _BlobFileState:

    def __init__(
        self,
        file: DataFileMeta,
        supplier: Callable,
        selected_ranges: List[Range],
    ):
        self.file = file
        self.supplier = supplier
        self.selected_ranges = selected_ranges
        self.selected_count = sum(row_range.count() for row_range in selected_ranges)
        self.reader = None
        self.reader_initialized = False
        self.selected_range_index = 0
        self.selected_position_base = 0


class ConcatBatchReader(RecordBatchReader):

    def __init__(self, reader_suppliers: List[Callable], file_io=None,
                 blob_field_indices=None, vector_field_indices=None,
                 descriptor_field_indices=None,
                 blob_view_lookup=None):
        self.queue: collections.deque[Callable] = collections.deque(reader_suppliers)
        self.current_reader: Optional[RecordBatchReader] = None
        self.file_io = file_io
        self.blob_field_indices = blob_field_indices
        self.descriptor_field_indices = descriptor_field_indices
        self.blob_view_lookup = blob_view_lookup
        self.vector_field_indices = vector_field_indices

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        while True:
            if self.current_reader is not None:
                batch = self.current_reader.read_arrow_batch()
                if batch is not None:
                    return batch
                self.current_reader.close()
                self.current_reader = None
            elif self.queue:
                supplier = self.queue.popleft()
                self.current_reader = supplier()
            else:
                return None

    def close(self) -> None:
        if self.current_reader:
            self.current_reader.close()
            self.current_reader = None
        self.queue.clear()


class MergeAllBatchReader(RecordBatchReader):
    """
    Read multiple suppliers as one bounded stream.

    Small input batches are combined up to ``batch_size`` without allowing one
    output batch to exceed Arrow's 32-bit offset limit.
    """

    def __init__(self, reader_suppliers: List[Callable], batch_size: int = 1024):
        self._reader = ConcatBatchReader(reader_suppliers)
        self._remainder: Optional[RecordBatch] = None
        self._batch_size = max(1, batch_size)

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        batches = []
        num_rows = 0
        offset_usage = {}
        while True:
            batch = self._remainder
            self._remainder = None
            if batch is None:
                batch = self._reader.read_arrow_batch()
            if batch is None:
                break
            if batch.num_rows == 0:
                continue

            # Do not combine reference and materialized-payload batches: one
            # schema marker cannot describe two different BLOB representations.
            if batches and not batch.schema.equals(batches[0].schema, check_metadata=True):
                self._remainder = batch
                break
            take = min(batch.num_rows, self._batch_size - num_rows)
            piece = batch.slice(0, take)
            piece_usage = _batch_offset_usage(piece)
            if batches and any(
                    offset_usage.get(path, 0) + value > _MAX_ARROW_OFFSET
                    for path, value in piece_usage.items()):
                self._remainder = batch
                break

            batches.append(piece)
            num_rows += take
            for path, value in piece_usage.items():
                offset_usage[path] = offset_usage.get(path, 0) + value
            if take < batch.num_rows:
                self._remainder = batch.slice(take)
            if num_rows == self._batch_size or any(
                    value >= _MAX_ARROW_OFFSET
                    for value in offset_usage.values()):
                break

        if not batches:
            return None
        if len(batches) == 1:
            return batches[0]

        columns = [
            pa.concat_arrays([batch.column(i) for batch in batches])
            for i in range(batches[0].num_columns)
        ]
        if not columns:
            return zero_column_batch(num_rows, batches[0].schema.metadata)
        return pa.RecordBatch.from_arrays(columns, schema=batches[0].schema)

    def close(self) -> None:
        self._remainder = None
        self._reader.close()


class DataEvolutionMergeReader(RecordBatchReader):
    """
    This is a union reader which contains multiple inner readers, Each reader is responsible for reading one file.

    This reader, assembling multiple reader into one big and great reader, will merge the batches from all readers.

    For example, if rowOffsets is {0, 2, 0, 1, 2, 1} and fieldOffsets is {0, 0, 1, 1, 1, 0}, it means:
     - The first field comes from batch0, and it is at offset 0 in batch0.
     - The second field comes from batch2, and it is at offset 0 in batch2.
     - The third field comes from batch0, and it is at offset 1 in batch0.
     - The fourth field comes from batch1, and it is at offset 1 in batch1.
     - The fifth field comes from batch2, and it is at offset 1 in batch2.
     - The sixth field comes from batch1, and it is at offset 0 in batch1.
    """

    def __init__(
        self,
        row_offsets: List[int],
        field_offsets: List[int],
        readers: List[Optional[RecordBatchReader]],
        schema: pa.Schema,
    ):
        if row_offsets is None:
            raise ValueError("Row offsets must not be null")
        if field_offsets is None:
            raise ValueError("Field offsets must not be null")
        if len(row_offsets) != len(field_offsets):
            raise ValueError("Row offsets and field offsets must have the same length")
        if not row_offsets:
            raise ValueError("Row offsets must not be empty")
        if not readers or len(readers) < 1:
            raise ValueError("Readers should be more than 0")
        self.row_offsets = row_offsets
        self.field_offsets = field_offsets
        self.readers = readers
        self.schema = schema
        self._buffers: List[Optional[RecordBatch]] = [None] * len(readers)

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        batches: List[Optional[RecordBatch]] = [None] * len(self.readers)
        for i, reader in enumerate(self.readers):
            if reader is not None:
                if self._buffers[i] is not None:
                    batches[i] = self._buffers[i]
                    self._buffers[i] = None
                else:
                    batch = reader.read_arrow_batch()
                    while batch is not None and batch.num_rows == 0:
                        batch = reader.read_arrow_batch()
                    batches[i] = batch
            else:
                batches[i] = None

        if not any(b is not None for b in batches):
            return None

        min_rows = min(b.num_rows for b in batches if b is not None)
        columns = []
        fields = list(self.schema)
        for i in range(len(self.row_offsets)):
            batch_index = self.row_offsets[i]
            field_index = self.field_offsets[i]
            if batch_index >= 0 and batches[batch_index] is not None:
                columns.append(batches[batch_index].column(field_index).slice(0, min_rows))
                if is_blob_data(batches[batch_index].schema.field(field_index)):
                    fields[i] = as_blob_data(fields[i])
            else:
                columns.append(pa.nulls(min_rows, type=self.schema.field(i).type))

        for i in range(len(self.readers)):
            if batches[i] is not None and batches[i].num_rows > min_rows:
                self._buffers[i] = batches[i].slice(min_rows, batches[i].num_rows - min_rows)

        return pa.RecordBatch.from_arrays(
            columns, schema=pa.schema(fields, metadata=self.schema.metadata))

    def close(self) -> None:
        try:
            self._buffers = [None] * len(self.readers)
            for reader in self.readers:
                if reader is not None:
                    reader.close()
        except Exception as e:
            raise IOError("Failed to close inner readers") from e


class DataEvolutionRangeMergeReader(RecordBatchReader):
    """Merge successive row ranges while keeping each source reader open across its ranges."""

    def __init__(self, suppliers: Dict[FieldBunch, Callable[[], RecordBatchReader]],
                 ranges: List[Tuple[int, List[Optional[Tuple[FieldBunch, int]]]]],
                 schema: pa.Schema, batch_size: int,
                 system_columns: Optional[Dict[str, Iterator[int]]] = None,
                 partition_values: Optional[Dict[str, pa.Scalar]] = None):
        self._partition_values = partition_values or {}
        self._system_columns = system_columns or {}
        self._suppliers = suppliers
        self._ranges = iter(ranges)
        self._schema = schema
        self._batch_size = max(1, batch_size)
        self._readers = {}
        self._buffers = {}
        self._source_rows = collections.Counter()
        for count, columns in ranges:
            for source in {column[0] for column in columns if column is not None}:
                self._source_rows[source] += count
        self._remaining = 0

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        if not self._remaining:
            segment = next(self._ranges, None)
            if segment is None:
                return None
            self._remaining, self._columns = segment
            self._sources = {column[0] for column in self._columns if column is not None}

        count = min(self._remaining, self._batch_size)
        for source in self._sources:
            if source not in self._readers:
                self._readers[source] = self._suppliers.pop(source)()
            batch = self._buffers.get(source)
            while batch is None or batch.num_rows == 0:
                batch = self._readers[source].read_arrow_batch()
                if batch is None:
                    raise ValueError("Data evolution source ended before its selected rows were read.")
            self._buffers[source] = batch
            count = min(count, batch.num_rows)

        fields = list(self._schema)
        arrays = []
        for i, column in enumerate(self._columns):
            if fields[i].name in self._system_columns:
                arrays.append(pa.array(islice(self._system_columns[fields[i].name], count), type=fields[i].type))
            elif fields[i].name in self._partition_values:
                arrays.append(pa.repeat(self._partition_values[fields[i].name], count))
            elif column is None:
                arrays.append(pa.nulls(count, type=fields[i].type))
            else:
                source, position = column
                batch = self._buffers[source]
                arrays.append(batch.column(position).slice(0, count))
                if is_blob_data(batch.schema.field(position)):
                    fields[i] = as_blob_data(fields[i])

        for source in self._sources:
            batch = self._buffers.pop(source)
            self._source_rows[source] -= count
            if self._source_rows[source] == 0:
                self._readers.pop(source).close()
            elif count < batch.num_rows:
                self._buffers[source] = batch.slice(count)
        self._remaining -= count
        if not fields:
            return zero_column_batch(count, self._schema.metadata)
        return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=self._schema.metadata))

    def close(self) -> None:
        self._buffers.clear()
        readers = list(self._readers.values())
        self._readers.clear()
        self._suppliers.clear()
        failure = None
        for reader in readers:
            try:
                reader.close()
            except Exception as error:
                failure = failure or error
        if failure is not None:
            raise IOError("Failed to close data evolution source readers") from failure


class BlobFallbackBatchReader(RecordBatchReader):
    """Resolve blob placeholders by falling back through older blob versions."""

    def __init__(self, file_reader_suppliers: List[Tuple[DataFileMeta, Callable]],
                 field_name: str, output_type, row_ranges: Optional[List[Range]] = None,
                 blob_as_descriptor: bool = False, deletion_vector=None, batch_size: int = 1024,
                 blob_parallelism: int = 1,
                 logical_ranges: Optional[List[Range]] = None, include_sequence: bool = False):
        self._file_reader_suppliers = file_reader_suppliers
        self._field_name = field_name
        self._output_type = output_type
        self._row_ranges = Range.sort_and_merge_overlap(row_ranges) if row_ranges else None
        self._logical_ranges = (
            Range.sort_and_merge_overlap(logical_ranges)
            if logical_ranges is not None else None
        )
        self._blob_as_descriptor = blob_as_descriptor
        self._is_array_blob = pa.types.is_list(output_type) or pa.types.is_large_list(output_type)
        self._is_map_blob = pa.types.is_map(output_type)
        self._include_sequence = include_sequence
        self._sequence_only = include_sequence and field_name == SpecialFields.SEQUENCE_NUMBER.name
        if deletion_vector is None:
            self._deletion_vector_range = None
            self._deletion_vector = None
        else:
            self._deletion_vector_range, self._deletion_vector = deletion_vector
        self._returned = False
        self._batch_size = max(1, batch_size)
        self._blob_parallelism = max(1, blob_parallelism)
        self._file_io = None
        self._target_ranges = self._compute_target_ranges()
        self._target_range_index = 0
        self._next_row_id = (
            self._target_ranges[0].from_
            if self._target_ranges
            else None
        )
        self._file_states = []
        for file, supplier in self._file_reader_suppliers:
            selected_ranges = self._selected_ranges(file)
            if selected_ranges:
                self._file_states.append(_BlobFileState(file, supplier, selected_ranges))

        ordered_states = sorted(self._file_states, key=lambda state: state.file.first_row_id)
        self._disjoint = all(
            left.file.row_id_range().to < right.file.first_row_id
            for left, right in zip(ordered_states, ordered_states[1:])
        )
        if self._disjoint:
            self._file_states = ordered_states
        self._first_active_state = 0

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        batch_row_ids = self._next_batch_row_ids()
        if not batch_row_ids:
            return None

        resolve_blobs_concurrently = (
            self._blob_parallelism > 1 and not self._blob_as_descriptor
        )
        groups: Dict[int, Dict[int, Optional[Tuple[object, int]]]] = {}

        batch_first = batch_row_ids[0]
        batch_last = batch_row_ids[-1]
        for state_index in range(self._first_active_state, len(self._file_states)):
            state = self._file_states[state_index]
            if self._disjoint and state.file.first_row_id > batch_last:
                break
            if not self._state_overlaps_batch(state, batch_first, batch_last):
                if self._disjoint:
                    if state.selected_range_index < len(state.selected_ranges):
                        break
                    self._first_active_state = state_index + 1
                continue
            blob_values = self._read_blob_values(state, batch_row_ids)
            if not blob_values:
                continue
            # Disjoint files have no competing versions. A single group avoids
            # looking through unrelated sequences for every output row.
            sequence = state.file.max_sequence_number
            group = groups.setdefault(0 if self._disjoint else sequence, {})
            if resolve_blobs_concurrently and self._file_io is None:
                self._file_io = state.reader._file_io
            for row_id, blob in blob_values.items():
                if row_id in group:
                    raise ValueError(
                        "Blob files within the same max sequence should not overlap."
                    )
                if blob is Blob.PLACE_HOLDER or blob is Blob.ARRAY_PLACE_HOLDER or blob is Blob.MAP_PLACE_HOLDER:
                    # A placeholder inherits the older value and its sequence.
                    group[row_id] = None
                elif blob is None or self._sequence_only:
                    group[row_id] = (None, sequence)
                elif self._is_map_blob:
                    group[row_id] = (blob if resolve_blobs_concurrently else self._map_value_for_arrow(blob), sequence)
                elif self._is_array_blob:
                    value = blob if resolve_blobs_concurrently else self._array_value_for_arrow(blob)
                    group[row_id] = (value, sequence)
                else:
                    if self._blob_as_descriptor:
                        group[row_id] = (blob.to_descriptor().serialize(), sequence)
                    elif resolve_blobs_concurrently:
                        # Keep values lazy until fallback selects the newest
                        # non-placeholder version for each row. Otherwise older
                        # overridden BLOB versions would be read unnecessarily.
                        group[row_id] = (blob, sequence)
                    else:
                        group[row_id] = (blob.to_data(), sequence)
            if state.selected_range_index >= len(state.selected_ranges):
                self._close_state_reader(state)

        groups_by_sequence = [
            groups[sequence]
            for sequence in sorted(groups.keys(), reverse=True)
        ]
        result = []
        sequences = []
        for row_id in batch_row_ids:
            for group in groups_by_sequence:
                candidate = group.get(row_id)
                if candidate is not None:
                    value, sequence = candidate
                    break
            else:
                value, sequence = None, -1
            if not self._sequence_only:
                result.append(value)
            if self._include_sequence:
                sequences.append(sequence)

        arrays, names = [], []
        if not self._sequence_only:
            if resolve_blobs_concurrently:
                result = self._resolve_selected_blobs(result)
            arrays.append(pa.array(result, type=self._output_type))
            names.append(self._field_name)
        if self._include_sequence:
            arrays.append(pa.array(sequences, type=pa.int64()))
            names.append(SpecialFields.SEQUENCE_NUMBER.name)
        return pa.RecordBatch.from_arrays(arrays, names=names)

    def _array_value_for_arrow(self, blob_array):
        result = []
        for blob in blob_array:
            if blob is None:
                result.append(None)
            elif self._blob_as_descriptor:
                result.append(blob.to_descriptor().serialize())
            else:
                result.append(blob.to_data())
        return result

    def _map_value_for_arrow(self, blob_map):
        if None in blob_map:
            raise ValueError(
                "MAP<X, BLOB> with null keys cannot be converted to a PyArrow Map."
            )
        result = []
        for key, blob in blob_map.items():
            if blob is None:
                value = None
            elif self._blob_as_descriptor:
                value = blob.to_descriptor().serialize()
            else:
                value = blob.to_data()
            result.append((key, value))
        return result

    def _resolve_selected_blobs(self, values: List[object]) -> List[object]:
        """Materialize selected scalar, array, or map BLOBs with the shared FileIO."""
        resolved = []
        indexed_blobs: List[Tuple[int, object, Blob]] = []
        for row_index, value in enumerate(values):
            if self._is_map_blob:
                if value is None:
                    resolved.append(None)
                    continue
                if None in value:
                    raise ValueError(
                        "MAP<X, BLOB> with null keys cannot be converted to a PyArrow Map."
                    )
                map_values = []
                for entry_index, (key, blob) in enumerate(value.items()):
                    map_values.append((key, None))
                    if blob is not None:
                        indexed_blobs.append((row_index, entry_index, blob))
                resolved.append(map_values)
            elif self._is_array_blob:
                if value is None:
                    resolved.append(None)
                    continue
                array_values = []
                for element_index, blob in enumerate(value):
                    if blob is None:
                        array_values.append(None)
                    else:
                        array_values.append(None)
                        indexed_blobs.append((row_index, element_index, blob))
                resolved.append(array_values)
            elif isinstance(value, Blob):
                resolved.append(None)
                indexed_blobs.append((row_index, None, value))
            else:
                resolved.append(value)

        if not indexed_blobs:
            return resolved

        bodies = self._file_io.read_blobs_concurrent(
            [blob for _, _, blob in indexed_blobs], self._blob_parallelism)
        for (row_index, slot, _), body in zip(indexed_blobs, bodies):
            if self._is_map_blob:
                key = resolved[row_index][slot][0]
                resolved[row_index][slot] = (key, body)
            elif slot is None:
                resolved[row_index] = body
            else:
                resolved[row_index][slot] = body
        return resolved

    def _compute_target_ranges(self) -> List[Range]:
        ranges = self._logical_ranges
        if ranges is None:
            ranges = Range.sort_and_merge_overlap([
                file.row_id_range()
                for file, _ in self._file_reader_suppliers
            ])
        if self._row_ranges is not None:
            ranges = Range.and_(ranges, self._row_ranges)
        return ranges

    def _selected_ranges(self, file: DataFileMeta) -> List[Range]:
        ranges = [file.row_id_range()]
        if self._row_ranges is not None:
            ranges = Range.and_(ranges, self._row_ranges)
        return ranges

    def _next_batch_row_ids(self) -> List[int]:
        batch_row_ids = []
        while (
            len(batch_row_ids) < self._batch_size
            and self._target_range_index < len(self._target_ranges)
        ):
            target_range = self._target_ranges[self._target_range_index]
            if self._next_row_id is None or self._next_row_id < target_range.from_:
                self._next_row_id = target_range.from_

            while (
                self._next_row_id <= target_range.to
                and len(batch_row_ids) < self._batch_size
            ):
                row_id = self._next_row_id
                self._next_row_id += 1
                if not self._is_deleted(row_id):
                    batch_row_ids.append(row_id)

            if self._next_row_id > target_range.to:
                self._target_range_index += 1
                self._next_row_id = (
                    self._target_ranges[self._target_range_index].from_
                    if self._target_range_index < len(self._target_ranges)
                    else None
                )

        return batch_row_ids

    def _is_deleted(self, row_id: int) -> bool:
        if self._deletion_vector is None:
            return False
        if not self._deletion_vector_range.contains(row_id):
            raise ValueError(
                f"Deletion vector range {self._deletion_vector_range} "
                f"should contain blob row id {row_id}."
            )
        return self._deletion_vector.is_deleted(
            row_id - self._deletion_vector_range.from_
        )

    def _state_overlaps_batch(
        self, state: _BlobFileState, batch_first: int, batch_last: int
    ) -> bool:
        selected_ranges = state.selected_ranges
        while (
            state.selected_range_index < len(selected_ranges)
            and selected_ranges[state.selected_range_index].to < batch_first
        ):
            state.selected_position_base += (
                selected_ranges[state.selected_range_index].count()
            )
            state.selected_range_index += 1
        if state.selected_range_index >= len(selected_ranges):
            # Batch row ids only move forward. Once the last selected range is
            # behind this batch, the reader can never be used again.
            self._close_state_reader(state)
            return False
        return selected_ranges[state.selected_range_index].from_ <= batch_last

    def _read_blob_values(
        self, state: _BlobFileState, batch_row_ids: List[int]
    ) -> Dict[int, object]:
        positions_and_row_ids = self._selected_positions_and_row_ids(
            state, batch_row_ids
        )
        if not positions_and_row_ids:
            return {}

        reader = self._reader_for_state(state)
        if reader is None:
            return {}

        read_values_at = getattr(reader, "read_values_at", None)
        if not callable(read_values_at):
            raise TypeError(
                "Blob fallback reader expects readers with read_values_at()."
            )
        blobs = read_values_at(
            [position for position, _ in positions_and_row_ids]
        )
        return {
            row_id: blob
            for (_, row_id), blob in zip(positions_and_row_ids, blobs)
        }

    @staticmethod
    def _selected_positions_and_row_ids(
        state: _BlobFileState, batch_row_ids: List[int]
    ) -> List[Tuple[int, int]]:
        selected_ranges = state.selected_ranges
        positions_and_row_ids = []
        for row_id in batch_row_ids:
            while (
                state.selected_range_index < len(selected_ranges)
                and selected_ranges[state.selected_range_index].to < row_id
            ):
                state.selected_position_base += (
                    selected_ranges[state.selected_range_index].count()
                )
                state.selected_range_index += 1
            if state.selected_range_index >= len(selected_ranges):
                break
            row_range = selected_ranges[state.selected_range_index]
            if row_range.from_ <= row_id <= row_range.to:
                positions_and_row_ids.append(
                    (
                        state.selected_position_base + row_id - row_range.from_,
                        row_id,
                    )
                )
        return positions_and_row_ids

    def _reader_for_state(self, state: _BlobFileState):
        if state.reader_initialized:
            return state.reader

        reader = state.supplier()
        if reader is None:
            state.reader_initialized = True
            return None
        actual_rows = (
            reader.record_count
            if hasattr(reader, "record_count")
            else len(reader.blob_lengths)
        )
        expected_rows = state.selected_count
        if actual_rows != expected_rows:
            reader.close()
            raise ValueError(
                "Blob fallback reader returned an unexpected row count "
                f"for {state.file.file_name}: expect {expected_rows}, got "
                f"{actual_rows}."
            )

        state.reader = reader
        state.reader_initialized = True
        return reader

    @staticmethod
    def _close_state_reader(state: _BlobFileState) -> None:
        reader = state.reader
        state.reader = None
        state.reader_initialized = False
        if reader is not None:
            reader.close()

    def close(self) -> None:
        for state in self._file_states:
            self._close_state_reader(state)
