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

from abc import abstractmethod
from functools import lru_cache
from itertools import repeat
from typing import TYPE_CHECKING, Iterator, Optional, Tuple, TypeVar

import pyarrow as pa
from packaging.version import parse
from pyarrow import RecordBatch, Table

from pypaimon.read.reader.iface.record_iterator import RecordIterator
from pypaimon.read.reader.iface.record_reader import RecordReader
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.table.row.offset_row import OffsetRow
from pypaimon.utils.arrow_utils import timestamp_from_ticks

T = TypeVar('T')

if TYPE_CHECKING:
    from polars import DataFrame as _PolarsDataFrame
else:
    # get_type_hints evaluates this forward reference only when the return type is requested.
    _PolarsDataFrame = "__import__('polars').DataFrame"


@lru_cache(maxsize=1)
def _legacy_polars():
    import polars

    return parse(polars.__version__) < parse('1.0')


def _polars_arrow_array(array):
    """Represent MAP as LIST<ROW<key, value>> without losing its null mask."""
    data_type = array.type
    if pa.types.is_struct(data_type):
        children = [_polars_arrow_array(array.field(i)) for i in range(data_type.num_fields)]
        fields = [field.with_type(child.type) for field, child in zip(data_type, children)]
        if pa.struct(fields) == data_type:
            return array
        return pa.StructArray.from_arrays(children, fields=fields, mask=array.is_null())
    if (pa.types.is_map(data_type) or pa.types.is_list(data_type)
            or pa.types.is_large_list(data_type) or pa.types.is_fixed_size_list(data_type)):
        if pa.types.is_map(data_type):
            keys, items = _polars_arrow_array(array.keys), _polars_arrow_array(array.items)
            fields = [data_type.key_field.with_type(keys.type), data_type.item_field.with_type(items.type)]
            child = pa.StructArray.from_arrays([keys, items], fields=fields)
            value = pa.field('entries', child.type, nullable=False)
        else:
            child = _polars_arrow_array(array.values)
            value = data_type.value_field.with_type(child.type)
        if pa.types.is_large_list(data_type):
            target = pa.large_list(value)
        elif pa.types.is_fixed_size_list(data_type):
            target = pa.list_(value, data_type.list_size)
        else:
            target = pa.list_(value)
        if target == data_type:
            return array
        if pa.types.is_fixed_size_list(data_type):
            child = child.slice(array.offset * data_type.list_size, len(array) * data_type.list_size)
            return pa.Array.from_buffers(target, len(array), [array.is_valid().buffers()[1]],
                                         null_count=array.null_count, children=[child])
        return pa.Array.from_buffers(target, len(array), array.buffers()[:data_type.num_buffers],
                                     null_count=array.null_count, offset=array.offset, children=[child])
    return array


def _polars_arrow_table(batch):
    arrays = [_polars_arrow_array(column) for column in batch.columns]
    schema = pa.schema([field.with_type(array.type) for field, array in zip(batch.schema, arrays)],
                       metadata=batch.schema.metadata)
    # Polars' direct MAP conversion turns null maps into empty lists. Arrow's
    # equivalent list representation preserves the parent bitmap, including
    # MAPs nested inside ROWs or arrays. Reuse buffers without relying on MAP
    # casts, which older supported Arrow releases do not provide.
    return Table.from_batches([batch]) if schema == batch.schema else Table.from_arrays(arrays, schema=schema)


class RecordBatchReader(RecordReader):
    """
    The reader that reads the pyarrow batches of records.
    """

    file_io = None
    blob_field_indices = None
    descriptor_field_indices = None
    blob_view_lookup = None
    vector_field_indices = None

    def _adopt_metadata(self, reader: "RecordBatchReader") -> None:
        self.file_io = reader.file_io
        self.blob_field_indices = reader.blob_field_indices
        self.descriptor_field_indices = getattr(
            reader, 'descriptor_field_indices', None)
        self.blob_view_lookup = getattr(reader, 'blob_view_lookup', None)
        self.vector_field_indices = reader.vector_field_indices

    @abstractmethod
    def read_arrow_batch(self) -> Optional[RecordBatch]:
        """
        Reads one batch. The method should return null when reaching the end of the input.
        """

    def return_batch_pos(self) -> int:
        """
        Returns the current batch position in the file.
        """

    def read_next_df(self) -> Optional[_PolarsDataFrame]:
        arrow_batch = self.read_arrow_batch()
        if arrow_batch is None:
            return None
        import polars

        # Older Polars versions accept Arrow Table but not RecordBatch.
        return polars.from_arrow(_polars_arrow_table(arrow_batch))

    def tuple_iterator(self) -> Optional[Iterator[tuple]]:
        batch = self.read_arrow_batch()
        if batch is None:
            return None
        return self._batch_rows(batch)[0]

    def read_batch(self) -> Optional[RecordIterator[InternalRow]]:
        batch = self.read_arrow_batch()
        if batch is None:
            return None
        rows, width = self._batch_rows(batch)
        return InternalRowWrapperIterator(
            rows, width, self.file_io,
            self.blob_field_indices, self.vector_field_indices,
            self.descriptor_field_indices, self.blob_view_lookup)

    @classmethod
    def _batch_rows(cls, batch: RecordBatch) -> Tuple[Iterator[tuple], int]:
        # Older Polars drops the row count when converting a zero-column table.
        if batch.num_columns == 0:
            return repeat((), batch.num_rows), 0
        import polars

        # Polars row iteration truncates timestamps to microseconds before key and sequence comparison.
        timestamps = cls._nanosecond_fields(batch.schema)
        if timestamps:
            columns = batch.columns
            for i, _, _ in timestamps:
                columns[i] = columns[i].cast(pa.int64())
            batch = RecordBatch.from_arrays(columns, names=batch.schema.names)
        table = _polars_arrow_table(batch)
        # Older Polars cannot materialize nested ROW, DECIMAL or binary arrays.
        # Polars 0.18 has iter_rows, but still loses null ROW values.
        if _legacy_polars() and any(pa.types.is_nested(f.type) for f in table.schema):
            if table.num_rows == 0:
                return iter(()), table.num_columns
            columns = []
            for i, field in enumerate(table.schema):
                if pa.types.is_nested(field.type):
                    columns.append(table.column(i).to_pylist())
                else:
                    # Preserve scalar row types and timezone behavior next to nested columns.
                    df = polars.from_arrow(table.select([i]))
                    columns.append([row[0] for row in cls._iter_df_rows(df)])
            rows, width = zip(*columns), table.num_columns
        else:
            df = polars.from_arrow(table)
            rows, width = cls._iter_df_rows(df), df.width
            if timestamps and width != table.num_columns:
                # Old Polars keeps the last column for each duplicate name.
                last_index = {name: i for i, name in enumerate(table.column_names)}
                positions = {last_index[name]: i for i, name in enumerate(df.columns)}
                timestamps = [(positions[i], name, typ) for i, name, typ in timestamps if i in positions]
        if timestamps:
            rows = (cls._restore_timestamps(row, timestamps) for row in rows)
        return rows, width

    @staticmethod
    def _nanosecond_fields(schema):
        return [(i, field.name, field.type) for i, field in enumerate(schema)
                if pa.types.is_timestamp(field.type) and field.type.unit == 'ns']

    @staticmethod
    def _restore_timestamps(row, timestamps, offset=0):
        values = list(row)
        for index, _, data_type in timestamps:
            pos = offset + index
            ticks = values[pos]
            if isinstance(ticks, int):
                values[pos] = timestamp_from_ticks(ticks, data_type)
        return tuple(values)

    @staticmethod
    def _iter_df_rows(df) -> Iterator[tuple]:
        iter_rows = getattr(df, "iter_rows", None)
        if iter_rows is not None:
            return iter_rows()
        # Older Polars exposes eager row iteration as rows().
        return iter(df.rows())


class InternalRowWrapperIterator(RecordIterator[InternalRow]):
    def __init__(self, iterator: Iterator[tuple], width: int,
                 file_io=None, blob_field_indices=None,
                 vector_field_indices=None,
                 descriptor_field_indices=None,
                 blob_view_lookup=None):
        self._iterator = iterator
        self._reused_row = OffsetRow(None, 0, width,
                                     file_io=file_io,
                                     blob_field_indices=blob_field_indices,
                                     vector_field_indices=vector_field_indices,
                                     descriptor_field_indices=descriptor_field_indices,
                                     blob_view_lookup=blob_view_lookup)

    def next(self) -> Optional[InternalRow]:
        row_tuple = next(self._iterator, None)
        if row_tuple is None:
            return None
        self._reused_row.replace(row_tuple)
        return self._reused_row


class RowPositionReader(RecordBatchReader):

    def __init__(self, data_reader: RecordBatchReader):
        self._data_reader = data_reader
        self._row_iterator = RowPositionRecordIterator()
        self.batch_pos = 0
        self._adopt_metadata(data_reader)

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        batch = self._data_reader.read_arrow_batch()
        if batch is None:
            return None
        self._refresh_blob_view_lookup(self._data_reader)
        self.batch_pos += batch.num_rows
        return batch

    def return_batch_pos(self) -> int:
        return self.batch_pos

    def tuple_iterator(self) -> Optional[RecordIterator]:
        return self._row_iterator.replace_iterator(self._data_reader.tuple_iterator())

    def close(self):
        self._data_reader.close()


class RowPositionRecordIterator(RecordIterator[tuple]):

    def __init__(self):
        self.reused_iterator: Optional[Iterator[tuple]] = None
        self.pos = -1

    def next(self) -> Optional[tuple]:
        row_tuple = next(self.reused_iterator, None)
        if row_tuple is None:
            return None
        self.pos += 1
        return row_tuple

    def return_pos(self) -> int:
        return self.pos

    def replace_iterator(self, iterator: Iterator[tuple]) -> Optional[RecordIterator[tuple]]:
        self.reused_iterator = iterator
        if self.reused_iterator is None:
            return None
        return self

    def __next__(self):
        return self.next()


class EmptyRecordBatchReader(RecordBatchReader):

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        return None

    def close(self):
        return None
