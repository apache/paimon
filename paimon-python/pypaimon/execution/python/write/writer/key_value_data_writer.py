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

from typing import List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.read.reader.deduplicate_merge_function import (DeduplicateMergeFunction)
from pypaimon.execution.python.read.reader.sparse_update_merge_function import sparse_update_metadata
from pypaimon.execution.python.common.table_options import ChangelogProducer, MergeEngine
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.execution.python.schema.default_value import convert_default_value
from pypaimon.execution.python.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind
from pypaimon.table.special_fields import SpecialFields
from pypaimon.execution.python.write.writer.data_writer import DataWriter
from pypaimon.execution.python.write.writer.write_buffer import WriteBuffer


_MAX_DELETE_RESET_STAGES = 32


def merge_seq_intervals(
    intervals: List[Tuple[tuple, tuple]]
) -> List[Tuple[tuple, tuple]]:
    """Merge overlapping closed sequence-field intervals into disjoint sorted order."""
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged = [ordered[0]]
    for lo, hi in ordered[1:]:
        prev_lo, prev_hi = merged[-1]
        if lo <= prev_hi:
            merged[-1] = (prev_lo, hi if hi > prev_hi else prev_hi)
        else:
            merged.append((lo, hi))
    return merged


def _comparable_seq_key(row_seq: tuple) -> tuple:
    """Tag each element with non-nullness so mixed None/value tuples compare."""
    return tuple((v is not None, v) for v in row_seq)


def _delete_zone_key(
    row_seq: tuple,
    delete_intervals: Optional[List[Tuple[tuple, tuple]]],
) -> tuple:
    """Partition sequence positions relative to external delete intervals.

    Positions strictly between delete intervals cannot cross an external
    delete and can fold together, while positions inside a delete interval or
    containing NULLs stay separated by sequence value.
    """
    if delete_intervals is None:
        return (1, _comparable_seq_key(row_seq))
    if not delete_intervals:
        return (0, None)
    if any(v is None for v in row_seq):
        return (3, _comparable_seq_key(row_seq))

    lo_idx = 0
    hi_idx = len(delete_intervals)
    while lo_idx < hi_idx:
        mid = (lo_idx + hi_idx) // 2
        if delete_intervals[mid][1] < row_seq:
            lo_idx = mid + 1
        else:
            hi_idx = mid
    if lo_idx < len(delete_intervals) and delete_intervals[lo_idx][0] <= row_seq:
        return (2 * lo_idx + 1, row_seq)
    return (2 * lo_idx, None)


class KeyValueDataWriter(DataWriter):
    """Data writer for primary key tables with system fields and sorting.

    Accumulates incoming batches in the write buffer without sorting or
    folding on the write path. Sort and ``MergeFunction``-based fold
    are deferred to flush time (``_flush_all``), where the result is
    roll-written into one or more data files. This enforces the LSM
    "PK unique within a file" invariant the read-side
    ``raw_convertible`` fast path relies on, while keeping per-write
    cost bounded.
    """

    # Conservative default for direct callers: assume external deletes may exist
    # anywhere; FileStoreWrite supplies per-bucket intervals from manifest stats.
    _restored_delete_seq_ranges = None
    _external_delete_seq_ranges = None
    _delete_seq_snapshot_id = 0
    _delete_range_refresher = None

    def __init__(self, table, partition, bucket, max_seq_number,
                 options=None, write_cols=None, merge_function=None,
                 changelog_producer=ChangelogProducer.NONE,
                 external_delete_seq_ranges=None,
                 delete_seq_snapshot_id=0,
                 delete_range_refresher=None):
        super().__init__(table, partition, bucket, max_seq_number,
                         options, write_cols, changelog_producer)
        # Defaults to deduplicate so direct callers (tests / future code
        # paths that don't go through FileStoreWrite) don't accidentally
        # skip the merge step entirely.
        self._merge_function = merge_function or DeduplicateMergeFunction()
        self._restored_delete_seq_ranges = (
            None if external_delete_seq_ranges is None
            else merge_seq_intervals(external_delete_seq_ranges)
        )
        self._external_delete_seq_ranges = (
            None if self._restored_delete_seq_ranges is None
            else list(self._restored_delete_seq_ranges)
        )
        self._delete_seq_snapshot_id = delete_seq_snapshot_id
        self._delete_range_refresher = delete_range_refresher
        self._sparse_value_schema = (
            PyarrowFieldParser.from_paimon_schema(table.fields)
            if self.options.get(py_options.MERGE_ENGINE) == MergeEngine.SPARSE_UPDATE else None)
        # Java's INPUT producer records every accepted input before the merge
        # engine folds equal keys. Changelog files have their own rolling and
        # metadata, independent of the data files produced by that fold.
        self._input_changelog_buffer = (
            WriteBuffer(self._merge_data)
            if changelog_producer == ChangelogProducer.INPUT
            and self._writes_changelog_before_merge() else None)

    def _writes_changelog_before_merge(self):
        return True

    def _process_data(self, data: pa.RecordBatch) -> pa.Table:
        # No sort here: sorting once at flush is strictly cheaper than
        # per-batch sort + a final global sort. The buffer ends up as a
        # concat of unsorted batches; ``_flush_all`` sorts it exactly
        # once before folding.
        enhanced_data = self._add_system_fields(data)
        result = pa.Table.from_batches([enhanced_data])
        if self._input_changelog_buffer is not None:
            self._input_changelog_buffer.append(result)
        return result

    def _merge_data(self, existing_data: pa.Table, new_data: pa.Table) -> pa.Table:
        # Plain concat. Sort + fold both run inside ``_flush_all`` so
        # N writes incur 1 sort instead of N sorts.
        return pa.concat_tables([existing_data, new_data])

    def prepare_commit(self) -> List[DataFileMeta]:
        if self._buffer.num_rows > 0 or self._has_pending_input_changelog():
            self._flush_all()
        # ``_flush_all`` empties the buffer, so super's prepare_commit just
        # returns ``committed_files``.
        return super().prepare_commit()

    def _check_and_roll_if_needed(self):
        # Buffer overflowed target_file_size: sort + fold + roll-write the whole
        # buffer as multiple files in one pass. Unlike the base class's slice
        # loop, a successful flush leaves no remainder -- it empties the buffer
        # outright. There is no row-count trigger here, and none is needed:
        # ``FileStoreWrite`` rejects target-file-row-num on primary key tables.
        if self._buffer.num_rows > 0 and self._buffer.nbytes > self.target_file_size:
            self._flush_all()

    def close(self):
        # Override the base ``close`` because its straight
        # ``_write_data_to_file`` of the whole buffer would land an unsorted,
        # un-folded table on disk -- violating the file-internal
        # PK-unique invariant. Route the final flush through
        # ``_flush_all`` so the contract holds even on the
        # close-without-prepare_commit path.
        try:
            if self._buffer.num_rows > 0 or self._has_pending_input_changelog():
                self._flush_all()
        except Exception as e:
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(
                "Exception occurs when closing writer. Cleaning up.",
                exc_info=e)
            self.abort()
            raise e
        finally:
            self._buffer.reset()

    def _flush_all(self) -> None:
        """Sort + fold the entire buffer, then roll-write as files.

        On return, the buffer is empty and every flushed chunk has been
        recorded in ``committed_files``. If a file write fails, the buffer is
        left holding exactly the rows no file has taken yet, so a retried
        flush neither loses nor duplicates them.
        """
        self._flush_input_changelog()
        pending = self._buffer.materialize()
        if pending is None or pending.num_rows == 0:
            self._buffer.reset()
            return
        self._refresh_external_delete_ranges()
        sorted_data = self._sort_by_primary_key(pending)
        stages = self._fold_pending_by_pk(sorted_data)
        if not stages:
            self._buffer.reset()
            return
        last_idx = len(stages) - 1
        for idx, stage in enumerate(stages):
            try:
                self._roll_write(stage, reset_on_finish=(idx == last_idx))
            except Exception:
                # Narrow the buffer once on failure so retries skip finished
                # chunks and stages without rebuilding the tail on every write.
                remaining = (
                    self._buffer.materialize() if self._buffer.num_rows > 0 else None
                )
                self._reset_remaining_buffer(remaining, stages[idx + 1:])
                raise

    def _has_pending_input_changelog(self):
        return self._input_changelog_buffer is not None and self._input_changelog_buffer.num_rows > 0

    def _flush_input_changelog(self):
        if not self._has_pending_input_changelog():
            return
        data = self._sort_by_primary_key(self._input_changelog_buffer.materialize())
        while data.num_rows:
            split_row = data.num_rows
            if data.nbytes > self.target_file_size:
                split_row = max(1, self._find_optimal_split_point(data, self.target_file_size))
            meta = self._write_changelog_file(
                data.slice(0, split_row), is_external=self.external_path_provider is not None)
            self.committed_changelog_files.append(meta)
            # Advance only after file and metadata are complete. A data-file
            # failure later must neither lose inputs nor write their logs twice.
            data = data.slice(split_row)
            self._input_changelog_buffer.reset(data if data.num_rows else None)

    def abort(self):
        super().abort()
        restored = getattr(self, '_restored_delete_seq_ranges', None)
        self._external_delete_seq_ranges = (
            None if restored is None else list(restored)
        )
        if self._input_changelog_buffer is not None:
            self._input_changelog_buffer.reset()

    def _reset_remaining_buffer(
        self,
        remaining: Optional[pa.Table],
        trailing_stages: Optional[List[pa.Table]],
    ) -> None:
        parts = []
        if remaining is not None and remaining.num_rows > 0:
            parts.append(remaining)
        if trailing_stages:
            for stage in trailing_stages:
                if stage.num_rows > 0:
                    parts.append(stage)
        if not parts:
            self._buffer.reset()
        elif len(parts) == 1:
            self._buffer.reset(parts[0])
        else:
            self._buffer.reset(pa.concat_tables(parts))

    def _refresh_external_delete_ranges(self) -> None:
        refresher = getattr(self, '_delete_range_refresher', None)
        if refresher is None or self._external_delete_seq_ranges is None:
            return
        if (not self._preserves_delete_reset()
                or not py_options.sequence_field(self.options)):
            return
        new_snap_id, added_ranges = refresher(self._delete_seq_snapshot_id)
        self._delete_seq_snapshot_id = new_snap_id
        if added_ranges is None:
            self._restored_delete_seq_ranges = None
            self._external_delete_seq_ranges = None
        elif added_ranges:
            if self._restored_delete_seq_ranges is not None:
                self._restored_delete_seq_ranges = merge_seq_intervals(
                    self._restored_delete_seq_ranges + added_ranges
                )
            self._external_delete_seq_ranges = merge_seq_intervals(
                self._external_delete_seq_ranges + added_ranges
            )

    def _record_flushed_deletes(self, chunk: pa.Table) -> None:
        ranges = getattr(self, '_external_delete_seq_ranges', None)
        if ranges is None or chunk.num_rows == 0 or not self._preserves_delete_reset():
            return
        seq_fields = py_options.sequence_field(self.options)
        if not seq_fields:
            return
        kind_col = chunk.column('_VALUE_KIND')
        if not pc.any(pc.equal(kind_col, RowKind.DELETE.value)).as_py():
            return
        kinds = kind_col.to_pylist()
        del_indices = [i for i, k in enumerate(kinds) if k == RowKind.DELETE.value]
        seq_cols = [chunk.column(f).take(del_indices).to_pylist() for f in seq_fields]
        del_seqs = [tuple(col[i] for col in seq_cols) for i in range(len(del_indices))]
        if any(v is None for seq in del_seqs for v in seq):
            self._external_delete_seq_ranges = None
            return
        self._external_delete_seq_ranges = merge_seq_intervals(
            ranges + [(min(del_seqs), max(del_seqs))]
        )

    def _write_chunk_and_track_deletes(self, chunk: pa.Table) -> None:
        self._write_data_to_file(chunk)
        self._record_flushed_deletes(chunk)

    def _roll_write(
        self,
        data: pa.Table,
        reset_on_finish: bool = True,
    ) -> None:
        """Write ``data`` as one or more files, each <= target_file_size.

        ``data`` is required to be PK-unique (the fold guarantees
        that), so any slice of it is also PK-unique -- splitting for
        size does not violate the LSM file-internal invariant.
        Reuses ``_find_optimal_split_point`` / ``_write_data_to_file``
        from the base class.

        Only if writing fails does the buffer get narrowed to the remaining
        unwritten rows, keeping the normal multi-stage path linear.
        """
        try:
            while data.num_rows > 0:
                if data.nbytes <= self.target_file_size:
                    self._write_chunk_and_track_deletes(data)
                    data = data.slice(0, 0)
                    break
                split_row = self._find_optimal_split_point(
                    data, self.target_file_size)
                if split_row <= 0:
                    # Single row already exceeds target_file_size; nothing
                    # to gain from further slicing, write it as-is.
                    self._write_chunk_and_track_deletes(data)
                    data = data.slice(0, 0)
                    break
                self._write_chunk_and_track_deletes(data.slice(0, split_row))
                data = data.slice(split_row)
        except Exception:
            self._reset_remaining_buffer(data, None)
            raise
        if reset_on_finish:
            self._buffer.reset()

    def _preserves_delete_reset(self) -> bool:
        from pypaimon.execution.python.read.reader.aggregation_merge_function import (
            AggregateMergeFunction,
        )
        from pypaimon.execution.python.read.reader.reducer_merge_function_wrapper import (
            ReducerMergeFunctionWrapper,
        )

        mf = self._merge_function
        if isinstance(mf, ReducerMergeFunctionWrapper):
            mf = mf.merge_function
        return isinstance(mf, AggregateMergeFunction) and mf._remove_record_on_delete

    def _fold_run(
        self,
        run: List[dict],
        pooled_kv: KeyValue,
        col_names: List[str],
    ) -> Optional[KeyValue]:
        self._merge_function.reset()
        for r in run:
            pooled_kv.replace(self._row_to_tuple(r, col_names))
            self._merge_function.add(pooled_kv)
        return self._merge_function.get_result()

    @staticmethod
    def _split_run_for_delete_reset(
        run: List[dict],
        kind_col: str,
        sequence_fields: List[str],
        delete_intervals: Optional[List[Tuple[tuple, tuple]]] = None,
    ) -> List[List[dict]]:
        # Without a user sequence field, _SEQUENCE_NUMBER increases across commits so no
        # committed file can hold a DELETE between rows of this batch. With sequence.field,
        # only sequence positions overlapping or straddling external deletes must stay apart.
        if sequence_fields and (delete_intervals is None or delete_intervals):
            seq_groups: List[List[dict]] = []
            cur_group: List[dict] = []
            cur_zone = None
            for row in run:
                row_seq = tuple(row[f] for f in sequence_fields)
                zone = _delete_zone_key(row_seq, delete_intervals)
                if cur_group and zone != cur_zone:
                    seq_groups.append(cur_group)
                    cur_group = []
                cur_group.append(row)
                cur_zone = zone
            if cur_group:
                seq_groups.append(cur_group)
        else:
            seq_groups = [run]

        segments: List[List[dict]] = []
        for group in seq_groups:
            split_idx = None
            if len(group) > 1:
                for k in range(len(group) - 2, -1, -1):
                    if group[k][kind_col] == RowKind.DELETE.value:
                        split_idx = k
                        break
            if split_idx is not None:
                segments.append(group[:split_idx + 1])
                segments.append(group[split_idx + 1:])
            else:
                segments.append(group)
        return segments

    def _fold_pending_by_pk(self, data: pa.Table) -> List[pa.Table]:
        n = data.num_rows
        if n < 2 and self._sparse_value_schema is None:
            # Single-row buffer cannot have duplicates; sidestep the
            # row-by-row pyarrow round-trip in the common streaming case.
            return [data] if n > 0 else []

        col_names = data.schema.names
        # ``to_pydict`` works on pyarrow >= 6 (Python 3.6 CI ships 6.0.1),
        # unlike ``to_pylist`` which only landed in pyarrow 7.
        col_dict = data.to_pydict()
        rows = [{name: col_dict[name][i] for name in col_names}
                for i in range(n)]
        key_arity = len(self.trimmed_primary_keys)
        # System fields sit at indices [key_arity, key_arity + 1] (the
        # _SEQUENCE_NUMBER and _VALUE_KIND columns added by
        # _add_system_fields). Everything to the right is the value side.
        value_arity = len(col_names) - key_arity - 2
        kind_col = col_names[key_arity + 1]

        # Pool one ``KeyValue`` for the whole fold.
        pooled_kv = KeyValue(key_arity, value_arity)
        preserve_reset = self._preserves_delete_reset()
        sequence_fields = (
            py_options.sequence_field(self.options) if preserve_reset else []
        )
        delete_intervals = getattr(self, '_external_delete_seq_ranges', None)

        per_key_folded: List[List[dict]] = []
        i = 0
        while i < n:
            j = i
            first_key = self._key_tuple(rows[i], col_names, key_arity)
            while j < n and \
                    self._key_tuple(rows[j], col_names, key_arity) == first_key:
                j += 1
            run = rows[i:j]
            segments = (
                self._split_run_for_delete_reset(
                    run, kind_col, sequence_fields, delete_intervals)
                if preserve_reset and len(run) > 1
                else [run]
            )
            folded: List[dict] = []
            for seg in segments:
                result_kv = self._fold_run(seg, pooled_kv, col_names)
                if result_kv is not None:
                    folded.append(
                        self._kv_to_row(result_kv, col_names,
                                        key_arity, value_arity))
            if folded:
                per_key_folded.append(folded)
            i = j

        max_stages = max((len(segs) for segs in per_key_folded), default=0)
        if max_stages == 0:
            return []
        if preserve_reset and sequence_fields and max_stages > _MAX_DELETE_RESET_STAGES:
            raise NotImplementedError(
                "aggregation.remove-record-on-delete with sequence.field cannot "
                "split a single key across {} distinct sequence stages overlapping "
                "external delete ranges within the {} L0 stage limit per flush; "
                "flush smaller batches, advance sequences past committed deletes, "
                "or keep value stats enabled for sequence.field.".format(
                    max_stages, _MAX_DELETE_RESET_STAGES
                )
            )
        stage_buckets: List[List[dict]] = [[] for _ in range(max_stages)]
        for segs in per_key_folded:
            for idx, row in enumerate(segs[:-1]):
                stage_buckets[idx].append(row)
            stage_buckets[max_stages - 1].append(segs[-1])

        stages: List[pa.Table] = []
        for stage_rows in stage_buckets:
            if stage_rows:
                result_dict = {name: [r[name] for r in stage_rows]
                               for name in data.schema.names}
                stages.append(
                    pa.Table.from_pydict(result_dict, schema=data.schema))
        return stages

    def _merge_pending_by_pk(self, data: pa.Table) -> pa.Table:
        """Fold same-PK runs in ``data`` using ``self._merge_function``.

        ``data`` is required to already be sorted by
        ``(primary_key, sequence.field, _SEQUENCE_NUMBER)``. ``_flush_all`` is the
        only caller and runs ``_sort_by_primary_key`` immediately
        before this method, so the precondition holds.
        """
        stages = self._fold_pending_by_pk(data)
        if not stages:
            return data.slice(0, 0)
        if len(stages) == 1:
            return stages[0]
        return pa.concat_tables(stages)

    @staticmethod
    def _key_tuple(row: dict, col_names: List[str], key_arity: int) -> tuple:
        return tuple(row[col_names[i]] for i in range(key_arity))

    @staticmethod
    def _row_to_tuple(row: dict, col_names: List[str]) -> tuple:
        return tuple(row[name] for name in col_names)

    @staticmethod
    def _kv_to_row(kv: KeyValue, col_names: List[str],
                   key_arity: int, value_arity: int) -> dict:
        out = {}
        for i in range(key_arity):
            out[col_names[i]] = kv.key.get_field(i)
        out[col_names[key_arity]] = kv.sequence_number
        out[col_names[key_arity + 1]] = kv.value_row_kind_byte
        for i in range(value_arity):
            out[col_names[key_arity + 2 + i]] = kv.value.get_field(i)
        return out

    def _add_system_fields(self, data: pa.RecordBatch) -> pa.RecordBatch:
        """Add system fields: _KEY_{pk_key}, _SEQUENCE_NUMBER, _VALUE_KIND."""
        from pypaimon.execution.python.write.row_kind import row_kinds
        from pypaimon.execution.python.write.row_kind import write_value_schema

        value_kind_column = row_kinds(self.options, data)
        if self._sparse_value_schema is not None:
            data = self._expand_sparse_values(data)
        num_rows = data.num_rows
        value_schema = write_value_schema(self.table, data.schema)

        new_arrays = []
        new_fields = []

        for pk_key in self.trimmed_primary_keys:
            if pk_key in data.schema.names:
                key_column = data.column(pk_key)
                new_arrays.append(key_column)
                src_field = data.schema.field(pk_key)
                new_fields.append(pa.field(f'_KEY_{pk_key}', src_field.type, nullable=src_field.nullable))

        sequence_column = pa.array([self.sequence_generator.next() for _ in range(num_rows)], type=pa.int64())
        new_arrays.append(sequence_column)
        new_fields.append(pa.field('_SEQUENCE_NUMBER', pa.int64(), nullable=False))

        new_arrays.append(value_kind_column)
        new_fields.append(
            pa.field(SpecialFields.VALUE_KIND.name, pa.int8(), nullable=False)
        )

        for i in range(data.num_columns):
            if data.schema.field(i).name == SpecialFields.VALUE_KIND.name:
                continue
            new_arrays.append(data.column(i))
            new_fields.append(value_schema.field(i))

        return pa.RecordBatch.from_arrays(new_arrays, schema=pa.schema(new_fields))

    def _expand_sparse_values(self, data: pa.RecordBatch) -> pa.RecordBatch:
        supplied = set(data.schema.names)
        arrays = []
        field_ids = []
        for field, arrow_field in zip(self.table.fields, self._sparse_value_schema):
            if field.name in supplied:
                field_ids.append(field.id)
                column = data.column(field.name)
                arrays.append(column if column.type == arrow_field.type else cast_arrow(column, arrow_field.type))
            else:
                default = convert_default_value(field.type, field.default_value)
                if default is None and not arrow_field.nullable:
                    raise ValueError('Cannot write null to non-null column(%s)' % field.name)
                arrays.append(pa.repeat(pa.scalar(default, type=arrow_field.type), data.num_rows))
        metadata_field = PyarrowFieldParser.from_paimon_field(SpecialFields.SPARSE_UPDATE)
        metadata = sparse_update_metadata(field_ids)
        arrays.append(pa.repeat(pa.scalar(metadata, type=metadata_field.type), data.num_rows))
        return pa.RecordBatch.from_arrays(arrays, schema=self._sparse_value_schema.append(metadata_field))

    def _sort_by_primary_key(
        self, data: Union[pa.RecordBatch, pa.Table]
    ) -> Union[pa.RecordBatch, pa.Table]:
        # pc.sort_indices + .take work uniformly over RecordBatch and
        # Table, so this serves both the per-batch entry path (legacy)
        # and the buffer-wide sort path (used by ``_flush_all``).
        sort_columns = [data.column(key) for key in self.trimmed_primary_keys]
        sort_orders = ['ascending'] * len(sort_columns)
        sequence_fields = py_options.sequence_field(self.options)
        if sequence_fields:
            sequence_order = ('ascending' if py_options.sequence_field_sort_order_is_ascending(self.options)
                              else 'descending')
            for field in sequence_fields:
                column = data.column(field)
                if pa.types.is_floating(column.type):
                    column = self._floating_sequence_sort_key(column)
                sort_columns.append(column)
                sort_orders.append(sequence_order)
        if '_SEQUENCE_NUMBER' in data.schema.names:
            sort_columns.append(data.column('_SEQUENCE_NUMBER'))
            sort_orders.append('ascending')

        # Sort a separate key table so temporary keys cannot collide with user
        # column names or change the stored values (including signed zero).
        names = [str(i) for i in range(len(sort_columns))]
        # Java MergeTree comparators order null keys first. Keep Python-written files in the same
        # order so their key ranges and sorted-run invariants are interoperable with Java readers.
        sorted_indices = pc.sort_indices(
            pa.table(sort_columns, names=names),
            sort_keys=list(zip(names, sort_orders)), null_placement='at_start')
        return data.take(sorted_indices)

    @staticmethod
    def _floating_sequence_sort_key(column):
        """Unsigned keys in Java Float/Double.compare order, preserving nulls."""
        # The NumPy protocol supports Array and older ChunkedArray APIs alike.
        values = np.asarray(column)
        bits = values.view(np.dtype('uint{}'.format(column.type.bit_width)))
        sign_bit = np.array(1 << (column.type.bit_width - 1), dtype=bits.dtype)
        # Invert negative IEEE bits, flip the sign bit for nonnegative values.
        # This orders -0.0 before +0.0, unlike Arrow's floating-point sort.
        keys = np.where(bits & sign_bit, ~bits, bits ^ sign_bit)
        # All NaN signs/payloads compare equal, above positive infinity.
        keys[np.isnan(values)] = np.iinfo(bits.dtype).max
        return pa.array(keys, mask=np.asarray(column.is_null()))
