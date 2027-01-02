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

import struct
from contextlib import ExitStack, closing
from itertools import chain, groupby
from typing import Any, Dict, List, Optional, Tuple

import pyarrow as pa

from pypaimon.common import cached_property
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import (
    CoreOptions,
    GlobalIndexSearchMode,
)
from pypaimon.execution.python.globalindex.index_freshness import key_indexes_are_fresh
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.execution.python.read.table_read import PythonReader
from pypaimon.schema.data_types import AtomicType, is_blob_file_field
from pypaimon.table.row.blob import Blob
from pypaimon.table.special_fields import SpecialFields
from pypaimon.table.row.internal_row import InternalRow
from pypaimon.execution.python.write.row_utils import require_columns
from pypaimon.execution.python.write.builder import create_row_id_update
from pypaimon.execution.python.write.table_write import PythonTableWrite

# Composite key is represented as a tuple of values
_KeyTuple = Tuple[Any, ...]


def _snapshot_blob(value):
    # A MAP can be a dict or a sequence of pairs. Keep streams and one-shot
    # iterators opaque until last-write-wins has selected their row.
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, dict):
        return {key: _snapshot_blob(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_snapshot_blob(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_snapshot_blob(item) for item in value)
    return value


def _key_predicate(builder, field, values):
    # Python equality treats signed zero as the same key, whereas index Bloom
    # filters can distinguish the serialized floating-point representations.
    if not isinstance(field.type, AtomicType) or field.type.type.upper() in ('FLOAT', 'DOUBLE'):
        return None
    try:
        serializer = create_serializer(field.type)
        literals = []
        for value in values:
            if value is not None:
                literal = serializer.deserialize(serializer.serialize(value))
                # A lossy conversion or incompatible row-key type must keep
                # the original scan, including all of this column's keys.
                if literal != value:
                    return None
                literals.append(literal)
    except (ArithmeticError, TypeError, ValueError, struct.error):
        return None

    predicates = []
    if literals:
        predicates.append(builder.equal(field.name, literals[0]) if len(literals) == 1
                          else builder.is_in(field.name, literals))
    if None in values:
        predicates.append(builder.is_null(field.name))
    return builder.or_predicates(predicates)


class PythonTableUpsert:
    """Python partition matching, deduplication and file rewriting."""

    def __init__(self, table, commit_user, commit_identifier):
        self.table = table
        self._user = commit_user
        self._identifier = commit_identifier

    def upsert(self, data, upsert_keys, update_cols):
        from pypaimon.execution.python.read.auth_support import _authorize_update
        from pypaimon.execution.python.write.update_validation import validate_upsert

        self._keys = upsert_keys
        self._columns = self.table.field_names if update_cols is None else list(dict.fromkeys(update_cols))
        validate_upsert(self.table, self._keys, self._columns)
        _authorize_update(self.table)
        # One view for all partitions, index freshness checks and row-ID writes.
        # Keep the caller's builder reusable for later operations.
        self.table = self.table.copy_with_snapshot(self.table.resolve_snapshot(), full_scan=True)
        if isinstance(data, (InternalRow, dict, pa.RecordBatch, pa.Table)):
            data = (data,)
        items = iter(data)
        try:
            first = next(items)
        except StopIteration:
            raise ValueError('rows must not be empty.') from None
        arrow = isinstance(first, (pa.Table, pa.RecordBatch))
        partition_keys = self.table.partition_keys
        keys = [key for key in self._keys if key not in partition_keys]
        rows = chain((first,), items)
        entries = self._arrow_entries(rows, keys) if arrow else self._row_entries(rows, keys)

        # Store positions, not a concatenation padded with nulls. Only the last
        # occurrence of each key participates in field selection and writing.
        groups = {}
        for partition, key, item in entries:
            winners = groups.setdefault(partition, {})
            winners.pop(key, None)
            winners[key] = item
        if not groups:
            raise ValueError('Input data is empty.')

        with ExitStack() as resources:
            plans = self._prepare_partitions(groups, keys, arrow, resources)
        stage = self._upsert_partition if arrow else self._upsert_row_partition
        messages = []
        for plan in plans:
            messages.extend(stage(*plan))
        return messages

    def _prepare_partitions(self, groups, keys, arrow, resources):
        # Finish matching and validate all winning append batches before the
        # first row-ID rewrite, even if an invalid row is in a later partition.
        plans = []
        validator = None
        partition_keys = self.table.partition_keys
        for partition, winners in groups.items():
            spec = dict(zip(partition_keys, partition))
            ids = self._build_key_to_row_ids_map(keys, spec, set(winners))
            matched, new = [], []
            append_fields = None
            for key, item in winners.items():
                names = item[0].column_names if arrow else item[1].keys()
                if key in ids:
                    missing = [name for name in self._columns if name not in names]
                    if missing:
                        raise ValueError(f"upsert_by_key requires row field(s) {missing}")
                    matched.append((item, ids[key]))
                else:
                    if append_fields is None:
                        append_fields = set(names)
                    elif append_fields != set(names):
                        raise ValueError("upsert_by_key requires appended rows in the same partition "
                                         "to have the same field set.")
                    new.append(item)
            columns = [name for name in self.table.field_names if append_fields and name in append_fields]
            if arrow:
                matched = self._matched_table(matched)
                if new:
                    # Reuse one writer for validation only. Staging later owns
                    # at most one open partition writer at a time.
                    if validator is None:
                        validator = resources.enter_context(closing(PythonTableWrite(self.table, self._user)))
                    validator.with_write_type(columns)
                    new = validator._prepare_arrow_data(self._take(new, columns))
                else:
                    new = None
            plans.append((matched, new, columns))
        return plans

    def _arrow_entries(self, batches, keys):
        for batch in batches:
            if isinstance(batch, pa.RecordBatch):
                batch = pa.Table.from_batches([batch])
            names = batch.column_names
            if len(set(names)) != len(names):
                raise ValueError('Duplicate upsert input columns')
            unknown = set(names) - self.table.field_dict.keys()
            if unknown:
                raise ValueError(f"Unknown upsert columns: {sorted(unknown)}")
            missing = [k for k in self.table.partition_keys if k not in names]
            if missing:
                raise ValueError(f'Input data is missing partition key columns: {missing}')
            for key in keys:
                if key not in names:
                    raise ValueError(f"upsert_key '{key}' is not in input data columns: {names}")
            partitions = [batch[name].to_pylist() for name in self.table.partition_keys]
            columns = [batch[name].to_pylist() for name in keys]
            for i in range(batch.num_rows):
                yield tuple(c[i] for c in partitions), tuple(c[i] for c in columns), (batch, i)

    def _row_entries(self, rows, keys):
        from pypaimon.execution.python.write.row_utils import row_to_named_values
        from pypaimon.table.row.generic_row import GenericRow

        blobs = {field.name for field in self.table.fields if is_blob_file_field(field)}
        for row in rows:
            values = row.copy() if isinstance(row, dict) else row_to_named_values(row, self.table.fields)
            unknown = values.keys() - self.table.field_dict.keys()
            if unknown:
                raise ValueError(f"Unknown upsert columns: {sorted(unknown)}")
            require_columns(values, self._keys, 'upsert_by_key')
            require_columns(values, self.table.partition_keys, 'upsert_by_key')
            key = tuple(values[name] for name in keys)
            if any(isinstance(value, Blob) for value in key):
                raise ValueError("Blob values are not supported as upsert keys.")
            for name in blobs.intersection(values):
                values[name] = _snapshot_blob(values[name])
            if isinstance(row, dict) or blobs:
                fields = [self.table.field_dict[name] for name in values]
                if isinstance(row, dict):
                    row = GenericRow(list(values.values()), fields)
                else:
                    row = GenericRow(list(values.values()), fields, row.get_row_kind())
            yield tuple(values[name] for name in self.table.partition_keys), key, (row, values)

    @staticmethod
    def _take(items, columns):
        # Project each batch before concatenating. Unselected payloads may
        # differ in shape or type and must never be read.
        parts = []
        for _, group in groupby(items, key=lambda item: id(item[0])):
            group = list(group)
            batch = group[0][0]
            parts.append(batch.select(columns).take(pa.array([i for _, i in group], type=pa.int64())))
        return parts[0] if len(parts) == 1 else pa.concat_tables(parts)

    def _matched_table(self, matched):
        if not matched:
            return None
        rows = [item for item, ids in matched for _ in ids]
        row_ids = [row_id for _, ids in matched for row_id in ids]
        return self._take(rows, self._columns).append_column(
            SpecialFields.ROW_ID.name, pa.array(row_ids, type=pa.int64()))

    def _upsert_partition(self, matched, new, columns):
        messages = []
        if matched is not None:
            messages.extend(self._updater().update_columns(matched, self._columns))
        if new is not None:
            messages.extend(self._append(new, columns))
        return messages

    def _upsert_row_partition(self, matched, new, columns):
        messages = []
        if matched:
            messages.extend(self._updater().update_named_rows(
                [item[1] for item, _ in matched], [ids for _, ids in matched], self._columns))
        if new:
            messages.extend(self._append(new, columns))
        return messages

    def _updater(self):
        return create_row_id_update(self.table, self._user, self._identifier, self._file_index)

    @cached_property
    def _file_index(self):
        from pypaimon.execution.python.write.row_id_file_index import RowIdFileIndex
        return RowIdFileIndex.from_table(self.table)

    def _append(self, data, columns):
        with closing(PythonTableWrite(self.table, self._user)) as writer:
            writer.with_write_type(columns)
            if isinstance(data, pa.Table):
                for batch in data.to_batches():
                    writer.write_prepared_arrow_batch(batch)
            else:
                for row, values in data:
                    writer.write_named_row(row, values)
            return writer._prepare_commit(self._identifier)

    def _build_key_to_row_ids_map(
            self,
            match_keys: List[str],
            partition_spec: Optional[Dict[str, Any]],
            input_key_set: set,
    ) -> Dict[_KeyTuple, List[int]]:
        """
        Scan the partition in batches and collect key → [_ROW_ID, ...] for
        rows whose composite key is in *input_key_set*.

        Partition and match-key predicates let the scanner prune files and
        use available scalar indexes. Per-column candidate sets may include
        extra composite-key combinations; exact tuple matching still happens
        on each batch. Unindexed data is always included in the lookup.

        Args:
            match_keys:     Column names used as the composite match key
                            (partition columns already stripped).
            partition_spec:  Dict of partition_key → value to restrict the scan.
                             Pass an empty dict (or None) for non-partitioned tables.
            input_key_set:   Set of composite key tuples from the input data.
        """
        scan_options = {
            CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(): GlobalIndexSearchMode.FULL.value,
        }
        scan_table = self.table.copy_without_time_travel(scan_options)
        read_builder = scan_table.new_read_builder()
        predicate_builder = read_builder.new_predicate_builder()
        sub_predicates = []

        if partition_spec:
            sub_predicates.extend([
                (predicate_builder.is_null(k) if v is None
                 else predicate_builder.equal(k, v))
                for k, v in partition_spec.items()
            ])
        if scan_table.options.get(py_options.GLOBAL_INDEX_ENABLED):
            if not key_indexes_are_fresh(
                    scan_table, self.table.resolve_snapshot(), match_keys,
                    predicate_builder.and_predicates(sub_predicates)):
                scan_table = scan_table.copy_without_time_travel({
                    py_options.GLOBAL_INDEX_ENABLED.key(): 'false',
                })
            read_builder = scan_table.new_read_builder()
        for i, key in enumerate(match_keys):
            predicate = _key_predicate(
                predicate_builder, self.table.field_dict[key],
                {key_tuple[i] for key_tuple in input_key_set})
            if predicate is not None:
                sub_predicates.append(predicate)
        read_builder.with_filter(predicate_builder.and_predicates(sub_predicates))

        scan = read_builder.new_scan()
        splits = scan.plan(all_files=True).splits()
        if not splits:
            return {}

        # Read only the key columns + _ROW_ID
        key_fields = [self.table.field_dict[k] for k in match_keys]
        read_type = key_fields + [SpecialFields.ROW_ID]

        table_read = PythonReader(
            table=scan_table, predicate=None, read_type=read_type
        )

        # Stream batches and filter against input_key_set on-the-fly
        key_to_row_ids: Dict[_KeyTuple, List[int]] = {}
        row_id_col = SpecialFields.ROW_ID.name
        for batch in table_read.to_arrow_batch_reader(splits):
            batch_key_cols = [batch.column(k).to_pylist() for k in match_keys]
            batch_row_ids = batch.column(row_id_col).to_pylist()
            for j, row_id in enumerate(batch_row_ids):
                key_tuple = tuple(col[j] for col in batch_key_cols)
                if key_tuple in input_key_set:
                    key_to_row_ids.setdefault(key_tuple, []).append(row_id)

        return key_to_row_ids
