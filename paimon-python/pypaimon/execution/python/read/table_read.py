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

import logging
import random
import os
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import copy
from typing import Dict, Iterator, List, Optional

import pyarrow

from pypaimon.execution.python.read.split_adapter import read_splits
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.blob_read_support import cap_blob_parallelism
from pypaimon.execution.python.read import projection as file_projection
from pypaimon.schema.arrow_schema import read_arrow_schema

from pypaimon.read.predicate_json_parser import _collect_all_field_refs_from_transform
from pypaimon.execution.python.read.arrow_predicate import compile_row_filter
from pypaimon.execution.python.read.auth_support import latest_auth_fields, validate_auth_rules
from pypaimon.data.map_shared_shredding import map_selected_keys_field
from pypaimon.execution.python.read.merge_engine_support import (
    check_supported, raw_read_allowed)
from pypaimon.execution.python.read.push_down import exclude_predicate_with_fields
from pypaimon.read.push_down_utils import predicate_field_names, rewrite_predicate_indices
from pypaimon.execution.python.read.scan_distribution import normalize_file_slices
from pypaimon.globalindex.indexed_split import has_nested_selection
from pypaimon.read.query_auth_split import QueryAuthSplit
from pypaimon.execution.python.read.reader.auth_masking_reader import (
    AuthFilterReader, AuthMaskingReader, ColumnProjectReader,
    RecordReaderToBatchAdapter, BatchToRecordReaderAdapter,
    apply_auth_masking, compile_auth_masking_rules)
from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.execution.python.read.reader.limited_record_reader import LimitedRecordBatchReader
from pypaimon.execution.python.read.reader.filter_record_batch_reader import FilterRecordBatchReader
from pypaimon.read.split import Split
from pypaimon.execution.python.read.arrow_batch_reader import _ClosableArrowBatchReader
from pypaimon.execution.python.read import batches as batch_utils
from pypaimon.read.read_support import _add_row_kind_to_schema, _resolve_blob_parallelism, close_read_source
from pypaimon.execution.python.read.split_read import (
    DataEvolutionSplitRead, MergeFileSplitRead, RawFileSplitRead, SplitRead)
from pypaimon.schema.data_types import DataField, MapType, is_blob_file_field, is_map_blob_type
from pypaimon.table.row.offset_row import OffsetRow

from pypaimon.read.constants import ROW_KIND_COLUMN
from pypaimon.execution.python.utils.arrow_utils import zero_column_batch

logger = logging.getLogger(__name__)
_DEFAULT_PREDICATE = object()


class _RemainingRows:
    """Thread-safe remaining-rows counter for parallel reads.

    Row quota is pre-debited under a single lock so that any rows that
    threads commit to emit are guaranteed not to overshoot the limit, even
    if individual readers keep decoding one extra batch after the quota is
    exhausted.

    When ``limit`` is None the counter is unbounded and ``try_consume``
    always returns the requested row count.
    """

    def __init__(self, limit: Optional[int]):
        self._lock = threading.Lock()
        self._remaining = limit  # None == unlimited

    def try_consume(self, requested: int) -> int:
        if self._remaining is None:
            return requested
        if requested <= 0:
            return 0
        with self._lock:
            if self._remaining <= 0:
                return 0
            allowed = min(requested, self._remaining)
            self._remaining -= allowed
            return allowed

    def exhausted(self) -> bool:
        if self._remaining is None:
            return False
        with self._lock:
            return self._remaining <= 0


def _drain_buffer(buffer, rng):
    indices = list(range(buffer.num_rows))
    rng.shuffle(indices)
    return buffer.take(indices)


def _shuffle_batches(batches, seed):
    rng = random.Random(seed)
    buffer = None
    for batch in batches:
        if buffer is None:
            buffer = batch
            continue
        usage = batch_utils._batch_offset_usage(buffer)
        if any(usage.get(path, 0) + value > batch_utils._MAX_ARROW_OFFSET
               for path, value in batch_utils._batch_offset_usage(batch).items()):
            yield _drain_buffer(buffer, rng)
            buffer = batch
            continue
        combined = batch_utils._concat_record_batches([buffer, batch])
        retained = list(range(buffer.num_rows))
        selected = []
        for row in range(batch.num_rows):
            slot = rng.randrange(buffer.num_rows)
            selected.append(retained[slot])
            retained[slot] = buffer.num_rows + row
        buffer = combined.take(retained)
        yield combined.take(selected)
    if buffer is not None:
        yield _drain_buffer(buffer, rng)


class PythonTableRead:
    """Execute a read against its prepared Python layout."""

    @staticmethod
    def shuffle_rows(rows, buffer_size, seed):
        rng = random.Random(seed)
        buffer = []
        for row in rows:
            if len(buffer) < buffer_size:
                buffer.append(row)
            else:
                slot = rng.randrange(buffer_size)
                buffer[slot], row = row, buffer[slot]
                yield row
        rng.shuffle(buffer)
        yield from buffer

    rebatch = staticmethod(batch_utils._sized_record_batches)

    @staticmethod
    def shuffle_batches(batches, buffer_size, seed, *, batch_size=None):
        buffered = batch_utils._sized_record_batches(batches, buffer_size)
        return batch_utils._sized_record_batches(_shuffle_batches(buffered, seed), batch_size)

    @staticmethod
    def supports_row_id_projection(read):
        return not read.include_row_kind and not read.nested_name_paths

    @staticmethod
    def preload_torch_descriptors(dataset, max_bytes):
        from pypaimon.execution.python.read.torch_blob_batch import preload_torch_descriptors
        return preload_torch_descriptors(dataset, max_bytes)

    @staticmethod
    def read_cached_blobs(dataset, refs):
        from pypaimon.execution.python.file_io import PythonFileIO
        from pypaimon.execution.python.read.torch_blob_batch import _range_session

        ranges = []
        for ref in refs.to_pylist():
            ranges.append(None if ref is None else (dataset._paths[ref['file']], ref['offset'], ref['length']))
        session = _range_session(dataset)
        limit = session.capacity if session.auto_oss else min(session.capacity, dataset._blob_parallelism or 1)
        fetch = dataset.table_read.table.file_io.read_ranges_coalesced
        if getattr(fetch, '__func__', None) is PythonFileIO.read_ranges_coalesced:
            return fetch(ranges, limit, _session=session)
        return fetch(ranges, limit)

    @staticmethod
    def read_row_ids(read, index, row_ids, *, blob_parallelism=None):
        return index.read(read, row_ids, blob_parallelism=blob_parallelism)

    @staticmethod
    def read_torch_rows(dataset, row_ids):
        if isinstance(row_ids, pyarrow.Array):
            row_ids = row_ids.to_pylist()
        splits = dataset._row_id_index.select(row_ids, exact=True)
        if dataset._row_ids is dataset._row_id_index:
            from pypaimon.execution.python.read.torch_blob_batch import try_read_blob_batch
            rows = try_read_blob_batch(dataset, splits, row_ids)
            if rows is not None:
                return rows
        batch = dataset._read_batch(dataset._row_id_read, splits)
        take = dataset._row_id_index.take_indices(batch.column(-1), row_ids)
        return batch.remove_column(batch.num_columns - 1).take(take).to_pylist()

    def __init__(self, read):
        from pypaimon.read.variant_read_type import has_variant_extractions
        if has_variant_extractions(getattr(read, "read_type", ())):
            raise RuntimeError("Variant extraction requires a compatible native reader: native.enabled is false")
        # Reuse the prepared layout and caches, but bind live options and
        # authorization state to this invocation, including shallow copies.
        self._read = copy(read._execution)
        self._read.request = read

    @staticmethod
    def _emit_overflow_safe_batches(
        pydict: Dict[str, list],
        row_count: int,
        schema: pyarrow.Schema,
    ) -> Iterator[pyarrow.RecordBatch]:
        """Yield RecordBatches from a ``{column: list}`` dict, keeping every column
        within pyarrow's per-column size limit.

        A STRING/BYTES column maps to ``pyarrow.string()``/``binary()`` which use
        32-bit offsets (max 2GB per column). A chunk of large values can overflow
        that, in which case ``pyarrow.array()`` returns a ``ChunkedArray`` that a
        single ``RecordBatch`` cannot hold. When that happens we split the rows in
        half and recurse so every emitted batch keeps each column under the limit.
        """
        if not schema:
            yield zero_column_batch(row_count, schema.metadata)
            return
        arrays = []
        for field in schema:
            arr = pyarrow.array(pydict[field.name], type=field.type)
            if isinstance(arr, pyarrow.ChunkedArray):
                # A column overflowed the 2GB limit and was auto-chunked; split.
                break
            arrays.append(arr)
        else:
            yield pyarrow.RecordBatch.from_arrays(arrays, schema=schema)
            return

        if row_count <= 1:
            raise ValueError(
                "A single row exceeds the 2GB per-column limit of "
                "pyarrow.string()/binary(); cannot build a RecordBatch for this row."
            )
        mid = row_count // 2
        left = {name: column[:mid] for name, column in pydict.items()}
        right = {name: column[mid:] for name, column in pydict.items()}
        yield from PythonTableRead._emit_overflow_safe_batches(left, mid, schema)
        yield from PythonTableRead._emit_overflow_safe_batches(right, row_count - mid, schema)

    def read_rows(self, splits):
        read = self._read
        splits = read_splits(read.table, splits)
        _begin_auth_read(read, splits)
        return self._rows(splits)

    def _rows(self, splits):
        read = self._read
        limit = read.limit
        count = 0
        for split in splits:
            if limit is not None and count >= limit:
                return
            remaining = None if limit is None else limit - count
            reader = self._create_reader_for_split(split, limit=remaining)
            failure = None
            try:
                if read.output_projection is not None or not read._adapter_read_type:
                    from pypaimon.execution.python.read.reader.outer_projection_record_reader import (
                        OuterProjectionRecordReader)
                    paths = read._adapter_paths
                    outputs = file_projection.adapter_output_paths(
                        read.output_projection, read._adapter_read_type, paths)
                    reader = OuterProjectionRecordReader(
                        reader, [field.name for field in read._adapter_read_type],
                        [path for _, path in outputs], file_io=getattr(reader, 'file_io', None),
                        blob_field_indices=getattr(reader, 'blob_field_indices', None),
                        descriptor_field_indices=getattr(reader, 'descriptor_field_indices', None),
                        vector_field_indices=getattr(reader, 'vector_field_indices', None))
                for batch in iter(reader.read_batch, None):
                    for row in iter(batch.next, None):
                        yield row
                        count += 1
                        if limit is not None and count >= limit:
                            return
            except BaseException as error:
                failure = error
                raise
            finally:
                close_read_source(reader, failure)

    def _arrow_batch_generator(self, splits: List[Split], schema: pyarrow.Schema,
                               blob_parallelism: int = 1) -> Iterator[pyarrow.RecordBatch]:
        read = self._read
        _begin_auth_read(read, splits)
        chunk_size = 65536
        # ``remaining`` tracks how many rows we are still allowed to emit
        # across all splits. ``None`` means unlimited.
        remaining = read.limit

        for split in splits:
            if remaining is not None and remaining <= 0:
                break
            reader = self._create_reader_for_split(
                split, blob_parallelism, limit=remaining)
            failure = None
            try:
                if isinstance(reader, RecordBatchReader):
                    for batch in iter(reader.read_arrow_batch, None):
                        if batch.num_rows == 0:
                            continue
                        if remaining is not None and batch.num_rows > remaining:
                            batch = batch.slice(0, remaining)
                        batch = self._serialize_blob_views_as_descriptors(
                            batch, reader)
                        batch = self._project_output_batch(batch)
                        # Auth masks may change types. Align Python results
                        # before Arrow exposes them through its fixed schema.
                        yield batch_utils._try_to_pad_batch_by_schema(
                            batch, schema, allow_type_cast=True)
                        if remaining is not None:
                            remaining -= batch.num_rows
                            if remaining <= 0:
                                break
                else:
                    row_tuple_chunk = []
                    row_kind_chunk = []
                    while True:
                        row_iterator = reader.read_batch()
                        if row_iterator is None:
                            break
                        stop = False
                        for row in iter(row_iterator.next, None):
                            if not isinstance(row, OffsetRow):
                                raise TypeError(f"Expected OffsetRow, but got {type(row).__name__}")
                            row_tuple_chunk.append(
                                self._serialize_blob_view_row_tuple(row, reader))
                            if read.include_row_kind:
                                row_kind_chunk.append(row.get_row_kind().to_string())

                            if remaining is not None:
                                remaining -= 1
                                if remaining <= 0:
                                    stop = True
                                    break

                            if len(row_tuple_chunk) >= chunk_size:
                                yield from self._convert_rows_to_output_batches(
                                    row_tuple_chunk, row_kind_chunk, schema
                                )
                                row_tuple_chunk = []
                                row_kind_chunk = []
                        if stop:
                            break

                    if row_tuple_chunk:
                        yield from self._convert_rows_to_output_batches(
                            row_tuple_chunk, row_kind_chunk, schema
                        )
            except BaseException as error:
                failure = error
                raise
            finally:
                close_read_source(reader, failure)

    def _to_arrow_parallel(
        self,
        splits: List[Split],
        schema: pyarrow.Schema,
        effective: int,
        blob_parallelism: int = 1,
    ) -> pyarrow.Table:
        """Read ``splits`` concurrently and assemble the result in input order.

        Each split is read in its own worker thread; row quota for ``limit``
        is shared through :class:`_RemainingRows` so the combined output
        never exceeds ``self.limit`` rows. Per-split batches are collected
        by submission index, so the merged table preserves the order of the
        input ``splits`` list.
        """
        read = self._read
        _begin_auth_read(read, splits)
        remaining_state = _RemainingRows(read.limit)
        results: List[Optional[List[pyarrow.RecordBatch]]] = [None] * len(splits)
        workers = min(effective, len(splits))
        blob_parallelism = cap_blob_parallelism(workers, blob_parallelism)
        with ThreadPoolExecutor(
            max_workers=workers,
            thread_name_prefix="pypaimon-read",
        ) as executor:
            futures = {
                executor.submit(
                    self._read_one_split_to_batches,
                    split,
                    schema,
                    remaining_state,
                    blob_parallelism,
                ): idx
                for idx, split in enumerate(splits)
            }
            for fut in as_completed(futures):
                results[futures[fut]] = fut.result()

        table_list: List[pyarrow.RecordBatch] = []
        for split_batches in results:
            if split_batches is None:
                continue
            for batch in split_batches:
                if batch.num_rows == 0:
                    continue
                table_list.append(batch_utils._try_to_pad_batch_by_schema(
                    batch, schema, allow_type_cast=True))

        if not table_list:
            return pyarrow.Table.from_arrays(
                [pyarrow.array([], type=field.type) for field in schema],
                schema=schema,
            )
        return pyarrow.Table.from_batches(table_list)

    def _read_one_split_to_batches(
        self,
        split: Split,
        schema: pyarrow.Schema,
        remaining_state: _RemainingRows,
        blob_parallelism: int = 1,
    ) -> List[pyarrow.RecordBatch]:
        """Read a single split into arrow batches under soft-stop control.

        Row quota is debited against the shared ``remaining_state``; once a
        request returns 0, the worker stops emitting further batches. The
        reader is always closed via ``finally``.
        """
        read = self._read
        chunk_size = 65536
        out: List[pyarrow.RecordBatch] = []
        reader = self._create_reader_for_split(split, blob_parallelism)
        failure = None
        try:
            if isinstance(reader, RecordBatchReader):
                for batch in iter(reader.read_arrow_batch, None):
                    if batch.num_rows == 0:
                        continue
                    allowed = remaining_state.try_consume(batch.num_rows)
                    if allowed == 0:
                        break
                    if allowed < batch.num_rows:
                        batch = batch.slice(0, allowed)
                    batch = self._serialize_blob_views_as_descriptors(
                        batch, reader)
                    batch = self._project_output_batch(batch)
                    out.append(batch)
                    if remaining_state.exhausted():
                        break
            else:
                row_tuple_chunk: List[tuple] = []
                row_kind_chunk: List[str] = []
                stop = False
                while not stop:
                    row_iterator = reader.read_batch()
                    if row_iterator is None:
                        break
                    for row in iter(row_iterator.next, None):
                        if not isinstance(row, OffsetRow):
                            raise TypeError(
                                f"Expected OffsetRow, but got {type(row).__name__}")
                        if remaining_state.try_consume(1) == 0:
                            stop = True
                            break
                        row_tuple_chunk.append(
                            self._serialize_blob_view_row_tuple(row, reader))
                        if read.include_row_kind:
                            row_kind_chunk.append(row.get_row_kind().to_string())

                        if len(row_tuple_chunk) >= chunk_size:
                            out.extend(self._convert_rows_to_output_batches(
                                row_tuple_chunk, row_kind_chunk, schema))
                            row_tuple_chunk = []
                            row_kind_chunk = []
                if row_tuple_chunk:
                    out.extend(self._convert_rows_to_output_batches(
                        row_tuple_chunk, row_kind_chunk, schema))
        except BaseException as error:
            failure = error
            raise
        finally:
            close_read_source(reader, failure)
        return out

    def _project_output_batch(self, batch):
        read = self._read
        batch = file_projection.project_batch_to_output(read, batch, read.include_row_kind)
        if read.include_row_kind and ROW_KIND_COLUMN not in batch.schema.names:
            return _add_row_kind_column_to_batch(batch)
        return batch

    def _convert_rows_to_output_batches(
        self,
        row_tuples: List[tuple],
        row_kinds: List[str],
        schema: pyarrow.Schema,
    ) -> Iterator[pyarrow.RecordBatch]:
        read = self._read
        if read.output_projection is None:
            yield from self._convert_rows_to_arrow_batches_with_row_kind(
                row_tuples, row_kinds, schema)
            return
        physical_schema = read_arrow_schema(read._adapter_read_type)
        if read.include_row_kind:
            physical_schema = _add_row_kind_to_schema(physical_schema)
        for batch in self._convert_rows_to_arrow_batches_with_row_kind(
                row_tuples, row_kinds, physical_schema):
            yield batch_utils._try_to_pad_batch_by_schema(
                self._project_output_batch(batch), schema, allow_type_cast=True)

    def _convert_rows_to_arrow_batches_with_row_kind(
        self,
        row_tuples: List[tuple],
        row_kinds: List[str],
        schema: pyarrow.Schema
    ) -> Iterator[pyarrow.RecordBatch]:
        """Convert rows to one or more Arrow batches, optionally including row kind column.

        Yields more than one batch only when a column overflows pyarrow's 2GB
        per-column limit (see ``_emit_overflow_safe_batches``); otherwise a single
        batch is produced as before.
        """
        read = self._read
        if not read.include_row_kind or not row_kinds:
            # No row kind - use original schema (without _row_kind column)
            data_schema = schema
            columns_data = zip(*row_tuples)
            pydict = {name: list(column) for name, column in zip(data_schema.names, columns_data)}
        else:
            # Include row kind as first column
            # Schema already has _row_kind as first field
            data_field_names = [f.name for f in schema if f.name != ROW_KIND_COLUMN]
            columns_data = zip(*row_tuples)
            pydict = {ROW_KIND_COLUMN: row_kinds}
            for name, column in zip(data_field_names, columns_data):
                pydict[name] = list(column)
        yield from PythonTableRead._emit_overflow_safe_batches(pydict, len(row_tuples), schema)

    def _create_split_read(self, split: Split, blob_parallelism: int = 1,
                           read_type=None, limit: Optional[int] = None,
                           push_down_limit: bool = True,
                           post_merge_filter=None,
                           eager_blob_fields=None,
                           post_filter_after_inline: bool = False,
                           predicate=_DEFAULT_PREDICATE,
                           defer_blob_resolution: bool = False) -> SplitRead:
        read = self._read
        sr = self._build_split_read(
            split,
            read_type,
            limit,
            push_down_limit,
            post_merge_filter,
            eager_blob_fields,
            post_filter_after_inline,
            predicate,
            defer_blob_resolution,
        )
        sr._blob_parallelism = blob_parallelism
        sr._validate_blob_descriptors = read._validate_blob_descriptors
        sr._parquet_row_group_cache = read._parquet_row_group_cache
        if sr._parquet_row_group_cache is None and isinstance(sr, DataEvolutionSplitRead):
            sr._parquet_row_group_cache = self._lookup_cache(sr)
        return sr

    @staticmethod
    def _lookup_cache(reader):
        """Reuse decoded integers, never matching row IDs, across lookups on a single snapshot."""
        predicate = reader.predicate_for_reader
        if (predicate is None or predicate.method not in ('in', 'equal')
                or reader.row_ranges is not None or reader.limit is not None
                or reader._post_merge_filter is not None):
            return None

        from pypaimon.schema.data_types import AtomicType
        from pypaimon.table.special_fields import SpecialFields
        fields = reader.read_fields
        if (SpecialFields.ROW_ID not in fields or len(fields) < 2
                or any(not isinstance(f.type, AtomicType) or f.type.type not in ('INT', 'BIGINT') for f in fields)):
            return None

        table = reader.table
        split = reader.split
        snapshot_id = table.options.get(CoreOptions.SCAN_SNAPSHOT_ID)
        if (snapshot_id is None or split.snapshot_id != snapshot_id or table.options.query_auth_enabled
                or table.catalog_environment.rest_table_response is not None
                or split.is_streaming or any(split.data_deletion_files or ())):
            return None

        from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
        # Limit a candidate file to at most 512 KiB of integer values.
        if (type(table.file_io) is not OssFileIO
                or any(f.external_path is not None or f.row_count * len(fields) > 65536 for f in split.files)):
            return None

        from pypaimon.execution.python.read.reader.format_pyarrow_reader import _PointLookupCache
        cache = getattr(table, '_lookup_row_groups', None)
        if cache is None:
            cache = vars(table).setdefault('_lookup_row_groups', _PointLookupCache())
        elif cache.pid != os.getpid():
            # Never acquire a lock inherited from a parent thread after fork.
            table._lookup_row_groups = cache = _PointLookupCache()
        return cache

    def _build_split_read(self, split: Split, read_type=None,
                          limit: Optional[int] = None,
                          push_down_limit: bool = True,
                          post_merge_filter=None,
                          eager_blob_fields=None,
                          post_filter_after_inline: bool = False,
                          predicate=_DEFAULT_PREDICATE,
                          defer_blob_resolution: bool = False) -> SplitRead:
        read = self._read
        predicate = read.predicate if predicate is _DEFAULT_PREDICATE else predicate
        effective_limit = (
            read.limit if limit is None else limit
        ) if push_down_limit else None
        effective_read_type = read_type if read_type is not None else read._adapter_read_type
        scan_read_type = (file_projection.with_predicate_extra_fields(read, read_type)
                          if read_type is not None else read._scan_read_type)
        # the columns authorization widens the read with are plain top-level ones, so each
        # gets a one-segment path; without them the outer extraction sees fewer paths than fields
        nested_name_paths = file_projection.nested_name_paths(read)
        if nested_name_paths and len(nested_name_paths) < len(effective_read_type):
            nested_name_paths = list(nested_name_paths) + [
                [f.name] for f in effective_read_type[len(nested_name_paths):]]
        if read.table.is_primary_key_table and (
                getattr(split, 'is_streaming', False)
                or not raw_read_allowed(split)):
            inner_read_type = scan_read_type
            outer_extract_name_paths: Optional[List[List[str]]] = None
            if nested_name_paths and any(
                    len(p) > 1 for p in nested_name_paths):
                # Inner: full ROW for the merge function. Outer: extract
                # the requested sub-paths back to the user's flat schema.
                inner_read_type = file_projection.with_predicate_extra_fields(
                    read, self._widen_to_top_level_for_merge(nested_name_paths))
                outer_extract_name_paths = nested_name_paths

            # When the user's projection drops a ``sequence.field``, the merge
            # heap can't compare it. Inject the missing sequence field(s) into
            # the value row so the comparator resolves, then project them back
            # out after merging (mirrors Java MergeFileSplitRead.withReadType +
            # projectOuter). Reuses the OuterProjectionRecordReader machinery.
            seq_fields = py_options.sequence_field(read.table.options)
            if seq_fields:
                present = {f.name for f in inner_read_type}
                missing = [name for name in seq_fields if name not in present]
                if missing:
                    table_fields_by_name = {f.name: f for f in read.table.fields}
                    extra = []
                    for name in missing:
                        field = table_fields_by_name.get(name)
                        if field is None:
                            raise ValueError(
                                "sequence.field %r not found in table schema"
                                % (name,))
                        extra.append(field)
                    inner_read_type = list(inner_read_type) + extra
                    if outer_extract_name_paths is None:
                        # Drop the injected seq columns: project back to the
                        # user's requested (flat) columns in order.
                        outer_extract_name_paths = [
                            [f.name] for f in effective_read_type]
            if read_type is None and outer_extract_name_paths is None and file_projection.needs_output_projection(read):
                outer_extract_name_paths = file_projection.output_extract_name_paths(read)
            return MergeFileSplitRead(
                table=read.table,
                predicate=predicate,
                read_type=inner_read_type,
                split=split,
                row_tracking_enabled=False,
                outer_extract_name_paths=outer_extract_name_paths,
                outer_flat_read_type=(
                    effective_read_type if outer_extract_name_paths else None),
                limit=effective_limit,
            )
        elif read.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            if nested_name_paths and any(
                    len(p) > 1 for p in nested_name_paths):
                if not self._only_map_key_nested_paths():
                    raise NotImplementedError(
                        "ROW nested-field projection on data-evolution tables "
                        "is not yet supported")
                scan_read_type = file_projection.with_predicate_extra_fields(
                    read, self._widen_to_top_level_for_merge(nested_name_paths))
                outer_extract_name_paths = nested_name_paths
            else:
                outer_extract_name_paths = None
            if (outer_extract_name_paths is None
                    and read_type is None
                    and file_projection.needs_output_projection(read)):
                outer_extract_name_paths = file_projection.output_extract_name_paths(read)
            return DataEvolutionSplitRead(
                table=read.table,
                predicate=predicate,
                read_type=scan_read_type,
                split=split,
                row_tracking_enabled=True,
                nested_name_paths=(
                    None if outer_extract_name_paths
                    else nested_name_paths),
                outer_extract_name_paths=outer_extract_name_paths,
                outer_flat_read_type=(
                    effective_read_type if outer_extract_name_paths else None),
                limit=effective_limit,
                post_merge_filter=post_merge_filter,
                eager_blob_fields=eager_blob_fields,
                post_filter_after_inline=post_filter_after_inline,
                defer_blob_resolution=defer_blob_resolution,
            )
        else:
            inner_read_type = scan_read_type
            outer_extract_name_paths: Optional[List[List[str]]] = None
            if nested_name_paths and any(
                    len(p) > 1 for p in nested_name_paths):
                # Mirror the merge path: read the full top-level columns so
                # the per-file field-id normalization applies (a leaf path is
                # only valid against the latest schema, not each file's own
                # names/types), then extract the requested sub-paths back to
                # the user's flat schema.
                inner_read_type = file_projection.with_predicate_extra_fields(
                    read, self._widen_to_top_level_for_merge(nested_name_paths))
                outer_extract_name_paths = nested_name_paths
            if read_type is None and outer_extract_name_paths is None and file_projection.needs_output_projection(read):
                outer_extract_name_paths = file_projection.output_extract_name_paths(read)
            return RawFileSplitRead(
                table=read.table,
                predicate=predicate,
                read_type=inner_read_type,
                split=split,
                row_tracking_enabled=read.table.options.get(CoreOptions.ROW_TRACKING_ENABLED),
                outer_extract_name_paths=outer_extract_name_paths,
                outer_flat_read_type=(
                    effective_read_type if outer_extract_name_paths else None),
                limit=effective_limit,
            )

    def _serialize_blob_views_as_descriptors(self, batch: pyarrow.RecordBatch, reader) -> pyarrow.RecordBatch:
        read = self._read
        if not read._blob_as_descriptor or not read._blob_view_output_indices:
            return batch
        lookup = getattr(reader, 'blob_view_lookup', None)
        if lookup is None:
            return batch
        for index in read._blob_view_output_indices:
            field_name = read._adapter_read_type[index].name
            if field_name not in batch.schema.names:
                continue
            converted = [
                lookup.serialize_view_field_value(value)
                for value in batch.column(field_name).to_pylist()
            ]
            column_idx = batch.schema.names.index(field_name)
            batch = batch.set_column(
                column_idx,
                pyarrow.field(field_name, pyarrow.large_binary(), nullable=True),
                pyarrow.array(converted, type=pyarrow.large_binary()),
            )
        return batch

    def _serialize_blob_view_row_tuple(self, row: OffsetRow, reader) -> tuple:
        read = self._read
        values = row.row_tuple[row.offset: row.offset + row.arity]
        if not read._blob_as_descriptor or not read._blob_view_output_indices:
            return values
        lookup = getattr(reader, 'blob_view_lookup', None)
        if lookup is None:
            return values
        converted = list(values)
        for index in read._blob_view_output_indices:
            converted[index] = lookup.serialize_view_field_value(converted[index])
        return tuple(converted)

    def _widen_to_top_level_for_merge(self, name_paths=None) -> List[DataField]:
        """Unique top-level fields from ``name_paths``, in path order."""
        read = self._read
        paths = file_projection.nested_name_paths(read) if name_paths is None else name_paths
        table_fields_by_name = {f.name: f for f in read._table_fields}
        paths_by_top = {}
        for path in paths or []:
            paths_by_top.setdefault(path[0], []).append(path)
        seen = set()
        widened: List[DataField] = []
        for path in paths or []:
            top_name = path[0]
            if top_name in seen:
                continue
            seen.add(top_name)
            field = table_fields_by_name.get(top_name)
            if field is None:
                raise ValueError(
                    "Nested projection top-level field %r not found in "
                    "table schema" % (top_name,))
            paths = paths_by_top[top_name]
            if (isinstance(field.type, MapType)
                    and all(len(path) > 1 for path in paths)
                    and not is_map_blob_type(field.type)
                    and not self._map_has_aggregator(top_name)):
                keys = []
                for path in paths:
                    if path[1] not in keys:
                        keys.append(path[1])
                try:
                    field = map_selected_keys_field(field, keys)
                except ValueError:
                    # Keys that cannot be encoded by the Java/Spark metadata
                    # contract still work through the complete-MAP fallback.
                    pass
            widened.append(field)
        return widened

    def _only_map_key_nested_paths(self) -> bool:
        read = self._read
        table_fields = {field.name: field for field in read.table.fields}
        for path in file_projection.nested_name_paths(read) or []:
            if len(path) == 1:
                continue
            field = table_fields.get(path[0])
            if len(path) != 2 or field is None \
                    or not isinstance(field.type, MapType):
                return False
        return True

    def _has_map_key_projection(self) -> bool:
        read = self._read
        table_fields = {field.name: field for field in read.table.fields}
        for path in file_projection.nested_name_paths(read) or []:
            field = table_fields.get(path[0])
            if len(path) == 2 and field is not None \
                    and isinstance(field.type, MapType):
                return True
        return False

    def _map_has_aggregator(self, field_name: str) -> bool:
        read = self._read
        options = read.table.options.data
        return (
            "fields.{}.aggregate-function".format(field_name) in options
            or "fields.default-aggregate-function" in options
        )

    def _create_reader_for_split(
            self, split, blob_parallelism=1, limit: Optional[int] = None):
        if has_nested_selection(split):
            options = self._read.table.options
            use_ids = (options.get(CoreOptions.ROW_TRACKING_ENABLED)
                       or options.get(CoreOptions.DATA_EVOLUTION_ENABLED))
            split = normalize_file_slices(split, use_ids)
        auth_result = None
        if isinstance(split, QueryAuthSplit):
            auth_result = split.auth_result
            split = split.split

        if auth_result is not None:
            return self._authed_reader(
                split, auth_result, blob_parallelism, limit)
        if limit is None:
            return self._create_split_read(
                split, blob_parallelism=blob_parallelism).create_reader()
        return self._create_split_read(
            split,
            blob_parallelism=blob_parallelism,
            limit=limit,
        ).create_reader()

    def _authed_reader(
            self, split, auth_result, blob_parallelism=1, limit: Optional[int] = None):
        read = self._read
        if self._has_map_key_projection():
            raise NotImplementedError(
                "MAP-key projection with query authorization is not supported")
        table_fields = read.table.fields
        read_fields = read._adapter_read_type
        masks = auth_result.column_masking or {}
        masked_fields = set(masks)
        # Split reads may filter loosely (merged rows, nested leaves), so filter exactly before LIMIT.
        post_filter = read.predicate
        filter_read_fields = (file_projection.with_predicate_extra_fields(read, read_fields)
                              if post_filter is not None else read_fields)
        # a split can carry rules without having been planned by a validating scan
        latest_fields = getattr(read, "_auth_schema", None)
        if latest_fields is None:
            latest_fields = read._auth_schema = latest_auth_fields(read.table)
        rules = validate_auth_rules(read.table, auth_result, latest_fields)
        # A generated alias may since have become a real column in the latest schema.
        rules.validate_read_type(
            latest_fields, filter_read_fields, file_projection.nested_name_paths(read), table_fields)
        effective_read_type = filter_read_fields + rules.get_extra_fields(filter_read_fields, table_fields)

        filter_fn = compile_row_filter(auth_result.filter)
        effective_limit = read.limit if limit is None else limit
        eager_blob_fields = set(rules.filter_fields)
        if post_filter is not None:
            # Only inputs of the filter and its masks are read eagerly.
            filter_names = predicate_field_names(post_filter)
            filter_masks = compile_auth_masking_rules(
                {name: rule for name, rule in masks.items() if name in filter_names},
                effective_read_type)
            eager_blob_fields.update(filter_names - masked_fields)
            for transform in filter_masks.values():
                eager_blob_fields.update(_collect_all_field_refs_from_transform(transform))
        inline_blob_fields = (
            read.table.options.blob_descriptor_fields()
            | read.table.options.blob_view_fields()
        )
        embed_filter = (
            filter_fn is not None
            and read.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
        )
        # If the auth filter references an inline BLOB, run it after inline resolution (in
        # the split read) so it sees resolved payloads while scalar BLOBs still defer.
        post_filter_after_inline = embed_filter and bool(rules.filter_fields & inline_blob_fields)
        split_read = self._create_split_read(
            split,
            blob_parallelism=blob_parallelism,
            read_type=effective_read_type,
            limit=limit,
            push_down_limit=post_filter is None and (filter_fn is None or embed_filter),
            post_merge_filter=filter_fn if embed_filter else None,
            eager_blob_fields=eager_blob_fields,
            post_filter_after_inline=post_filter_after_inline,
            # push down conjuncts without masked columns
            predicate=exclude_predicate_with_fields(post_filter, masked_fields),
            defer_blob_resolution=post_filter is not None,
        )
        reader = split_read.create_reader()

        needs_convert_back = False
        if not isinstance(reader, RecordBatchReader):
            schema = read_arrow_schema(effective_read_type)
            reader = RecordReaderToBatchAdapter(reader, schema, include_row_kind=read.include_row_kind)
            if getattr(reader, 'blob_field_indices', None) is None:
                from pypaimon.read.read_type import (
                    blob_field_indices, descriptor_field_indices_for_table,
                    vector_field_indices)
                reader.file_io = read.table.file_io
                reader.blob_field_indices = blob_field_indices(effective_read_type)
                reader.descriptor_field_indices = descriptor_field_indices_for_table(
                    read.table, effective_read_type)
                reader.vector_field_indices = vector_field_indices(effective_read_type)
            needs_convert_back = True

        if filter_fn and not embed_filter:
            reader = AuthFilterReader(reader, filter_fn)

        if post_filter is not None:
            # Filter on masked values but keep raw rows; masks apply after LIMIT.
            reader = FilterRecordBatchReader(
                reader, rewrite_predicate_indices(post_filter, effective_read_type),
                field_names=[field.name for field in effective_read_type],
                schema_fields=effective_read_type,
                filter_view=lambda batch: apply_auth_masking(batch, filter_masks))
        if effective_limit is not None and (post_filter is not None or (filter_fn and not embed_filter)):
            reader = LimitedRecordBatchReader(reader, effective_limit)

        if post_filter is not None and isinstance(split_read, DataEvolutionSplitRead):
            # Fetch only payloads output unmasked or read by a mask.
            needed = {f.name for f in read_fields} - masked_fields
            for transform in compile_auth_masking_rules(masks, effective_read_type).values():
                needed.update(_collect_all_field_refs_from_transform(transform))
            reader = split_read._resolve_deferred_blobs(
                reader, {f.name for f in effective_read_type} - needed)

        if auth_result.column_masking:
            reader = AuthMaskingReader(reader, auth_result.column_masking, effective_read_type)

        if len(effective_read_type) > len(read_fields):
            original_columns = [f.name for f in read_fields]
            reader = ColumnProjectReader(reader, original_columns)

        if needs_convert_back:
            reader = BatchToRecordReaderAdapter(reader)

        return reader

    def _arrow_schema(self):
        read = self._read
        schema = read.request._output_arrow_schema()
        return _add_row_kind_to_schema(schema) if read.include_row_kind else schema

    def _materialize(self, splits, parallelism=None, blob_parallelism=1):
        schema = self._arrow_schema()
        blob_parallelism = _resolve_blob_parallelism(blob_parallelism)
        read = self._read
        splits = read_splits(read.table, splits)
        workers = py_options.read_parallelism(read._read_parallelism, parallelism, len(splits))
        effective = _limit_parallelism(read, workers)
        if _should_run_parallel(read, splits, effective):
            return self._to_arrow_parallel(splits, schema, effective, blob_parallelism)

        batches = self._arrow_batch_generator(splits, schema, blob_parallelism)
        failure = None
        try:
            return pyarrow.Table.from_batches(batches, schema=schema)
        except BaseException as error:
            failure = error
            raise
        finally:
            close_read_source(batches, failure)

    def to_arrow_batch_reader(self, splits, parallelism=None, blob_parallelism=None):
        return self._arrow_reader(splits, parallelism, blob_parallelism, managed=False)

    def managed_arrow_batch_reader(self, splits, parallelism=None, blob_parallelism=None):
        return self._arrow_reader(splits, parallelism, blob_parallelism, managed=True)

    def _arrow_reader(self, splits, parallelism, blob_parallelism, *, managed):
        """Read lazily in split order."""
        read = self._read
        blob_parallelism = _resolve_blob_parallelism(blob_parallelism)
        splits = read_splits(read.table, splits)
        workers = py_options.read_parallelism(read._read_parallelism, parallelism, len(splits))
        effective = _limit_parallelism(read, workers)
        if _should_run_parallel(read, splits, effective):
            blob_parallelism = cap_blob_parallelism(
                min(effective, len(splits)), blob_parallelism)
        schema = self._arrow_schema()
        batches = self._arrow_batch_generator(splits, schema, blob_parallelism)
        if managed or (workers >= 2 and len(splits) >= 2) or _deferred_blob_limit_may_prune(read, splits):
            return _ClosableArrowBatchReader.from_batches(schema, batches)
        return pyarrow.RecordBatchReader.from_batches(schema, batches)


class PythonReadState:
    """Prepared file layout and caches owned by the Python backend."""

    reader_type = PythonTableRead
    schema_for_read = staticmethod(read_arrow_schema)

    def __init__(self, request):
        from pypaimon.execution.python.read.blob_read_support import deferred_blob_field_names

        self.table = request.table
        self._read_parallelism = self.table.options.get(py_options.READ_PARALLELISM)
        self.read_type = request.read_type
        self.output_projection = request.output_projection
        self.predicate = request.predicate
        file_projection.configure(self)
        check_supported(self.table)
        self._parquet_row_group_cache = None
        self._validate_blob_descriptors = None
        # Output positions in ``read_type``, not ``_scan_read_type``. Predicate
        # extras are appended for the inner scan and projected away before
        # ``_serialize_blob_view_row_tuple``; prepending them would make these
        # indices rewrite the wrong columns.
        blob_view_fields = self.table.options.blob_view_fields()
        self._blob_view_output_indices = tuple(
            i for i, field in enumerate(self._adapter_read_type)
            if field.name in blob_view_fields
        )
        self._blob_as_descriptor = bool(self.table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR))
        self._deferred_blob_fields = (
            deferred_blob_field_names(
                self.table,
                self._scan_read_type,
                self.predicate,
                request.limit,
            )
            if self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED) else set()
        )

    def configure_lance_export(self, columns, validate):
        # Check legacy video descriptors before resolving ordinary BLOB columns.
        def validate_descriptors(name, values):
            if name in columns:
                validate(name, values)

        self._validate_blob_descriptors = validate_descriptors

    @property
    def limit(self):
        return self.request.limit

    @property
    def include_row_kind(self):
        return self.request.include_row_kind


def _limit_parallelism(read, effective: int) -> int:
    """Bound speculative unfiltered LIMIT reads."""
    if read.limit is None or (read.limit > 0 and read.predicate is not None):
        return effective
    return min(effective, max(1, read.limit))


def _add_row_kind_column_to_batch(
    batch: pyarrow.RecordBatch,
    default_row_kind: str = "+I"
) -> pyarrow.RecordBatch:
    """Add a _row_kind column to an existing batch."""
    row_kind_array = pyarrow.array([default_row_kind] * batch.num_rows, type=pyarrow.string())
    new_schema = _add_row_kind_to_schema(batch.schema)
    columns = [row_kind_array] + batch.columns
    return pyarrow.RecordBatch.from_arrays(columns, schema=new_schema)


def _should_run_parallel(read, splits, effective):
    return effective >= 2 and len(splits) >= 2 and not _deferred_blob_limit_may_prune(read, splits)


def _deferred_blob_limit_may_prune(read, splits):
    if read.limit is None or not (read._deferred_blob_fields or _resolved_blob_fields(read)):
        return False
    remaining = read.limit
    for split in splits:
        count = split.merged_row_count()
        if count is None or count > remaining:
            return True
        remaining -= count
    return False


def _resolved_blob_fields(read) -> set:
    """Projected BLOB fields materialized before emitting a batch."""
    options = read.table.options
    if options.get(CoreOptions.BLOB_AS_DESCRIPTOR):
        return set()
    if read.table.is_primary_key_table:
        return {field.name for field in read._scan_read_type if is_blob_file_field(field)}
    inline_fields = (
        options.blob_descriptor_fields()
        | options.blob_view_fields()
    )
    read_names = {
        field.name
        for field in getattr(read, '_scan_read_type', read._adapter_read_type)
    }
    return inline_fields & read_names


def _begin_auth_read(self, splits):
    """Refresh the schema the rules are validated against, once for this read.

    Splits are read concurrently and temporal alignment gives each one its own rule object,
    so a per-split refresh would ask the catalog once per worker; a per-reader one would let
    a later read reuse a schema fetched for an earlier one.
    """

    self._auth_schema = None
    for split in splits:
        if isinstance(split, QueryAuthSplit) and split.auth_result is not None:
            self._auth_schema = latest_auth_fields(self.table)
            return
