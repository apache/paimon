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

import os
from abc import ABC, abstractmethod
from copy import copy
from functools import partial
from typing import Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple, TypeVar

import pyarrow as pa

from pypaimon.execution.python.schema.data_file import data_file_fields
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.merge_engine_dispatch import build_merge_function
from pypaimon.execution.python.read.predicate import predicate_to_arrow
from pypaimon.execution.python.read.reader.sparse_update_merge_function import SparseUpdateMergeFunction
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common.table_options import MergeEngine
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.common.predicate import Predicate
from pypaimon.execution.python.deletionvectors import (
    ApplyDeletionVectorReader,
    PositionMappedDeletionVector,
)
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.data.map_shared_shredding import (
    is_map_selected_keys_field,
    map_selected_keys,
    map_selected_keys_field,
)
from pypaimon.globalindex import Range
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.read.blob_read_support import deferred_blob_field_names
from pypaimon.utils.path import format_identifier
from pypaimon.execution.python.read.interval_partition import IntervalPartition, SortedRun
from pypaimon.execution.python.read.partition_info import PartitionInfo
from pypaimon.execution.python.read.push_down import predicate_supports_arrow_filter, trim_predicate_by_fields
from pypaimon.read.push_down_utils import (
    predicate_field_names,
    predicate_for_physical_fields,
    predicate_matches_physical_names,
    rewrite_predicate_indices)
from pypaimon.execution.python.read.reader.concat_batch_reader import (
    BlobFallbackBatchReader, ConcatBatchReader,
    MergeAllBatchReader, DataEvolutionMergeReader, DataEvolutionRangeMergeReader)
from pypaimon.execution.python.read.reader.concat_record_reader import ConcatRecordReader

from pypaimon.execution.python.read.reader.auth_masking_reader import AuthFilterReader
from pypaimon.execution.python.read.reader.data_file_batch_reader import DataFileBatchReader
from pypaimon.execution.python.read.reader.deferred_blob_resolve_reader import \
    DeferredBlobResolveReader
from pypaimon.execution.python.read.reader.drop_delete_reader import DropDeleteRecordReader
from pypaimon.execution.python.read.reader.empty_record_reader import EmptyFileRecordReader
from pypaimon.execution.python.read.reader.field_bunch import BlobBunch, DataBunch, FieldBunch, VectorBunch
from pypaimon.read.read_type import (
    blob_field_indices, descriptor_field_indices_for_table,
    descriptor_field_names_for_table, vector_field_indices)
from pypaimon.execution.python.read.reader.filter_record_reader import FilterRecordReader
from pypaimon.execution.python.read.reader.format_avro_reader import FormatAvroReader
from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (
    BlobDataBatchReader, BlobInlineConvertReader)
from pypaimon.execution.python.read.reader.blob_view_read_support import (
    needs_blob_inline_convert, wrap_record_reader_with_blob_inline_convert)
from pypaimon.execution.python.read.reader.filter_record_batch_reader import FilterRecordBatchReader
from pypaimon.execution.python.read.reader.limited_record_reader import LimitedRecordBatchReader, LimitedRecordReader
from pypaimon.execution.python.read.reader.row_range_filter_record_reader import RowIdFilterRecordBatchReader
from pypaimon.execution.python.read.reader.format_blob_reader import FormatBlobReader
from pypaimon.execution.python.read.reader.format_pyarrow_reader import FormatPyArrowReader, _PointLookupCache
from pypaimon.execution.python.read.reader.format_row_reader import FormatRowReader
from pypaimon.execution.python.read.reader.format_mosaic_reader import FormatMosaicReader
from pypaimon.execution.python.read.reader.format_vortex_reader import FormatVortexReader
from pypaimon.execution.python.read.reader.iface.record_batch_reader import (
    RecordBatchReader, RowPositionReader, EmptyRecordBatchReader)
from pypaimon.execution.python.read.reader.iface.record_reader import RecordReader
from pypaimon.execution.python.read.reader.key_value_unwrap_reader import \
    KeyValueUnwrapRecordReader
from pypaimon.execution.python.read.reader.key_value_wrap_reader import KeyValueWrapReader
from pypaimon.execution.python.read.reader.shard_batch_reader import ShardBatchReader
from pypaimon.execution.python.read.reader.aggregation_merge_function import (
    AggregateMergeFunction, build_field_aggregators)
from pypaimon.execution.python.read.reader.reducer_merge_function_wrapper import \
    ReducerMergeFunctionWrapper
from pypaimon.execution.python.read.reader.sort_merge_reader import (
    SortMergeReaderWithMinHeap, builtin_seq_comparator)
from pypaimon.read.split import DataSplit, Split
from pypaimon.read.sliced_split import SlicedSplit
from pypaimon.schema.data_types import DataField, MapType, PyarrowFieldParser
from pypaimon.table.special_fields import SpecialFields
from pypaimon.globalindex.indexed_split import IndexedSplit
from pypaimon.execution.python.utils.data_evolution_utils import is_dedicated, retrieve_anchor_file, row_id_groups

KEY_PREFIX = "_KEY_"
# Match Java's reserved key-field range without overlapping valid user IDs.
KEY_FIELD_ID_START = SpecialFields.SYSTEM_FIELD_ID_START
NULL_FIELD_INDEX = -1


ROW_SIDECAR_FORMAT = py_options.FILE_FORMAT_ROW

_RangeItem = TypeVar("_RangeItem")


class _RerankSplit(IndexedSplit):
    """Single-file physical positions already checked for deletions by vector search."""


class _PreloadedDeletionVectorSplit(DataSplit):
    """A temporary single-file split for in-process reads only.

    Reuse the deletion vector loaded to track physical row positions when
    filtering the corresponding data rows.
    """

    def __init__(self, data_file, partition, bucket, deletion_file, deletion_vector, raw_convertible=True):
        super().__init__([data_file], partition, bucket, raw_convertible, [deletion_file])
        self.deletion_vector = deletion_vector


class SplitRead(ABC):
    """Abstract base class for split reading operations."""

    def __init__(
            self,
            table,
            predicate: Optional[Predicate],
            read_type: List[DataField],
            split: Split,
            row_tracking_enabled: bool,
            nested_name_paths: Optional[List[List[str]]] = None,
            limit: Optional[int] = None):
        from pypaimon.execution.python.file_store_table import FileStoreTable

        self.table: FileStoreTable = table
        self.predicate = predicate
        self.push_down_predicate = self._push_down_predicate()
        self._arrow_filter_pushdown_enabled = predicate_supports_arrow_filter(
            self.push_down_predicate) and not self._has_row_tracking_predicate()
        self.split = split
        self.row_tracking_enabled = row_tracking_enabled
        self.value_arity = len(read_type)
        self.nested_name_paths = nested_name_paths
        self.limit = limit
        self._blob_parallelism = 1
        self._validate_blob_descriptors = None
        self._parquet_row_group_cache = None
        # Snapshot the raw value-side schema before _create_key_value_fields
        # wraps it, so MergeFileSplitRead can hand per-value-field nullable
        # flags to merge functions that enforce NOT-NULL on every add().
        self.value_fields = list(read_type)

        self.trimmed_primary_key = self.table.trimmed_primary_keys
        self.read_fields = read_type
        self._cached_nested_path_by_name = self._compute_nested_path_by_name()
        self.schema_id_2_fields = {}
        self.deletion_file_readers = {}
        # Apply filter only when all predicate columns are read by this scan,
        # AND remap predicate leaf indices into the row layout the reader sees.
        # Predicate leaves carry an `index` baked in by PredicateBuilder against
        # the *original* table schema; if `read_type` is narrower or reordered,
        # that index no longer matches the OffsetRow handed to
        # FilterRecordReader (which would otherwise raise IndexError).
        # MergeFileSplitRead adds physical fields to `read_fields` when it
        # opens a reader. `read_type` describes the unwrapped value row that
        # FilterRecordReader evaluates.
        read_type_names = {f.name for f in read_type}
        if (
                self.predicate is not None
                and predicate_field_names(self.predicate).issubset(read_type_names)
                and predicate_matches_physical_names(self.predicate)
        ):
            self.predicate_for_reader = rewrite_predicate_indices(
                self.predicate, read_type
            )
        else:
            self.predicate_for_reader = None
        self._blob_view_prescan = False

    def _needs_blob_inline_convert(self) -> bool:
        return needs_blob_inline_convert(self.table)

    def _wrap_batch_reader_with_blob_inline_convert(
            self, reader: RecordBatchReader) -> RecordBatchReader:
        if not self._needs_blob_inline_convert() or self._blob_view_prescan:
            return reader
        return BlobInlineConvertReader(
            reader,
            self.table,
            prescan_reader_factory=lambda names: self._create_blob_view_prescan_reader(names),
            validate_descriptors=self._validate_blob_descriptors,
            blob_parallelism=self._blob_parallelism,
        )

    def _blob_view_prescan_limit(self) -> Optional[int]:
        # Prescan only projects view columns. A predicate/auth filter selects a
        # different first-N than LIMIT alone, so do not cap the prescan; the
        # outer reader still applies LIMIT after filtering.
        if self.predicate is not None:
            return None
        if getattr(self, '_post_merge_filter', None) is not None:
            return None
        return self.limit

    def _create_blob_view_prescan_reader(self, field_names: set):
        raise NotImplementedError

    def _compute_nested_path_by_name(self) -> Optional[Dict[str, List[str]]]:
        if not self.nested_name_paths:
            return None
        if not any(len(p) > 1 for p in self.nested_name_paths):
            return None
        out: Dict[str, List[str]] = {}
        for f, path in zip(self.read_fields[:self.value_arity],
                           self.nested_name_paths):
            out[f.name] = path
        return out

    def _nested_path_by_name(self) -> Optional[Dict[str, List[str]]]:
        return self._cached_nested_path_by_name

    def _resolve_schema(self, schema_id: int):
        """Resolve schema, short-circuiting current table schema id to avoid
        filesystem access (REST catalog would get 403).
        """
        if schema_id == self.table.table_schema.id:
            return self.table.table_schema
        return self.table.schema_manager.get_schema(schema_id)

    def _push_down_predicate(self) -> Optional[Predicate]:
        if self.predicate is None:
            return None
        elif self._has_row_tracking_predicate():
            # Metadata is assigned after file decoding. Filtering here would
            # see missing/NULL versions and renumber positional row IDs.
            return None
        elif self.table.is_primary_key_table:
            physical = predicate_for_physical_fields(self.predicate, self.table.fields)
            pk_predicate = trim_predicate_by_fields(physical, self.table.primary_keys)
            if not pk_predicate:
                return None
            return pk_predicate
        else:
            return predicate_for_physical_fields(self.predicate, self.table.fields)

    def _assigns_row_id(self) -> bool:
        return any(f.name == SpecialFields.ROW_ID.name for f in self.read_fields)

    def _has_row_tracking_predicate(self) -> bool:
        return (self.table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
                and self.predicate is not None
                and bool(predicate_field_names(self.predicate) & {
                    SpecialFields.ROW_ID.name, SpecialFields.SEQUENCE_NUMBER.name}))

    @abstractmethod
    def create_reader(self) -> RecordReader:
        """Create a record reader for the given split."""

    # row_ranges: stable global row IDs for data-evolution reads.
    # physical_row_ranges: file-local positions after resolving the table's
    # IndexedSplit coordinate system.
    # shard_range: from SlicedSplit (parallel shard scan), a contiguous [start, end) row range within the file.
    def file_reader_supplier(self, file: DataFileMeta, for_merge_read: bool,
                             read_fields: List[str], row_tracking_enabled: bool,
                             row_ranges: Optional[List[Range]] = None,
                             physical_row_ranges: Optional[List[Range]] = None,
                             shard_range: Optional[Tuple[int, int]] = None) -> RecordBatchReader:
        if row_ranges is not None and physical_row_ranges is not None:
            raise ValueError(
                "row_ranges and physical_row_ranges cannot be used together")
        (
            read_file_fields,
            read_arrow_predicate,
            read_paimon_predicate,
        ) = self._get_fields_and_predicate(file.schema_id, read_fields)
        if (file.file_name in self.deletion_file_readers
                or (for_merge_read and self.row_ranges is not None)
                or physical_row_ranges is not None
                # A shard range and _ROW_ID values are counted on the rows the
                # format reader returns, so it must not filter them either.
                or shard_range is not None
                or self._assigns_row_id()):
            # DVs and indexed PK ranges refer to physical file positions.
            # Filtering or skipping row groups here would renumber those rows.
            # Apply the residual predicate after position selection and merging.
            read_arrow_predicate = None
            read_paimon_predicate = None

        # Use external_path if available, otherwise use file_path
        file_path = file.physical_path()
        file_format = format_identifier(os.path.basename(file_path))

        batch_size = self.table.options.get(py_options.READ_BATCH_SIZE)

        effective_row_ranges = None
        row_range_base = file.first_row_id
        if row_ranges is not None:
            effective_row_ranges = Range.and_(row_ranges, [file.row_id_range()])
            if len(effective_row_ranges) == 0:
                return EmptyRecordBatchReader()
        elif physical_row_ranges is not None:
            effective_row_ranges = Range.and_(
                physical_row_ranges,
                [Range(0, file.row_count - 1)],
            )
            row_range_base = 0
            if len(effective_row_ranges) == 0:
                return EmptyRecordBatchReader()

        row_sidecar_selected = False
        row_sidecar_file = self._row_sidecar_file_name(file)
        descriptor_projection = (
            self.table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR)
            and any(self.read_fields[index].name in read_fields
                    for index in blob_field_indices(self.read_fields)))
        if (physical_row_ranges is None
                and not descriptor_projection
                and row_sidecar_file is not None
                and self._should_read_row_sidecar(
                    file,
                    effective_row_ranges,
                    row_sidecar_file,
                    py_options.data_evolution_row_sidecar_max_selected_rows(self.table.options),
                    py_options.data_evolution_row_sidecar_max_selection_ratio(self.table.options))):
            file_path = self._aligned_extra_file_path(file, row_sidecar_file)
            file_format = ROW_SIDECAR_FORMAT
            row_sidecar_selected = True

        # Prepare file-local native row selection. Existing native formats
        # consume row indices; Parquet keeps compact ranges to avoid expanding
        # large selections into millions of Python integers.
        row_indices = None
        parquet_row_ranges = None
        if effective_row_ranges is not None:
            row_index_formats = (py_options.FILE_FORMAT_BLOB,
                                 py_options.FILE_FORMAT_VIDEO,
                                 py_options.FILE_FORMAT_VORTEX,
                                 py_options.FILE_FORMAT_ROW)
            if file_format in row_index_formats:
                row_indices = [
                    row_id - row_range_base
                    for row_range in effective_row_ranges
                    for row_id in range(row_range.from_, row_range.to + 1)
                ]
            elif (file_format == py_options.FILE_FORMAT_PARQUET
                  and read_arrow_predicate is None):
                parquet_row_ranges = []
                merged_ranges = Range.sort_and_merge_overlap(
                    effective_row_ranges, True)
                for r in merged_ranges:
                    start = max(0, r.from_ - row_range_base)
                    end = min(
                        file.row_count - 1,
                        r.to - row_range_base,
                    )
                    if end >= start:
                        parquet_row_ranges.append((start, end))
                if not parquet_row_ranges:
                    return EmptyRecordBatchReader()
        elif (isinstance(self._parquet_row_group_cache, _PointLookupCache)
              and file_format == py_options.FILE_FORMAT_PARQUET
              and read_arrow_predicate is None and file.row_count > 0):
            # Select complete row groups without changing logical row ranges.
            # Data Evolution still merges columns and applies the predicate.
            parquet_row_ranges = [(0, file.row_count - 1)]

        # Map nested paths into the order the format reader will see.
        nested_path_by_name = self._nested_path_by_name()
        has_nested = nested_path_by_name is not None

        # Field-id based per-file read (non-nested): select the file's OWN
        # physical fields by field id and read them under the file's original
        # names/types. A normalize step in DataFileBatchReader then aligns the
        # batch to the latest read schema by field id (not by name), so a
        # rename follows the id and a dropped-then-readded name cannot revive
        # stale data. Nested-projection reads stay on the legacy name path.
        file_read_fields = None if has_nested else self._file_read_fields(file)
        target_fields = None if has_nested else self._target_read_fields()
        if file_read_fields is not None:
            read_file_fields = [f.name for f in file_read_fields]
            name_to_field: Dict[str, DataField] = {
                f.name: f for f in file_read_fields}
        else:
            # Cover both the merge-internal aliases (``_KEY_id``) and the
            # bare user-facing PK name (``id``) the file actually stores.
            name_to_field = {f.name: f for f in self.read_fields}
            _, _trimmed_lookup_fields = self._get_trimmed_fields(
                self._get_read_data_fields(), self._get_all_data_fields()
            )
            for f in _trimmed_lookup_fields:
                name_to_field.setdefault(f.name, f)

        format_reader: RecordBatchReader
        if file_format == py_options.FILE_FORMAT_AVRO:
            avro_nested_paths = (
                [nested_path_by_name[name] for name in read_file_fields]
                if has_nested else None
            )
            # Pass the alias-safe union so FormatAvroReader can resolve
            # the bare PK name (e.g. ``id``) requested by read_file_fields,
            # even when value projection drops it from self.read_fields.
            format_reader = FormatAvroReader(
                self.table.file_io, file_path, read_file_fields,
                list(name_to_field.values()),
                read_arrow_predicate, batch_size=batch_size,
                nested_name_paths=avro_nested_paths)
        elif file_format in (
                py_options.FILE_FORMAT_BLOB,
                py_options.FILE_FORMAT_VIDEO):
            if has_nested:
                raise NotImplementedError(
                    "Nested-field projection is not supported on BLOB files")
            blob_as_descriptor = self._read_blob_as_descriptor(read_file_fields)
            blob_parallelism = self._blob_parallelism
            format_reader = FormatBlobReader(self.table.file_io, file_path, read_file_fields,
                                             self.read_fields, read_arrow_predicate, blob_as_descriptor,
                                             batch_size=batch_size,
                                             row_indices=row_indices,
                                             blob_parallelism=blob_parallelism,
                                             file_size=file.file_size,
                                             index_cache=self.table.catalog_environment.blob_index_cache())
        elif file_format == py_options.FILE_FORMAT_VORTEX:
            if has_nested:
                raise NotImplementedError(
                    "Nested-field projection is not supported on Vortex files")
            ordered_read_fields = [name_to_field[n] for n in read_file_fields if n in name_to_field]
            predicate_fields = (
                predicate_field_names(self.push_down_predicate)
                if self.push_down_predicate else set())
            # Vortex translates Arrow comparisons with IEEE semantics and uses bitwise
            # float membership for is_in. The residual filter still handles unsupported expressions.
            format_reader = FormatVortexReader(self.table.file_io, file_path, ordered_read_fields,
                                               read_arrow_predicate, batch_size=batch_size,
                                               row_indices=row_indices,
                                               shard_range=shard_range,
                                               predicate_fields=predicate_fields)
        elif file_format == py_options.FILE_FORMAT_MOSAIC:
            if has_nested:
                raise NotImplementedError(
                    "Nested-field projection is not supported on Mosaic files")
            ordered_read_fields = [name_to_field[n] for n in read_file_fields if n in name_to_field]
            row_group_predicate = (
                read_paimon_predicate
                if file.schema_id == self.table.table_schema.id else None
            )
            format_reader = FormatMosaicReader(self.table.file_io, file_path, ordered_read_fields,
                                               read_arrow_predicate, batch_size=batch_size,
                                               row_group_predicate=row_group_predicate)
        elif file_format == py_options.FILE_FORMAT_PARQUET or file_format == py_options.FILE_FORMAT_ORC:
            ordered_read_fields = [name_to_field[n] for n in read_file_fields if n in name_to_field]
            ordered_nested_paths = (
                [nested_path_by_name[f.name] for f in ordered_read_fields]
                if has_nested else None
            )
            predicate_fields = (
                predicate_field_names(self.push_down_predicate)
                if self.push_down_predicate else set())
            format_reader = FormatPyArrowReader(
                self.table.file_io, file_format, file_path,
                ordered_read_fields, read_arrow_predicate, batch_size=batch_size,
                options=self.table.options,
                nested_name_paths=ordered_nested_paths,
                predicate_field_names=predicate_fields,
                row_ranges=parquet_row_ranges,
                row_group_cache=self._parquet_row_group_cache,
                file_size=file.file_size)
        elif file_format == py_options.FILE_FORMAT_ROW:
            if has_nested:
                raise NotImplementedError(
                    "Nested-field projection is not supported on ROW files")
            file_schema = self._resolve_schema(file.schema_id)
            if file.write_cols:
                field_map = {f.name: f for f in file_schema.fields}
                row_full_fields = [field_map[n] for n in file.write_cols
                                   if n in field_map]
            elif self.table.is_primary_key_table:
                row_full_fields = self._key_value_storage_fields(
                    file_schema.fields)
            else:
                row_full_fields = data_file_fields(file_schema)
            format_reader = FormatRowReader(
                self.table.file_io, file_path, read_file_fields,
                row_full_fields,
                read_arrow_predicate, batch_size=batch_size,
                row_indices=row_indices)
        elif file_format in ('json', 'csv'):
            raise NotImplementedError(
                f"Reading '{file_format}' format is not yet supported in Python SDK. "
                f"Supported formats: parquet, orc, avro, vortex, mosaic, blob, row.")
        else:
            raise ValueError(f"Unexpected file format: {file_format}")

        index_mapping = self.create_index_mapping()
        partition_info = self._create_partition_info()
        system_fields = SpecialFields.find_system_fields(self.read_fields)
        table_schema_fields = (
            SpecialFields.row_type_with_row_tracking(self.table.table_schema.fields)
            if row_tracking_enabled else self.table.table_schema.fields
        )
        if target_fields is not None:
            selected_by_id = {
                field.id: field for field in target_fields
                if is_map_selected_keys_field(field)
            }
            if selected_by_id:
                table_schema_fields = [
                    selected_by_id.get(field.id, field)
                    for field in table_schema_fields
                ]

        # When native shard pushdown is used, the format reader only returns rows
        # starting from shard_range[0], so _ROW_ID must be offset accordingly.
        effective_first_row_id = file.first_row_id
        if (shard_range is not None and file.first_row_id is not None
                and file_format == py_options.FILE_FORMAT_VORTEX):
            effective_first_row_id = file.first_row_id + shard_range[0]

        if for_merge_read:
            reader = DataFileBatchReader(
                format_reader,
                index_mapping,
                partition_info,
                self.trimmed_primary_key,
                table_schema_fields,
                file.max_sequence_number,
                effective_first_row_id,
                row_tracking_enabled,
                system_fields,
                file_io=self.table.file_io,
                row_id_offsets=row_indices,
                row_id_offset_ranges=parquet_row_ranges,
                file_data_fields=file_read_fields,
                target_data_fields=target_fields)
        else:
            reader = DataFileBatchReader(
                format_reader,
                index_mapping,
                partition_info,
                None,
                table_schema_fields,
                file.max_sequence_number,
                effective_first_row_id,
                row_tracking_enabled,
                system_fields,
                file_io=self.table.file_io,
                row_id_offsets=row_indices,
                row_id_offset_ranges=parquet_row_ranges,
                file_data_fields=file_read_fields,
                target_data_fields=target_fields)

        if row_sidecar_selected:
            inline_fields = (CoreOptions.blob_descriptor_fields(self.table.options)
                             | CoreOptions.blob_view_fields(self.table.options))
            if inline_fields:
                reader = BlobDataBatchReader(reader, inline_fields)

        # For non-Vortex formats, wrap with RowIdFilterRecordBatchReader
        if (effective_row_ranges is not None
                and row_indices is None
                and parquet_row_ranges is None):
            reader = RowIdFilterRecordBatchReader(
                reader, row_range_base, effective_row_ranges)

        # For formats without native shard support, wrap with ShardBatchReader
        if shard_range is not None and file_format != py_options.FILE_FORMAT_VORTEX:
            reader = ShardBatchReader(reader, shard_range[0], shard_range[1])

        return reader

    def _read_blob_as_descriptor(self, field_names: List[str]) -> bool:
        if self.table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR):
            return True
        video_fields = CoreOptions.video_frame_fields(self.table.options)
        if video_fields.intersection(field_names):
            return True
        deferred_fields = getattr(self, '_deferred_blob_fields', set())
        return any(field_name in deferred_fields for field_name in field_names)

    @staticmethod
    def _row_sidecar_file_name(file: DataFileMeta) -> Optional[str]:
        row_files = [
            extra_file for extra_file in file.extra_files
            if SplitRead._is_row_sidecar_file(extra_file)
        ]
        return row_files[0] if len(row_files) == 1 else None

    @staticmethod
    def _should_read_row_sidecar(file: DataFileMeta,
                                 effective_row_ranges: Optional[List[Range]],
                                 row_sidecar_file: Optional[str],
                                 max_selected_rows: int,
                                 max_selection_ratio: float) -> bool:
        if (not effective_row_ranges
                or file.row_count <= 0
                or DataFileMeta.is_blob_file(file.file_name)
                or DataFileMeta.is_vector_file(file.file_name)
                or row_sidecar_file is None):
            return False

        selected_row_count = sum(
            r.count()
            for r in Range.sort_and_merge_overlap(effective_row_ranges, True)
        )
        if selected_row_count <= 0 or selected_row_count >= file.row_count:
            return False

        selection_ratio = float(selected_row_count) / float(file.row_count)
        return (selected_row_count <= max_selected_rows
                and selection_ratio <= max_selection_ratio)

    @staticmethod
    def _is_row_sidecar_file(file_name: str) -> bool:
        try:
            return format_identifier(file_name) == ROW_SIDECAR_FORMAT
        except Exception:
            return False

    @staticmethod
    def _aligned_extra_file_path(file: DataFileMeta, extra_file: str) -> str:
        return file.aligned_file_path(extra_file)

    def _get_fields_and_predicate(self, schema_id: int, read_fields):
        key = (schema_id, tuple(read_fields))
        if key not in self.schema_id_2_fields:
            nested_path_by_name = self._nested_path_by_name()
            schema = self._resolve_schema(schema_id)
            schema_fields = (
                SpecialFields.row_type_with_row_tracking(schema.fields)
                if self.row_tracking_enabled else schema.fields
            )
            schema_field_names = set(field.name for field in schema_fields)
            if self.table.is_primary_key_table:
                schema_field_names.add('_SEQUENCE_NUMBER')
                schema_field_names.add('_VALUE_KIND')
                if self.table.options.get(py_options.MERGE_ENGINE) == MergeEngine.SPARSE_UPDATE:
                    schema_field_names.add(SpecialFields.SPARSE_UPDATE.name)

            def _is_reachable(name: str) -> bool:
                if name in schema_field_names:
                    return True
                if nested_path_by_name is not None:
                    path = nested_path_by_name.get(name)
                    if path:
                        return path[0] in schema_field_names
                return False

            read_file_fields = [
                read_field for read_field in read_fields
                if _is_reachable(read_field)
            ]
            # File readers filter physical column names before field-id schema
            # normalization. A renamed or re-added name can identify a different
            # column, so cross-schema filtering must run after normalization.
            read_predicate = (trim_predicate_by_fields(self.push_down_predicate, read_file_fields)
                              if schema_id == self.table.table_schema.id else None)
            read_arrow_predicate = (
                predicate_to_arrow(read_predicate, PyarrowFieldParser.from_paimon_schema(schema_fields))
                if read_predicate and self._arrow_filter_pushdown_enabled
                else None
            )
            self.schema_id_2_fields[key] = (
                read_file_fields,
                read_arrow_predicate,
                read_predicate,
            )
        return self.schema_id_2_fields[key]

    @abstractmethod
    def _all_data_fields_from(self, fields: List[DataField]) -> List[DataField]:
        """Apply this split-read's data-field shaping (row-tracking / kv
        wrapping) to the given base ``fields``. Called both for the latest
        table schema and for an older file schema."""

    def _get_all_data_fields(self):
        return self._all_data_fields_from(self.table.fields)

    def _get_read_data_fields(self):
        return self._read_data_fields_from(self._get_all_data_fields())

    def _read_data_fields_from(self, all_data_fields):
        read_fields_by_id = {field.id: field for field in self.read_fields}
        result = []
        for data_field in all_data_fields:
            read_field = read_fields_by_id.get(data_field.id)
            if read_field is None:
                continue
            if (is_map_selected_keys_field(read_field)
                    and isinstance(data_field.type, MapType)):
                data_field = map_selected_keys_field(
                    data_field,
                    map_selected_keys(read_field.description),
                    value_type=data_field.type.value,
                )
            result.append(data_field)
        return result

    def _final_data_fields_from(self, all_data_fields: List[DataField]) -> List[DataField]:
        """The per-position target fields a batch must end up as: trimmed for
        kv (``_KEY_*``) duplicates and stripped of partition columns. The
        DataField analogue of ``_get_final_read_data_fields()``. Called with
        the latest-schema fields it yields the read target (latest names +
        types); called with a file's fields it yields what to physically read
        from that file (the file's own names + types)."""
        _, trimmed = self._get_trimmed_fields(
            self._read_data_fields_from(all_data_fields), all_data_fields)
        partition_keys = self.table.partition_keys
        if not partition_keys:
            return list(trimmed)
        return [f for f in trimmed if f.name not in partition_keys]

    def _target_read_fields(self) -> Optional[List[DataField]]:
        """Latest-schema target fields (names + types) that a normalized batch
        must align to, in order. None for nested-projection reads (kept on the
        legacy name-based path)."""
        if self._nested_path_by_name() is not None:
            return None
        return self._final_data_fields_from(self._get_all_data_fields())

    def _file_read_fields(self, file: DataFileMeta) -> Optional[List[DataField]]:
        """The fields to physically read from ``file``, in the file's own
        names/types, selected by field id against the read set. None for
        nested-projection reads."""
        if self._nested_path_by_name() is not None:
            return None
        file_schema = self._resolve_schema(file.schema_id)
        if file_schema is None:
            return None
        return self._final_data_fields_from(
            self._all_data_fields_from(file_schema.fields))

    def _create_key_value_fields(self, value_field: List[DataField]):
        all_data_fields = []

        # Merge keys must follow the same declared order as the sorted files.
        for field in self.table.trimmed_primary_keys_fields:
            key_field_name = f"{KEY_PREFIX}{field.name}"
            key_field_id = field.id + KEY_FIELD_ID_START
            key_field = DataField(key_field_id, key_field_name, field.type)
            all_data_fields.append(key_field)

        all_data_fields.append(SpecialFields.SEQUENCE_NUMBER)
        all_data_fields.append(SpecialFields.VALUE_KIND)

        for field in value_field:
            all_data_fields.append(field)

        return all_data_fields

    def _key_value_storage_fields(self, value_fields: List[DataField]):
        fields = self._create_key_value_fields(value_fields)
        if self.table.options.get(py_options.MERGE_ENGINE) == MergeEngine.SPARSE_UPDATE:
            fields.append(SpecialFields.SPARSE_UPDATE)
        return fields

    def create_index_mapping(self):
        if self._nested_path_by_name() is not None:
            return None
        base_index_mapping = self._create_base_index_mapping(self.read_fields, self._get_read_data_fields())
        trimmed_key_mapping, _ = self._get_trimmed_fields(self._get_read_data_fields(), self._get_all_data_fields())
        if base_index_mapping is None:
            mapping = trimmed_key_mapping
        elif trimmed_key_mapping is None:
            mapping = base_index_mapping
        else:
            combined = [0] * len(base_index_mapping)
            for i in range(len(base_index_mapping)):
                if base_index_mapping[i] < 0:
                    combined[i] = base_index_mapping[i]
                else:
                    combined[i] = trimmed_key_mapping[base_index_mapping[i]]
            mapping = combined

        if mapping is not None:
            for i in range(len(mapping)):
                if mapping[i] != i:
                    return mapping

        return None

    def _create_base_index_mapping(self, table_fields: List[DataField], data_fields: List[DataField]):
        index_mapping = [0] * len(table_fields)
        field_id_to_index = {field.id: i for i, field in enumerate(data_fields)}

        for i, table_field in enumerate(table_fields):
            field_id = table_field.id
            data_field_index = field_id_to_index.get(field_id)
            if data_field_index is not None:
                index_mapping[i] = data_field_index
            else:
                index_mapping[i] = NULL_FIELD_INDEX

        for i in range(len(index_mapping)):
            if index_mapping[i] != i:
                return index_mapping

        return None

    def _get_final_read_data_fields(self) -> List[str]:
        if self._nested_path_by_name() is not None:
            return self._remove_partition_fields(list(self.read_fields))
        _, trimmed_fields = self._get_trimmed_fields(
            self._get_read_data_fields(), self._get_all_data_fields()
        )
        return self._remove_partition_fields(trimmed_fields)

    def _remove_partition_fields(self, fields: List[DataField]) -> List[str]:
        partition_keys = self.table.partition_keys
        if not partition_keys:
            return [field.name for field in fields]

        fields_without_partition = []
        for field in fields:
            if field.name not in partition_keys:
                fields_without_partition.append(field)

        return [field.name for field in fields_without_partition]

    def _get_trimmed_fields(self, read_data_fields: List[DataField],
                            all_data_fields: List[DataField]) -> Tuple[List[int], List[DataField]]:
        trimmed_mapping = [0] * len(read_data_fields)
        trimmed_fields = []

        field_id_to_field = {field.id: field for field in all_data_fields}
        position_map = {}
        for i, field in enumerate(read_data_fields):
            is_key_field = field.name.startswith(KEY_PREFIX)
            if is_key_field:
                original_id = field.id - KEY_FIELD_ID_START
            else:
                original_id = field.id
            original_field = field_id_to_field.get(original_id)

            if original_id in position_map:
                trimmed_mapping[i] = position_map[original_id]
            else:
                position = len(trimmed_fields)
                position_map[original_id] = position
                trimmed_mapping[i] = position
                if is_key_field:
                    trimmed_fields.append(original_field)
                else:
                    trimmed_fields.append(field)

        return trimmed_mapping, trimmed_fields

    def _create_partition_info(self):
        if not self.table.partition_keys:
            return None
        partition_mapping = self._construct_partition_mapping()
        if not partition_mapping:
            return None
        return PartitionInfo(partition_mapping, self.split.partition)

    def _construct_partition_mapping(self) -> List[int]:
        if self._nested_path_by_name() is not None:
            partition_names = self.table.partition_keys
            mapping = [0] * (len(self.read_fields) + 1)
            p_count = 0
            for i, field in enumerate(self.read_fields):
                if field.name in partition_names:
                    partition_index = partition_names.index(field.name)
                    mapping[i] = -(partition_index + 1)
                    p_count += 1
                else:
                    mapping[i] = (i - p_count) + 1
            return mapping
        _, trimmed_fields = self._get_trimmed_fields(
            self._get_read_data_fields(), self._get_all_data_fields()
        )
        partition_names = self.table.partition_keys

        mapping = [0] * (len(trimmed_fields) + 1)
        p_count = 0

        for i, field in enumerate(trimmed_fields):
            if field.name in partition_names:
                partition_index = partition_names.index(field.name)
                mapping[i] = -(partition_index + 1)
                p_count += 1
            else:
                mapping[i] = (i - p_count) + 1

        return mapping

    def _has_vortex_files(self) -> bool:
        return any(
            format_identifier(os.path.basename(file.physical_path())) == py_options.FILE_FORMAT_VORTEX
            for file in self.split.files)

    def _genarate_deletion_file_readers(self):
        if isinstance(self.split, _PreloadedDeletionVectorSplit):
            vector = self.split.deletion_vector
            self.deletion_file_readers = {self.split.files[0].file_name: lambda: vector}
            return
        self.deletion_file_readers = {}
        if self.split.data_deletion_files:
            for data_file, deletion_file in zip(self.split.files, self.split.data_deletion_files):
                if deletion_file is not None:
                    # Create a callable method to read the deletion vector
                    self.deletion_file_readers[data_file.file_name] = lambda df=deletion_file: DeletionVector.read(
                        self.table.file_io, df)


def _split_local_row_ranges_by_file(
        files: List[DataFileMeta],
        row_ranges: List[Range]) -> Dict[str, List[Range]]:
    """Map split-local physical positions to file-local ranges.

    The split coordinate is the concatenation of ``files`` in list order for
    tables without row tracking, matching the native reader.
    """
    ranges_by_file = {}
    split_offset = 0
    for file in files:
        selected = Range.and_(
            row_ranges,
            [Range(split_offset, split_offset + file.row_count - 1)],
        )
        ranges_by_file[file.file_name] = [
            Range(row_range.from_ - split_offset,
                  row_range.to - split_offset)
            for row_range in selected
        ]
        split_offset += file.row_count
    return ranges_by_file


def _row_ranges_by_file(
        files: List[DataFileMeta],
        row_ranges: List[Range],
        ranges_use_row_ids: bool) -> Dict[str, List[Range]]:
    """Map table-path row ranges to file-local physical positions.

    Row-tracked append tables use stable global row IDs. Tables without row
    tracking use the split-local concatenation handled by
    :func:`_split_local_row_ranges_by_file`.
    """
    if not ranges_use_row_ids:
        return _split_local_row_ranges_by_file(files, row_ranges)

    ranges_by_file = {}
    for file in files:
        if file.first_row_id is None:
            raise ValueError(
                "Row-tracked file '%s' is missing first_row_id"
                % file.file_name
            )
        first_row_id = file.first_row_id
        selected = Range.and_(
            row_ranges,
            [Range(first_row_id, first_row_id + file.row_count - 1)],
        )
        ranges_by_file[file.file_name] = [
            Range(row_range.from_ - first_row_id,
                  row_range.to - first_row_id)
            for row_range in selected
        ]
    return ranges_by_file


class RawFileSplitRead(SplitRead):
    def __init__(
            self,
            table,
            predicate: Optional[Predicate],
            read_type: List[DataField],
            split: Split,
            row_tracking_enabled: bool,
            outer_extract_name_paths: Optional[List[List[str]]] = None,
            outer_flat_read_type: Optional[List[DataField]] = None,
            limit: Optional[int] = None,
            _blob_view_prescan: bool = False):
        self._physical_row_ranges = {}
        actual_split = split
        if isinstance(split, IndexedSplit):
            self._physical_row_ranges = _row_ranges_by_file(
                split.files,
                split.row_ranges(),
                row_tracking_enabled,
            )
            actual_split = split.data_split()
        # Nested-leaf projection is NOT pushed down by name: a leaf path is
        # only valid against the latest schema, while each data file stores
        # its own (possibly renamed / retyped) sub-fields. Instead the read
        # widens to the full top-level columns, which the per-file field-id
        # normalization aligns to the latest schema, and the requested leaf
        # paths are extracted afterwards (``outer_extract_name_paths``).
        super().__init__(
            table=table,
            predicate=predicate,
            read_type=read_type,
            split=actual_split,
            row_tracking_enabled=row_tracking_enabled,
            nested_name_paths=None,
            limit=limit)
        self._blob_view_prescan = _blob_view_prescan
        self.outer_extract_name_paths = outer_extract_name_paths
        self.outer_flat_read_type = outer_flat_read_type

    def _create_blob_view_prescan_reader(self, field_names: set):
        prescan_fields = [f for f in self.read_fields if f.name in field_names]
        if not prescan_fields:
            return EmptyRecordBatchReader()
        prescan_read = RawFileSplitRead(
            table=self.table,
            predicate=self.predicate,
            read_type=prescan_fields,
            split=self.split,
            row_tracking_enabled=False,
            limit=self._blob_view_prescan_limit(),
            _blob_view_prescan=True,
        )
        # self.split is already unwrapped from IndexedSplit. Keep its physical
        # selection so LIMIT preloads the same views as the main reader.
        prescan_read._physical_row_ranges = self._physical_row_ranges
        return prescan_read.create_reader()

    def raw_reader_supplier(self, file: DataFileMeta, dv_factory: Optional[Callable] = None) -> Optional[RecordReader]:
        read_fields = self._get_final_read_data_fields()
        physical_row_ranges = getattr(
            self, '_physical_row_ranges', {}).get(file.file_name)
        if physical_row_ranges == []:
            return None
        # Check if this is a SlicedSplit to get shard_file_idx_map
        shard_file_idx_map = (
            self.split.shard_file_idx_map() if isinstance(self.split, SlicedSplit) else {}
        )
        if file.file_name in shard_file_idx_map:
            (start_pos, end_pos) = shard_file_idx_map[file.file_name]
            if (start_pos, end_pos) == (-1, -1):
                return None
            file_batch_reader = self.file_reader_supplier(
                file=file,
                for_merge_read=False,
                read_fields=read_fields,
                row_tracking_enabled=True,
                physical_row_ranges=physical_row_ranges,
                shard_range=(start_pos, end_pos))
        else:
            file_batch_reader = self.file_reader_supplier(
                file=file,
                for_merge_read=False,
                read_fields=read_fields,
                row_tracking_enabled=True,
                physical_row_ranges=physical_row_ranges)
        dv = dv_factory() if dv_factory else None
        if dv:
            if physical_row_ranges is not None:
                dv = PositionMappedDeletionVector(
                    dv,
                    row_positions=[
                        position
                        for row_range in physical_row_ranges
                        for position in range(row_range.from_, row_range.to + 1)
                    ],
                )
            elif file.file_name in shard_file_idx_map:
                dv = PositionMappedDeletionVector(
                    dv,
                    file_offset=start_pos,
                )
            return ApplyDeletionVectorReader(RowPositionReader(file_batch_reader), dv)
        else:
            return file_batch_reader

    def create_reader(self) -> RecordReader:
        self._genarate_deletion_file_readers()
        data_readers = []
        for file in self.split.files:
            supplier = partial(
                self.raw_reader_supplier,
                file=file,
                dv_factory=self.deletion_file_readers.get(file.file_name, None)
            )
            data_readers.append(supplier)

        if not data_readers:
            return EmptyFileRecordReader()

        concat_reader = ConcatBatchReader(
            data_readers, file_io=self.table.file_io,
            blob_field_indices=blob_field_indices(self.read_fields),
            descriptor_field_indices=descriptor_field_indices_for_table(
                self.table, self.read_fields),
            vector_field_indices=vector_field_indices(self.read_fields))
        reader = concat_reader
        if (self.predicate_for_reader
                and (self.table.is_primary_key_table
                     or not self._arrow_filter_pushdown_enabled
                     # Partition values are injected after the physical read;
                     # their predicates cannot have been evaluated by Parquet.
                     or predicate_field_names(self.predicate).intersection(self.table.partition_keys)
                     or self.deletion_file_readers
                     or self._physical_row_ranges
                     # file_reader_supplier does not push the predicate into
                     # shard reads or reads that assign _ROW_ID.
                     or isinstance(self.split, SlicedSplit)
                     or self._assigns_row_id()
                     # Vortex drops a filter it cannot convert, and its floating
                     # point order differs from PyArrow's, so its scans need the
                     # row filter to give exact results.
                     or self._has_vortex_files()
                     or any(file.schema_id != self.table.table_schema.id
                            for file in self.split.files))):
            reader = FilterRecordBatchReader(
                reader,
                self.predicate_for_reader,
                field_names=[f.name for f in self.read_fields],
                schema_fields=self.read_fields,
            )
        if self.outer_extract_name_paths:
            from pypaimon.execution.python.read.reader.nested_leaf_batch_reader import \
                NestedLeafBatchReader
            reader = NestedLeafBatchReader(
                reader, self.outer_extract_name_paths,
                self.outer_flat_read_type,
                descriptor_field_names=(
                    descriptor_field_names_for_table(self.table)
                    or None))
            # A predicate on a projected nested leaf cannot be pushed down:
            # its leaf path is absent from the widened top-level read fields,
            # so SplitRead.__init__ dropped it (predicate_for_reader is None).
            # Without re-applying it the filter is silently lost and every row
            # is returned. Re-evaluate it on the extracted flat batches, whose
            # column names match the predicate fields.
            if self.predicate is not None and self.predicate_for_reader is None:
                flat_names = [f.name for f in self.outer_flat_read_type]
                trimmed = trim_predicate_by_fields(self.predicate, flat_names)
                if trimmed is not None:
                    reader = FilterRecordBatchReader(reader, trimmed)
        if self.limit is not None:
            reader = LimitedRecordBatchReader(reader, self.limit)
        return self._wrap_batch_reader_with_blob_inline_convert(reader)

    def _all_data_fields_from(self, fields):
        if self.row_tracking_enabled:
            return SpecialFields.row_type_with_row_tracking(fields)
        return fields


class MergeFileSplitRead(SplitRead):
    def __init__(
            self,
            table,
            predicate: Optional[Predicate],
            read_type: List[DataField],
            split: Split,
            row_tracking_enabled: bool,
            outer_extract_name_paths: Optional[List[List[str]]] = None,
            outer_flat_read_type: Optional[List[DataField]] = None,
            limit: Optional[int] = None,
            _blob_view_prescan: bool = False):
        self._rerank = isinstance(split, _RerankSplit)
        self.row_ranges = None
        if isinstance(split, IndexedSplit):
            self.row_ranges = split.row_ranges()
            split = split.data_split()
        elif isinstance(split, SlicedSplit):
            if split.shard_file_idx_map():
                self.row_ranges = split.to_row_ranges(False)
            split = split.data_split()
        if self.row_ranges and len(split.files) > 1:
            raise NotImplementedError("Split-wide row ranges are unsupported for a multi-file primary-key merge")
        # Merge functions need full ROW sub-structures, so nested paths
        # are not pushed down here; sub-path extraction happens above
        # the merge via OuterProjectionRecordReader.
        super().__init__(
            table=table,
            predicate=predicate,
            read_type=read_type,
            split=split,
            row_tracking_enabled=row_tracking_enabled,
            nested_name_paths=None,
            limit=limit,
        )
        self.outer_extract_name_paths = outer_extract_name_paths
        self.outer_flat_read_type = outer_flat_read_type
        self._blob_view_prescan = _blob_view_prescan
        # Built once per split-read (value_fields and options are constant
        # for the object's life), not per section. ``None`` when
        # ``sequence.field`` is unset, in which case the heap falls back to
        # the file-level sequence number.
        self.seq_comparator = builtin_seq_comparator(
            self.value_fields,
            py_options.sequence_field(self.table.options),
            py_options.sequence_field_sort_order_is_ascending(self.table.options),
        )

    def kv_reader_supplier(self, file: DataFileMeta, dv_factory: Optional[Callable] = None) -> RecordReader:
        physical_ranges = None
        if (self._rerank and self.row_ranges and dv_factory is None
                and format_identifier(os.path.basename(file.physical_path())) == py_options.FILE_FORMAT_PARQUET):
            physical_ranges = self.row_ranges
        file_batch_reader = self.file_reader_supplier(
            file, True, self._get_final_read_data_fields(), False, physical_row_ranges=physical_ranges)
        selected_positions = None
        # A Parquet range read already returns just the selected rows, even without page indexes.
        if self.row_ranges is not None and physical_ranges is None:
            selected_positions = [
                position
                for row_range in self.row_ranges
                for position in range(row_range.from_, row_range.to + 1)
            ]
            file_batch_reader = RowIdFilterRecordBatchReader(
                file_batch_reader, 0, self.row_ranges)
        dv = dv_factory() if dv_factory else None
        key_arity = len(self.trimmed_primary_key)
        file_value_arity = len(self.read_fields) - key_arity - 2
        kv_reader = KeyValueWrapReader(file_batch_reader, key_arity, file_value_arity)
        if dv:
            if selected_positions is not None:
                dv = PositionMappedDeletionVector(
                    dv, row_positions=selected_positions)
            return ApplyDeletionVectorReader(kv_reader, dv)
        return kv_reader

    def section_reader_supplier(self, section: List[SortedRun]) -> RecordReader:
        readers = []
        for sorter_run in section:
            data_readers = []
            for file in sorter_run.files:
                supplier = partial(self.kv_reader_supplier, file, self.deletion_file_readers.get(file.file_name, None))
                data_readers.append(supplier)
            readers.append(ConcatRecordReader(data_readers))
        merge_function = self._build_merge_function()
        return SortMergeReaderWithMinHeap(
            readers, self.table.table_schema, merge_function=merge_function,
            seq_comparator=self.seq_comparator)

    def _build_merge_function(self):
        """Pick the MergeFunction for the table's ``merge-engine`` option.

        Delegates to the shared dispatch in
        ``pypaimon.execution.python.merge_engine_dispatch`` so the read path and
        the in-memory merge buffer on the write path cannot drift.
        ``AGGREGATE`` is special-cased here because building the per-
        field aggregators needs the full ``DataField`` objects, the
        full primary-key list and the parsed ``CoreOptions`` -- which
        sit outside the dispatch's raw-options contract. FileStoreWrite uses
        the same aggregator builder for writer-side folding and validation.
        Sparse updates use stable field IDs to interpret the on-disk versions.
        """
        engine = self.table.options.get(py_options.MERGE_ENGINE)
        if engine == MergeEngine.SPARSE_UPDATE:
            return SparseUpdateMergeFunction(
                len(self.trimmed_primary_key), [f.id for f in self.value_fields],
                keep_metadata=False)
        if engine == MergeEngine.AGGREGATE:
            # Use the full primary-key list, not ``trimmed_primary_key``:
            # ``value_fields`` still carries partition columns, so any PK
            # column that is also a partition column must be recognised
            # as PK here. Otherwise a table with
            # ``fields.default-aggregate-function`` would apply the
            # default aggregator to that partition-PK column.
            field_aggregators = build_field_aggregators(
                self.value_fields,
                self.table.primary_keys,
                self.table.options,
            )
            return ReducerMergeFunctionWrapper(AggregateMergeFunction(
                key_arity=len(self.trimmed_primary_key),
                value_arity=self.value_arity,
                field_aggregators=field_aggregators,
                nullables=[f.type.nullable for f in self.value_fields],
                value_field_names=[f.name for f in self.value_fields],
                remove_record_on_delete=py_options.aggregation_remove_record_on_delete(
                    self.table.options),
            ))
        return build_merge_function(
            engine=engine,
            raw_options=self.table.options.to_map(),
            key_arity=len(self.trimmed_primary_key),
            value_arity=self.value_arity,
            value_field_nullables=[f.type.nullable for f in self.value_fields],
            value_field_names=[f.name for f in self.value_fields],
        )

    def _outer_reapplies_predicate_after_projection(self) -> bool:
        return (
            bool(self.outer_extract_name_paths)
            and self.predicate is not None
            and self.predicate_for_reader is None
            and self.outer_flat_read_type is not None
        )

    def _blob_view_prescan_read_type(self, field_names: set):
        """View columns plus any ``sequence.field`` needed to merge overlapping files.

        TableRead injects missing sequence fields into the main merge
        projection; prescan must do the same or ``builtin_seq_comparator``
        raises ``sequence.field 'ts' not found in value fields ['pic']``.
        """
        prescan_fields = [f for f in self.value_fields if f.name in field_names]
        if not prescan_fields:
            return []
        seq_names = py_options.sequence_field(self.table.options)
        if not seq_names:
            return prescan_fields
        present = {f.name for f in prescan_fields}
        for field in self.value_fields:
            if field.name in seq_names and field.name not in present:
                prescan_fields.append(field)
                present.add(field.name)
        missing = [name for name in seq_names if name not in present]
        if missing:
            table_fields_by_name = {f.name: f for f in self.table.fields}
            for name in missing:
                field = table_fields_by_name.get(name)
                if field is None:
                    raise ValueError(
                        "sequence.field %r not found in table schema" % (name,))
                prescan_fields.append(field)
        return prescan_fields

    def _create_blob_view_prescan_reader(self, field_names: set):
        prescan_fields = self._blob_view_prescan_read_type(field_names)
        if not prescan_fields:
            return EmptyRecordBatchReader()
        prescan_read = MergeFileSplitRead(
            table=self.table,
            predicate=self.predicate,
            read_type=prescan_fields,
            split=self.split,
            row_tracking_enabled=False,
            limit=self._blob_view_prescan_limit(),
            _blob_view_prescan=True,
        )
        prescan_read.row_ranges = self.row_ranges
        reader = prescan_read.create_reader()
        if isinstance(reader, RecordBatchReader):
            return reader
        from pypaimon.execution.python.read.reader.auth_masking_reader import RecordReaderToBatchAdapter
        schema = PyarrowFieldParser.from_paimon_schema(prescan_fields)
        return RecordReaderToBatchAdapter(reader, schema)

    def create_reader(self) -> RecordReader:
        self._genarate_deletion_file_readers()
        if getattr(self.split, 'is_streaming', False):
            self.read_fields = self._create_key_value_fields(self.value_fields)
            # Java streaming PK reads concatenate physical changes, including
            # retracts, without merging versions. Respect explicitly supplied DVs.
            kv_reader = ConcatRecordReader([
                partial(self.kv_reader_supplier, file,
                        self.deletion_file_readers.get(file.file_name)) for file in self.split.files])
        else:
            self.read_fields = self._key_value_storage_fields(self.value_fields)
            sections = IntervalPartition(self.split.files).partition()
            concat_reader = ConcatRecordReader([
                partial(self.section_reader_supplier, section) for section in sections])
            kv_reader = DropDeleteRecordReader(concat_reader)
        kv_unwrap_reader = KeyValueUnwrapRecordReader(kv_reader)
        if self.predicate_for_reader:
            reader = FilterRecordReader(kv_unwrap_reader, self.predicate_for_reader)
        else:
            reader = kv_unwrap_reader
        value_fields = self.value_fields
        # Apply LIMIT before inline convert so BlobView prescan and the main
        # adapter consume the same N rows. Nested-leaf predicates are re-applied
        # after outer projection and can drop rows, so keep LIMIT outermost then.
        limit_before_convert = (
            self.limit is not None
            and not self._outer_reapplies_predicate_after_projection()
        )
        if limit_before_convert:
            reader = LimitedRecordReader(reader, self.limit)
        if self._needs_blob_inline_convert() and not self._blob_view_prescan:
            reader = wrap_record_reader_with_blob_inline_convert(
                reader, self, value_fields, validate_descriptors=self._validate_blob_descriptors)
        if self.outer_extract_name_paths:
            from pypaimon.execution.python.read.reader.outer_projection_record_reader import \
                OuterProjectionRecordReader
            inner_descriptor_indices = getattr(reader, 'descriptor_field_indices', None)
            if inner_descriptor_indices is None:
                inner_descriptor_indices = descriptor_field_indices_for_table(
                    self.table, value_fields)
            reader = OuterProjectionRecordReader(
                reader, [f.name for f in value_fields],
                self.outer_extract_name_paths,
                file_io=self.table.file_io,
                blob_field_indices=blob_field_indices(value_fields),
                vector_field_indices=vector_field_indices(value_fields),
                descriptor_field_indices=inner_descriptor_indices)
            # A predicate on a projected nested leaf is not pushed down (its leaf
            # path is absent from the widened-to-full-ROW read fields, so it was
            # dropped in __init__). Without re-applying it after extraction the
            # filter is silently lost. Evaluate it on the extracted flat rows,
            # whose fields are outer_flat_read_type; trim to the projected
            # columns and rewrite indices into that flat row.
            if (self.predicate is not None and self.predicate_for_reader is None
                    and self.outer_flat_read_type is not None):
                flat_names = [f.name for f in self.outer_flat_read_type]
                trimmed = trim_predicate_by_fields(self.predicate, flat_names)
                if trimmed is not None:
                    reader = FilterRecordReader(
                        reader,
                        rewrite_predicate_indices(
                            trimmed, self.outer_flat_read_type))
        if self.limit is not None and not limit_before_convert:
            reader = LimitedRecordReader(reader, self.limit)
        return reader

    def _all_data_fields_from(self, fields):
        return self._key_value_storage_fields(fields)


class DataEvolutionSplitRead(SplitRead):

    def __init__(
            self,
            table,
            predicate: Optional[Predicate],
            read_type: List[DataField],
            split: Split,
            row_tracking_enabled: bool,
            nested_name_paths: Optional[List[List[str]]] = None,
            limit: Optional[int] = None,
            outer_extract_name_paths: Optional[List[List[str]]] = None,
            outer_flat_read_type: Optional[List[DataField]] = None,
            post_merge_filter=None,
            eager_blob_fields=None,
            post_filter_after_inline=False,
            defer_blob_resolution=False):
        self.row_ranges = None
        actual_split = split
        if isinstance(split, IndexedSplit):
            self.row_ranges = split.row_ranges()
            actual_split = split.data_split()
        super().__init__(
            table, predicate, read_type, actual_split, row_tracking_enabled,
            nested_name_paths=nested_name_paths,
            limit=limit,
        )
        self.outer_extract_name_paths = outer_extract_name_paths
        self.outer_flat_read_type = outer_flat_read_type
        self._post_merge_filter = post_merge_filter
        # Apply the auth filter after inline BLOB resolution, so scalar BLOBs still defer.
        self._post_filter_after_inline = post_filter_after_inline
        self._defer_blob_resolution = defer_blob_resolution
        self._eager_blob_fields = set(eager_blob_fields or [])
        self._deferred_blob_fields = self._deferred_blob_field_names()

    @classmethod
    def video_indexes(cls, table, split, names):
        """Return per-column row-ID indexes in request order, or None for a regular read.

        Direct lookup must never skip authorization, version merging or column
        resolution. Only use isolated, non-overlapping video file providers.
        """
        from pypaimon.execution.python.read.reader.video_format_reader import VideoColumnIndex

        if (not names or not table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
            or not table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
                or table.options.query_auth_enabled or not isinstance(split, (DataSplit, IndexedSplit))
                or not set(names).issubset(table.options.video_frame_fields())):
            return None
        fields = {field.name: field for field in table.fields}
        if not set(names).issubset(fields):
            return None
        ids = {fields[name].id: name for name in names}
        planner = cls(table, None, [fields[n] for n in names], split, True)
        by_name = {name: [] for name in names}
        # Resolve renamed columns by field ID against the file schema.
        if any(f.first_row_id is None for f in planner.split.files):
            return None
        for group in planner._split_by_row_id(planner.split.files):
            if is_dedicated(group[0]):
                return None
            for bunch in planner._split_field_bunches(group, group[0].non_null_row_id_range()):
                selected = ids.keys() & set(planner._bunch_field_ids(bunch, []))
                if not selected:
                    continue
                if not isinstance(bunch, BlobBunch) or len(selected) != 1:
                    return None
                files = bunch.files()
                if any(not f.file_name.endswith(".video") for f in files):
                    return None
                by_name[ids[selected.pop()]].extend(files)

        indexes = []
        for files in by_name.values():
            if not files:
                return None
            index = VideoColumnIndex(table.file_io, files)
            # The fallback reader resolves overlapping versions and placeholders.
            if any(a.first_row_id + a.row_count > b.first_row_id for a, b in zip(index.files, index.files[1:])):
                return None
            indexes.append(index)
        return indexes

    def _push_down_predicate(self) -> Optional[Predicate]:
        # Data evolution: files may have different schemas, so we don't push predicate
        # to file readers; filtering is done in FilterRecordBatchReader after merge.
        return None

    def create_reader(self) -> RecordReader:
        reader = self._create_raw_reader()
        reader = self._wrap_batch_reader_with_blob_inline_convert(reader)

        if self._post_filter_after_inline:
            if self._post_merge_filter is not None:
                reader = AuthFilterReader(reader, self._post_merge_filter)
            if self.limit is not None:
                reader = LimitedRecordBatchReader(reader, self.limit)

        if not self._defer_blob_resolution:
            reader = self._resolve_deferred_blobs(reader)
        return reader

    def _resolve_deferred_blobs(self, reader, excluded_fields=()):
        if self._deferred_blob_fields:
            blob_names = [
                field.name for field in self.read_fields
                if field.name in self._deferred_blob_fields and field.name not in excluded_fields
            ]
            if not blob_names:
                return reader
            reader = DeferredBlobResolveReader(
                reader,
                self.table.file_io,
                blob_names,
                blob_parallelism=self._blob_parallelism,
            )

        return reader

    def _deferred_blob_field_names(self) -> set:
        return deferred_blob_field_names(
            self.table,
            self.read_fields,
            self.predicate_for_reader,
            self.limit,
            has_post_filter=self._post_merge_filter is not None or self._defer_blob_resolution,
        ) - self._eager_blob_fields

    def _create_raw_reader(self) -> RecordReader:
        """Core read logic: split_by_row_id -> suppliers -> ConcatBatchReader -> filter."""
        files = self.split.files
        suppliers = []
        self._genarate_deletion_file_readers()

        # Split files by row ID
        split_by_row_id = self._split_by_row_id(files)

        for need_merge_files in split_by_row_id:
            deletion_vector = self._read_deletion_vector(need_merge_files)
            first = need_merge_files[0]
            # A normal file covers the entire group. Dedicated updates can have gaps.
            is_blob = DataFileMeta.is_blob_file(first.file_name)
            is_normal = not is_blob and not DataFileMeta.is_vector_file(first.file_name)
            if (first.first_row_id is None or (len(need_merge_files) == 1 and not is_blob)
                    or (not self.read_fields and is_normal)):
                suppliers.append(
                    lambda f=first, dv=deletion_vector: self._create_file_reader(
                        f, self._get_final_read_data_fields(), dv)
                )
            else:
                suppliers.append(
                    lambda files=need_merge_files, dv=deletion_vector: self._create_union_reader(files, dv)
                )

        merge_reader = ConcatBatchReader(
            suppliers, file_io=self.table.file_io,
            blob_field_indices=blob_field_indices(self.read_fields),
            descriptor_field_indices=descriptor_field_indices_for_table(
                self.table, self.read_fields),
            vector_field_indices=vector_field_indices(self.read_fields))
        if self.predicate_for_reader is not None:
            reader = FilterRecordBatchReader(
                merge_reader,
                self.predicate_for_reader,
                field_names=[f.name for f in self.read_fields],
                schema_fields=self.read_fields,
            )
        else:
            reader = merge_reader

        if self._post_merge_filter is not None and not self._post_filter_after_inline:
            reader = AuthFilterReader(reader, self._post_merge_filter)

        if self.outer_extract_name_paths:
            if self.outer_flat_read_type is None:
                raise ValueError(
                    "outer_flat_read_type is required when outer_extract_name_paths "
                    "is set")
            from pypaimon.execution.python.read.reader.nested_leaf_batch_reader import \
                NestedLeafBatchReader
            reader = NestedLeafBatchReader(
                reader, self.outer_extract_name_paths, self.outer_flat_read_type,
                descriptor_field_names=(
                    descriptor_field_names_for_table(self.table)
                    or None))

        if self.limit is not None and not self._post_filter_after_inline:
            reader = LimitedRecordBatchReader(reader, self.limit)

        return reader

    def _read_deletion_vector(self, need_merge_files: List[DataFileMeta]):
        if not getattr(self, "deletion_file_readers", None) or is_dedicated(need_merge_files[0]):
            return None

        anchor = retrieve_anchor_file(need_merge_files)
        dv_factory = self.deletion_file_readers.get(anchor.file_name)
        if dv_factory is None:
            return None

        deletion_vector = dv_factory()
        if deletion_vector is None:
            return None

        return anchor.row_id_range(), deletion_vector

    def _apply_deletion_vector(self, reader, reader_range: Range, deletion_vector,
                               row_ranges: Optional[List[Range]]):
        if reader is None or deletion_vector is None:
            return reader

        dv_range, dv = deletion_vector
        if dv.is_empty():
            return reader

        if dv_range.from_ > reader_range.from_ or dv_range.to < reader_range.to:
            raise ValueError(
                f"Deletion vector range {dv_range} should contain reader range {reader_range}."
            )

        mapped_dv = PositionMappedDeletionVector(
            dv,
            reader_range.from_ - dv_range.from_,
            self._selected_local_positions(reader_range, row_ranges),
        )
        return ApplyDeletionVectorReader(reader, mapped_dv)

    @staticmethod
    def _selected_local_positions(reader_range: Range, row_ranges: Optional[List[Range]]) -> Optional[List[int]]:
        if row_ranges is None:
            return None
        selected = Range.and_([reader_range], row_ranges)
        return [
            row_id - reader_range.from_
            for row_range in selected
            for row_id in range(row_range.from_, row_range.to + 1)
        ]

    def _create_blob_view_prescan_reader(self, field_names: set):
        return self._create_prescan_reader(field_names)

    def _create_prescan_reader(self, field_names):
        """Create a prescan reader by constructing a new DataEvolutionSplitRead
        instance that only projects the specified field names.

        Align with Java's configureBlobViewPrescanRead: pass limit to prescan reader
        to avoid scanning entire split when there's a LIMIT clause.
        """
        from pypaimon.execution.python.read.reader.iface.record_batch_reader import EmptyRecordBatchReader

        prescan_fields = [f for f in self.read_fields if f.name in field_names]
        if not prescan_fields:
            return EmptyRecordBatchReader()

        prescan_read = DataEvolutionSplitRead(
            table=self.table,
            predicate=self.predicate,
            read_type=prescan_fields,
            split=self.split,
            row_tracking_enabled=False,
            limit=self._blob_view_prescan_limit(),
        )
        prescan_read.row_ranges = self.row_ranges
        return prescan_read._create_raw_reader()

    def _split_by_row_id(self, files: List[DataFileMeta]) -> List[List[DataFileMeta]]:
        groups = row_id_groups(files)
        for group in groups:
            group.sort(key=lambda f: (f.first_row_id, is_dedicated(f), -f.max_sequence_number))
            for file in group[1:]:
                if not is_dedicated(file) and file.first_row_id != group[0].first_row_id:
                    raise ValueError(f"There are overlapping files in the split: {files}, the wrong file is: {file}")
        return groups

    def _create_union_reader(self, need_merge_files: List[DataFileMeta], deletion_vector=None) -> RecordReader:
        # _split_by_row_id puts the normal file first when present. Otherwise every
        # dedicated update contributes rows, even if its columns are not projected.
        first = need_merge_files[0]
        dedicated = is_dedicated(first)
        if dedicated:
            selected = Range.merge_sorted_as_possible([f.non_null_row_id_range() for f in need_merge_files])
            logical_range = Range(selected[0].from_, selected[-1].to)
        else:
            logical_range = first.non_null_row_id_range()
            selected = [logical_range]
        fields_files = self._split_field_bunches(need_merge_files, logical_range)
        read_ids = {field.id for field in self.read_fields}
        vector_files = []
        for file in need_merge_files:
            if DataFileMeta.is_vector_file(file.file_name):
                if not file.write_cols:
                    raise ValueError("Vector file must have write columns.")
                field_ids = read_ids.intersection(self._get_field_ids_from_write_cols(file))
                if field_ids:
                    vector_files.append((file, field_ids))

        if vector_files or dedicated:
            vector_ids = set().union(*(ids for _, ids in vector_files))
            # Changing the vector storage option can put versions of the same field in normal files.
            inline_files = []
            for bunch in fields_files:
                if isinstance(bunch, DataBunch):
                    file = bunch.files()[0]
                    ids = vector_ids.intersection(self._get_field_ids_from_write_cols(file))
                    if ids:
                        inline_files.append((file, ids))
            if self.row_ranges is not None:
                selected = Range.and_(selected, Range.merge_sorted_as_possible(self.row_ranges))
            # Apply LIMIT to live rows before choosing the merge path only if no filter can reject them.
            if self.limit is not None and self.predicate is None and self._post_merge_filter is None:
                selected = self._live_row_prefix(selected, self.limit, deletion_vector)
            if not selected:
                return EmptyRecordBatchReader()
            if dedicated:
                system_columns = {}
                if SpecialFields.ROW_ID.id in read_ids:
                    system_columns[SpecialFields.ROW_ID.name] = (
                        i for r in selected for i in range(r.from_, r.to + 1))
                seq = SpecialFields.SEQUENCE_NUMBER
                if seq.id in read_ids and (not fields_files or len(need_merge_files) == 1):
                    # A lone file supplies its own sequence. With multiple BLOB
                    # versions the fallback reader must resolve placeholders first.
                    sequence_plan = self._vector_read_ranges(
                        [(f, {seq.id}) for f in need_merge_files], logical_range,
                        preferred=self._tracking_vectors(need_merge_files, vector_files))
                    system_columns[seq.name] = (
                        providers[0][0].max_sequence_number
                        for ranges, providers in self._distribute_row_ranges(sequence_plan, selected)
                        for r in ranges for _ in range(r.count()))
                plan = self._vector_read_ranges(vector_files, logical_range)
                return self._create_range_merge_reader(
                    fields_files, list(self._distribute_row_ranges(plan, selected)), vector_ids,
                    deletion_vector, system_columns=system_columns)
            vector_bunches = self._candidate_vector_bunches(vector_files)
            if inline_files or not self._vector_bunches_are_aligned(vector_bunches, logical_range, selected):
                plan = self._vector_read_ranges(vector_files + inline_files, logical_range)
                selected_plan = list(self._distribute_row_ranges(plan, selected))
                if not inline_files:
                    vector_bunches = self._vector_bunches_from_providers(
                        providers for _, providers in selected_plan)
                if inline_files or not self._vector_bunches_are_aligned(vector_bunches, logical_range, selected):
                    return self._create_range_merge_reader(fields_files, selected_plan, vector_ids, deletion_vector)
            fields_files.extend(vector_bunches)
            group_reader = self
            if self.row_ranges is not None or selected != [logical_range]:
                group_reader = copy(self)
                group_reader.row_ranges = selected
            return group_reader._merge_field_bunches(
                fields_files, need_merge_files, deletion_vector, coalesce=self.limit is None)

        return self._merge_field_bunches(fields_files, need_merge_files, deletion_vector)

    def _candidate_vector_bunches(
            self, vector_files: List[Tuple[DataFileMeta, Set[int]]]) -> List[VectorBunch]:
        """Group candidates for a sequential read without planning individual ranges."""
        groups = {}
        for file, field_ids in vector_files:
            # Each reader normalizes its file to the projected fields by ID before
            # concatenation, so adjacent files can come from different schema versions.
            files_by_range = groups.setdefault(frozenset(field_ids), {})
            row_key = (file.first_row_id, file.row_count)
            previous = files_by_range.get(row_key)
            if previous is None or self._vector_file_order(file) < self._vector_file_order(previous):
                files_by_range[row_key] = file

        return [VectorBunch(list(files_by_range.values()), field_ids)
                for field_ids, files_by_range in groups.items()]

    @staticmethod
    def _vector_bunches_from_providers(
            provider_groups: Iterable[List[Tuple[DataFileMeta, Set[int]]]]) -> List[VectorBunch]:
        """Group fields whose latest providers form the same ordered file sequence."""
        files_by_field: Dict[int, Dict[str, DataFileMeta]] = {}
        for providers in provider_groups:
            for file, field_ids in providers:
                for field_id in field_ids:
                    files_by_field.setdefault(field_id, {})[file.file_name] = file

        groups = {}
        for field_id, files in files_by_field.items():
            # The same file can supply only some of its columns after a partial update.
            field_ids, _ = groups.setdefault(tuple(files), (set(), files))
            field_ids.add(field_id)
        return [VectorBunch(list(files.values()), field_ids) for field_ids, files in groups.values()]

    @staticmethod
    def _vector_bunches_are_aligned(
            bunches: List[VectorBunch], logical_range: Range, selected: List[Range]) -> bool:
        """Check that every field can read whole files in the same selected row order."""
        assigned = set()
        assigned_files = set()
        selected_count = sum(row_range.count() for row_range in selected)
        for bunch in bunches:
            if not assigned.isdisjoint(bunch.field_ids):
                return False
            assigned.update(bunch.field_ids)

            files = bunch.files()
            file_names = {file.file_name for file in files}
            if not assigned_files.isdisjoint(file_names):
                return False
            assigned_files.update(file_names)
            ranges = [file.non_null_row_id_range() for file in files]
            if ranges[0].from_ < logical_range.from_ or ranges[-1].to > logical_range.to:
                return False
            if any(left.to >= right.from_ for left, right in zip(ranges, ranges[1:])):
                return False
            if sum(row_range.count() for row_range in Range.and_(ranges, selected)) != selected_count:
                return False
        return True

    @staticmethod
    def _distribute_row_ranges(
            items: Iterable[Tuple[Range, _RangeItem]],
            selected: List[Range]) -> Iterator[Tuple[List[Range], _RangeItem]]:
        """Distribute an ordered selection among ordered, disjoint row ranges."""
        index = 0
        for row_range, item in items:
            while index < len(selected) and selected[index].to < row_range.from_:
                index += 1
            ranges = []
            while index < len(selected) and selected[index].from_ <= row_range.to:
                selection = selected[index]
                ranges.append(Range(max(selection.from_, row_range.from_), min(selection.to, row_range.to)))
                if selection.to > row_range.to:
                    break
                index += 1
            if ranges:
                yield ranges, item

    @staticmethod
    def _vector_file_order(file: DataFileMeta) -> Tuple[int, str]:
        return -file.max_sequence_number, file.file_name

    def _tracking_vectors(self, files, projected):
        """Select the vector providers for row tracking as in DataEvolutionVectorReadPlanner."""
        if len(files) == 1:
            return None
        groups = {}
        providers = {}
        for file in files:
            names = set(file.write_cols)
            fields = [f for f in self._resolve_schema(file.schema_id).fields if f.name in names]
            columns = tuple(f.name.encode('utf-16-be') for f in fields)
            key = file.schema_id, format_identifier(file.file_name), columns
            for field in fields:
                if providers.setdefault(field.id, key) != key:
                    # The same column occurs in different bunches. Prefer the
                    # newest projected provider, or the newest file if unprojected.
                    return {f.file_name for f, _ in projected}
            groups.setdefault(key, set()).add(file.file_name)
        # Independent bunches are ordered by Java's VectorStoreBunchKey.
        return groups[min(groups)]

    def _vector_read_ranges(
            self, vector_files: List[Tuple[DataFileMeta, Set[int]]],
            logical_range: Range, preferred=None) -> List[Tuple[Range, List[Tuple[DataFileMeta, Set[int]]]]]:
        """Plan row ranges over which each vector field has the same newest file."""
        def priority(entry):
            file = entry[0]
            return (preferred is not None and file.file_name not in preferred, self._vector_file_order(file))

        candidates = sorted(vector_files, key=priority)
        projected_ids = set().union(*(field_ids for _, field_ids in candidates))
        boundaries = {logical_range.from_: [], logical_range.to + 1: []}
        for i, (file, _) in enumerate(candidates):
            row_range = file.non_null_row_id_range()
            if row_range.from_ < logical_range.from_ or row_range.to > logical_range.to:
                raise ValueError(f"Vector file range {row_range} is outside {logical_range}.")
            boundaries.setdefault(row_range.from_, []).append(i)
            boundaries.setdefault(row_range.to + 1, []).append(i)

        active = set()
        plan = []
        start = logical_range.from_
        for end in sorted(boundaries):
            if start < end:
                assigned = set()
                providers = []
                for i in sorted(active):
                    field_ids = candidates[i][1] - assigned
                    if field_ids:
                        assigned.update(field_ids)
                        providers.append((i, field_ids))
                        if assigned == projected_ids:
                            break
                if plan and plan[-1][1] == providers:
                    plan[-1][0].to = end - 1
                else:
                    plan.append((Range(start, end - 1), providers))
            # Each candidate enters at its first row and leaves after its last row.
            active.symmetric_difference_update(boundaries[end])
            start = end

        return [(row_range, [(candidates[i][0], field_ids) for i, field_ids in providers])
                for row_range, providers in plan]

    def _create_range_merge_reader(
            self, bunches: List[FieldBunch],
            selected_plan: List[Tuple[List[Range], List[Tuple[DataFileMeta, Set[int]]]]],
            vector_ids: Set[int], deletion_vector: Optional[Tuple[Range, DeletionVector]],
            system_columns: Optional[Dict[str, Iterator[int]]] = None) -> RecordBatchReader:
        read_ids = {field.id for field in self.read_fields}
        partition_ids = [field.id for field in self.table.fields if field.name in self.table.partition_keys]
        file_bunches = {}
        fixed_sources = {}
        seq = SpecialFields.SEQUENCE_NUMBER
        if system_columns is not None and seq.id in read_ids and seq.name not in system_columns:
            fixed_sources[seq.id] = bunches[0]
        for bunch in bunches:
            if isinstance(bunch, DataBunch):
                file_bunches[bunch.files()[0].file_name] = bunch
            for field_id in read_ids.intersection(self._bunch_field_ids(bunch, partition_ids)) - vector_ids:
                fixed_sources.setdefault(field_id, bunch)

        if deletion_vector is None:
            dv_start, deleted = 0, None
        else:
            dv_range, dv = deletion_vector
            dv_start, deleted = dv_range.from_, dv.bit_map()

        # Dedicated files have no normal reader to materialize partition columns.
        schema = read_arrow_schema(self.read_fields)
        partition_values = {}
        if system_columns is not None and partition_ids:
            for field in schema:
                if field.name in self.table.partition_keys:
                    index = self.table.partition_keys.index(field.name)
                    partition_values[field.name] = pa.scalar(self.split.partition.get_field(index), type=field.type)

        source_projections = {}
        source_ranges = {}
        segments = []
        for ranges, providers in selected_plan:
            row_count = sum(row_range.count() for row_range in ranges)
            if deleted:
                row_count -= sum(deleted.range_cardinality(r.from_ - dv_start, r.to - dv_start) for r in ranges)
            if not row_count:
                continue

            sources = fixed_sources.copy()
            for file, field_ids in providers:
                bunch = file_bunches.setdefault(file.file_name, DataBunch(file))
                for field_id in field_ids:
                    sources[field_id] = bunch
            for field in self.read_fields:
                if field.name in partition_values or (system_columns and field.name in system_columns):
                    continue
                if field.id not in sources and not field.type.nullable:
                    raise ValueError(f"Field {field} is not null but can't find any file contains it.")
            for field_id, source in sources.items():
                source_projections.setdefault(source, set()).add(field_id)
            for source in set(sources.values()):
                source_ranges.setdefault(source, []).extend(ranges)
            segments.append((row_count, sources))

        # One projection and row selection per source, even when its columns change between ranges.
        schema_pos = {field.id: i for i, field in enumerate(self.table.fields)}
        suppliers = {}
        offsets = {}
        for source, ids in source_projections.items():
            read_fields = sorted((field for field in self.read_fields if field.id in ids),
                                 key=lambda field: schema_pos.get(field.id, float('inf')))
            offsets[source] = {field.id: i for i, field in enumerate(read_fields)}
            reader = copy(self)
            row_ranges = Range.merge_sorted_as_possible(source_ranges[source])
            full_range = (source.logical_range() if isinstance(source, BlobBunch)
                          else source.files()[0].non_null_row_id_range())
            reader.row_ranges = None if self.row_ranges is None and row_ranges == [full_range] else row_ranges
            suppliers[source] = partial(
                reader._create_bunch_reader, source, read_fields, deletion_vector, coalesce=False)

        columns_by_range = [
            (count, [(sources[field.id], offsets[sources[field.id]][field.id])
                     if field.id in sources else None for field in self.read_fields])
            for count, sources in segments
        ]
        return DataEvolutionRangeMergeReader(
            suppliers, columns_by_range, schema, self.table.options.get(py_options.READ_BATCH_SIZE),
            system_columns=system_columns, partition_values=partition_values)

    @staticmethod
    def _live_row_prefix(
            ranges: List[Range], limit: int,
            deletion_vector: Optional[Tuple[Range, DeletionVector]]) -> List[Range]:
        """Keep the physical prefix that contains the requested number of live rows."""
        if limit <= 0:
            return []
        dv_start, deleted = 0, None
        if deletion_vector is not None:
            dv_range, dv = deletion_vector
            dv_start, deleted = dv_range.from_, dv.bit_map()

        prefix = []
        for row_range in ranges:
            start = row_range.from_
            count = row_range.count()
            if deleted:
                count -= deleted.range_cardinality(start - dv_start, row_range.to - dv_start)
            if not count:
                continue
            if count <= limit:
                prefix.append(row_range)
                limit -= count
                if limit == 0:
                    break
                continue

            end = start + limit - 1
            if deleted:
                high = row_range.to
                while end < high:
                    mid = (end + high) // 2
                    live = mid - start + 1 - deleted.range_cardinality(start - dv_start, mid - dv_start)
                    if live < limit:
                        end = mid + 1
                    else:
                        high = mid
            prefix.append(Range(start, end))
            break
        return prefix

    def _bunch_field_ids(self, bunch: FieldBunch, partition_ids: List[int]):
        if isinstance(bunch, VectorBunch):
            return bunch.field_ids
        first_file = bunch.files()[0]
        if isinstance(bunch, BlobBunch):
            return [self._get_field_id_from_write_cols(first_file)]
        field_ids = self._get_field_ids_from_write_cols(first_file)
        field_ids.extend([SpecialFields.ROW_ID.id, SpecialFields.SEQUENCE_NUMBER.id])
        field_ids.extend(field_id for field_id in partition_ids if field_id not in field_ids)
        return field_ids

    def _merge_field_bunches(
            self, fields_files: List[FieldBunch], need_merge_files: List[DataFileMeta],
            deletion_vector, coalesce: bool = True) -> RecordReader:

        # Validate row counts and first row IDs (skip when row ranges are pushed down)
        row_count = fields_files[0].row_count()
        first_row_id = self._bunch_first_row_id(fields_files[0])

        if self.row_ranges is None:
            for bunch in fields_files:
                if bunch.row_count() != row_count:
                    raise ValueError(
                        "All files in a field merge split should have the same row count.")
                if self._bunch_first_row_id(bunch) != first_row_id:
                    raise ValueError(
                        "All files in a field merge split should have the same "
                        "first row id and could not be null."
                    )

        # Create the union reader
        all_read_fields = self.read_fields
        file_record_readers = [None] * len(fields_files)
        read_field_index = [field.id for field in all_read_fields]

        # Initialize offsets
        row_offsets = [-1] * len(all_read_fields)
        field_offsets = [-1] * len(all_read_fields)
        schema_pos = {f.id: p for p, f in enumerate(self.table.fields)}
        partition_ids = [field.id for field in self.table.fields if field.name in self.table.partition_keys]

        for i, bunch in enumerate(fields_files):
            field_ids = self._bunch_field_ids(bunch, partition_ids)

            read_fields = []
            for j, read_field_id in enumerate(read_field_index):
                for field_id in field_ids:
                    if read_field_id == field_id:
                        if row_offsets[j] == -1:
                            row_offsets[j] = i
                            read_fields.append(all_read_fields[j])
                        break

            if not read_fields:
                file_record_readers[i] = None
            else:
                read_fields.sort(key=lambda f: schema_pos.get(f.id, float('inf')))
                id_to_pos = {f.id: p for p, f in enumerate(read_fields)}
                for j in range(len(read_field_index)):
                    if row_offsets[j] == i:
                        field_offsets[j] = id_to_pos[read_field_index[j]]

                file_record_readers[i] = self._create_bunch_reader(
                    bunch, read_fields, deletion_vector, coalesce=coalesce)

        # Validate that all required fields are found
        for i, field in enumerate(all_read_fields):
            if row_offsets[i] == -1:
                if not field.type.nullable:
                    raise ValueError(f"Field {field} is not null but can't find any file contains it.")

        if not any(reader is not None for reader in file_record_readers):
            # A projection of newly added columns still has one NULL per live
            # row. Use a normal file's row IDs as the cardinality anchor, without
            # reading unrelated BLOBs, and retain range/deletion filtering.
            anchor = next(file for file in need_merge_files
                          if not DataFileMeta.is_blob_file(file.file_name)
                          and not DataFileMeta.is_vector_file(file.file_name))
            saved_fields = self.read_fields
            try:
                self.read_fields = [SpecialFields.ROW_ID]
                file_record_readers[0] = self._create_file_reader(
                    anchor, [SpecialFields.ROW_ID.name], deletion_vector)
            finally:
                self.read_fields = saved_fields

        # Bunch readers use runtime nullability after schema evolution. Keep
        # the same nested types when assembling their columns into one batch.
        output_schema = read_arrow_schema(all_read_fields)
        return DataEvolutionMergeReader(row_offsets, field_offsets, file_record_readers, schema=output_schema)

    def _create_bunch_reader(
            self, bunch: FieldBunch, read_fields: List[DataField], deletion_vector,
            coalesce: bool = True) -> RecordBatchReader:
        reader = copy(self)
        reader.read_fields = read_fields
        names = self._remove_partition_fields(read_fields)
        files = bunch.files()
        batch_size = self.table.options.get(py_options.READ_BATCH_SIZE)
        include_sequence = read_fields[-1].id == SpecialFields.SEQUENCE_NUMBER.id
        if isinstance(bunch, BlobBunch) and (
                include_sequence or len(files) != 1 or not bunch.sequential_read_optimize()):
            return BlobFallbackBatchReader(
                [(file, partial(reader._create_raw_blob_file_reader, file, names[:1])) for file in files],
                read_fields[0].name,
                PyarrowFieldParser.from_paimon_schema([read_fields[0]]).field(0).type,
                self.row_ranges,
                self._read_blob_as_descriptor([read_fields[0].name]),
                deletion_vector=deletion_vector,
                batch_size=batch_size,
                blob_parallelism=self._blob_parallelism,
                logical_ranges=[bunch.logical_range()],
                include_sequence=include_sequence,
            )

        if isinstance(bunch, VectorBunch) and len(files) > 1 and self.row_ranges is not None:
            file_ranges = ((file.non_null_row_id_range(), file) for file in files)
            files_to_read = self._distribute_row_ranges(file_ranges, self.row_ranges)
        else:
            files_to_read = ((None, file) for file in files)
        suppliers = [
            partial(reader._create_file_reader, file, names, deletion_vector, row_ranges=ranges)
            for ranges, file in files_to_read
        ]
        if coalesce:
            return MergeAllBatchReader(suppliers, batch_size=batch_size)
        return ConcatBatchReader(suppliers)

    def _create_file_reader(
            self, file: DataFileMeta, read_fields: List[str], deletion_vector=None,
            row_ranges: Optional[List[Range]] = None) -> Optional[RecordReader]:
        """Create a file reader for a single file."""
        if row_ranges is None:
            row_ranges = self.row_ranges
        reader = self.file_reader_supplier(
            file=file,
            for_merge_read=False,
            read_fields=read_fields,
            row_tracking_enabled=True,
            row_ranges=row_ranges)
        return self._apply_deletion_vector(reader, file.row_id_range(), deletion_vector, row_ranges)

    def _create_raw_blob_file_reader(
            self, file: DataFileMeta, read_fields: [str]) -> Optional[FormatBlobReader]:
        row_indices = None
        if self.row_ranges is not None:
            row_indices = [
                row_id - file.first_row_id
                for row_range in Range.and_([file.row_id_range()], self.row_ranges)
                for row_id in range(row_range.from_, row_range.to + 1)
            ]
            if not row_indices:
                return None

        file_path = file.physical_path()
        blob_parallelism = self._blob_parallelism
        return FormatBlobReader(
            self.table.file_io,
            file_path,
            read_fields,
            self.read_fields,
            None,
            # Metadata-only tracking needs the placeholder markers in the
            # BLOB index, never the payload.
            read_fields == [SpecialFields.SEQUENCE_NUMBER.name] or self._read_blob_as_descriptor(read_fields),
            batch_size=self.table.options.get(py_options.READ_BATCH_SIZE),
            row_indices=row_indices,
            blob_parallelism=blob_parallelism,
            file_size=file.file_size,
            index_cache=self.table.catalog_environment.blob_index_cache(),
        )

    def _split_field_bunches(self, need_merge_files: List[DataFileMeta],
                             row_range: Range) -> List[FieldBunch]:
        """Split normal and blob files into field bunches."""

        fields_files = []
        blob_bunch_map = {}
        capacity = 16
        row_count = -1
        row_id_push_down = self.row_ranges is not None

        for file in need_merge_files:
            if DataFileMeta.is_blob_file(file.file_name):
                # Java HashMap.computeIfAbsent checks for growth before
                # every lookup, including another file of an existing column.
                if len(blob_bunch_map) > capacity * 3 // 4:
                    capacity *= 2
                field_id = self._get_field_id_from_write_cols(file)
                if field_id not in blob_bunch_map:
                    blob_bunch_map[field_id] = BlobBunch(
                        row_count, row_id_push_down, row_range)
                blob_bunch_map[field_id].add(file)
            elif not DataFileMeta.is_vector_file(file.file_name):
                fields_files.append(DataBunch(file))
                row_count = file.row_count
                row_range = file.row_id_range()

        if not fields_files and len(blob_bunch_map) > 1:
            # The first BLOB bunch supplies tracking for a dedicated-only
            # group. Java prepends new fields within each hash bucket.
            def bucket(field_id):
                return (field_id ^ (field_id >> 16)) & (capacity - 1)

            first = min(reversed(list(blob_bunch_map)), key=bucket)
            fields_files.append(blob_bunch_map.pop(first))
            fields_files[0].finish()
        for bunch in blob_bunch_map.values():
            bunch.finish()
            fields_files.append(bunch)
        return fields_files

    @staticmethod
    def _bunch_first_row_id(bunch: FieldBunch) -> int:
        if isinstance(bunch, BlobBunch):
            return bunch.logical_range().from_
        return bunch.files()[0].first_row_id

    def _get_field_id_from_write_cols(self, file: DataFileMeta) -> int:
        """Get the field ID for a single-column blob file."""
        if not file.write_cols or len(file.write_cols) == 0:
            raise ValueError("Blob file must have write columns")

        # Resolve the original field ID even after the column is dropped or re-added.
        field_name = file.write_cols[0]
        for field in self._resolve_schema(file.schema_id).fields:
            if field.name == field_name:
                return field.id
        raise ValueError(f"Field {field_name} not found in file schema {file.schema_id}")

    def _get_field_ids_from_write_cols(self, file: DataFileMeta) -> List[int]:
        # write_cols records names from the schema that wrote this file. Resolve
        # them there so a rename cannot hide a newer column version, or rebind a
        # dropped/re-added name to a different field ID.
        file_schema = self._resolve_schema(file.schema_id)
        return [field.id for field in data_file_fields(file_schema, file.write_cols or None)]

    def _all_data_fields_from(self, fields):
        return SpecialFields.row_type_with_row_tracking(fields)
