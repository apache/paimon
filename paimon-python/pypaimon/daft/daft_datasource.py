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

from __future__ import annotations

from dataclasses import dataclass, replace
import logging
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import daft
from daft.dependencies import pa
from daft.expressions import ExpressionsProjection
from daft.io.partitioning import PartitionField
from daft.io.source import DataSource, DataSourceTask
from daft.logical.schema import Schema
from daft.recordbatch import RecordBatch

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.daft.daft_compat import require_file_range_reads
from pypaimon.daft.daft_explain import (
    PaimonReaderSplitExplain,
    PaimonScanExplain,
    READER_MODE_NATIVE_PARQUET,
    READER_MODE_PYPAIMON_FALLBACK,
)
from pypaimon.daft.daft_predicate_visitor import convert_filters_to_paimon
from pypaimon.table.source.plan import is_native_plan
from pypaimon.table.source.split import DataSplit, is_native_split, split_partition
from pypaimon.utils.path import to_file_io_path
from pypaimon.schema.data_types import (
    is_array_blob_type,
    is_blob_type,
    is_map_blob_type,
)
from pypaimon.utils.arrow_utils import cast_arrow

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pypaimon.common.predicate import Predicate
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    from pypaimon.diagnostics.explain import ExplainSplitInfo
    from pypaimon.table.source.split import Split
    from pypaimon.table.table import Table

    from daft.daft import PyExpr, StorageConfig
    from daft.io.pushdowns import Pushdowns

logger = logging.getLogger(__name__)

PAIMON_FILE_FORMAT_PARQUET = "parquet"
PAIMON_FILE_FORMAT_ORC = "orc"
PAIMON_FILE_FORMAT_AVRO = "avro"


def _promote_time32_type_for_daft(data_type: pa.DataType) -> pa.DataType:
    """Use Daft's supported time representation without changing values."""
    if pa.types.is_time32(data_type):
        return pa.time64("us")
    if pa.types.is_struct(data_type):
        fields = [_promote_time32_field_for_daft(field) for field in data_type]
        return data_type if fields == list(data_type) else pa.struct(fields)
    if pa.types.is_list(data_type):
        value_field = _promote_time32_field_for_daft(data_type.value_field)
        return data_type if value_field == data_type.value_field else pa.list_(value_field)
    if pa.types.is_map(data_type):
        key_type = _promote_time32_type_for_daft(data_type.key_type)
        item_type = _promote_time32_type_for_daft(data_type.item_type)
        return (
            data_type
            if key_type == data_type.key_type and item_type == data_type.item_type
            else pa.map_(key_type, item_type, keys_sorted=data_type.keys_sorted)
        )
    return data_type


def _promote_time32_field_for_daft(field: pa.Field) -> pa.Field:
    data_type = _promote_time32_type_for_daft(field.type)
    if data_type == field.type:
        return field
    return pa.field(
        field.name,
        data_type,
        nullable=field.nullable,
        metadata=field.metadata,
    )


def _promote_time32_schema_for_daft(schema: pa.Schema) -> pa.Schema:
    fields = [_promote_time32_field_for_daft(field) for field in schema]
    if fields == list(schema):
        return schema
    return pa.schema(fields, metadata=schema.metadata)


def _promote_time32_batch_for_daft(batch: pa.RecordBatch) -> pa.RecordBatch:
    schema = _promote_time32_schema_for_daft(batch.schema)
    return batch if schema == batch.schema else cast_arrow(batch, schema, safe=False)


@dataclass(frozen=True, slots=True)
class _ReadPushdownState:
    reader_predicate: Predicate | None
    planning_predicate: Predicate | None
    requested_columns: list[str] | None
    task_columns: list[str] | None
    read_columns: list[str] | None
    source_limit: int | None


def _options_to_dict(options: Any) -> dict[str, Any]:
    if options is None:
        return {}
    if isinstance(options, dict):
        return dict(options)
    return dict(options.to_map())


def _raw_file_reader(table: Table, columns: list[str] | None):
    # Format, object and system tables use PyPaimon's split reader.
    backend = getattr(table, "_read", None)
    if backend is None:
        return lambda split: None
    return backend.raw_file_reader(table, columns)


def _extract_catalog_options(table: Table) -> dict[str, Any]:
    # Every FileIO exposes catalog properties via ``properties`` (CachingFileIO
    # delegates to its wrapped FileIO), so no per-implementation handling needed.
    return _options_to_dict(table.file_io.properties)


def _build_storage_config(
    table: Table,
    catalog_options: dict[str, Any],
    multithreaded_io: bool,
    explicit_io_config_bytes: bytes | None,
) -> StorageConfig:
    from daft import context
    from daft.daft import StorageConfig

    from pypaimon.daft.daft_io_config import _convert_paimon_catalog_options_to_io_config

    if explicit_io_config_bytes is not None:
        from daft.io import IOConfig

        io_config = IOConfig._from_serialized(explicit_io_config_bytes)
    else:
        from pypaimon.daft.daft_paimon import _enrich_options_with_rest_token

        io_config = _convert_paimon_catalog_options_to_io_config(
            _enrich_options_with_rest_token(catalog_options, table)
        )
    io_config = io_config or context.get_context().daft_planning_config.default_io_config
    return StorageConfig(multithreaded_io, io_config)


class _PaimonPKSplitTask(DataSourceTask):
    """Use the catalog table's own reader for splits that require PyPaimon."""

    def __init__(
        self,
        table_catalog_options: dict[str, Any],
        table: Table,
        split: Split,
        schema: Schema,
        read_columns: list[str] | None = None,
        limit: int | None = None,
        predicate: Predicate | None = None,
        output_columns: list[str] | None = None,
        blob_column_names: set[str] | None = None,
        explicit_io_config_bytes: bytes | None = None,
        array_blob_column_names: set[str] | None = None,
        map_blob_column_names: set[str] | None = None,
        partition_filter=None,
    ) -> None:
        self._table_catalog_options = table_catalog_options
        self._table = table
        self._partition_filter = partition_filter
        self._split = split
        self._schema = schema
        self._read_columns = read_columns
        self._limit = limit
        self._predicate = predicate
        self._output_columns = output_columns
        self._blob_column_names = blob_column_names or set()
        self._array_blob_column_names = array_blob_column_names or set()
        self._map_blob_column_names = map_blob_column_names or set()
        self._explicit_io_config_bytes = explicit_io_config_bytes

    @property
    def schema(self) -> Schema:
        return self._schema

    async def read(self) -> AsyncIterator[RecordBatch]:
        table = self._table
        read_builder = table.new_read_builder()
        if self._read_columns is not None:
            read_builder = read_builder.with_projection(self._read_columns)
        if self._limit is not None:
            read_builder = read_builder.with_limit(self._limit)
        if self._predicate is not None:
            read_builder = read_builder.with_filter(self._predicate)

        has_blob_columns = bool(
            self._blob_column_names
            or self._array_blob_column_names
            or self._map_blob_column_names
        )
        blob_io_config_bytes = (
            self._blob_io_config_bytes(table) if has_blob_columns else None
        )
        reader = read_builder.new_read().to_arrow_batch_reader([self._split])
        for batch in iter(reader.read_next_batch, None):
            batch = _promote_time32_batch_for_daft(batch)
            if self._partition_filter is not None:
                rb = RecordBatch.from_arrow_record_batches([batch], batch.schema)
                batch = rb.filter(ExpressionsProjection([self._partition_filter])).to_arrow_record_batch()
            if self._output_columns is not None:
                batch = batch.select(self._output_columns)
            if batch.num_columns == 0:
                # Daft cannot build a record batch without arrays, so carry the row
                # count in a placeholder column and project it away.
                rows = pa.RecordBatch.from_pydict(
                    {"__rows": pa.nulls(batch.num_rows, pa.int8())})
                yield RecordBatch.from_arrow_record_batches(
                    [rows], rows.schema).eval_expression_list([])
                continue
            if has_blob_columns:
                batch = _convert_blob_columns(
                    batch,
                    self._blob_column_names,
                    blob_io_config_bytes,
                    self._array_blob_column_names,
                    self._map_blob_column_names,
                    file_io=table.file_io,
                )
            rb = RecordBatch.from_arrow_record_batches([batch], batch.schema)
            if has_blob_columns:
                rb = _cast_blob_columns_to_file(
                    rb,
                    self._blob_column_names,
                    self._array_blob_column_names,
                    self._map_blob_column_names,
                )
            yield rb

    def _blob_io_config_bytes(self, table: Table | None) -> bytes | None:
        """Serialized IOConfig embedded into blob File columns, in priority order: refreshed
        REST-DLF token / catalog creds (refreshed at read time, so long reads don't freeze a
        short STS token), then the explicit read_paimon io_config, then the OSS env alias."""
        from pypaimon.daft.daft_io_config import (
            _convert_paimon_catalog_options_to_file_io_config,
            _with_oss_alias,
            serialize_io_config,
        )
        from pypaimon.daft.daft_paimon import _enrich_options_with_rest_token

        enriched = _enrich_options_with_rest_token(self._table_catalog_options, table)
        io_config = _convert_paimon_catalog_options_to_file_io_config(enriched)
        if io_config is not None:
            return serialize_io_config(io_config)
        if self._explicit_io_config_bytes is not None:
            # oss:// blobs need the s3 alias even from an explicit io_config (opendal File.open is broken).
            if table is not None and urlparse(table.location()).scheme == "oss":
                from daft.io import IOConfig
                return serialize_io_config(_with_oss_alias(IOConfig._from_serialized(self._explicit_io_config_bytes)))
            return self._explicit_io_config_bytes
        io_config = _convert_paimon_catalog_options_to_file_io_config(enriched, require_credentials=False)
        return serialize_io_config(io_config) if io_config is not None else None


def _convert_blob_columns(
    batch: pa.RecordBatch,
    blob_column_names: set[str],
    io_config_bytes: bytes | None = None,
    array_blob_column_names: set[str] | None = None,
    map_blob_column_names: set[str] | None = None,
    *,
    file_io=None,
) -> pa.RecordBatch:
    """Replace serialized BlobDescriptor columns with the File physical struct layout."""
    from pypaimon.daft.daft_blob import (
        FILE_PHYSICAL_TYPE,
        blob_array_column_to_file_array,
        blob_column_to_file_array,
        blob_map_column_to_file_array,
    )

    array_blob_column_names = array_blob_column_names or set()
    map_blob_column_names = map_blob_column_names or set()

    arrays = []
    fields = []
    for i, field in enumerate(batch.schema):
        col = batch.column(i)
        if field.name in blob_column_names and (pa.types.is_large_binary(field.type) or pa.types.is_binary(field.type)):
            arrays.append(blob_column_to_file_array(col, io_config_bytes, file_io=file_io))
            fields.append(pa.field(field.name, FILE_PHYSICAL_TYPE, nullable=field.nullable))
        elif field.name in array_blob_column_names and (
            pa.types.is_list(field.type) or pa.types.is_large_list(field.type)
        ):
            converted = blob_array_column_to_file_array(col, io_config_bytes, file_io=file_io)
            arrays.append(converted)
            fields.append(pa.field(field.name, converted.type, nullable=field.nullable))
        elif field.name in map_blob_column_names and pa.types.is_map(field.type):
            converted = blob_map_column_to_file_array(col, io_config_bytes, file_io=file_io)
            arrays.append(converted)
            # Daft task schemas expose Map fields as nullable. PyPaimon can
            # return a non-nullable field even when its MapArray contains null
            # rows, which Daft rejects at the Python source boundary.
            fields.append(pa.field(
                field.name,
                converted.type,
                nullable=True,
                metadata=field.metadata,
            ))
        else:
            arrays.append(col)
            fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def _cast_blob_columns_to_file(
    rb: RecordBatch,
    blob_column_names: set[str],
    array_blob_column_names: set[str] | None = None,
    map_blob_column_names: set[str] | None = None,
) -> RecordBatch:
    """Cast struct-typed blob columns in a RecordBatch to DataType.file()."""
    from daft.datatype import DataType

    file_dtype = DataType.file()
    array_blob_column_names = array_blob_column_names or set()
    map_blob_column_names = map_blob_column_names or set()
    columns = {}
    for i, field in enumerate(rb.schema()):
        col = rb.get_column(i)
        if field.name in blob_column_names:
            col = col.cast(file_dtype)
        elif field.name in array_blob_column_names:
            col = col.cast(DataType.list(file_dtype))
        elif field.name in map_blob_column_names:
            col = col.cast(DataType.map(field.dtype.key_type, file_dtype))
        columns[field.name] = col
    return RecordBatch.from_pydict(columns)


class PaimonDataSource(DataSource):
    """DataSource for Apache Paimon tables.

    Uses pypaimon for catalog metadata and scan planning (file listing,
    partition pruning, statistics-based file skipping), then yields
    DataSourceTask objects executed by Daft's native Parquet reader.

    For primary-key tables whose splits cannot be read directly without an
    LSM-tree merge, a _PaimonPKSplitTask is yielded which delegates back
    to pypaimon's native reader.
    """

    def __init__(
        self,
        table: Table,
        storage_config: StorageConfig,
        catalog_options: dict[str, str],
        explicit_io_config_bytes: bytes | None = None,
    ) -> None:
        self._storage_config = storage_config
        self._explicit_io_config_bytes = explicit_io_config_bytes
        self._catalog_options = dict(catalog_options or {})
        self._table_catalog_options = {
            **_extract_catalog_options(table),
            **self._catalog_options,
        }
        self._init_table(table)

    def __getstate__(self) -> dict[str, Any]:
        return {
            "_multithreaded_io": self._storage_config.multithreaded_io,
            "_explicit_io_config_bytes": self._explicit_io_config_bytes,
            "_catalog_options": self._catalog_options,
            "_table_catalog_options": self._table_catalog_options,
            "_table": self._table,
        }

    def __setstate__(self, state: dict[str, Any]) -> None:
        self._explicit_io_config_bytes = state.get("_explicit_io_config_bytes")
        self._catalog_options = state["_catalog_options"]
        self._table_catalog_options = state["_table_catalog_options"]
        table = state["_table"]
        self._storage_config = _build_storage_config(
            table,
            self._table_catalog_options,
            state["_multithreaded_io"],
            self._explicit_io_config_bytes,
        )
        self._init_table(table)

    def _init_table(self, table: Table) -> None:
        self._table = table

        table_schema = table.new_read_builder().arrow_schema()
        pa_schema = _promote_time32_schema_for_daft(table_schema)
        # Daft decodes the Parquet schema before applying the projection.
        self._needs_time_promotion = pa_schema != table_schema

        self._scalar_blob_column_names = {
            field.name for field in table.fields if is_blob_type(field.type)
        }
        self._array_blob_column_names = {
            field.name for field in table.fields if is_array_blob_type(field.type)
        }
        self._map_blob_column_names = {
            field.name for field in table.fields if is_map_blob_type(field.type)
        }
        self._has_blob_columns = bool(
            self._scalar_blob_column_names
            or self._array_blob_column_names
            or self._map_blob_column_names
        )

        if self._has_blob_columns:
            require_file_range_reads()
            from daft.datatype import DataType

            base_schema = Schema.from_pyarrow_schema(pa_schema)
            fields = []
            for f in base_schema:
                if f.name in self._scalar_blob_column_names:
                    fields.append((f.name, DataType.file()))
                elif f.name in self._array_blob_column_names:
                    fields.append((f.name, DataType.list(DataType.file())))
                elif f.name in self._map_blob_column_names:
                    fields.append((
                        f.name,
                        DataType.map(f.dtype.key_type, DataType.file()),
                    ))
                else:
                    fields.append((f.name, f.dtype))
            self._schema = Schema.from_field_name_and_types(fields)
        else:
            self._schema = Schema.from_pyarrow_schema(pa_schema)

        warehouse = (
            self._catalog_options.get("warehouse")
            or self._table_catalog_options.get("warehouse")
            or ""
        )
        self._warehouse_scheme = urlparse(warehouse).scheme

        self._partition_field_arrow_types = {
            name: pa_schema.field(name).type for name in table.partition_keys
        }

    @property
    def name(self) -> str:
        return f"PaimonDataSource({self._table.location()})"

    @property
    def schema(self) -> Schema:
        return self._schema

    def get_partition_fields(self) -> list[PartitionField]:
        partition_key_names = set(self._table.partition_keys)
        return [PartitionField.create(f) for f in self._schema if f.name in partition_key_names]

    def _read_table_for_scan(self) -> Table:
        if self._has_blob_columns:
            return self._table.copy({"blob-as-descriptor": "true"})
        return self._table

    def _scan_read_builder(
        self,
        table: Table,
        read_pushdowns: _ReadPushdownState,
    ) -> Any:
        read_builder = table.new_read_builder()

        if read_pushdowns.requested_columns is not None:
            read_builder = read_builder.with_projection(read_pushdowns.requested_columns)

        if read_pushdowns.source_limit is not None:
            read_builder = read_builder.with_limit(read_pushdowns.source_limit)

        if read_pushdowns.planning_predicate is not None:
            read_builder = read_builder.with_filter(read_pushdowns.planning_predicate)
            logger.debug(
                "Applied Paimon filter pushdown predicate: %s",
                read_pushdowns.planning_predicate,
            )

        return read_builder

    async def get_tasks(self, pushdowns: Pushdowns) -> AsyncIterator[DataSourceTask]:
        read_table = self._read_table_for_scan()
        read_pushdowns = self._read_pushdown_state(read_table, pushdowns)
        read_builder = self._scan_read_builder(read_table, read_pushdowns)

        if self._table.partition_keys and pushdowns.partition_filters is None:
            logger.warning(
                "%s has partition keys %s but no partition filter was specified. "
                "This will result in a full table scan.",
                self.name,
                list(self._table.partition_keys),
            )

        plan = read_builder.new_scan().plan()

        pv_cache: dict[tuple[tuple[str, Any], ...], RecordBatch | None] = {}
        raw_files = _raw_file_reader(read_table, read_pushdowns.task_columns)

        partitions = plan.partition_values() if self._table.partition_keys and is_native_plan(plan) else None
        if partitions is not None:
            partitions = _promote_time32_batch_for_daft(partitions)
            partitions = RecordBatch.from_arrow_record_batches([partitions], partitions.schema)

        for position, split in enumerate(plan.splits()):
            pv = None
            if partitions is not None:
                pv = partitions.slice(position, position + 1)
            elif self._table.partition_keys:
                pv = self._partition_values(split, pv_cache)
            if pushdowns.partition_filters is not None and self._partition_filter_skips_values(pv, pushdowns):
                continue

            native_files = self._parquet_files(raw_files(split), split)
            if native_files is not None:
                task_schema = (self._project_schema(read_pushdowns.task_columns)
                               if self._has_blob_columns else self._schema)

                for data_file in native_files:
                    path = (to_file_io_path(data_file.path) if is_native_split(split)
                            else self._data_file_path(data_file))
                    file_uri = self._build_file_uri(path)
                    yield DataSourceTask.parquet(
                        path=file_uri,
                        schema=task_schema,
                        pushdowns=pushdowns,
                        num_rows=data_file.row_count,
                        size_bytes=data_file.file_size,
                        partition_values=pv,
                        storage_config=self._storage_config,
                    )
            else:
                task_columns = read_pushdowns.task_columns
                read_columns = read_pushdowns.read_columns
                partition_filter = None
                if not isinstance(split, DataSplit) and (
                    not is_native_split(split)
                    or read_table._table_type_name in (read_table.FORMAT_TABLE, read_table.OBJECT_TABLE)
                    or split.row_ranges() is not None or split.auth_result() is not None
                ):
                    # Daft binds residual expressions to positions in the source schema.
                    if task_columns is not None:
                        task_columns = [field.name for field in self._schema if field.name in task_columns]
                    # Legacy format files may lack the partition directory. Evaluate
                    # the partition predicate on their rows before projecting columns.
                    if (read_table.partition_keys and pushdowns.partition_filters is not None
                            and self._needs_row_partition_filter(split)):
                        partition_filter = pushdowns.partition_filters
                        if read_columns is not None:
                            read_columns = self._append_existing_columns(
                                read_table, list(read_columns), set(read_table.partition_keys))
                yield _PaimonPKSplitTask(
                    self._table_catalog_options,
                    read_table,
                    split,
                    self._project_schema(task_columns),
                    read_columns,
                    read_pushdowns.source_limit,
                    read_pushdowns.reader_predicate,
                    task_columns,
                    self._scalar_blob_column_names,
                    self._explicit_io_config_bytes,
                    self._array_blob_column_names,
                    self._map_blob_column_names,
                    partition_filter=partition_filter,
                )

    def explain_scan(self, pushdowns: Pushdowns, verbose: bool = False) -> PaimonScanExplain:
        read_table = self._read_table_for_scan()
        read_pushdowns = self._read_pushdown_state(read_table, pushdowns)
        read_builder = self._scan_read_builder(read_table, read_pushdowns)

        from pypaimon.diagnostics.read_explain import explain_with_splits
        paimon_scan, sources = explain_with_splits(read_builder)
        raw_files = _raw_file_reader(read_table, read_pushdowns.task_columns)

        native_split_count = 0
        native_file_count = 0
        fallback_split_count = 0
        fallback_file_count = 0
        fallback_reasons: dict[str, int] = {}
        explained_splits: list[PaimonReaderSplitExplain] | None = [] if verbose else None
        pv_cache: dict[tuple[tuple[str, Any], ...], RecordBatch | None] = {}

        for source, split in zip(sources, paimon_scan.splits):
            if self._partition_filter_skips_explain_split(split, pushdowns, pv_cache):
                continue

            candidates = None if paimon_scan.has_auth else raw_files(source)
            files = self._parquet_files(candidates, source)
            if files:
                native_split_count += 1
                native_file_count += len(files)
                reader_mode = READER_MODE_NATIVE_PARQUET
                fallback_reason = None
            else:
                fallback_split_count += 1
                fallback_file_count += split.file_count
                reader_mode = READER_MODE_PYPAIMON_FALLBACK
                fallback_reason = self._fallback_reason(
                    split, paimon_scan.has_auth, candidates, read_pushdowns.task_columns)
                fallback_reasons[fallback_reason] = fallback_reasons.get(fallback_reason, 0) + 1

            if explained_splits is not None:
                explained_splits.append(
                    PaimonReaderSplitExplain(
                        partition=split.partition,
                        bucket=split.bucket,
                        file_count=len(files) if files else split.file_count,
                        row_count=sum(f.row_count for f in files) if files else split.row_count,
                        file_size=sum(f.file_size for f in files) if files else split.file_size,
                        reader_mode=reader_mode,
                        fallback_reason=fallback_reason,
                        file_paths=[f.path if is_native_split(source) else self._data_file_path(f)
                                    for f in files] if files else split.file_paths,
                    )
                )

        if not verbose:
            paimon_scan = replace(paimon_scan, splits=None)

        pushed_filters, remaining_filters = self._filter_pushdown_explain(pushdowns)
        return PaimonScanExplain(
            paimon_scan=paimon_scan,
            native_parquet_split_count=native_split_count,
            native_parquet_file_count=native_file_count,
            pypaimon_fallback_split_count=fallback_split_count,
            pypaimon_fallback_file_count=fallback_file_count,
            fallback_reasons=fallback_reasons,
            pushed_filters=pushed_filters,
            remaining_filters=remaining_filters,
            partition_filters=self._format_partition_filters(pushdowns),
            requested_columns=read_pushdowns.requested_columns,
            task_columns=read_pushdowns.task_columns,
            fallback_read_columns=read_pushdowns.read_columns,
            requested_limit=pushdowns.limit,
            source_limit=read_pushdowns.source_limit,
            limit_pushed=pushdowns.limit is not None and read_pushdowns.source_limit == pushdowns.limit,
            splits=explained_splits,
        )

    def _parquet_files(self, files, split):
        if self._needs_time_promotion or not files:
            return None
        if is_native_split(split):
            return files if all(f.file_format == PAIMON_FILE_FORMAT_PARQUET for f in files) else None
        return files if all(f.file_name.endswith(".parquet") for f in files) else None

    def _fallback_reason(self, split, has_auth, candidates, columns):
        if self._needs_time_promotion:
            return "Daft requires time32 promotion"
        if candidates:
            return "non-parquet format"
        if has_auth:
            return "query auth active"
        if split.has_deletion_vectors:
            return "deletion vectors present"
        if self._has_blob_columns:
            blobs = self._scalar_blob_column_names | self._array_blob_column_names | self._map_blob_column_names
            if columns is None or blobs.intersection(columns):
                return "blob columns present"
            return "schema evolution requires PyPaimon normalization"
        if not split.raw_convertible:
            return "LSM merge required" if self._table.is_primary_key_table else "data-evolution merge required"
        return "schema evolution requires PyPaimon normalization"

    def _partition_filter_skips_explain_split(
        self,
        split: ExplainSplitInfo,
        pushdowns: Pushdowns,
        pv_cache: dict[tuple[tuple[str, Any], ...], RecordBatch | None],
    ) -> bool:
        if not self._table.partition_keys or pushdowns.partition_filters is None:
            return False
        pv = self._partition_values_from_dict(split.partition, pv_cache)
        return self._partition_filter_skips_values(pv, pushdowns)

    @staticmethod
    def _partition_filter_skips_values(
        partition_values: RecordBatch | None,
        pushdowns: Pushdowns,
    ) -> bool:
        return (
            partition_values is not None
            and len(partition_values.filter(ExpressionsProjection([pushdowns.partition_filters]))) == 0
        )

    def _format_partition_filters(self, pushdowns: Pushdowns) -> list[str]:
        if pushdowns.partition_filters is None:
            return []
        return self._format_pyexprs([getattr(pushdowns.partition_filters, "_expr", pushdowns.partition_filters)])

    def _filter_pushdown_explain(self, pushdowns: Pushdowns) -> tuple[list[str], list[str]]:
        if pushdowns.filters is None:
            return [], []

        py_expr = getattr(pushdowns.filters, "_expr", pushdowns.filters)
        pushed_filters, remaining_filters, _ = convert_filters_to_paimon(self._table, [py_expr])
        return self._format_pyexprs(pushed_filters), self._format_pyexprs(remaining_filters)

    @staticmethod
    def _format_pyexprs(py_exprs: list[PyExpr]) -> list[str]:
        from daft.expressions import Expression

        result = []
        for py_expr in py_exprs:
            try:
                result.append(str(Expression._from_pyexpr(py_expr)))
            except Exception:
                result.append(str(py_expr))
        return result

    def _build_file_uri(self, file_path: str) -> str:
        """Reconstruct a full URI from a (potentially scheme-stripped) file_path."""
        if urlparse(file_path).scheme:
            return file_path
        if self._warehouse_scheme:
            return f"{self._warehouse_scheme}://{file_path}"
        return f"file://{file_path}"

    @staticmethod
    def _data_file_path(data_file: DataFileMeta) -> str:
        return data_file.external_path if data_file.external_path else data_file.file_path

    def _build_partition_values(self, split: Split) -> daft.recordbatch.RecordBatch | None:
        """Build a single-row RecordBatch encoding the partition values for a split."""
        return self._partition_values(split, {})

    def _needs_row_partition_filter(self, split: Split) -> bool:
        # Legacy format files may have no partition directory, or store the
        # literal default partition name in a column. Check their actual rows.
        if is_native_split(split):
            return False
        partition = split.partition
        if not isinstance(partition, dict):
            return partition is None
        types = self._partition_field_arrow_types
        # A binary directory is a Python representation and TIME cannot be
        # recovered from directory text at the original precision.
        return (len(partition) < len(types) or None in partition.values()
                or any(pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_time(t)
                       for t in types.values()))

    def _partition_values(
        self,
        split: Split,
        pv_cache: dict[tuple[tuple[str, Any], ...], RecordBatch | None],
    ) -> RecordBatch | None:
        partition = split_partition(split)
        if self._needs_row_partition_filter(split):
            return None
        if isinstance(partition, dict):
            # Format splits carry directory values as strings.
            partition = {
                name: pa.scalar(value).cast(self._partition_field_arrow_types[name]).as_py()
                for name, value in partition.items()
            }
        else:
            partition = partition.to_dict()
        return self._partition_values_from_dict(partition, pv_cache)

    def _partition_values_from_dict(
        self,
        partition_dict: dict[str, Any],
        pv_cache: dict[tuple[tuple[str, Any], ...], RecordBatch | None],
    ) -> RecordBatch | None:
        pv_key = tuple(sorted(partition_dict.items()))
        if pv_key not in pv_cache:
            pv_cache[pv_key] = self._build_partition_values_from_dict(partition_dict)
        return pv_cache[pv_key]

    def _build_partition_values_from_dict(self, partition_dict: dict[str, Any]) -> daft.recordbatch.RecordBatch | None:
        if not self._table.partition_keys:
            return None

        arrays: dict[str, daft.Series] = {}
        for name, arrow_type in self._partition_field_arrow_types.items():
            value = partition_dict.get(name)
            arrays[name] = daft.Series.from_arrow(pa.array([value], type=arrow_type), name=name)

        if not arrays:
            return None
        return daft.recordbatch.RecordBatch.from_pydict(arrays)

    def _valid_output_columns(self, columns: list[str] | None) -> list[str] | None:
        if columns is None:
            return None
        schema_names = {field.name for field in self._schema}
        return [name for name in columns if name in schema_names]

    def _task_columns(
        self,
        table: Table,
        output_columns: list[str] | None,
        pushdowns: Pushdowns,
    ) -> list[str] | None:
        if output_columns is None:
            return None

        task_columns = list(output_columns)
        filter_required_column_names = getattr(pushdowns, "filter_required_column_names", None)
        required_fields = filter_required_column_names() if filter_required_column_names else set()
        return self._append_existing_columns(table, task_columns, required_fields)

    def _fallback_read_columns(
        self,
        table: Table,
        task_columns: list[str] | None,
        paimon_predicate: Predicate | None,
    ) -> list[str] | None:
        if task_columns is None:
            return None

        read_columns = list(task_columns)
        if paimon_predicate is not None:
            from pypaimon.common.predicate_utils import predicate_field_names

            return self._append_existing_columns(table, read_columns, predicate_field_names(paimon_predicate))

        return read_columns

    @staticmethod
    def _append_existing_columns(
        table: Table,
        columns: list[str],
        required_fields: set[str],
    ) -> list[str]:
        if not required_fields:
            return columns
        existing = set(columns)
        columns.extend(
            field.name
            for field in table.fields
            if field.name in required_fields and field.name not in existing
        )
        return columns

    def _project_schema(self, columns: list[str] | None) -> Schema:
        if columns is None:
            return self._schema
        field_map = {field.name: field for field in self._schema}
        return Schema.from_field_name_and_types(
            [(name, field_map[name].dtype) for name in columns if name in field_map]
        )

    def _read_pushdown_state(
        self,
        table: Table,
        pushdowns: Pushdowns,
    ) -> _ReadPushdownState:
        reader_predicate, filters_consumed = self._pushdown_filter_state(pushdowns)
        planning_predicate = self._planning_predicate(reader_predicate)
        # Partition filters arrive on a separate Daft channel (pushdowns.
        # partition_filters), not in pushdowns.filters. Convert and AND them in
        # so plan() prunes partitions at the manifest level; otherwise plan()
        # enumerates every split and we skip in Python -- a full-table plan.
        planning_predicate = self._and_predicates(
            planning_predicate, self._partition_planning_predicate(pushdowns))
        requested_columns = self._valid_output_columns(pushdowns.columns)
        task_columns = self._task_columns(table, requested_columns, pushdowns)
        read_columns = self._fallback_read_columns(table, task_columns, reader_predicate)
        source_limit = self._source_limit(
            pushdowns,
            reader_predicate,
            planning_predicate,
            filters_consumed,
        )
        return _ReadPushdownState(
            reader_predicate=reader_predicate,
            planning_predicate=planning_predicate,
            requested_columns=requested_columns,
            task_columns=task_columns,
            read_columns=read_columns,
            source_limit=source_limit,
        )

    def _pushdown_filter_state(self, pushdowns: Pushdowns) -> tuple[Predicate | None, bool]:
        if pushdowns.filters is None:
            return None, True

        py_expr = getattr(pushdowns.filters, "_expr", pushdowns.filters)
        _, remaining_filters, paimon_predicate = convert_filters_to_paimon(self._table, [py_expr])
        return paimon_predicate, not remaining_filters

    def _planning_predicate(self, pushdown_predicate: Predicate | None) -> Predicate | None:
        if pushdown_predicate is None:
            return None
        if not self._can_plan_predicate(pushdown_predicate):
            return None
        return pushdown_predicate

    def _partition_planning_predicate(self, pushdowns: Pushdowns) -> Predicate | None:
        """partition_filters -> Paimon predicate for plan-time pruning. Excludes
        isNull (_predicate_contains_is_null): pruning drops the whole null
        partition, which the post-filter can't restore -- so exclude it even for
        PK tables (stricter than the row path's _can_plan_predicate)."""
        partition_filters = getattr(pushdowns, "partition_filters", None)
        if partition_filters is None:
            return None
        py_expr = getattr(partition_filters, "_expr", partition_filters)
        _, remaining, paimon_predicate = convert_filters_to_paimon(self._table, [py_expr])
        if remaining:
            # Unconverted parts still apply via _partition_filter_skips_values.
            logger.debug("Partition filter not pushed to plan: %s", remaining)
        if paimon_predicate is None or self._predicate_contains_is_null(paimon_predicate):
            return None  # isNull -> post-filter only (see docstring)
        return paimon_predicate

    @staticmethod
    def _and_predicates(left: Predicate | None, right: Predicate | None) -> Predicate | None:
        if left is None:
            return right
        if right is None:
            return left
        from pypaimon.common.predicate_builder import PredicateBuilder
        return PredicateBuilder.and_predicates([left, right])

    @staticmethod
    def _source_limit(
        pushdowns: Pushdowns,
        reader_predicate: Predicate | None,
        planning_predicate: Predicate | None,
        filters_consumed: bool,
    ) -> int | None:
        if pushdowns.limit is None:
            return None
        if pushdowns.partition_filters is not None:
            return None
        if not filters_consumed:
            return None
        if reader_predicate is not None and planning_predicate is None:
            return None
        return pushdowns.limit

    def _can_plan_predicate(self, predicate: Predicate) -> bool:
        # Missing value null-count stats make isNull unsafe for scan planning.
        if not self._predicate_contains_is_null(predicate):
            return True
        return self._table.is_primary_key_table and not self._table.options.get(CoreOptions.DELETION_VECTORS_ENABLED)

    def _predicate_contains_is_null(self, predicate: Predicate) -> bool:
        if predicate.method == "isNull":
            return True
        if predicate.method in ("and", "or"):
            return any(self._predicate_contains_is_null(child) for child in predicate.literals or [])
        return False
