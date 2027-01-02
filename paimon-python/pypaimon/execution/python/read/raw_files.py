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

"""Physical column compatibility for file readers outside the Python table reader."""

from typing import TYPE_CHECKING, Dict, List, Optional, Set, Tuple

from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, DataType, MapType, RowType, VectorType

if TYPE_CHECKING:
    from pypaimon.manifest.schema.data_file_meta import DataFileMeta
    from pypaimon.table.table import Table


# Daft's Parquet reader applies casts independently of PyPaimon. Keep this
# list limited to promotions whose results are covered by end-to-end parity
# tests; logical schema-change support alone is not sufficient.
_NATIVE_READ_ATOMIC_PROMOTIONS = frozenset({("INT", "BIGINT")})


def _native_read_fields_compatible(
    file_fields: List[DataField],
    current_fields: List[DataField],
) -> bool:
    """Whether Daft can align the selected current fields by physical name."""
    file_fields_by_id = {field.id: field for field in file_fields}
    file_fields_by_name = {field.name: field for field in file_fields}

    for current_field in current_fields:
        file_field = file_fields_by_id.get(current_field.id)
        if file_field is None:
            # A missing nullable field is a later addition and Daft fills it
            # with NULL. The same physical name under another id is instead a
            # drop-then-readd and must be resolved by PyPaimon.
            if (
                current_field.name in file_fields_by_name
                or not current_field.type.nullable
            ):
                return False
            continue
        if file_field.name != current_field.name:
            return False
        if not _native_read_types_compatible(file_field.type, current_field.type):
            return False
    return True


def _native_read_types_compatible(
    file_type: DataType,
    current_type: DataType,
) -> bool:
    if file_type.nullable and not current_type.nullable:
        return False
    if type(file_type) is not type(current_type):
        return False
    if isinstance(file_type, RowType) and isinstance(current_type, RowType):
        return _native_read_fields_compatible(file_type.fields, current_type.fields)
    if isinstance(file_type, ArrayType) and isinstance(current_type, ArrayType):
        return _native_read_types_compatible(file_type.element, current_type.element)
    if isinstance(file_type, VectorType) and isinstance(current_type, VectorType):
        return (
            file_type.length == current_type.length
            and _native_read_types_compatible(file_type.element, current_type.element)
        )
    if isinstance(file_type, MapType) and isinstance(current_type, MapType):
        return (
            _native_read_types_compatible(file_type.key, current_type.key)
            and _native_read_types_compatible(file_type.value, current_type.value)
        )
    if not isinstance(file_type, AtomicType):
        return False
    file_type_name = file_type.type.upper()
    current_type_name = current_type.type.upper()
    if file_type_name in ("TIME", "VARIANT") or file_type_name.startswith("TIME("):
        return False
    return (
        file_type_name == current_type_name
        or (file_type_name, current_type_name) in _NATIVE_READ_ATOMIC_PROMOTIONS
    )


def _blob_native_covering_files(
    files: List['DataFileMeta'],
    task_columns: List[str],
    blob_column_names: Set[str],
    partition_keys: List[str],
) -> Optional[List['DataFileMeta']]:
    """Return the parquet files that can serve a blob-table split via Daft's
    native reader, or ``None`` if the split must use the pypaimon fallback.

    A blob table stores each column bunch in its own file: scalar columns in
    parquet, BLOB / ARRAY<BLOB> / MAP<X, BLOB> columns in ``.blob`` or
    ``.video`` files, vector columns in
    ``.vector`` files, aligned by row id. Reading the base parquet files
    natively is only correct when every projected data column lives in parquet
    files that each fully cover the projection over disjoint row-id ranges --
    i.e. no blob / vector file carries a projected column, no cross-file field
    merge is required, and no two covering files overlap. Partition columns are
    path-derived, so they are excluded from file coverage. File-name
    conventions mirror ``DataFileMeta.is_blob_file`` / ``is_vector_file``.
    """
    partitions = set(partition_keys)
    projected = {c for c in task_columns if c not in partitions}
    if projected & set(blob_column_names):
        return None

    covering: List['DataFileMeta'] = []
    for f in files:
        name = f.file_name
        write_cols = set(f.write_cols if f.write_cols is not None else f.physical_columns or [])
        if any(path.partition(".")[0] in projected and "." in path for path in write_cols):
            return None  # a nested update needs the table reader to assemble the row
        carried = write_cols & projected
        if name.endswith((".blob", ".video")) or ".vector." in name:
            if carried:
                return None  # a projected column lives in a blob/vector bunch
            continue
        if not name.endswith(".parquet"):
            return None  # unknown bunch format; stay on the safe fallback path
        if projected <= write_cols:
            covering.append(f)
        elif carried:
            return None  # partial coverage -> cross-file field merge required
        # else: parquet file irrelevant to the projection -> skip it

    if not covering:
        return None

    # The covering parquet files must not overlap (else rows are duplicated)
    # and together must span every row-id range present in the split. Otherwise
    # a row-id range whose projected column is absent from any covering file --
    # e.g. an older data-evolution range written before the column existed --
    # would be silently dropped here, whereas the pypaimon fallback returns
    # those rows with the column read as null via schema evolution.
    covering_ranges = []
    for f in covering:
        if f.first_row_id is None:
            return None
        covering_ranges.append((f.first_row_id, f.first_row_id + f.row_count))
    covering_ranges.sort()
    merged: List[Tuple[int, int]] = []
    for start, end in covering_ranges:
        if merged and start < merged[-1][1]:
            return None
        if merged and start == merged[-1][1]:
            merged[-1] = (merged[-1][0], end)  # adjacent -> extend
        else:
            merged.append((start, end))

    for f in files:
        start, end = f.first_row_id, f.first_row_id + f.row_count
        if not any(ms <= start and end <= me for ms, me in merged):
            return None  # a present row-id range is not covered -> would drop rows
    return covering


def _has_incompatible_file_schema(
    table: 'Table',
    schema_ids: List[int],
    task_columns: Optional[List[str]],
    cache: Dict[int, bool],
) -> bool:
    current_schema = table.schema()
    if task_columns is None:
        current_fields = current_schema.fields
    else:
        task_column_set = set(task_columns)
        current_fields = [
            field
            for field in current_schema.fields
            if field.name in task_column_set
        ]
    for schema_id in schema_ids:
        if schema_id not in cache:
            file_schema = (
                current_schema
                if schema_id == current_schema.id
                else table.schema_manager.get_schema(schema_id)
            )
            cache[schema_id] = any(
                file_schema.options.get(f"fields.{f.name}.map.storage-layout", "").lower() == "shared-shredding"
                for f in current_fields if isinstance(f.type, MapType)
            ) or not _native_read_fields_compatible(
                file_schema.fields,
                current_fields,
            )
        if cache[schema_id]:
            return True
    return False


def raw_file_reader(table, columns):
    from pypaimon.common.options.core_options import CoreOptions
    from pypaimon.execution.python.common.table_options import MERGE_ENGINE, MergeEngine
    from pypaimon.execution.python.read.merge_engine_support import raw_read_allowed
    from pypaimon.schema.data_types import is_array_blob_type, is_blob_type, is_map_blob_type
    from pypaimon.table.source.split import DataSplit

    blobs = {f.name for f in table.fields
             if is_blob_type(f.type) or is_array_blob_type(f.type) or is_map_blob_type(f.type)}
    projected = set(columns) if columns is not None else {f.name for f in table.fields}
    pk = table.is_primary_key_table
    dv = table.options.get(CoreOptions.DELETION_VECTORS_ENABLED)
    if pk:
        engine = table.options.get(MERGE_ENGINE)
        if engine == MergeEngine.SPARSE_UPDATE or (
                not dv and engine in (MergeEngine.PARTIAL_UPDATE, MergeEngine.AGGREGATE)):
            return lambda split: None
    cache = {}

    def files(split):
        if (not isinstance(split, DataSplit) or split.is_streaming
                or any(d is not None for d in split.data_deletion_files or ())):
            return None
        if pk and (not raw_read_allowed(split) or (
                dv and any(f.level == 0 or f.delete_row_count for f in split.files))):
            return None
        if blobs:
            if columns is None or pk:
                return None
            selected = _blob_native_covering_files(split.files, columns, blobs, table.partition_keys)
        else:
            selected = split.files if split.raw_convertible else None
        if any(f.write_cols is not None and not projected.issubset(f.write_cols) for f in selected or ()):
            return None
        if selected and not _has_incompatible_file_schema(table, [f.schema_id for f in selected], columns, cache):
            return selected
        return None

    return files
