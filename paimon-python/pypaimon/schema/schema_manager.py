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

import re
from collections import Counter
from typing import List, Optional

from pypaimon.catalog.catalog_exception import (ColumnAlreadyExistException,
                                                ColumnNotExistException)
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH
from pypaimon.common.json_util import JSON
from pypaimon.common.options import CoreOptions, Options
from pypaimon.common.options.core_options import MergeEngine
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.schema.column_directive_utils import (
    apply_add_column_directive, apply_directives,
    remove_dropped_directive_options)
from pypaimon.schema.data_type_casts import can_execute_cast, supports_cast
from pypaimon.schema.data_types import (ArrayType, AtomicInteger, AtomicType, DataField,
                                        DataType, MapType, MultisetType, RowType,
                                        VectorType, contains_decimal256,
                                        is_array_blob_type, is_blob_file_field,
                                        is_blob_file_type, is_blob_type,
                                        is_map_blob_type, reassign_field_id)
from pypaimon.schema.schema import Schema
from pypaimon.schema.default_value import validate_default_value
from pypaimon.schema.schema_change import (AddColumn, DropColumn, RemoveOption,
                                           RenameColumn, SchemaChange,
                                           SetOption, UpdateColumnComment,
                                           UpdateColumnDefaultValue,
                                           UpdateColumnNullability,
                                           UpdateColumnPosition,
                                           UpdateColumnType, UpdateComment)
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.special_fields import SpecialFields


# Python strips these control characters at field boundaries; the native reader keeps them.
_PYTHON_ONLY_SEQUENCE_PADDING = re.compile(r"^\s*[\x1c-\x1f]|[\x1c-\x1f]\s*$")
# Java's String.trim() removes characters up to U+0020.
_JAVA_TRIM_CHARACTERS = "".join(chr(codepoint) for codepoint in range(0x21))


def _find_field_index(fields: List[DataField], field_name: str) -> Optional[int]:
    for i, field in enumerate(fields):
        if field.name == field_name:
            return i
    return None


def _extract_row_data_fields(data_type, out_fields: List[DataField],
                             field_names: List[str], token_pos: int) -> int:
    """Collect the immediate sub-fields reachable from *data_type* into
    *out_fields* and return the path depth consumed. A ROW contributes its
    fields (depth 1); an ARRAY/MAP is transparent and descends into its
    element/value, consuming the ``element``/``value`` path token -- the
    consumed token is validated so an unknown step cannot silently mutate
    the schema; anything else contributes nothing (depth 1)."""
    if isinstance(data_type, RowType):
        out_fields.extend(data_type.fields)
        return 1
    if isinstance(data_type, ArrayType):
        _assert_wrapper_token(field_names, token_pos, 'element')
        return _extract_row_data_fields(
            data_type.element, out_fields, field_names, token_pos + 1) + 1
    if isinstance(data_type, MapType):
        _assert_wrapper_token(field_names, token_pos, 'value')
        return _extract_row_data_fields(
            data_type.value, out_fields, field_names, token_pos + 1) + 1
    return 1


def _assert_wrapper_token(field_names: List[str], token_pos: int, expected: str):
    # A path that ends inside the wrappers (token_pos out of range) is the
    # update-the-wrapped-type-itself case, handled by the caller's overflow
    # branch; only a present-but-wrong token is rejected.
    if token_pos < len(field_names) and field_names[token_pos] != expected:
        raise ColumnNotExistException('.'.join(field_names))


def _wrap_new_row_type(data_type, nested_fields: List[DataField]):
    """Rebuild *data_type* substituting *nested_fields* at its innermost ROW,
    preserving any ARRAY/MAP wrappers."""
    if isinstance(data_type, RowType):
        return RowType(data_type.nullable, nested_fields)
    if isinstance(data_type, ArrayType):
        return ArrayType(data_type.nullable, _wrap_new_row_type(data_type.element, nested_fields))
    if isinstance(data_type, MapType):
        return MapType(
            data_type.nullable, data_type.key,
            _wrap_new_row_type(data_type.value, nested_fields))
    return data_type


def _get_root_type(data_type, curr_depth: int, max_depth: int):
    """Return the type sitting at ``max_depth`` when walking ARRAY/MAP wrappers
    from *data_type* (e.g. the INT in ARRAY<MAP<STRING, ARRAY<INT>>>)."""
    if curr_depth == max_depth - 1:
        return data_type
    if isinstance(data_type, ArrayType):
        return _get_root_type(data_type.element, curr_depth + 1, max_depth)
    if isinstance(data_type, MapType):
        return _get_root_type(data_type.value, curr_depth + 1, max_depth)
    return data_type


def _get_array_map_type_with_target_type_root(source, target, curr_depth: int, max_depth: int):
    """Rebuild *source* with *target* substituted at ``max_depth``, keeping the
    ARRAY/MAP wrappers around it intact."""
    if curr_depth == max_depth - 1:
        return target
    if isinstance(source, ArrayType):
        return ArrayType(
            source.nullable,
            _get_array_map_type_with_target_type_root(
                source.element, target, curr_depth + 1, max_depth))
    if isinstance(source, MapType):
        return MapType(
            source.nullable, source.key,
            _get_array_map_type_with_target_type_root(
                source.value, target, curr_depth + 1, max_depth))
    return target


def _update_intermediate_column(new_fields, previous_fields, depth, prev_depth,
                                field_names, update_last_fn):
    """Walk *field_names* into nested ROW (transparently through ARRAY/MAP),
    then run *update_last_fn(depth, fields, name)* on the field list that
    directly contains the final path element, rebuilding parent types upward."""
    if depth == len(field_names) - 1:
        update_last_fn(depth, new_fields, field_names[depth])
        return
    if depth >= len(field_names):
        # Path descended through ARRAY/MAP past the last ROW; operate on the
        # field that owns the wrapper at the previous depth.
        update_last_fn(prev_depth, previous_fields, field_names[prev_depth])
        return
    for i, field in enumerate(new_fields):
        if field.name != field_names[depth]:
            continue
        nested_fields: List[DataField] = []
        new_depth = depth + _extract_row_data_fields(
            field.type, nested_fields, field_names, depth + 1)
        _update_intermediate_column(
            nested_fields, new_fields, new_depth, depth, field_names, update_last_fn)
        field = new_fields[i]
        new_fields[i] = DataField(
            field.id, field.name,
            _wrap_new_row_type(field.type, nested_fields),
            field.description, field.default_value)
        return
    raise ColumnNotExistException('.'.join(field_names[:depth + 1]))


def _modify_nested_column(new_fields, field_names, update_last_fn):
    _update_intermediate_column(new_fields, new_fields, 0, 0, field_names, update_last_fn)


def _update_nested_column(new_fields, field_names, update_func):
    def update_last(depth, fields, field_name):
        idx = _find_field_index(fields, field_name)
        if idx is None:
            raise ColumnNotExistException('.'.join(field_names))
        fields[idx] = update_func(fields[idx], depth)
    _modify_nested_column(new_fields, field_names, update_last)


def _get_rename_mappings(changes: List[SchemaChange]) -> dict:
    rename_mappings = {}
    for change in changes:
        if isinstance(change, RenameColumn) and len(change.field_names) == 1:
            rename_mappings[change.field_names[0]] = change.new_name
    return rename_mappings


def _handle_update_column_default_value(
    change: UpdateColumnDefaultValue, new_fields: List[DataField]
):
    def update_func(field: DataField, depth: int) -> DataField:
        validate_default_value(field.type, change.new_default_value)
        return DataField(
            field.id, field.name, field.type, field.description,
            change.new_default_value
        )
    _update_nested_column(new_fields, change.field_names, update_func)


def _handle_update_column_comment(
    change: UpdateColumnComment, new_fields: List[DataField]
):
    def update_func(field: DataField, depth: int) -> DataField:
        return DataField(
            field.id, field.name, field.type, change.new_comment, field.default_value
        )
    _update_nested_column(new_fields, change.field_names, update_func)


def _assert_nullability_change(old_nullability: bool, new_nullability: bool,
                               field_name: str, disable_null_to_not_null: bool):
    if disable_null_to_not_null and old_nullability and not new_nullability:
        raise ValueError(
            "Cannot update column type from nullable to non nullable for {}. "
            "You can set table configuration option "
            "'alter-column-null-to-not-null.disabled' = 'false' "
            "to allow converting null columns to not null".format(field_name)
        )


def _handle_update_column_nullability(
    change: UpdateColumnNullability, new_fields: List[DataField],
    disable_null_to_not_null: bool
):
    from pypaimon.schema.data_types import DataTypeParser
    field_names = change.field_names
    max_depth = len(field_names)

    def update_func(field: DataField, depth: int) -> DataField:
        source_root = _get_root_type(field.type, depth, max_depth)
        _assert_nullability_change(
            source_root.nullable, change.new_nullability,
            '.'.join(field_names), disable_null_to_not_null)
        new_root = DataTypeParser.parse_data_type(source_root.to_dict())
        new_root.nullable = change.new_nullability
        new_type = _get_array_map_type_with_target_type_root(
            field.type, new_root, depth, max_depth)
        return DataField(
            field.id, field.name, new_type, field.description, field.default_value
        )
    _update_nested_column(new_fields, field_names, update_func)


def _handle_update_column_type(
    change: UpdateColumnType, new_fields: List[DataField],
    disable_null_to_not_null: bool
):
    from pypaimon.schema.data_types import DataTypeParser
    field_names = change.field_names
    max_depth = len(field_names)

    def update_func(field: DataField, depth: int) -> DataField:
        source_root = _get_root_type(field.type, depth, max_depth)
        target_root = DataTypeParser.parse_data_type(change.new_data_type.to_dict())
        if change.keep_nullability:
            target_root.nullable = source_root.nullable
        else:
            # A type change carries its own nullability; guard nullable ->
            # not null just like UpdateColumnNullability (mirrors Java
            # SchemaManager#updateColumnType).
            _assert_nullability_change(
                source_root.nullable, target_root.nullable,
                '.'.join(field_names), disable_null_to_not_null)
        if not supports_cast(source_root, target_root):
            raise ValueError(
                "Column type {}[{}] cannot be converted to {} without losing information."
                .format(field.name, source_root, target_root)
            )
        # Logical cast support is not enough: the read path materializes the
        # change via PyArrow when reading old files, so reject casts it cannot
        # execute (mirrors Java's CastExecutors.resolve(...) != null check).
        if not can_execute_cast(source_root, target_root):
            raise ValueError(
                "Column type {}[{}] cannot be converted to {}: the read path "
                "has no executable cast for this conversion."
                .format(field.name, source_root, target_root)
            )
        new_type = _get_array_map_type_with_target_type_root(
            field.type, target_root, depth, max_depth)
        return DataField(
            field.id, field.name, new_type, field.description, field.default_value
        )
    _update_nested_column(new_fields, field_names, update_func)


def _drop_column_validation(schema: 'TableSchema', change: DropColumn):
    if len(change.field_names) > 1:
        return
    column_to_drop = change.field_names[0]
    if column_to_drop in schema.partition_keys or column_to_drop in schema.primary_keys:
        raise ValueError(
            f"Cannot drop partition key or primary key: [{column_to_drop}]"
        )


def _handle_drop_column(change: DropColumn, new_fields: List[DataField],
                        new_options: dict):
    field_names = change.field_names

    def update_last(depth, fields, field_name):
        field_index = _find_field_index(fields, field_name)
        if field_index is None:
            raise ColumnNotExistException(field_name)
        if len(field_names) == 1:
            field = fields[field_index]
            type_root = _get_type_root(field.type)
            remove_dropped_directive_options(field_name, type_root, new_options)
        fields.pop(field_index)
        if not fields:
            raise ValueError("Cannot drop all fields in table")
    _modify_nested_column(new_fields, field_names, update_last)


def _get_type_root(data_type) -> str:
    from pypaimon.schema.data_types import VectorType
    if isinstance(data_type, VectorType):
        return 'VECTOR'
    if is_blob_file_type(data_type):
        return 'BLOB'
    return getattr(data_type, 'type', '')


def _normalize_key_list(value: str) -> List[str]:
    return [s.strip() for s in value.split(',') if s.strip()]


_PARTITION_LAYOUT_KEYS = ("partition.default-name", "partition.legacy-name")


def _partition_option_value(key, stored):
    """Effective value of one partition-layout option. An omitted value is the default.

    Unparsable booleans are false, matching Boolean.parseBoolean, so a rejected
    alter does not fail while the value is being compared.
    """
    if key == CoreOptions.PARTITION_DEFAULT_NAME.key():
        if stored is None:
            return CoreOptions.PARTITION_DEFAULT_NAME.default_value()
        return _option_text(stored)
    if key == CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key():
        if stored is None:
            return CoreOptions.PARTITION_GENERATE_LEGACY_NAME.default_value()
        return _option_bool(stored)
    return None


def _legacy_name_token(stored):
    """Declared default when omitted. Unrecognized text stays text, so it is not the default."""
    if stored is None:
        return CoreOptions.PARTITION_GENERATE_LEGACY_NAME.default_value()
    try:
        return OptionsUtils.convert_to_boolean(stored)
    except ValueError:
        return stored


def _same_effective_partition_option(key, old_value, new_value) -> bool:
    if key == CoreOptions.PARTITION_DEFAULT_NAME.key():
        return _partition_option_value(key, old_value) == _partition_option_value(key, new_value)
    if key == CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key():
        return _legacy_name_token(old_value) == _legacy_name_token(new_value)
    return False


def _partition_layout_would_change(old_options, changes) -> bool:
    """True when the batch would change effective partition directory layout."""
    for change in changes:
        if isinstance(change, SetOption) and change.key in _PARTITION_LAYOUT_KEYS:
            old_value = old_options.get(change.key)
            if (_option_text(old_value) == _option_text(change.value)
                    or _same_effective_partition_option(
                        change.key, old_value, change.value)):
                continue
            return True
        if isinstance(change, RemoveOption) and change.key in _PARTITION_LAYOUT_KEYS:
            if change.key not in old_options:
                continue
            old_value = old_options.get(change.key)
            if _same_effective_partition_option(change.key, old_value, None):
                continue
            return True
    return False


def _guard_partition_layout_without_cross_process_lock(
        file_io: FileIO, table_path: str, old_options, changes) -> None:
    if not _partition_layout_would_change(old_options, changes):
        return
    from pypaimon.snapshot.table_publication_lock import (
        cross_process_publication_lock_available,
    )

    if cross_process_publication_lock_available(file_io, table_path):
        return
    raise NotImplementedError(
        "Cannot change partition layout options when the table FileIO does not "
        "support a cross-process publication lock (for example oss://, s3://, "
        "or hdfs://). Use local file storage or a catalog that provides "
        "distributed locking.")


def _partition_layout(options) -> tuple:
    options = options or {}
    return (
        _partition_option_value(
            CoreOptions.PARTITION_DEFAULT_NAME.key(),
            options.get(CoreOptions.PARTITION_DEFAULT_NAME.key())),
        _partition_option_value(
            CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key(),
            options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key())),
    )


def _table_schema_from_options(base_schema: TableSchema, options) -> TableSchema:
    return TableSchema(
        base_schema.version,
        base_schema.id,
        base_schema.fields,
        base_schema.highest_field_id,
        base_schema.partition_keys,
        base_schema.primary_keys,
        dict(options),
        base_schema.comment,
        base_schema.time_millis,
    )


def _partition_directory_path(path_factory, partition_values) -> str:
    relative = path_factory.relative_bucket_path(
        tuple(partition_values), 0, canonical_partition=True)
    bucket = "/" + path_factory.BUCKET_PATH_PREFIX
    if bucket in relative:
        relative = relative.rsplit(bucket, 1)[0]
    elif relative.startswith(path_factory.BUCKET_PATH_PREFIX):
        return ""
    return relative.rstrip("/")


def _legacy_affects_partition_paths(table_schema: TableSchema) -> bool:
    from pypaimon.schema.data_types import AtomicType
    for key in table_schema.partition_keys:
        field = next((f for f in table_schema.fields if f.name == key), None)
        if field is None:
            continue
        type_root = field.type.type if isinstance(field.type, AtomicType) else ""
        if type_root in ("DATE", "TIME", "TIMESTAMP", "TIMESTAMP_LTZ", "TIMESTAMP_NTZ"):
            return True
    return False


def _entry_matches_proposed_partition_layout(
        scan_table, entry, file_schema, proposed_schema) -> bool:
    written_layout = _partition_layout(file_schema.options)
    proposed_layout = _partition_layout(proposed_schema.options)
    if written_layout == proposed_layout:
        return True
    from pypaimon.table.file_store_table import FileStoreTable
    partition = tuple(entry.partition.values)
    written_table = FileStoreTable(
        scan_table.file_io, scan_table.identifier, scan_table.table_path, file_schema)
    proposed_table = FileStoreTable(
        scan_table.file_io, scan_table.identifier, scan_table.table_path, proposed_schema)
    written_path = _partition_directory_path(written_table.path_factory(), partition)
    proposed_path = _partition_directory_path(proposed_table.path_factory(), partition)
    if written_path != proposed_path:
        return False
    if written_layout[0] != proposed_layout[0]:
        return True
    if written_layout[1] != proposed_layout[1]:
        return _legacy_affects_partition_paths(file_schema)
    return False


def _is_unchanged_normalized_key(key, old_value, new_value, old_table_schema) -> bool:
    """Values whose canonical home is outside the options map (or the implicit
    default) are not a change when replayed. Mirrors the Java SchemaManager's
    isUnchangedNormalizedKey."""
    if new_value is None:
        return False
    if key == "type":
        effective_old = CoreOptions.TYPE.default_value() if old_value is None else old_value
        return new_value.lower() == effective_old.lower()
    if key in _PARTITION_LAYOUT_KEYS:
        # An omitted option is the declared default. Restating that default does
        # not change the directory layout.
        return _same_effective_partition_option(key, old_value, new_value)
    if old_value is not None:
        return False
    if key == "primary-key":
        return _normalize_key_list(new_value) == old_table_schema.primary_keys
    if key == "partition":
        return _normalize_key_list(new_value) == old_table_schema.partition_keys
    return False


def _parse_bucket(value: str) -> int:
    # Match Integer.parseInt's signed 32-bit decimal syntax.
    if value is None:
        raise ValueError("null")
    negative = value.startswith("-")
    digits = value[1:] if value.startswith(("+", "-")) else value
    try:
        if not digits:
            raise ValueError
        bucket = 0
        limit = 2147483648 if negative else 2147483647
        for c in digits:
            if not c.isdecimal() or ord(c) > 0xffff:
                raise ValueError
            bucket = bucket * 10 + int(c)
            if bucket > limit:
                raise ValueError
        return -bucket if negative else bucket
    except ValueError:
        raise ValueError(f'For input string: "{value}"') from None


def _option_text(value) -> Optional[str]:
    # Options may be persisted as native values such as 2, True or enums; compare them as Options reads them.
    return None if value is None else OptionsUtils.convert_to_string(value)


def _option_bool(value) -> bool:
    # Same interpretation as the runtime; unparsable values are false, like Boolean.parseBoolean.
    try:
        return value is not None and OptionsUtils.convert_to_boolean(value)
    except ValueError:
        return False


def _check_alter_table_option(options: dict, key: str, old_value: Optional[str], new_value: str):
    # Booleans are read from the raw values, the way PyPaimon reads them.
    raw_old, raw_new = old_value, new_value
    old_value, new_value = _option_text(old_value), _option_text(new_value)
    if key in _PARTITION_LAYOUT_KEYS:
        raise NotImplementedError(f"Change '{key}' is not supported yet.")

    if key in CoreOptions.IMMUTABLE_OPTIONS:
        raise NotImplementedError(f"Change '{key}' is not supported yet.")

    if key == "data-evolution.nested-field.enabled":
        old_enabled = _option_bool(raw_old)
        new_enabled = _option_bool(raw_new)
        if old_enabled and not new_enabled:
            raise NotImplementedError(f"Cannot disable table option '{key}'.")

    if key == "bucket":
        old_bucket = CoreOptions.BUCKET.default_value() if old_value is None else _parse_bucket(old_value)
        new_bucket = _parse_bucket(new_value)
        if old_bucket == -1:
            raise NotImplementedError("Cannot change bucket when it is -1.")
        if new_bucket == -1:
            raise NotImplementedError("Cannot change bucket to -1.")

    if key == "deletion-vectors.enabled":
        dv_modifiable = _option_bool(options.get("deletion-vectors.modifiable"))
        if not dv_modifiable:
            old_dv = _option_bool(raw_old)
            new_dv = _option_bool(raw_new)
            if old_dv != new_dv:
                raise NotImplementedError(
                    f"Cannot change deletion vectors mode from {str(old_dv).lower()} to {str(new_dv).lower()}. "
                    "If modifying table deletion-vectors mode without full-compaction, "
                    "this may result in data duplication. If you are confident, you can set table option "
                    "'deletion-vectors.modifiable' = 'true' to allow deletion vectors modification.")

    if key in ("ignore-delete", "ignore-update-before", "partial-update.remove-record-on-delete"):
        # The writers read ignore-update-before and partial-update.remove-record-on-delete as the
        # literal "true" only, like Java Boolean.parseBoolean.
        parse = _option_bool if key == "ignore-delete" else (lambda v: str(v).lower() == "true")
        old_ignore = parse(raw_old)
        new_ignore = parse(raw_new)
        if old_ignore and not new_ignore:
            raise NotImplementedError(f"Cannot change {key} from true to false.")

    if key == "clustering.columns" and "pk-clustering-override" in options:
        raise NotImplementedError("Cannot change clustering.columns when pk-clustering-override enabled.")


def _check_reset_table_option(options: dict, key: str):
    if key in _PARTITION_LAYOUT_KEYS:
        raise NotImplementedError(f"Change '{key}' is not supported yet.")

    if key in CoreOptions.IMMUTABLE_OPTIONS:
        raise NotImplementedError(f"Change '{key}' is not supported yet.")

    if key == "bucket":
        raise NotImplementedError(f"Cannot reset {key}.")

    if key in ("deletion-vectors.enabled", "data-evolution.nested-field.enabled",
               "ignore-delete", "ignore-update-before", "partial-update.remove-record-on-delete"):
        _check_alter_table_option(options, key, options.get(key), "false")

    if key == "clustering.columns" and "pk-clustering-override" in options:
        raise NotImplementedError(f"Cannot reset {key} when pk-clustering-override enabled.")


def _assert_not_updating_partition_keys(
        schema: 'TableSchema', field_names: List[str], operation: str):
    if len(field_names) > 1:
        return
    field_name = field_names[0]
    if field_name in schema.partition_keys:
        raise ValueError(
            f"Cannot {operation} partition column: [{field_name}]"
        )


def _assert_not_updating_primary_keys(
        schema: 'TableSchema', field_names: List[str], operation: str):
    if len(field_names) > 1:
        return
    field_name = field_names[0]
    if field_name in schema.primary_keys:
        raise ValueError(f"Cannot {operation} primary key")


def _assert_not_renaming_blob_column(
        new_fields: List[DataField], field_names: List[str]):
    if len(field_names) > 1:
        return
    field_name = field_names[0]
    for field in new_fields:
        if field.name == field_name and is_blob_file_field(field):
            raise ValueError(
                f"Cannot rename BLOB, ARRAY<BLOB> or MAP<X, BLOB> column: [{field_name}]"
            )


def _validate_blob_fields(
    fields: List[DataField],
    options: dict,
    primary_keys: List[str],
    partition_keys: List[str],
):
    """Validate blob field configurations in the schema."""
    if options is None:
        options = {}

    blob_field_names = {field.name for field in fields if is_blob_file_field(field)}
    scalar_blob_field_names = {field.name for field in fields if is_blob_type(field.type)}
    array_blob_field_names = {field.name for field in fields if is_array_blob_type(field.type)}
    map_blob_fields = [field for field in fields if is_map_blob_type(field.type)]
    map_blob_field_names = {field.name for field in map_blob_fields}

    for field in fields:
        if not is_blob_file_type(field.type) and _contains_blob_type(field.type):
            raise ValueError(
                f"Field '{field.name}' has unsupported nested BLOB type {field.type}. "
                f"BLOB is only supported as a top-level BLOB, ARRAY<BLOB>, or "
                f"MAP<X, BLOB> field."
            )

    if len(fields) <= len(blob_field_names):
        raise ValueError(
            "Table with BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column must have "
            "other normal columns."
        )

    core_options = CoreOptions(Options(options))

    configured_blob_fields = core_options.blob_field()
    for field in configured_blob_fields:
        if field not in blob_field_names:
            raise ValueError(
                "Field '{}' in '{}' must be a BLOB, ARRAY<BLOB> or MAP<X, BLOB> "
                "field in table schema.".format(
                    field, CoreOptions.BLOB_FIELD.key()
                )
            )

    descriptor_fields = core_options.blob_descriptor_fields()
    view_fields = core_options.blob_view_fields()
    video_fields = core_options.video_frame_fields()
    non_scalar_video_fields = video_fields.difference(scalar_blob_field_names)
    if non_scalar_video_fields:
        raise ValueError(
            "Fields in 'video-frame-field' must be scalar BLOB fields in schema. "
            f"Invalid fields: {sorted(non_scalar_video_fields)}"
        )

    all_inline_fields = descriptor_fields.union(view_fields)
    non_blob_inline_fields = all_inline_fields.difference(scalar_blob_field_names)
    if non_blob_inline_fields:
        nested_inline_fields = sorted(
            non_blob_inline_fields.intersection(
                array_blob_field_names.union(map_blob_field_names)
            )
        )
        if nested_inline_fields:
            raise ValueError(
                "ARRAY<BLOB> and MAP<X, BLOB> are only supported by '{}'. "
                "Invalid inline blob fields: {}".format(
                    CoreOptions.BLOB_FIELD.key(), nested_inline_fields
                )
            )
        raise ValueError(
            "Fields in 'blob-descriptor-field' or 'blob-view-field' must be blob fields "
            "in schema. Non-BLOB fields: {}".format(sorted(non_blob_inline_fields))
        )

    overlapping_inline_fields = descriptor_fields.intersection(view_fields)
    if overlapping_inline_fields:
        raise ValueError(
            "Fields in 'blob-descriptor-field' and 'blob-view-field' must not overlap. "
            "Overlapping fields: {}".format(sorted(overlapping_inline_fields))
        )

    overlapping_video_fields = video_fields.intersection(all_inline_fields)
    if overlapping_video_fields:
        raise ValueError(
            "Fields in 'video-frame-field' must not also use descriptor-only or "
            "blob-view storage. Overlapping fields: {}".format(
                sorted(overlapping_video_fields)
            )
        )

    if video_fields and primary_keys:
        raise ValueError(
            f"'{CoreOptions.VIDEO_FRAME_FIELD.key()}' only supports append-only tables."
        )

    _validate_sequence_group_ordering_fields(fields, options, core_options, primary_keys)

    if blob_field_names:
        if blob_field_names.intersection(partition_keys):
            raise ValueError(
                "The BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column can not be "
                "part of partition keys."
            )

        if not primary_keys:
            required_options = {
                CoreOptions.ROW_TRACKING_ENABLED.key(): 'true',
                CoreOptions.DATA_EVOLUTION_ENABLED.key(): 'true'
            }

            missing_options = []
            for key, expected_value in required_options.items():
                if key not in options or options[key] != expected_value:
                    missing_options.append(f"{key}='{expected_value}'")

            if missing_options:
                raise ValueError(
                    f"Schema contains BLOB, ARRAY<BLOB> or MAP<X, BLOB> type but is "
                    f"missing required options: "
                    f"{', '.join(missing_options)}. "
                    f"Please add these options to the schema."
                )
        else:
            _validate_primary_key_blob_fields(
                fields,
                options,
                core_options,
                primary_keys,
                partition_keys,
                blob_field_names,
                all_inline_fields,
            )


def _validate_sequence_group_ordering_fields(
    fields: List[DataField],
    options: dict,
    core_options: CoreOptions,
    primary_keys: List[str],
):
    """Mirror Java SchemaValidation#validateSequenceGroupOrderingFields and the
    primary-key checks in PartialUpdateMergeFunction.Factory."""
    from pypaimon.common.options.core_options import MergeEngine

    if core_options.merge_engine() != MergeEngine.PARTIAL_UPDATE:
        return

    field_map = {field.name: field for field in fields}
    for option_key, option_val in options.items():
        if not (
            option_key.startswith("fields.")
            and option_key.endswith(".sequence-group")
            and len(option_key) > len("fields..sequence-group")
        ):
            continue

        ordering_fields_str = option_key[len("fields."): -len(".sequence-group")]
        for field_name in ordering_fields_str.split(","):
            field_name = field_name.strip()
            field = field_map.get(field_name)
            if field is not None and _contains_blob_type(field.type):
                raise ValueError(
                    f"Field '{field_name}' with type {field.type} cannot be used as a "
                    f"sequence-group ordering field in option '{option_key}'."
                )
            if field_name in primary_keys:
                raise ValueError(
                    f"The sequence-group '{option_key}' contains primary key field "
                    f"'{field_name}', which is not allowed. Primary key columns "
                    f"cannot be put in sequence-group."
                )

        for protected_field in str(option_val or "").split(","):
            protected_field = protected_field.strip()
            if protected_field and protected_field in primary_keys:
                raise ValueError(
                    f"The sequence-group '{option_key}' contains primary key field "
                    f"'{protected_field}', which is not allowed. Primary key columns "
                    f"cannot be put in sequence-group."
                )


def _validate_partial_update_delete_options(options: dict, primary_keys: List[str]):
    """Mirror the delete checks in Java PartialUpdateMergeFunction.Factory, which Java runs on
    every schema change through SchemaValidation#validateMergeFunction."""
    from pypaimon.common.options.core_options import MergeEngine

    core_options = CoreOptions(Options(options))
    if not primary_keys or core_options.merge_engine() != MergeEngine.PARTIAL_UPDATE:
        return

    ignore_delete = core_options.ignore_delete()
    remove_record_on_delete = _option_bool(options.get("partial-update.remove-record-on-delete"))
    remove_record_on_sequence_group = options.get("partial-update.remove-record-on-sequence-group")
    sequence_fields = set()
    for option_key in options:
        if (option_key.startswith("fields.") and option_key.endswith(".sequence-group")
                and len(option_key) > len("fields..sequence-group")):
            sequence_fields.update(option_key[len("fields."): -len(".sequence-group")].split(","))

    conflict = "{} and {} have conflicting behavior so should not be enabled at the same time."
    if remove_record_on_delete and ignore_delete:
        raise ValueError(conflict.format("ignore-delete", "partial-update.remove-record-on-delete"))
    if remove_record_on_sequence_group is not None and ignore_delete:
        raise ValueError(conflict.format("ignore-delete", "partial-update.remove-record-on-sequence-group"))
    if remove_record_on_delete and sequence_fields:
        raise ValueError(conflict.format("sequence-group", "partial-update.remove-record-on-delete"))
    if remove_record_on_sequence_group is not None and not sequence_fields.issuperset(
            _option_text(remove_record_on_sequence_group).split(",")):
        raise ValueError(
            f"field '{_option_text(remove_record_on_sequence_group)}' defined in "
            "'partial-update.remove-record-on-sequence-group' option must be part of sequence groups")


def _validate_primary_key_blob_fields(
    fields: List[DataField],
    options: dict,
    core_options: CoreOptions,
    primary_keys: List[str],
    partition_keys: List[str],
    blob_field_names: set,
    all_inline_fields: set,
):
    """Mirror Java SchemaValidation#validatePrimaryKeyBlobKeyConfiguration and
    validatePrimaryKeyBlobConfiguration."""
    from pypaimon.common.options.core_options import ChangelogProducer, MergeEngine
    from pypaimon.common.options.options_utils import OptionsUtils

    managed_blob_fields = [
        field.name
        for field in fields
        if field.name in blob_field_names and field.name not in all_inline_fields
    ]
    configured_bucket_key = options.get(CoreOptions.BUCKET_KEY.key())
    if configured_bucket_key and configured_bucket_key.strip():
        bucket_keys = [
            key.strip() for key in configured_bucket_key.split(',') if key.strip()
        ]
    else:
        bucket_keys = [pk for pk in primary_keys if pk not in partition_keys]

    if managed_blob_fields:
        pk_blob_fields = [f for f in managed_blob_fields if f in primary_keys]
        if pk_blob_fields:
            raise ValueError(
                f"Managed BLOB fields cannot be primary keys: {pk_blob_fields}."
            )
        bucket_blob_fields = [f for f in managed_blob_fields if f in bucket_keys]
        if bucket_blob_fields:
            raise ValueError(
                f"Managed BLOB fields cannot be bucket keys: {bucket_blob_fields}."
            )
        sequence_fields = core_options.sequence_field()
        sequence_blob_fields = [f for f in managed_blob_fields if f in sequence_fields]
        if sequence_blob_fields:
            raise ValueError(
                f"Managed BLOB fields cannot be sequence fields: {sequence_blob_fields}."
            )

        if core_options.merge_engine() not in (
            MergeEngine.DEDUPLICATE,
            MergeEngine.PARTIAL_UPDATE,
            MergeEngine.FIRST_ROW,
        ):
            raise ValueError(
                "Primary-key managed BLOB tables only support the deduplicate, "
                "partial-update or first-row merge engine."
            )
        if core_options.changelog_producer() != ChangelogProducer.NONE:
            raise ValueError(
                "Primary-key managed BLOB tables only support changelog-producer 'none'."
            )
        if core_options.data_file_external_paths() is not None:
            raise ValueError(
                f"Primary-key managed BLOB tables do not support "
                f"'{CoreOptions.DATA_FILE_EXTERNAL_PATHS.key()}'."
            )
        if str(options.get('pk-clustering-override', 'false')).lower() == 'true':
            raise ValueError(
                "Primary-key managed BLOB tables do not support 'pk-clustering-override'."
            )

        if (
            core_options.merge_engine() == MergeEngine.PARTIAL_UPDATE
            and not core_options.ignore_delete()
        ):
            fields_protected_by_sequence_group = set()
            for key, val in options.items():
                if (
                    key.startswith("fields.")
                    and key.endswith(".sequence-group")
                    and len(key) > len("fields..sequence-group")
                ):
                    for protected_field in str(val or "").split(","):
                        protected_field = protected_field.strip()
                        if protected_field:
                            fields_protected_by_sequence_group.add(protected_field)

            for field in managed_blob_fields:
                if field not in fields_protected_by_sequence_group:
                    continue
                agg_func = options.get(f"fields.{field}.aggregate-function")
                if agg_func is None:
                    agg_func = options.get("fields.default-aggregate-function")

                ignore_retract_raw = options.get(f"fields.{field}.ignore-retract")
                ignore_retract = (
                    OptionsUtils.convert_to_boolean(ignore_retract_raw)
                    if ignore_retract_raw is not None
                    else False
                )
                if (
                    agg_func is not None
                    and agg_func != "last_value"
                    and not ignore_retract
                ):
                    raise ValueError(
                        f"Managed BLOB field '{field}' cannot use aggregate function '{agg_func}' "
                        f"because managed BLOB payloads are not retained in retract messages. "
                        f"Set 'fields.{field}.ignore-retract' to true to ignore retract messages."
                    )

    if blob_field_names.intersection(primary_keys):
        raise ValueError(
            "The BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column can not be "
            "part of primary keys."
        )
    if blob_field_names.intersection(bucket_keys):
        raise ValueError(
            "The BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column can not be "
            "part of bucket keys."
        )


def _duplicates(names: List[str]) -> List[str]:
    return sorted(name for name, count in Counter(names).items() if count > 1)


def _validate_decimal_formats(schema: TableSchema):
    if not any(contains_decimal256(field.type) for field in schema.fields):
        return
    options = CoreOptions.from_dict(schema.options)
    inline = options.blob_descriptor_fields() | options.blob_view_fields()
    if not any(contains_decimal256(field.type) and (not is_blob_file_field(field) or field.name in inline)
               for field in schema.fields):
        return
    levels = schema.options.get(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), '')
    formats = list(levels.values()) if isinstance(levels, dict) else [
        entry.partition(':')[2] for entry in levels.split(',')]
    formats.extend([options.file_format(), options.changelog_file_format()])
    if any(fmt and fmt.strip().lower() == 'orc' for fmt in formats):
        raise ValueError("ORC does not support DECIMAL precision above 38.")


def _validate_columns_and_keys(schema: Schema):
    """Java's Schema checks that column names are unique and that partition
    and primary keys do not repeat and are columns. A key that is not a column
    is persisted otherwise, and the table can then no longer be loaded."""
    names = [field.name for field in schema.fields]
    if _duplicates(names):
        raise ValueError(
            f"Table column {names} must not contain duplicate fields. "
            f"Found: {_duplicates(names)}")
    for constraint, included, keys in (
            ("Partition key", "partition fields", schema.partition_keys),
            ("Primary key", "primary key constraint", schema.primary_keys)):
        if _duplicates(keys):
            raise ValueError(
                f"{constraint} constraint {keys} must not contain duplicate "
                f"columns. Found: {_duplicates(keys)}")
        if not set(keys) <= set(names):
            raise ValueError(
                f"Table column {names} should include all {included} {keys}")


def _validate_sequence_field_option(value: Optional[str]) -> None:
    if value == "":
        raise ValueError(
            f"Option '{CoreOptions.SEQUENCE_FIELD.key()}' must not be empty. "
            "Omit or remove it to use the default record ordering."
        )


def _validate_options(options: dict, previous_options: Optional[dict] = None):
    from pypaimon.common.options.core_options import MergeEngine

    key = CoreOptions.MERGE_ENGINE.key()
    # Older schemas may contain an enum member name. Allow unrelated schema changes on those tables.
    previous_engine = (previous_options or {}).get(key, CoreOptions.MERGE_ENGINE.default_value())
    if key in options and options[key] != previous_engine:
        value = options[key]
        valid_values = [engine.value for engine in MergeEngine]
        if not isinstance(value, str) or value.lower() not in valid_values:
            raise ValueError(f"Invalid value {value!r} for '{key}'. Expected one of {', '.join(valid_values)}.")

    core_options = CoreOptions(Options(options))
    target_file_row_num = core_options.target_file_row_num()
    max_value = CoreOptions.TARGET_FILE_ROW_NUM.default_value()
    if target_file_row_num < 1:
        raise ValueError(
            f"{CoreOptions.TARGET_FILE_ROW_NUM.key()} should be at least 1"
        )
    if target_file_row_num > max_value:
        raise ValueError(
            f"{CoreOptions.TARGET_FILE_ROW_NUM.key()} "
            f"should be at most {max_value}"
        )


def _validate_sequence_group_sort_order(schema: TableSchema):
    from pypaimon.common.options.core_options import MergeEngine, SortOrder

    prefix = CoreOptions.FIELDS_PREFIX + "."
    suffix = ".sequence-group.sort-order"
    options = CoreOptions.from_dict(schema.options)
    for key, value in schema.options.items():
        if not (key.startswith(prefix) and key.endswith(suffix)):
            continue
        if not schema.primary_keys or options.merge_engine() != MergeEngine.PARTIAL_UPDATE:
            raise ValueError(f"Option '{key}' requires a primary-key table with the partial-update merge engine.")
        if not key[len(prefix):-len(suffix)]:
            raise ValueError(f"Missing ordering field in option '{key}'.")
        group = key[:-len(".sort-order")]
        if group not in schema.options:
            raise ValueError(f"Cannot set '{key}' without defining corresponding sequence group '{group}'.")
        if not isinstance(value, str) or value.lower() not in (SortOrder.ASCENDING, SortOrder.DESCENDING):
            raise ValueError(f"Invalid value '{value}' for '{key}': expected ascending or descending.")


def _validate_row_tracking(options: dict, primary_keys: List[str]):
    """Mirror the row tracking checks of Java SchemaValidation#validateRowTracking."""
    core_options = CoreOptions(Options(options or {}))
    row_tracking_enabled = core_options.row_tracking_enabled()
    if row_tracking_enabled:
        if primary_keys:
            raise ValueError("Cannot define primary-key for row tracking table.")
        if core_options.bucket() != -1:
            raise ValueError(
                f"Cannot define {CoreOptions.BUCKET.key()} for row tracking table, "
                f"it only support bucket = -1"
            )
    if core_options.data_evolution_enabled() and not row_tracking_enabled:
        raise ValueError(
            f"Data evolution config must enabled with "
            f"{CoreOptions.ROW_TRACKING_ENABLED.key()}"
        )


def _contains_blob_type(data_type: DataType) -> bool:
    if is_blob_type(data_type):
        return True
    if isinstance(data_type, (ArrayType, MultisetType)):
        return _contains_blob_type(data_type.element)
    if isinstance(data_type, MapType):
        return (
            _contains_blob_type(data_type.key)
            or _contains_blob_type(data_type.value)
        )
    if isinstance(data_type, RowType):
        return any(_contains_blob_type(field.type) for field in data_type.fields)
    return False


def _handle_rename_column(change: RenameColumn, new_fields: List[DataField]):
    new_name = change.new_name

    def update_last(depth, fields, field_name):
        field_index = _find_field_index(fields, field_name)
        if field_index is None:
            raise ColumnNotExistException(field_name)
        if _find_field_index(fields, new_name) is not None:
            raise ColumnAlreadyExistException(new_name)
        field = fields[field_index]
        fields[field_index] = DataField(
            field.id, new_name, field.type, field.description, field.default_value
        )
    _modify_nested_column(new_fields, change.field_names, update_last)


def _apply_move(fields: List[DataField], new_field: Optional[DataField], move):
    from pypaimon.schema.schema_change import MoveType

    if new_field:
        pass
    else:
        field_name = move.field_name
        new_field = None
        for i, field in enumerate(fields):
            if field.name == field_name:
                new_field = fields.pop(i)
                break
        if new_field is None:
            raise ColumnNotExistException(field_name)

    field_map = {field.name: i for i, field in enumerate(fields)}
    if move.type == MoveType.FIRST:
        fields.insert(0, new_field)
    elif move.type == MoveType.AFTER:
        if move.reference_field_name not in field_map:
            raise ColumnNotExistException(move.reference_field_name)
        fields.insert(field_map[move.reference_field_name] + 1, new_field)
    elif move.type == MoveType.BEFORE:
        if move.reference_field_name not in field_map:
            raise ColumnNotExistException(move.reference_field_name)
        fields.insert(field_map[move.reference_field_name], new_field)
    elif move.type == MoveType.LAST:
        fields.append(new_field)
    else:
        raise ValueError(f"Unsupported move type: {move.type}")


def _handle_add_column(
    change: AddColumn,
    new_fields: List[DataField],
    highest_field_id: AtomicInteger,
    partition_keys: List[str],
    add_column_before_partition: bool,
    new_options: dict
):
    if not change.data_type.nullable:
        raise ValueError(
            f"Column {'.'.join(change.field_names)} cannot specify NOT NULL in the table."
        )
    field_id = highest_field_id.increment_and_get()
    # Reassign ids of any nested sub-fields the new column carries (a ROW/ARRAY/
    # MAP type) so they draw globally-unique ids from the running counter.
    data_type = reassign_field_id(change.data_type, highest_field_id)
    field_name = change.field_names[-1]

    comment = change.comment
    converted = apply_add_column_directive(comment, field_name, data_type, new_options)
    if converted is not None:
        if len(change.field_names) > 1:
            raise ValueError(
                f"Comment directive cannot be used on a nested column "
                f"{'.'.join(change.field_names)}."
            )
        data_type = converted.type
        comment = converted.comment

    new_field = DataField(field_id, field_name, data_type, comment)

    def update_last(depth, fields, fname):
        if _find_field_index(fields, fname) is not None:
            raise ColumnAlreadyExistException(fname)
        if change.move:
            _apply_move(fields, new_field, change.move)
        elif (
            add_column_before_partition
            and partition_keys
            and len(change.field_names) == 1
        ):
            insert_index = len(fields)
            for i, field in enumerate(fields):
                if field.name in partition_keys:
                    insert_index = i
                    break
            fields.insert(insert_index, new_field)
        else:
            fields.append(new_field)
    _modify_nested_column(new_fields, change.field_names, update_last)


def _external_atomic_type_key(type_name: str):
    """Canonical SQL aliases and parameters, following Java DataTypeJsonParser.

    Keep aliases and defaults aligned with parseTypeByKeyword() and the type parsers in
    paimon-api/src/main/java/org/apache/paimon/types/DataTypeJsonParser.java.
    """
    name = ' '.join(type_name.upper().split())
    ltz = re.fullmatch(r'TIMESTAMP(?:\s*\(\s*(\d+)\s*\)\s*| )WITH LOCAL TIME ZONE', name)
    if ltz:
        name = 'TIMESTAMP_LTZ' + ('({})'.format(ltz.group(1)) if ltz.group(1) else '')
    without_zone = re.fullmatch(r'(TIME(?:STAMP)?)(?:\s*\(\s*(\d+)\s*\)\s*| )WITHOUT TIME ZONE', name)
    if without_zone:
        name = without_zone.group(1) + ('({})'.format(without_zone.group(2)) if without_zone.group(2) else '')

    parsed = re.fullmatch(r'([A-Z_]+(?: [A-Z_]+)*)(?:\s*\(\s*(\d+(?:\s*,\s*\d+)*)\s*\))?', name)
    if parsed is None:
        return name
    root = {'INTEGER': 'INT', 'NUMERIC': 'DECIMAL', 'DEC': 'DECIMAL',
            'DOUBLE PRECISION': 'DOUBLE'}.get(parsed.group(1), parsed.group(1))
    parameters = tuple(int(value) for value in parsed.group(2).split(',')) if parsed.group(2) else ()
    if not parameters and root in ('STRING', 'BYTES'):
        return ('VARCHAR' if root == 'STRING' else 'VARBINARY'), (2147483647,)
    if not parameters:
        parameters = {'DECIMAL': (10, 0), 'TIME': (0,), 'TIMESTAMP': (6,), 'TIMESTAMP_LTZ': (6,),
                      'CHAR': (1,), 'VARCHAR': (1,), 'BINARY': (1,), 'VARBINARY': (1,)}.get(root, ())
    elif root == 'DECIMAL' and len(parameters) == 1:
        parameters += (0,)
    return root, parameters


def _external_schema_type_key(data_type: DataType):
    """Compare logical types and field metadata without depending on field IDs."""
    if data_type is None:
        return None
    prefix = (type(data_type), data_type.nullable)
    if isinstance(data_type, AtomicType):
        return prefix + (_external_atomic_type_key(data_type.type),)
    if isinstance(data_type, RowType):
        return prefix + (tuple((field.name, _external_schema_type_key(field.type),
                                field.description, field.default_value) for field in data_type.fields),)
    if isinstance(data_type, (ArrayType, MultisetType)):
        return prefix + (_external_schema_type_key(data_type.element),)
    if isinstance(data_type, VectorType):
        return prefix + (_external_schema_type_key(data_type.element), data_type.length)
    if isinstance(data_type, MapType):
        return prefix + (_external_schema_type_key(data_type.key), _external_schema_type_key(data_type.value))
    return prefix + (data_type,)


class SchemaManager:

    def __init__(self, file_io: FileIO, table_path: str, branch: str = DEFAULT_MAIN_BRANCH):
        from pypaimon.branch.branch_manager import BranchManager
        self.schema_prefix = "schema-"
        self.file_io = file_io
        self.table_path = table_path
        self.branch = BranchManager.normalize_branch(branch)
        self.schema_path = f"{self.branch_path}/schema"
        self.schema_cache = {}

    @property
    def branch_path(self) -> str:
        """Get the branch path for this schema manager."""
        from pypaimon.branch.branch_manager import BranchManager
        return BranchManager.branch_path(self.table_path, self.branch)

    def copy_with_branch(self, branch_name: str) -> 'SchemaManager':
        """Create a copy of SchemaManager for a different branch."""
        return SchemaManager(self.file_io, self.table_path, branch_name)

    def _direct_oss_listing(self) -> bool:
        # Do not load optional OSS backends when opening a local table.
        if not self.schema_path.startswith("oss://"):
            return False
        from pypaimon.filesystem.oss_file_io import OssFileIO
        return isinstance(self.file_io, OssFileIO) and not self.file_io._legacy_oss_mode()

    def latest(self) -> Optional['TableSchema']:
        try:
            versions = self._list_versioned_files()
            if not versions:
                return None

            max_version = max(versions)
            if self._direct_oss_listing() and max_version not in self.schema_cache:
                # The listing already confirms the file exists. It may still
                # disappear between listing and opening it.
                try:
                    content = self.file_io.read_file_utf8(self._to_schema_path(max_version))
                except FileNotFoundError:
                    return None
                self.schema_cache[max_version] = TableSchema.from_json(content)
            return self.get_schema(max_version)
        except Exception as e:
            raise RuntimeError(f"Failed to load schema from path: {self.schema_path}") from e

    def list_all(self) -> List['TableSchema']:
        """Return every committed schema in ascending ID order.

        Missing IDs (deleted on disk after expiry, for instance) are
        skipped.
        """
        ids = sorted(self._list_versioned_files())
        schemas: List['TableSchema'] = []
        for schema_id in ids:
            schema = self.get_schema(schema_id)
            if schema is not None:
                schemas.append(schema)
        return schemas

    @staticmethod
    def check_schema_for_external_table(existing: Schema, schema: Schema) -> None:
        if schema.fields and (
                _external_schema_type_key(RowType(True, schema.fields))
                != _external_schema_type_key(RowType(True, existing.fields))):
            raise ValueError("External table fields do not match the existing schema.")
        for key in ('partition_keys', 'primary_keys'):
            provided = getattr(schema, key)
            if provided and provided != getattr(existing, key):
                raise ValueError(
                    "External table {} do not match the existing schema.".format(key.replace('_', ' ')))
        for key, value in schema.options.items():
            if key not in ('owner', CoreOptions.PATH.key()) and (
                    key not in existing.options or existing.options[key] != value):
                raise ValueError("External table option '{}' does not match the existing schema.".format(key))

    def create_table(self, schema: Schema) -> TableSchema:
        while True:
            latest = self.latest()
            if latest is not None:
                raise RuntimeError("Schema in filesystem exists, creation is not allowed.")

            fields = list(schema.fields)
            options = dict(schema.options)
            apply_directives(fields, options)
            schema = Schema(
                fields=fields,
                partition_keys=schema.partition_keys,
                primary_keys=schema.primary_keys,
                options=options,
                comment=schema.comment,
            )

            _validate_columns_and_keys(schema)
            _validate_sequence_field_option(schema.options.get(CoreOptions.SEQUENCE_FIELD.key()))
            table_schema = TableSchema.from_schema(schema_id=0, schema=schema)
            success = self.commit(table_schema)
            if success:
                return table_schema

    def commit(self, new_schema: TableSchema, previous_options: Optional[dict] = None) -> bool:
        _validate_options(new_schema.options, previous_options)
        if (new_schema.primary_keys
                and any(field.name == SpecialFields.SPARSE_UPDATE.name for field in new_schema.fields)
                and CoreOptions.from_dict(new_schema.options).merge_engine() == MergeEngine.SPARSE_UPDATE):
            raise ValueError("Column '_SPARSE_UPDATE' is reserved for sparse-update metadata.")
        _validate_decimal_formats(new_schema)
        _validate_sequence_group_sort_order(new_schema)
        _validate_blob_fields(
            new_schema.fields,
            new_schema.options,
            new_schema.primary_keys,
            new_schema.partition_keys,
        )
        _validate_row_tracking(new_schema.options, new_schema.primary_keys)
        _validate_partial_update_delete_options(new_schema.options, new_schema.primary_keys)
        schema_path = self._to_schema_path(new_schema.id)
        try:
            result = self.file_io.try_to_write_atomic(schema_path, JSON.to_json(new_schema, indent=2))
            if result:
                self.schema_cache[new_schema.id] = new_schema
            return result
        except Exception as e:
            raise RuntimeError(f"Failed to commit schema: {e}") from e

    def _to_schema_path(self, schema_id: int) -> str:
        return f"{self.schema_path.rstrip('/')}/{self.schema_prefix}{schema_id}"

    def get_schema(self, schema_id: int) -> Optional[TableSchema]:
        if schema_id not in self.schema_cache:
            schema_path = self._to_schema_path(schema_id)
            if not self.file_io.exists(schema_path):
                return None
            schema = TableSchema.from_path(self.file_io, schema_path)
            self.schema_cache[schema_id] = schema
        return self.schema_cache[schema_id]

    def _list_versioned_files(self) -> List[int]:
        # OSS FileSelector allows missing directories except in legacy mode.
        if not self._direct_oss_listing() and not self.file_io.exists(self.schema_path):
            return []

        statuses = self.file_io.list_status(self.schema_path)
        if statuses is None:
            return []

        versions = []
        for status in statuses:
            name = status.path.split('/')[-1]
            if name.startswith(self.schema_prefix):
                try:
                    version = int(name[len(self.schema_prefix):])
                    versions.append(version)
                except ValueError:
                    continue
        return versions

    def commit_changes(self, changes: List[SchemaChange]) -> TableSchema:
        while True:
            old_table_schema = self.latest()
            if old_table_schema is None:
                raise RuntimeError(
                    f"Table schema does not exist at path: {self.table_path}. "
                    "This may happen if the table was deleted concurrently."
                )

            new_table_schema = self._generate_table_schema(old_table_schema, changes)
            try:
                # Unrelated changes may retain an empty value from an older schema.
                sequence_field_key = CoreOptions.SEQUENCE_FIELD.key()
                for change in changes:
                    if isinstance(change, SetOption) and change.key == sequence_field_key:
                        _validate_sequence_field_option(change.value)
                success = self.commit(new_table_schema, old_table_schema.options)
                if success:
                    return new_table_schema
            except Exception as e:
                raise RuntimeError(f"Failed to commit schema changes: {e}") from e

    def _allow_partition_layout_restore(self, old_options, changes, has_snapshots) -> bool:
        """True when a layout change only restores the name every live file already uses."""
        if not _partition_layout_would_change(old_options, changes) or not has_snapshots():
            return False
        proposed = dict(old_options)
        for change in changes:
            if isinstance(change, SetOption) and change.key in _PARTITION_LAYOUT_KEYS:
                old_value = old_options.get(change.key)
                if (_option_text(old_value) == _option_text(change.value)
                        or _same_effective_partition_option(
                            change.key, old_value, change.value)):
                    continue
                proposed[change.key] = change.value
            elif isinstance(change, RemoveOption) and change.key in _PARTITION_LAYOUT_KEYS:
                if change.key not in old_options:
                    continue
                old_value = old_options.get(change.key)
                if _same_effective_partition_option(change.key, old_value, None):
                    continue
                proposed.pop(change.key, None)
        return self._live_files_use_partition_layout(proposed)

    def _live_files_use_partition_layout(self, proposed_options) -> bool:
        """True when every retained data file is readable under ``proposed_options``.

        Compares rendered partition directories, not only stored option values, and
        walks every snapshot so tagged history stays readable after a repair.
        """
        from pypaimon.common.identifier import Identifier
        from pypaimon.manifest.manifest_file_manager import ManifestFileManager
        from pypaimon.manifest.manifest_list_manager import ManifestListManager
        from pypaimon.manifest.schema.file_entry import FileEntry
        from pypaimon.snapshot.snapshot_manager import SnapshotManager
        from pypaimon.table.file_store_table import FileStoreTable

        from pypaimon.tag.tag_manager import TagManager

        snapshot_manager = SnapshotManager(
            self.file_io, self.table_path, self.branch)
        tag_manager = TagManager(self.file_io, self.table_path, self.branch)
        snapshots_by_id = {}
        for snapshot in snapshot_manager.list_snapshots():
            snapshots_by_id[snapshot.id] = snapshot
        for tag_name in tag_manager.list_tags():
            tag = tag_manager.get(tag_name)
            if tag is not None:
                snapshots_by_id.setdefault(tag.id, tag)
        if not snapshots_by_id:
            return False
        current = self.latest()
        if current is None:
            return False
        proposed_schema = _table_schema_from_options(current, proposed_options)
        table = FileStoreTable(
            self.file_io,
            Identifier("unknown", "table", branch=self.branch),
            self.table_path,
            current)
        schemas = {}
        saw_file = False
        for snapshot in snapshots_by_id.values():
            manifests = ManifestListManager(table).read_all(snapshot)
            entries = FileEntry.merge_entries(
                ManifestFileManager(table).read_entries_parallel(
                    manifests, drop_stats=True))
            for entry in entries:
                if entry.kind != 0:
                    continue
                saw_file = True
                schema_id = entry.file.schema_id
                file_schema = schemas.get(schema_id)
                if file_schema is None:
                    file_schema = self.get_schema(schema_id)
                    if file_schema is None:
                        return False
                    schemas[schema_id] = file_schema
                if not _entry_matches_proposed_partition_layout(
                        table, entry, file_schema, proposed_schema):
                    return False
        return saw_file

    def _generate_table_schema(
        self, old_table_schema: TableSchema, changes: List[SchemaChange]
    ) -> TableSchema:
        old_options = dict(old_table_schema.options)
        new_options = dict(old_table_schema.options)
        new_fields = []
        for field in old_table_schema.fields:
            from pypaimon.schema.data_types import DataTypeParser
            field_type_dict = field.type.to_dict()
            copied_type = DataTypeParser.parse_data_type(field_type_dict)
            new_fields.append(DataField(
                field.id,
                field.name,
                copied_type,
                field.description,
                field.default_value
            ))
        highest_field_id = AtomicInteger(old_table_schema.highest_field_id)
        new_comment = old_table_schema.comment
        sequence_option_fields = old_table_schema.fields

        # Get add_column_before_partition option
        add_column_before_partition = CoreOptions(Options(old_table_schema.options)).add_column_before_partition()
        partition_keys = old_table_schema.partition_keys
        # Converting a nullable column to NOT NULL is unsafe for existing
        # data and is disabled by default; the table option below opts in.
        disable_null_to_not_null = str(old_table_schema.options.get(
            'alter-column-null-to-not-null.disabled', 'true')).lower() != 'false'

        # Structural options cannot be changed once the table has snapshots
        # (mirrors the Java SchemaManager checkAlterTableOption /
        # checkResetTableOption guards). The snapshot check is lazy so that
        # alters without option changes never pay for it.
        has_snapshots: Optional[bool] = None

        def _has_snapshots() -> bool:
            nonlocal has_snapshots
            if has_snapshots is None:
                from pypaimon.snapshot.snapshot_manager import SnapshotManager
                has_snapshots = SnapshotManager(
                    self.file_io, self.table_path, self.branch
                ).get_latest_snapshot() is not None
            return has_snapshots

        allow_layout = self._allow_partition_layout_restore(
            old_options, changes, _has_snapshots)
        _guard_partition_layout_without_cross_process_lock(
            self.file_io, self.table_path, old_options, changes)
        for change in changes:
            if isinstance(change, SetOption):
                # compare against the accumulated options so repeated changes to
                # the same key in one batch apply in order
                old_value = new_options.get(change.key)
                unchanged = (_option_text(old_value) == _option_text(change.value)
                             or _is_unchanged_normalized_key(
                                 change.key, old_value, change.value, old_table_schema))
                if unchanged:
                    continue
                # the type decides the table implementation, and table kinds like
                # format tables never create Paimon snapshots but can still hold
                # data -- reject independently of the snapshot check
                if change.key == "type":
                    raise NotImplementedError(f"Change '{change.key}' is not supported yet.")
                if _has_snapshots() and not (
                        allow_layout and change.key in _PARTITION_LAYOUT_KEYS):
                    # Like Java, checks compare with the table's options before the batch.
                    _check_alter_table_option(
                        old_options, change.key, old_options.get(change.key), change.value)
                new_options[change.key] = change.value
                if change.key == CoreOptions.SEQUENCE_FIELD.key():
                    # Bind the new value to the columns at this point in the batch.
                    sequence_option_fields = list(new_fields)
            elif isinstance(change, RemoveOption):
                if change.key == "type":
                    raise NotImplementedError(f"Change '{change.key}' is not supported yet.")
                # Dropping a stored value that already equals the declared default does
                # not rename directories. An unset key is still rejected once data exists.
                reset_keeps_layout = (
                    change.key in _PARTITION_LAYOUT_KEYS
                    and change.key in old_options
                    and _same_effective_partition_option(
                        change.key, old_options.get(change.key), None))
                if _has_snapshots() and not reset_keeps_layout and not (
                        allow_layout and change.key in _PARTITION_LAYOUT_KEYS):
                    _check_reset_table_option(old_options, change.key)
                new_options.pop(change.key, None)
            elif isinstance(change, UpdateComment):
                new_comment = change.comment
            elif isinstance(change, AddColumn):
                _handle_add_column(
                    change, new_fields, highest_field_id,
                    partition_keys, add_column_before_partition,
                    new_options
                )
            elif isinstance(change, RenameColumn):
                _assert_not_updating_partition_keys(
                    old_table_schema, change.field_names, "rename"
                )
                _assert_not_renaming_blob_column(new_fields, change.field_names)
                _handle_rename_column(change, new_fields)
            elif isinstance(change, DropColumn):
                _drop_column_validation(old_table_schema, change)
                _handle_drop_column(change, new_fields, new_options)
            elif isinstance(change, UpdateColumnType):
                _assert_not_updating_partition_keys(
                    old_table_schema, change.field_names, "update"
                )
                _assert_not_updating_primary_keys(
                    old_table_schema, change.field_names, "update"
                )
                _handle_update_column_type(
                    change, new_fields, disable_null_to_not_null)
            elif isinstance(change, UpdateColumnNullability):
                if change.new_nullability:
                    _assert_not_updating_primary_keys(
                        old_table_schema, change.field_names, "change nullability of"
                    )
                _handle_update_column_nullability(
                    change, new_fields, disable_null_to_not_null)
            elif isinstance(change, UpdateColumnComment):
                _handle_update_column_comment(change, new_fields)
            elif isinstance(change, UpdateColumnDefaultValue):
                _handle_update_column_default_value(change, new_fields)
            elif isinstance(change, UpdateColumnPosition):
                _apply_move(new_fields, None, change.move)
            else:
                raise NotImplementedError(f"Unsupported change: {type(change)}")

        rename_mappings = _get_rename_mappings(changes)
        new_primary_keys = SchemaManager._apply_not_nested_column_rename(
            old_table_schema.primary_keys, rename_mappings
        )
        new_options = SchemaManager._apply_rename_columns_to_options(
            new_options, rename_mappings, sequence_option_fields, new_fields
        )

        new_schema = Schema(
            fields=new_fields,
            partition_keys=old_table_schema.partition_keys,
            primary_keys=new_primary_keys,
            options=new_options,
            comment=new_comment
        )
        # Java's Schema runs the same checks when an alter builds it, which
        # rejects, for example, renaming a primary key twice in one alter.
        _validate_columns_and_keys(new_schema)

        return TableSchema(
            version=old_table_schema.version,
            id=old_table_schema.id + 1,
            fields=new_schema.fields,
            highest_field_id=highest_field_id.get(),
            partition_keys=new_schema.partition_keys,
            primary_keys=new_schema.primary_keys,
            options=new_schema.options,
            comment=new_schema.comment
        )

    @staticmethod
    def _apply_not_nested_column_rename(
        columns: List[str], rename_mappings: dict
    ) -> List[str]:
        return [rename_mappings.get(col, col) for col in columns]

    @staticmethod
    def _apply_rename_columns_to_options(
        options: dict, rename_mappings: dict,
        sequence_option_fields: List[DataField], new_fields: List[DataField]
    ) -> dict:
        if not rename_mappings:
            return options
        new_options = dict(options)
        from pypaimon.common.options.core_options import CoreOptions

        bucket_key = CoreOptions.BUCKET_KEY.key()
        if bucket_key in new_options:
            bucket_columns = new_options[bucket_key].split(",")
            new_bucket_columns = SchemaManager._apply_not_nested_column_rename(
                bucket_columns, rename_mappings
            )
            new_options[bucket_key] = ",".join(new_bucket_columns)

        sequence_field = CoreOptions.SEQUENCE_FIELD.key()
        if sequence_field in new_options:
            sequence_fields = new_options[sequence_field].split(",")
            parsed_names = CoreOptions.from_dict(new_options).sequence_field()
            original_names = {field.name for field in sequence_option_fields}
            final_names = {field.id: field.name for field in new_fields}
            sequence_names = {
                field.name: final_names[field.id] for field in sequence_option_fields
                if field.id in final_names
            }
            # SQLContext can bind a single trailing empty entry to a real column.
            if (len(sequence_fields) == len(parsed_names) + 1
                    and "" not in parsed_names and sequence_names.get("")):
                parsed_names.append("")

            for i, old_name in enumerate(parsed_names):
                entry = sequence_fields[i]
                # Preserve Java bindings to column names with whitespace Python strips.
                java_name = entry.strip(_JAVA_TRIM_CHARACTERS)
                java_final_name = sequence_names.get(java_name)
                if java_final_name is not None and java_name != java_name.strip():
                    if java_final_name == java_name:
                        continue
                    if (not java_final_name or "," in java_final_name
                            or java_final_name != java_final_name.strip(_JAVA_TRIM_CHARACTERS)):
                        raise ValueError(
                            f"Cannot preserve Java sequence.field binding for {java_name!r} "
                            f"after rename to {java_final_name!r}"
                        )
                    # The final name of the original Python field follows its ID.
                    if (old_name in original_names
                            and java_final_name.strip() != sequence_names.get(old_name)):
                        raise ValueError(
                            f"Ambiguous sequence.field rename from {java_name!r} to {java_final_name!r} "
                            f"would change the existing Python binding for {old_name!r}"
                        )
                    sequence_fields[i] = java_final_name
                    continue

                new_name = sequence_names.get(old_name)
                if new_name is None or (old_name != entry and (
                    _PYTHON_ONLY_SEQUENCE_PADDING.search(entry)
                    or _PYTHON_ONLY_SEQUENCE_PADDING.search(new_name)
                )):
                    sequence_fields[i] = rename_mappings.get(entry, entry)
                elif new_name != old_name and (
                    old_name == entry or ("," not in new_name and new_name == new_name.strip())
                ):
                    # A space keeps an empty field name even at the end of the list.
                    sequence_fields[i] = new_name or " "
            new_options[sequence_field] = ",".join(sequence_fields)

        return new_options
