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

import io
import math
import uuid
from collections import defaultdict
from typing import Dict, List, Optional

import pyarrow
import pyarrow.fs as pafs

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.format_table_scan import _is_data_file_name
from pypaimon.execution.python.write.partition_spec import (
    _UNREPRESENTABLE_PARTITION_VALUE, _partition_spec_value, _partition_value_to_string, _typed_partition_value)
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.table.format.format_data_split import FormatDataSplit
from pypaimon.table.format.format_commit_message import (
    FormatTableCommitMessage,
)
from pypaimon.table.format.format_table import (
    Format,
    FormatTable,
)
from pypaimon.execution.python.write.writer.parquet_writer_options import create_parquet_writer_options
from pypaimon.utils.file_store_path_factory import _escape_partition_component, _is_null_or_whitespace_only


def _partition_component(value: Optional[str], default_part_value: str) -> Optional[str]:
    """The unescaped name of a partition directory."""
    return default_part_value if _is_null_or_whitespace_only(value) else value


def _partition_path(
    partition_spec: dict, partition_keys: List[str], only_value: bool, default_part_value: str
) -> str:
    parts = []
    for k in partition_keys:
        v = _partition_component(partition_spec.get(k), default_part_value)
        if not v or (only_value and v in ('.', '..')):
            raise ValueError(f"Partition value '{v}' cannot be used as a partition path component.")
        if only_value and v != default_part_value and v.startswith(('_', '.')):
            raise ValueError(
                f"Partition value '{v}' cannot be written in a value-only partition "
                "layout: scans treat a directory whose name starts with '_' or "
                "'.' as hidden and would silently drop this partition and all "
                "of its data. Use a partition value that does not start with "
                "'_' or '.', or switch to the key-value partition layout."
            )
        value = _escape_partition_component(v)
        parts.append(value if only_value else f"{_escape_partition_component(k)}={value}")
    return "/".join(parts)


_UNKNOWN_PARTITION = object()


def _same_partition_value(value, other) -> bool:
    """Whether two values name the same partition: NaNs name one, and 0.0 and -0.0, which are equal, two."""
    if isinstance(value, float) and isinstance(other, float):
        if math.isnan(value) or math.isnan(other):
            return math.isnan(value) and math.isnan(other)
        return value == other and math.copysign(1.0, value) == math.copysign(1.0, other)
    return type(value) is type(other) and value == other


def _distinct_values(column: pyarrow.Array) -> tuple:
    """The rows' codes and the values they stand for. Floats are told apart by bits, as 0.0 and -0.0 are equal."""
    keyed = column
    if pyarrow.types.is_float32(column.type) or pyarrow.types.is_float64(column.type):
        keyed = column.view(pyarrow.int32() if pyarrow.types.is_float32(column.type) else pyarrow.int64())
    encoded = keyed.dictionary_encode()
    values = encoded.dictionary
    if keyed is not column:
        values = values.view(column.type)
    null_code = len(values)
    codes = [null_code if code is None else code for code in encoded.indices.to_pylist()]
    return codes, values.to_pylist() + [None]


def _data_files_in_path(file_io, path: str) -> List[str]:
    """The data files of the directory and its subdirectories, which an overwrite of the directory replaces."""
    try:
        infos = file_io.list_status(path)
    except Exception:
        return []
    files = []
    for info in infos:
        name = info.path.split("/")[-1] if "/" in info.path else info.path
        if info.type == pafs.FileType.Directory:
            files.extend(_data_files_in_path(file_io, info.path))
        elif info.type == pafs.FileType.File and _is_data_file_name(name):
            files.append(info.path)
    return files


def _validate_partition_columns(
    partition_keys: List[str],
    data: pyarrow.RecordBatch,
) -> None:
    """Raise if partition key missing from data (wrong column indexing)."""
    names = set(data.schema.names) if data.schema else set()
    missing = [k for k in partition_keys if k not in names]
    if missing:
        raise ValueError(
            f"Partition column(s) missing from input data: {missing}. "
            f"Data columns: {list(names)}. "
            "Ensure partition keys exist in the Arrow schema."
        )


def _write_arrow(writer, data: pyarrow.Table, execution: 'PythonFormatTableWrite') -> None:
    """Fan out through the public batch hook, including caller overrides."""
    execution._check_overwrite_partitions(data)
    for batch in data.to_batches():
        writer.write_arrow_batch(batch)


def _write_pandas(writer, df) -> None:
    pa_schema = PyarrowFieldParser.from_paimon_schema(writer.table.fields)
    batch = pyarrow.RecordBatch.from_pandas(df, schema=pa_schema)
    writer.write_arrow_batch(batch)


class PythonFormatTableWrite:
    """Batch write for format table: Arrow/Pandas to partition dirs."""

    def __init__(
        self,
        table: FormatTable,
        overwrite: bool = False,
        static_partitions: Optional[Dict[str, str]] = None,
    ):
        self.table = table
        self._overwrite = overwrite
        self._static_partitions = (
            static_partitions if static_partitions is not None else {}
        )
        self._written_paths: List[str] = []
        self._overwritten_dirs: set = set()
        self._layout_checked = False
        self._checked_dirs: set = set()
        opt = table.options().get(
            "format-table.partition-path-only-value", "false"
        )
        self._partition_only_value = opt.lower() == "true"
        self._file_format = table.format()
        options = CoreOptions.from_dict(table.options())
        self._default_part_value = options.options.get(CoreOptions.PARTITION_DEFAULT_NAME)
        self._legacy_partition_name = options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME)
        self._partition_types = {f.name: f.type for f in table.fields if f.name in table.partition_keys}
        for data_type in self._partition_types.values():
            _partition_value_to_string(None, data_type, self._legacy_partition_name)
        # A static partition names directories, so it is compared by the directory names: 'true' names the
        # directory of True, NaN names the directory of NaN, and 0.0 and -0.0 name different directories.
        self._static_partition_components = {
            key: self._static_partition_component(key, value) for key, value in self._static_partitions.items()
        }
        # Files leave the partition columns out, as Java's do. A table whose columns are all partition columns
        # would then write files without columns, which lose their rows: CSV and JSON files keep its partition
        # columns instead, and the other formats refuse it.
        only_partitions = bool(table.fields) and all(f.name in table.partition_keys for f in table.fields)
        if only_partitions and self._file_format not in (Format.CSV, Format.JSON):
            raise ValueError(
                f"Format table writes of {self._file_format.value} require at least one non-partition column")
        self._files_keep_partition_columns = only_partitions
        self._parquet_writer_options = (
            create_parquet_writer_options(options)
            if self._file_format == Format.PARQUET else {}
        )
        self._target_file_row_num = options.target_file_row_num()
        max_target_file_row_num = (
            CoreOptions.TARGET_FILE_ROW_NUM.default_value()
        )
        if self._target_file_row_num < 1:
            raise ValueError(
                f"{CoreOptions.TARGET_FILE_ROW_NUM.key()} "
                "should be at least 1"
            )
        if self._target_file_row_num > max_target_file_row_num:
            raise ValueError(
                f"{CoreOptions.TARGET_FILE_ROW_NUM.key()} "
                f"should be at most {max_target_file_row_num}"
            )
        self._data_file_prefix = "data-"
        self._suffix = {
            "parquet": ".parquet",
            "csv": ".csv",
            "json": ".json",
            "orc": ".orc",
            "text": ".txt",
        }.get(self._file_format.value, ".parquet")

    def _static_partition_component(self, key, value):
        data_type = self._partition_types.get(key)
        if data_type is not None and value is not None and not (
                isinstance(value, str) and value == self._default_part_value):
            # A static value is a value, as a partition filter's is: an LTZ text is a local time, also where
            # legacy names write the UTC fields to the directory. It takes the form the partition column gives its
            # rows, such as a DECIMAL's scale: Decimal('1.0') names the directory 1.00 of a DECIMAL(4, 2) row.
            parsed = _typed_partition_value(value, data_type)
            # A value that does not convert, such as a DECIMAL overflow or 1.5 for an INT, names no partition, nor does
            # a missing value of pandas or NumPy, such as NaT. It must not select another partition, such as that of
            # 1 or the null partition, whose files the overwrite would delete.
            if parsed is None or parsed is _UNREPRESENTABLE_PARTITION_VALUE:
                raise ValueError(f"Static partition value {value!r} cannot be represented as {data_type}")
            value = _partition_value_to_string(parsed, data_type, self._legacy_partition_name)
            # A value whose directory name reads back as another value, such as non-UTF-8 BINARY, would
            # select that value's directory, and the overwrite would delete its files.
            self._check_partition_value_round_trips(key, parsed, value, {})
        return _partition_component(value, self._default_part_value)

    def write_arrow(self, data: pyarrow.Table) -> None:
        return _write_arrow(self, data, self)

    def _check_overwrite_partitions(self, data: pyarrow.Table) -> None:
        # An overwrite deletes a partition's files when it first writes to it. Check every partition of the
        # input first, so that a partition rejected in a later batch fails the write before it deletes any file.
        if self._overwrite and self.table.partition_keys:
            for batch in data.to_batches():
                self._partition_groups(batch)

    def write_arrow_batch(self, data: pyarrow.RecordBatch) -> None:
        data = self._with_table_columns(data)
        partition_keys = self.table.partition_keys
        if not partition_keys:
            part_spec = {}
            self._write_single_batch(data, part_spec)
            return
        for part_spec, indices in self._partition_groups(data):
            sub = data.take(pyarrow.array(indices))
            self._write_single_batch(sub, part_spec)

    def _with_table_columns(self, data: pyarrow.RecordBatch) -> pyarrow.RecordBatch:
        """The batch with the table's columns in the table's order, before any file is written.

        A batch may leave out a nullable column, which its files hold as null, but not a NOT NULL column. Files leave
        the partition columns out, so a batch of only partition columns would otherwise write files without columns,
        which lose their rows, and an overwrite would replace the old rows with none. The columns take the table's
        order, which a reader by position, such as Java's CSV reader, takes; other columns follow, as before.
        """
        names = data.schema.names
        if len(set(names)) != len(names):
            raise ValueError(f"The input data has duplicate columns: {names}")
        for field in self.table.fields:
            if field.name not in names and field.name not in self.table.partition_keys and not field.type.nullable:
                raise ValueError(f"The input data has no value for NOT NULL column '{field.name}'")
        table_names = [field.name for field in self.table.fields]
        if names[:len(table_names)] == table_names:
            return data
        arrays, fields = [], []
        for field in self.table.fields:
            if field.name in names:
                index = data.schema.get_field_index(field.name)
                arrays.append(data.column(index))
                fields.append(data.schema.field(index))
            elif field.name not in self.table.partition_keys:
                declared = PyarrowFieldParser.from_paimon_field(field)
                arrays.append(pyarrow.nulls(data.num_rows, type=declared.type))
                fields.append(declared)
        for index, name in enumerate(names):
            if name not in table_names:
                arrays.append(data.column(index))
                fields.append(data.schema.field(index))
        return pyarrow.RecordBatch.from_arrays(arrays, schema=pyarrow.schema(fields, data.schema.metadata))

    def _partition_groups(self, data: pyarrow.RecordBatch) -> List[tuple]:
        """Groups the rows by partition, checking every partition before any of them is written."""
        partition_keys = self.table.partition_keys
        _validate_partition_columns(partition_keys, data)
        parsed = {}
        # Each distinct value is formatted and checked once. Null and blank values share a directory, but an
        # overwrite clears the earlier directory of each, so values are told apart by repr.
        columns, distinct = [], []
        for key in partition_keys:
            codes, values = _distinct_values(self._partition_column(data, key))
            for value in values:
                if value is not None:
                    text = _partition_value_to_string(value, self._partition_types[key], self._legacy_partition_name)
                    self._check_partition_value_round_trips(key, value, text, parsed)
            columns.append(codes)
            distinct.append([(value, (type(value), repr(value))) for value in values])
        by_codes = defaultdict(list)
        for i, codes in enumerate(zip(*columns)):
            by_codes[codes].append(i)
        groups = {}
        for codes, indices in by_codes.items():
            entries = [values[code] for values, code in zip(distinct, codes)]
            identity = tuple(identity for _, identity in entries)
            if identity in groups:
                groups[identity][1].extend(indices)
            else:
                part_spec = dict(zip(partition_keys, [value for value, _ in entries]))
                components, dir_path = self._partition_dir(part_spec)
                if self._clears(components):
                    # Before any partition of the input is written.
                    self._check_overwrite_partition(part_spec, dir_path)
                groups[identity] = (part_spec, indices)
        return [(part_spec, sorted(indices)) for part_spec, indices in groups.values()]

    def _partition_column(self, data: pyarrow.RecordBatch, key: str) -> pyarrow.Array:
        """A partition column in its declared type, such as timestamp[us] rows of a TIMESTAMP(9) partition."""
        column = data.column(data.schema.get_field_index(key))
        declared = PyarrowFieldParser.from_paimon_type(self._partition_types[key])
        if column.type == declared:
            return column
        if pyarrow.types.is_timestamp(column.type) and pyarrow.types.is_timestamp(declared) \
                and (column.type.tz is None) != (declared.tz is None):
            # A local time is no instant: leave the value as it is, so that the check below refuses it.
            return column
        try:
            return column.cast(declared)
        except (pyarrow.ArrowInvalid, pyarrow.ArrowNotImplementedError) as e:
            raise ValueError(f"Partition column '{key}' of type {column.type} cannot be written as {declared}") from e

    def _check_partition_value_round_trips(self, key, value, text, parsed: dict) -> None:
        # Reads, partition filters and overwrites take a partition value from its directory name. A value that
        # the name does not keep, such as non-UTF-8 BINARY or a local time in a DST overlap, would read back as
        # another value and share its directory, even where files keep the partition columns. Null and blank
        # values name the default partition, as in Java.
        if _is_null_or_whitespace_only(text):
            return
        if text == self._default_part_value:
            raise ValueError(
                f"Partition value {value!r} of '{key}' cannot be written: it equals the default partition "
                f"name, which names the partition of null values, so it would read back as null. Use another "
                f"value or set {CoreOptions.PARTITION_DEFAULT_NAME.key()} to a name that no value uses.")
        if (key, text) not in parsed:
            try:
                parsed[key, text] = _partition_spec_value(
                    text, self._partition_types[key], legacy_ltz=self._legacy_partition_name)
            except ValueError:
                parsed[key, text] = _UNREPRESENTABLE_PARTITION_VALUE
        result = parsed[key, text]
        if not _same_partition_value(value, result):
            raise ValueError(
                f"Partition value {value!r} of '{key}' cannot be written: its partition directory name "
                f"'{text}' would read back as "
                f"{'another value' if result is _UNREPRESENTABLE_PARTITION_VALUE else repr(result)}.")

    def write_pandas(self, df) -> None:
        return _write_pandas(self, df)

    def _write_single_batch(
        self,
        data: pyarrow.RecordBatch,
        partition_spec: dict,
    ) -> None:
        if data.num_rows == 0:
            return
        components, dir_path = self._partition_dir(partition_spec)
        if self._files_keep_partition_columns:
            data = self._null_default_partition_columns(data, components)
        replaced = None
        if self._clears(components):
            # The files that the overwrite replaces are found, and checked, before anything is written or deleted,
            # and deleted after the new files are written: a failure leaves the old files.
            replaced = self._replaced_files(partition_spec, dir_path)
        file_io = self.table.file_io
        file_io.check_or_mkdirs(dir_path)
        written = []
        try:
            for offset in range(0, data.num_rows, self._target_file_row_num):
                written.append(self._write_file(data.slice(offset, self._target_file_row_num), dir_path))
        except BaseException:
            for path in written:
                self._written_paths.remove(path)
                try:
                    file_io.delete(path, False)
                except Exception:
                    pass
            raise
        if replaced is not None:
            for path in replaced:
                try:
                    file_io.delete(path, False)
                except Exception:
                    pass
            # A directory is recorded once cleared, so that a write retried after a failure clears it again, and a
            # later batch of its partition, or of another value that names it, such as null and blank, keeps the
            # files written before.
            self._overwritten_dirs.add(dir_path)

    def _null_default_partition_columns(self, data: pyarrow.RecordBatch, components: dict) -> pyarrow.RecordBatch:
        """Store null for the values that name the default partition, such as blank strings.

        Their directory reads, and partition filters select, them as null, as in Java. A file that kept the
        blank value would read back a value that no partition filter finds.
        """
        keys = [key for key in self.table.partition_keys if components[key] == self._default_part_value]
        if not keys:
            return data
        columns = [pyarrow.nulls(data.num_rows, type=field.type) if field.name in keys else data.column(i)
                   for i, field in enumerate(data.schema)]
        return pyarrow.RecordBatch.from_arrays(columns, schema=data.schema)

    def _clears(self, components: dict) -> bool:
        """Whether the write clears the partition of these directory names: an overwrite of it or of all."""
        return self._overwrite and all(components.get(k) == v for k, v in self._static_partition_components.items())

    def _replaced_files(self, partition_spec: dict, dir_path: str) -> List[str]:
        """The files of a partition that an overwrite replaces: the data files of its directory, cleared once."""
        file_io = self.table.file_io
        if not self.table.partition_keys:
            if dir_path in self._overwritten_dirs or not file_io.exists(dir_path):
                return []
            return _data_files_in_path(file_io, dir_path)
        self._check_overwrite_partition(partition_spec, dir_path)
        if dir_path in self._overwritten_dirs or not file_io.exists(dir_path):
            # Cleared earlier in this write, for this partition or another value that names its directory.
            return []
        return [path for path, _ in self._data_files(dir_path)]

    def _check_overwrite_partition(self, partition_spec: dict, dir_path: str) -> None:
        """Refuse an overwrite of a partition whose rows it cannot replace, checked once a directory.

        A directory that can also be an earlier version's directory of another value, such as pt=a%3Ab of 'a:b' and
        of the earlier 'a%3Ab', must hold only the partition's rows, and the earlier version's directory of the
        partition, where it is another partition's, none of them.
        """
        self._check_overwrite_layout()
        if dir_path in self._checked_dirs:
            return
        file_io = self.table.file_io
        location = self._location()
        own = dir_path[len(location) + 1:]
        earlier = self._earlier_directory(partition_spec)
        if earlier is not None and earlier != own and file_io.exists(f"{location}/{earlier}"):
            for path, size in self._data_files(f"{location}/{earlier}"):
                rows = self._file_partition_values(path, size)
                if rows is _UNKNOWN_PARTITION or rows and any(self._is_partition(row, partition_spec) for row in rows):
                    self._refuse_overwrite(path, "it holds rows of the partition in another partition's directory")
        if file_io.exists(dir_path) and self._names_earlier_value(own):
            for path, size in self._data_files(dir_path):
                rows = self._file_partition_values(path, size)
                if rows is _UNKNOWN_PARTITION or rows and not all(
                        self._is_partition(row, partition_spec) for row in rows):
                    self._refuse_overwrite(path, 'it holds values of another partition than its directory')
        self._checked_dirs.add(dir_path)

    def _data_files(self, path: str) -> List[tuple]:
        """The data files directly in a directory, with their sizes."""
        return [(info.path, getattr(info, 'size', None) or 0) for info in self.table.file_io.list_status(path)
                if info.type == pafs.FileType.File and _is_data_file_name(info.path.rstrip('/').split('/')[-1])]

    def _earlier_directory(self, partition_spec: dict) -> Optional[str]:
        """The directory where earlier versions wrote a partition's files: str() of its values, without escaping.

        A null or blank value stopped the path or named a directory that this version does not write, a value with
        '/' named a directory below the partition depth, which reads skip, and '.' and '..' name no partition.
        """
        components = []
        for key in self.table.partition_keys:
            value = partition_spec.get(key)
            if self._names_default_partition(key, value) or '/' in str(value) or str(value) in ('.', '..'):
                return None
            components.append(str(value) if self._partition_only_value else f"{key}={value}")
        return '/'.join(components)

    def _check_overwrite_layout(self) -> None:
        """Refuse to overwrite a table with files where this version does not write them, checked once a write.

        Earlier versions named directories with str() of the values, without escaping, stopped the path at the
        first null value, and kept the partition columns in the files. Java names FLOAT values by Float.toString,
        where this version writes the exact value, and Java before 19 names some DOUBLE values differently (#11164).
        Such files can belong to another partition than their directory's, or a partition's files can be in another
        directory, so an overwrite could delete another partition's rows or leave the old rows next to the new ones.
        A file is where this version writes it when it is in the directory that this version names for its values.
        The check lists the table's directories; it reads no file.
        """
        if self._layout_checked:
            return
        from pypaimon.execution.python.read.format_table_scan import _iter_data_files
        keys = self.table.partition_keys
        if keys:
            # The files are checked as they are listed, not held: a table can have millions. Those of a directory
            # come together, so the check of the last directory is kept.
            checked = (None, True)
            for split in _iter_data_files(self.table.file_io, self.table.location(), keys,
                                          self._partition_only_value, self._default_part_value):
                path = split.file_path
                if split.legacy_directory:
                    self._refuse_overwrite(path, 'it is where earlier versions wrote it: above the partition depth, '
                                                 'where they stopped the path at a null value, or in a directory '
                                                 'that does not name its key as this version does, such as pt=a=b')
                # The directory names as the scan found them.
                names = split.legacy_partition if split.legacy_partition is not None else split.partition
                directory = '/'.join(
                    names[key] if self._partition_only_value else f"{_escape_partition_component(key)}={names[key]}"
                    for key in keys)
                if checked[0] != directory:
                    checked = (directory, self._names_written_directory(directory))
                if not checked[1]:
                    self._refuse_overwrite(path, "its directory is not named as this version names the directory "
                                                 "of its values, such as an earlier version's str() of a value or "
                                                 "Java's name of a FLOAT value")
        self._layout_checked = True

    def _names_earlier_value(self, path: str) -> bool:
        """Whether a directory of this version can also be an earlier version's directory of another value.

        Earlier versions named it with str() of the value, without escaping: an escaped name, such as pt=a%3Ab for
        'a:b', is str() only of a string, and the default partition name can be str() of a string, or of a number
        where it is one.
        """
        for key, component in zip(self.table.partition_keys, path.split('/')):
            text = component if self._partition_only_value else component.split('=', 1)[-1]
            data_type = self._partition_types[key]
            string = pyarrow.types.is_string(PyarrowFieldParser.from_paimon_type(data_type))
            if string and '%' in text:
                return True
            if text == _escape_partition_component(self._default_part_value):
                try:
                    value = _partition_spec_value(self._default_part_value, data_type)
                except ValueError:
                    continue
                if value is not None and value is not _UNREPRESENTABLE_PARTITION_VALUE \
                        and str(value) == self._default_part_value:
                    return True
        return False

    def _refuse_overwrite(self, path: str, reason: str) -> None:
        raise ValueError(
            f"Cannot overwrite format table {self.table.identifier}: {path} is not where this version writes the "
            f"rows of its partition, as {reason}. An overwrite cannot tell which partition its rows belong to. "
            f"Rewrite the table with this version before overwriting it.")

    def _names_written_directory(self, path: str) -> bool:
        """Whether this version names a partition's directory so."""
        from pypaimon.execution.python.read.format_table_scan import _unescape_path_name
        for key, component in zip(self.table.partition_keys, path.split('/')):
            if not self._partition_only_value:
                prefix = _escape_partition_component(key) + '='
                if not component.startswith(prefix):
                    return False
                component = component[len(prefix):]
            text = _unescape_path_name(component)
            if text == self._default_part_value:
                continue
            data_type = self._partition_types[key]
            try:
                value = _partition_spec_value(text, data_type, legacy_ltz=self._legacy_partition_name)
                name = _partition_value_to_string(value, data_type, self._legacy_partition_name)
                if _is_null_or_whitespace_only(name) or _escape_partition_component(name) != component:
                    return False
            except Exception:
                return False
        return True

    def _file_partition_values(self, path: str, size: int):
        """The partition values of a file's rows, None for a file without partition columns."""
        from pypaimon.execution.python.read.format_table_read import (
            _csv_null_literal, _csv_skip_empty_lines, _read_file_to_arrow)
        if self._file_format == Format.TEXT:
            # A TEXT file holds only its text column, also in earlier versions.
            return None
        keys = self.table.partition_keys
        try:
            if self._file_format in (Format.PARQUET, Format.ORC):
                # The footer tells whether the file keeps partition columns, as files of this version do not, and
                # only those columns are read.
                tbl = self._columnar_partition_columns(path, size)
                if tbl is None or tbl is _UNKNOWN_PARTITION:
                    return tbl
            else:
                tbl = _read_file_to_arrow(
                    self.table.file_io, FormatDataSplit(file_path=path, file_size=size), self._file_format, None,
                    list(keys), self._partition_types, legacy_partition_name=self._legacy_partition_name,
                    csv_skip_empty_lines=_csv_skip_empty_lines(self.table), missing_partitions_as_null=False,
                    csv_null_literal=_csv_null_literal(self.table))
        except Exception as e:
            # Skipping the file would leave its rows next to the new ones, so the overwrite fails instead.
            raise RuntimeError(f"Cannot read {path} to check whether the overwrite replaces it") from e
        present = [key for key in keys if key in tbl.column_names]
        if not present:
            return None
        if len(present) != len(keys):
            return _UNKNOWN_PARTITION
        return list(zip(*[tbl[key].to_pylist() for key in keys]))

    def _columnar_partition_columns(self, path: str, size: int):
        """The partition columns of a Parquet or ORC file in their declared types, read without the other columns.

        None for a file without partition columns, and _UNKNOWN_PARTITION for a file with only some.
        """
        from pypaimon.execution.python.read.reader.format_pyarrow_reader import _open_pyarrow_input_file
        keys = self.table.partition_keys
        source = _open_pyarrow_input_file(self.table.file_io, path, size or None)
        try:
            if self._file_format == Format.PARQUET:
                import pyarrow.parquet as pq
                reader = pq.ParquetFile(source)
                names = reader.schema_arrow.names
            else:
                import pyarrow.orc as orc
                reader = orc.ORCFile(source)
                names = reader.schema.names
            present = [key for key in keys if key in names]
            if not present:
                return None
            if len(present) != len(keys):
                return _UNKNOWN_PARTITION
            tbl = reader.read(columns=list(keys))
        finally:
            source.close()
        for key in keys:
            # As reads convert the partition columns that earlier files keep.
            declared = PyarrowFieldParser.from_paimon_type(self._partition_types[key])
            try:
                column = tbl[key].cast(declared)
            except (pyarrow.ArrowInvalid, pyarrow.ArrowNotImplementedError):
                column = pyarrow.array([_partition_spec_value(v, self._partition_types[key],
                                                              legacy_ltz=self._legacy_partition_name)
                                        for v in tbl[key].to_pylist()], type=declared)
            tbl = tbl.set_column(tbl.schema.get_field_index(key), key, column)
        return tbl

    def _is_partition(self, row: tuple, partition_spec: dict) -> bool:
        for key, value in zip(self.table.partition_keys, row):
            expected = partition_spec.get(key)
            # Null and blank values, such as b' ', name the default partition, whose files store null for the
            # blank ones.
            if self._names_default_partition(key, expected):
                if not self._names_default_partition(key, value):
                    return False
            elif not _same_partition_value(value, expected):
                return False
        return True

    def _names_default_partition(self, key, value) -> bool:
        return _is_null_or_whitespace_only(
            _partition_value_to_string(value, self._partition_types[key], self._legacy_partition_name))

    def _location(self) -> str:
        location = self.table.location()
        if location.startswith('file:'):
            location = self.table.file_io.to_filesystem_path(location)
        return location

    def _partition_dir(self, partition_spec: dict) -> tuple:
        """The partition directory names and the directory of a partition, raising if it cannot be written."""
        components = {
            key: _partition_component(
                _partition_value_to_string(value, self._partition_types[key], self._legacy_partition_name),
                self._default_part_value)
            for key, value in partition_spec.items()
        }
        part_path = _partition_path(
            components,
            self.table.partition_keys,
            self._partition_only_value,
            self._default_part_value,
        )
        location = self._location()
        return components, f"{location}/{part_path}" if part_path else location

    def _write_file(
        self,
        data: pyarrow.RecordBatch,
        dir_path: str,
    ) -> str:
        file_name = f"{self._data_file_prefix}{uuid.uuid4().hex}{self._suffix}"
        path = f"{dir_path}/{file_name}"

        fmt = self._file_format
        tbl = pyarrow.Table.from_batches([data])
        if not self._files_keep_partition_columns:
            tbl = tbl.select([name for name in tbl.column_names if name not in self.table.partition_keys])
        if fmt == Format.PARQUET:
            import pyarrow.parquet as pq
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="zstd", **self._parquet_writer_options)
            raw = buf.getvalue()
        elif fmt == Format.CSV:
            import pyarrow.csv as csv
            buf = io.BytesIO()
            csv.write_csv(tbl, buf)
            raw = buf.getvalue()
        elif fmt == Format.JSON:
            import json
            lines = []
            for i in range(tbl.num_rows):
                row = {
                    tbl.column_names[j]: tbl.column(j)[i].as_py()
                    for j in range(tbl.num_columns)
                }
                lines.append(json.dumps(row) + "\n")
            raw = "".join(lines).encode("utf-8")
        elif fmt == Format.ORC:
            import pyarrow.orc as orc
            buf = io.BytesIO()
            orc.write_table(tbl, buf)
            raw = buf.getvalue()
        elif fmt == Format.TEXT:
            pa_f0 = tbl.schema.field(0).type
            if tbl.num_columns != 1 or not pyarrow.types.is_string(pa_f0):
                raise ValueError(
                    "TEXT format only supports a single string column, "
                    f"got {tbl.num_columns} columns"
                )
            line_delimiter = self.table.options().get(
                "text.line-delimiter", "\n"
            )
            lines = []
            col = tbl.column(0)
            for i in range(tbl.num_rows):
                val = col[i]
                py_val = val.as_py() if hasattr(val, "as_py") else val
                line = "" if py_val is None else str(py_val)
                lines.append(line + line_delimiter)
            raw = "".join(lines).encode("utf-8")
        else:
            raise ValueError(f"Format table write not implemented for {fmt}")

        try:
            with self.table.file_io.new_output_stream(path) as out:
                out.write(raw)
        except BaseException:
            # A file that failed to write or close may hold part of its rows, which a read would fail to parse.
            try:
                self.table.file_io.delete(path, False)
            except Exception:
                pass
            raise
        self._written_paths.append(path)
        return path

    def prepare_commit(self) -> List[FormatTableCommitMessage]:
        return [
            FormatTableCommitMessage(
                written_paths=list(self._written_paths)
            )
        ]

    def close(self) -> None:
        pass
