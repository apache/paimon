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

import codecs
import csv
import io
import json
import math
import re
import uuid
from collections import defaultdict
from typing import Dict, List, Optional

import pyarrow
import pyarrow.fs as pafs

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.format_table_scan import (
    _is_data_file_name, _is_reserved_dir_name, _partition_filter_value)
from pypaimon.execution.python.write.partition_spec import (
    _UNREPRESENTABLE_PARTITION_VALUE, _distinct_values, _partition_spec_value, _partition_value_to_string,
    _typed_partition_value)
from pypaimon.schema.data_types import PyarrowFieldParser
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
        key = _escape_partition_component(k)
        if not only_value and (not key or key.startswith(('_', '.'))):
            raise ValueError(
                f"Partition key '{k}' cannot be written: a directory names a partition by a key, and scans treat a "
                "directory whose name starts with '_' or '.' as hidden and would silently drop its data.")
        parts.append(value if only_value else f"{key}={value}")
    return "/".join(parts)


def _same_partition_value(value, other) -> bool:
    """Whether two values name the same partition: NaNs name one, and 0.0 and -0.0, which are equal, two."""
    if isinstance(value, float) and isinstance(other, float):
        if math.isnan(value) or math.isnan(other):
            return math.isnan(value) and math.isnan(other)
        return value == other and math.copysign(1.0, value) == math.copysign(1.0, other)
    return type(value) is type(other) and value == other


_QUOTED_CSV_LINE = re.compile(r'"(?:[^"]|"")*"(?:,"(?:[^"]|"")*")*')


def _first_line(stream, skip_blank: bool) -> Optional[str]:
    """The first line of a UTF-8 stream, or with skip_blank the first that str.strip() leaves text of, as JSON reads
    take records; None where there is none."""
    decoder = codecs.getincrementaldecoder('utf-8')()
    text = ''
    while True:
        chunk = stream.read(1 << 16)
        text += decoder.decode(bytes(chunk) if chunk else b'', final=not chunk)
        lines = text.split('\n')
        complete, text = (lines, '') if not chunk else (lines[:-1], lines[-1])
        for line in complete:
            if not skip_blank or line.strip():
                return line.strip() if skip_blank else line
        if not chunk:
            return None


def _data_files_in_path(file_io, path: str) -> List[str]:
    """The data files of the directory and its subdirectories, which an overwrite of the directory replaces.

    A listing names files as the file system does, such as bucket/key for oss://bucket/key, so the paths are joined
    to the directory's as the writer names its files: the commit compares them with the files it keeps, and a
    ResolvingFileIO picks the file system by the scheme.
    """
    try:
        infos = file_io.list_status(path)
    except FileNotFoundError:
        # The directory vanished after its parent listed it. Another failure fails the overwrite, which would
        # otherwise keep the old files next to the new ones.
        return []
    files = []
    for info in infos:
        name = info.path.rstrip("/").split("/")[-1]
        child = f"{path.rstrip('/')}/{name}"
        if info.type == pafs.FileType.Directory:
            # Java reads the files below a partition's directory as the partition's, and skips hidden directories.
            if not _is_reserved_dir_name(name):
                files.extend(_data_files_in_path(file_io, child))
        elif info.type == pafs.FileType.File and _is_data_file_name(name):
            files.append(child)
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


def _write_pandas(writer, df, execution: 'PythonFormatTableWrite') -> None:
    pa_schema = PyarrowFieldParser.from_paimon_schema(writer.table.fields)
    if execution._overwrite:
        # The conversion to the table's schema can round a value to another partition's, as a cast of Arrow input
        # can, so the values are checked as they are.
        for key in writer.table.partition_keys:
            if key in df.columns:
                try:
                    column = pyarrow.array(df[key], from_pandas=True)
                except (pyarrow.ArrowInvalid, pyarrow.ArrowTypeError, pyarrow.ArrowNotImplementedError):
                    continue
                execution._check_partition_values_convert(column, key)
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
        self._replaced_paths: List[str] = []
        # A file of a failed write that could not be deleted, which a retry would write again next to it.
        self._kept_failed_file: Optional[str] = None
        self._overwritten_dirs: set = set()
        self._layout_checked = False
        # The directories that name a partition otherwise than this version, such as Java's pt=0.1 of the FLOAT
        # 0.1f, with the partition they name, and the files that an overwrite replaces by directory.
        self._otherwise_named: List[tuple] = []
        self._replaced_by_dir: Dict[str, List[str]] = {}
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
        # Files leave the partition columns out, as Java's do. A table of only partition columns would lose its
        # rows, so its files keep them, as earlier versions' do, and reads take the values from the directories.
        # TEXT files hold one text column, so TEXT refuses such a table.
        only_partitions = bool(table.fields) and all(f.name in table.partition_keys for f in table.fields)
        if only_partitions and self._file_format == Format.TEXT:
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
            # A static value is typed as a filter's is: an LTZ text is a local time, and Decimal('1.0') names the
            # directory 1.00 of a DECIMAL(4, 2). A value that does not convert, such as 1.5 for an INT or NaT,
            # names no partition rather than another one, whose files the overwrite would delete.
            parsed = _typed_partition_value(value, data_type)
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
        # Check every partition of the input first, so that a partition refused in a later batch fails the write
        # before it writes any file, which a caller that does not abort would keep next to the old ones.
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
        """The batch with the table's columns in the table's order, which Java's CSV reader takes by position.

        A nullable column that the batch leaves out is null, so that a batch of only partition columns keeps its rows;
        a NOT NULL one is refused. Other columns follow, as before.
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
            columns.append(codes.to_pylist())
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
                if self._clears(components) and dir_path not in self._overwritten_dirs:
                    # Before any partition of the input is written.
                    self._replaced_files(components, dir_path)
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
        if self._overwrite:
            self._check_partition_values_convert(column, key)
        try:
            return column.cast(declared)
        except (pyarrow.ArrowInvalid, pyarrow.ArrowNotImplementedError) as e:
            raise ValueError(f"Partition column '{key}' of type {column.type} cannot be written as {declared}") from e

    def _check_partition_values_convert(self, column: pyarrow.Array, key: str) -> None:
        """Refuse to overwrite with a value that converts to another partition's, such as 16777217.0 to the FLOAT
        16777216.0 or 1e50 to infinity, whose files the overwrite would delete. The values convert as a static
        partition's do."""
        declared = PyarrowFieldParser.from_paimon_type(self._partition_types[key])
        if column.type == declared:
            return
        for value in column.unique().to_pylist():
            if value is not None and _typed_partition_value(
                    value, self._partition_types[key]) is _UNREPRESENTABLE_PARTITION_VALUE:
                raise ValueError(
                    f"Partition value {value!r} of '{key}' cannot be represented as {self._partition_types[key]}. "
                    f"Cast the column to {declared} to overwrite the partition of the converted value.")

    def _check_partition_value_round_trips(self, key, value, text, parsed: dict) -> None:
        # Reads, filters and overwrites take a partition value from its directory name. A value that the name does
        # not keep, such as non-UTF-8 BINARY or a local time in a DST overlap, would read back as another value.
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
        return _write_pandas(self, df, self)

    def _write_single_batch(
        self,
        data: pyarrow.RecordBatch,
        partition_spec: dict,
    ) -> None:
        if data.num_rows == 0:
            return
        if self._kept_failed_file is not None:
            raise RuntimeError(
                f"A failed write of format table {self.table.identifier} could not delete "
                f"{self._kept_failed_file}; abort the write with the messages of prepare_commit.")
        components, dir_path = self._partition_dir(partition_spec)
        if self._files_keep_partition_columns:
            data = self._null_default_partition_columns(data, components)
        replaced = None
        if self._clears(components) and dir_path not in self._overwritten_dirs:
            # The files that the overwrite replaces are found, and checked, before anything is written, and deleted
            # by the commit, once every file of the write is written: a failure in any batch leaves the old files.
            replaced = self._replaced_files(components, dir_path)
        file_io = self.table.file_io
        file_io.check_or_mkdirs(dir_path)
        written = []
        try:
            for offset in range(0, data.num_rows, self._target_file_row_num):
                written.append(self._write_file(data.slice(offset, self._target_file_row_num), dir_path))
        except BaseException:
            # The batch's new files are deleted; one that stays is kept for an abort to delete.
            for path in written:
                if self._delete_new_file(path):
                    self._written_paths.remove(path)
                else:
                    self._kept_failed_file = path
            raise
        if replaced is not None:
            self._replaced_paths.extend(replaced)
            # Recorded once listed, so that a later batch of the directory, such as of null after blank, keeps
            # the files written before, and a write retried after a failure clears it again.
            self._overwritten_dirs.add(dir_path)

    def _null_default_partition_columns(self, data: pyarrow.RecordBatch, components: dict) -> pyarrow.RecordBatch:
        """Store null for the values that name the default partition, such as blank strings, which read and
        filter as null, as in Java."""
        keys = [key for key in self.table.partition_keys if components[key] == self._default_part_value]
        if not keys:
            return data
        columns = [pyarrow.nulls(data.num_rows, type=field.type) if field.name in keys else data.column(i)
                   for i, field in enumerate(data.schema)]
        return pyarrow.RecordBatch.from_arrays(columns, schema=data.schema)

    def _clears(self, components: dict) -> bool:
        """Whether the write clears the partition of these directory names: an overwrite of it or of all."""
        return self._overwrite and all(components.get(k) == v for k, v in self._static_partition_components.items())

    def _replaced_files(self, components: dict, dir_path: str) -> List[str]:
        """The files of a partition that an overwrite replaces, found and checked once: the data files in and below
        its directory and the directories that name its partition otherwise, as a read takes them."""
        if dir_path in self._replaced_by_dir:
            return self._replaced_by_dir[dir_path]
        file_io = self.table.file_io
        if not self.table.partition_keys:
            replaced = _data_files_in_path(file_io, dir_path) if file_io.exists(dir_path) else []
            self._replaced_by_dir[dir_path] = replaced
            return replaced
        self._check_overwrite_layout()
        partition = self._directory_partition(
            {key: None if name == self._default_part_value else name for key, name in components.items()})
        directories = [(directory, True) for key, directory, _ in self._otherwise_named if key == partition]
        directories.append((dir_path, False))
        replaced = []
        for directory, otherwise in directories:
            files = _data_files_in_path(file_io, directory) if file_io.exists(directory) else []
            if not files:
                continue
            # Earlier versions did not escape values and kept them in the files, so a directory can hold rows of
            # another value than it names: 'a%3Ab' in pt=a%3Ab, which names 'a:b', or '__DEFAULT_PARTITION__' in the
            # directory of null. A TEXT file keeps no values, so its directory must read as earlier releases read it.
            if self._file_format == Format.TEXT:
                if otherwise or self._reads_otherwise_in_earlier_releases(directory[len(self._location()):]):
                    raise ValueError(
                        f"Cannot overwrite format table {self.table.identifier}: {files[0]} is a TEXT file, which "
                        f"keeps no partition values, in a directory that earlier releases read as another value than "
                        f"this version, such as pt=a%3Ab, which they read as 'a%3Ab', or the default partition "
                        f"name, which they read as that text. An overwrite cannot tell which version wrote it. "
                        f"Delete or move the files of the directory to overwrite the partition.")
            else:
                for path in files:
                    if self._keeps_other_partition_values(path, partition):
                        self._refuse_overwrite(path, "its rows keep partition values that its directory does not "
                                                     "name, as an earlier version's can, such as 'a%3Ab' in "
                                                     "pt=a%3Ab, which names 'a:b'")
            replaced.extend(files)
        self._replaced_by_dir[dir_path] = replaced
        return replaced

    def _reads_otherwise_in_earlier_releases(self, relative: str) -> bool:
        """Whether earlier releases read a directory that this version names, such as pt=a%3Ab, as another
        partition: they did not unescape names, and read the default partition name as a value."""
        from pypaimon.execution.python.read.format_table_scan import _unescape_path_name
        for component in relative.strip('/').split('/'):
            value = component if self._partition_only_value else component.partition('=')[2]
            if '%' in value or _unescape_path_name(value) == self._default_part_value:
                return True
        return False

    def _directory_partition(self, values: dict) -> tuple:
        """The partition of directory values, compared as a read and a filter compare them."""
        return tuple(
            _partition_filter_value(values.get(key), self._partition_types[key],
                                    legacy_ltz=self._legacy_partition_name, directory=True)
            for key in self.table.partition_keys)

    def _keeps_other_partition_values(self, path: str, partition: tuple) -> bool:
        """Whether a file keeps partition values other than its directory's. Its schema, header or first record
        tells whether it keeps partition columns, as only earlier versions' files and a table of only partition
        columns do; the rows of such a file are read."""
        from pypaimon.execution.python.read.format_table_read import (
            _csv_null_literal, _csv_skip_empty_lines, _read_file_to_arrow)
        from pypaimon.table.format.format_data_split import FormatDataSplit
        keys = self.table.partition_keys
        names = set(self._column_names(path))
        if self._file_format == Format.TEXT or not set(keys) & names:
            return False
        split = FormatDataSplit(file_path=path, file_size=0, legacy_directory=True)
        tbl = _read_file_to_arrow(
            self.table.file_io, split, self._file_format, None, None, self._partition_types,
            legacy_partition_name=self._legacy_partition_name, csv_skip_empty_lines=_csv_skip_empty_lines(self.table),
            csv_null_literal=_csv_null_literal(self.table))
        if not tbl.num_rows:
            return False
        for key, expected in zip(keys, partition):
            _, values = _distinct_values(tbl[key].combine_chunks())
            for value in values[:-1] if tbl[key].null_count == 0 else values:
                try:
                    if _partition_filter_value(value, self._partition_types[key],
                                               legacy_ltz=self._legacy_partition_name) != expected:
                        return True
                except (ValueError, TypeError, OverflowError):
                    return True
        return False

    def _column_names(self, path: str) -> List[str]:
        """The columns of a file: from its footer; from its CSV header, which earlier versions wrote with pyarrow,
        quoting every name, where Java writes its names bare or no header; or from the first JSON record, past the
        lines that reads skip. The partition keys where they cannot be read so, such as from a stream that does not
        seek, which then reads the file."""
        try:
            with self.table.file_io.new_input_stream(path) as stream:
                if self._file_format == Format.PARQUET:
                    import pyarrow.parquet as pq
                    return pq.read_schema(stream).names
                if self._file_format == Format.ORC:
                    import pyarrow.orc as orc
                    return orc.ORCFile(stream).schema.names
                line = _first_line(stream, skip_blank=self._file_format == Format.JSON)
            if line is None:
                return []
            if self._file_format == Format.CSV:
                line = line.rstrip('\r')
                return next(csv.reader([line])) if _QUOTED_CSV_LINE.fullmatch(line) else []
            return list(json.loads(line))
        except Exception:
            pass
        # A file holds no rows where it is empty, as Java and Hive write some; it is read otherwise.
        try:
            with self.table.file_io.new_input_stream(path) as stream:
                if not stream.read(1):
                    return []
        except Exception:
            pass
        return list(self.table.partition_keys)

    def _check_overwrite_layout(self) -> None:
        """Refuse an overwrite of a table where a read takes rows of a partition from outside its directory, checked
        once a write by listing the table.

        A directory that names every key holds the partition of its names, as Java reads it, so an overwrite replaces
        its files and every row of the partition. A file where only earlier versions wrote one, such as above the
        partition depth or in pt=a=b, which a read takes its values from, is refused, and so is a directory that this
        version names otherwise: an earlier version's str() of a value, such as pt=True, or Java's name of a FLOAT,
        or of a DOUBLE before Java 19 (#11164).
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
                # The names of the directories as they are, keys and values, compared with the names that this
                # version writes, so that any other spelling, such as a=b=x of the key 'a=b', is refused. The file
                # is in the directory of the last key, as one above is where earlier versions wrote it.
                directory = '/'.join(path.rstrip('/').split('/')[-len(keys) - 1:-1])
                if checked[0] == directory:
                    continue
                checked = (directory, self._names_written_directory(directory))
                if not checked[1]:
                    # A directory that names its partition otherwise, such as Java's pt=0.1 of the FLOAT 0.1f or an
                    # earlier version's pt=True, is replaced with the partition, which a read takes it as. A blank
                    # value, which this version writes to the default partition, reads as itself there.
                    try:
                        if any(value is not None and _is_null_or_whitespace_only(value)
                               for value in split.partition.values()):
                            raise ValueError(split.partition)
                        partition = self._directory_partition(split.partition)
                    except (ValueError, TypeError, OverflowError):
                        self._refuse_overwrite(path, "its directory does not name a partition value as this version "
                                                     "names it")
                    self._otherwise_named.append((partition, path.rstrip('/').rsplit('/', 1)[0], directory))
        self._layout_checked = True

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
                if component != _escape_partition_component(self._default_part_value):
                    return False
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
            # A file that failed to write or close may hold part of its rows, which a read would fail to parse. One
            # that stays is kept for an abort to delete.
            if not self._delete_new_file(path):
                self._written_paths.append(path)
                self._kept_failed_file = path
            raise
        self._written_paths.append(path)
        return path

    def _delete_new_file(self, path: str) -> bool:
        """Delete a file of this write, and whether it is gone."""
        try:
            self.table.file_io.delete(path, False)
            return not self.table.file_io.exists(path)
        except Exception:
            return False

    def prepare_commit(self) -> List[FormatTableCommitMessage]:
        return [
            FormatTableCommitMessage(
                written_paths=list(self._written_paths),
                replaced_paths=list(self._replaced_paths),
            )
        ]

    def close(self) -> None:
        pass
