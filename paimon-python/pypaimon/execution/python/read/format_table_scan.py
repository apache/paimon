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

import math
import posixpath
import re
import struct
from dataclasses import replace
from typing import Dict, Iterator, List, Optional
from unicodedata import normalize

import pyarrow
import pyarrow.fs as pafs

from pypaimon.common.file_io import FileIO
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.write.partition_spec import _typed_partition_value, _UNREPRESENTABLE_PARTITION_VALUE
from pypaimon.read.plan import Plan
from pypaimon.read.push_down_utils import _NULL_PARTITION_LITERAL
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.table.format.format_data_split import FormatDataSplit
from pypaimon.utils.file_store_path_factory import _escape_partition_component


def _earlier_value(name: str) -> str:
    """The value that earlier releases read from a directory that names no key, such as y of p=x/y, where they
    wrote ('x/y', None) and read ('x', 'y'): the name after its first '=', or the whole name."""
    return name.split('=', 1)[1] if '=' in name else name


def _unescape_path_name(path: str) -> str:
    result = []
    i = 0
    while i < len(path):
        if path[i] == '%' and i + 2 < len(path):
            digits = path[i + 1:i + 3]
            if re.fullmatch(r'[+-]?[\da-fA-FＡ-Ｆａ-ｆ]+', digits) and all(ord(c) <= 0xffff for c in digits):
                code = int(normalize('NFKC', digits), 16)
                if code >= 0:
                    result.append(chr(code))
                    i += 3
                    continue
        result.append(path[i])
        i += 1
    return ''.join(result)


def _is_data_file_name(name: str) -> bool:
    if name is None:
        return False
    return not name.startswith(".") and not name.startswith("_")


def _is_reserved_dir_name(name: str) -> bool:
    if not name:
        return True
    if name.startswith(".") or name.startswith("_"):
        return True
    return False


def _earlier_key_name(key: str) -> str:
    """How earlier versions spelled key= in a path: unescaped, as file systems resolve it, such as p/key= of the
    keys p//key and p/./key."""
    return posixpath.normpath('/' + key + '=').lstrip('/')


def _iter_data_files(
    file_io: FileIO,
    path: str,
    partition_keys: List[str],
    partition_only_value: bool,
    default_part_value: str,
    names: Optional[List[str]] = None,
    legacy_directory: bool = False,
    key_prefix: str = '',
    unnamed: Optional[List[str]] = None,
    levels: tuple = (),
) -> Iterator[FormatDataSplit]:
    """The data files below a directory, one at a time, so that a caller need not hold them all.

    names are the partition values as the directories name them, escaped where this version names the directories,
    and legacy_directory whether earlier versions alone wrote one of them. key_prefix is the levels walked so far of
    a key that earlier versions wrote unescaped, such as pt of pt/key=val, and unnamed the values that the walk takes
    for them where they spell no key, such as a of p=x/a/z for the value 'x/a/z', or None where it takes none.
    levels are the names of the directories walked.
    """
    names = names or []
    try:
        infos = file_io.list_status(path)
    except FileNotFoundError:
        # The directory vanished after its parent listed it.
        return
    if not infos:
        return
    path_rstrip = path.rstrip("/")
    for info in infos:
        name = info.path.split("/")[-1] if "/" in info.path else info.path
        full_path = f"{path_rstrip}/{name}" if path_rstrip else name
        if info.path.startswith("/") or info.path.startswith("file:"):
            full_path = info.path
        values = names
        if info.type == pafs.FileType.Directory:
            if len(values) >= len(partition_keys):
                continue
            if _is_reserved_dir_name(name) and not (
                    partition_only_value and name == _escape_partition_component(default_part_value)):
                continue
            value = name
            legacy = legacy_directory
            if not partition_only_value:
                partition_key = partition_keys[len(values)]
                spelled_key = _earlier_key_name(partition_key)
                spelled = f"{key_prefix}/{name}" if key_prefix else name
                if key_prefix or spelled_key.startswith(name + '/') or (
                        spelled_key != partition_key + '=' and name.startswith(spelled_key)):
                    # Earlier versions did not escape a key either, so pt/key=val of the key 'pt/key' is pt, then
                    # key=val, which the levels spell together.
                    if spelled.startswith(spelled_key):
                        yield from _iter_data_files(
                            file_io, full_path, partition_keys, partition_only_value, default_part_value,
                            values + [spelled[len(spelled_key):]], True, levels=levels + (name,))
                        continue
                    base = unnamed if key_prefix else (values or None)
                    if spelled_key.startswith(spelled + '/'):
                        # The walk that takes the level as naming no key, if the levels spell no key below.
                        below = None if base is None or len(base) >= len(partition_keys) else (
                            base + [_earlier_value(name)])
                        yield from _iter_data_files(
                            file_io, full_path, partition_keys, partition_only_value, default_part_value,
                            values, True, spelled, below, levels + (name,))
                        continue
                    # The levels spell no key, such as a/z of the value 'x/a/z': they name no key, as at the table
                    # root, where they hold no partition.
                    if base is None or len(base) >= len(partition_keys):
                        continue
                    values = base
                    partition_key = partition_keys[len(values)]
                    legacy = True
                key, _, value = name.rpartition('=')
                if not key or _unescape_path_name(key) != partition_key or not value:
                    # Earlier versions did not escape values: pt=a=b holds 'a=b', pt= holds '', and y of a=x/y,
                    # which names no key, holds 'x/y', and was read as the value of the next key, as a file that
                    # keeps no partition columns still reads. A root directory that names no key holds no partition.
                    if name.startswith(partition_key + '='):
                        value = name[len(partition_key) + 1:]
                    elif values:
                        value = _earlier_value(name)
                    else:
                        continue
                    legacy = True
            yield from _iter_data_files(
                file_io, full_path, partition_keys, partition_only_value, default_part_value,
                values + [value], legacy, levels=levels + (name,))
        elif info.type == pafs.FileType.File and _is_data_file_name(name):
            # Earlier versions stopped the path at the first null value, so the keys past the file's depth are
            # null, and the keys before keep their values.
            missing = len(partition_keys) - len(values)
            legacy = legacy_directory or missing > 0
            part_spec: Optional[Dict[str, str]] = None
            if partition_keys:
                # A directory that names every key as this version does holds the partition of its names, as Java
                # reads it. A file where only earlier versions wrote one reads, where it keeps no partition columns,
                # as earlier releases read it, within the partition depth: each level gives the next key its name
                # after the first '=', or all of it, unescaped, such as ('x', 'a', 'y') of p=x/a/b=y for the keys p,
                # a/b and tail, and 'a%3Ab' of p=a%3Ab/y.
                if legacy and len(levels) <= len(partition_keys):
                    values = [level if partition_only_value else _earlier_value(level) for level in levels]
                    missing = len(partition_keys) - len(values)
                elif not legacy:
                    values = [_unescape_path_name(v) for v in values]
                    values = [None if v == default_part_value else v for v in values]
                part_spec = dict(zip(partition_keys, values + [None] * missing))
            yield FormatDataSplit(
                file_path=full_path,
                file_size=getattr(info, "size", None) or 0,
                partition=part_spec,
                legacy_directory=legacy,
            )


def _list_data_files_recursive(
    file_io: FileIO,
    path: str,
    partition_keys: List[str],
    partition_only_value: bool,
    default_part_value: str,
) -> List[FormatDataSplit]:
    return list(_iter_data_files(file_io, path, partition_keys, partition_only_value, default_part_value))


def _partition_filter_value(value, data_type, legacy_ltz=False, directory=False):
    """A filter's or a directory's value, compared as the partitions are, as static partitions convert it."""
    if value is _NULL_PARTITION_LITERAL:
        raise ValueError("A null literal selects no partition by equality")
    parsed = _typed_partition_value(value, data_type, legacy_ltz=legacy_ltz, directory=directory)
    if parsed is _UNREPRESENTABLE_PARTITION_VALUE or value is not None and parsed is None:
        raise ValueError(f"Partition value {value!r} cannot be represented as {data_type}")
    scalar = pyarrow.scalar(parsed, type=PyarrowFieldParser.from_paimon_type(data_type))
    converted = scalar.as_py()
    floating = scalar.is_valid and pyarrow.types.is_floating(scalar.type)
    if floating:
        # Java Float/Double.compare distinguishes signed zero and equates NaNs.
        return (b'NaN' if math.isnan(converted)
                else struct.pack('>f' if scalar.type.bit_width == 32 else '>d', converted))
    return scalar


def plan(self) -> Plan:
    options = CoreOptions.from_dict(self.table.options())
    partition_only_value = self.table.options().get(
        "format-table.partition-path-only-value", "false"
    ).lower() == "true"
    splits = _list_data_files_recursive(
        self.table.file_io,
        self.table.location(),
        self.table.partition_keys,
        partition_only_value,
        options.options.get(CoreOptions.PARTITION_DEFAULT_NAME),
    )
    if self.partition_filter:
        types = {f.name: f.type for f in self.table.fields if f.name in self.table.partition_keys}
        try:
            values = {k: _partition_filter_value(v, types[k]) for k, v in self.partition_filter.items()}
        except (ValueError, TypeError, OverflowError):
            return Plan(_splits=[])
        legacy_ltz = options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME)
        # The files of a partition share its values, so each partition is matched once.
        matches = {}

        def match(partition):
            key = tuple(partition.get(k) for k in values)
            if key not in matches:
                try:
                    matches[key] = all(
                        _partition_filter_value(
                            partition.get(k), types[k], legacy_ltz=legacy_ltz, directory=True) == v
                        for k, v in values.items()
                    )
                except (ValueError, TypeError, OverflowError):
                    matches[key] = False
            return matches[key]

        filtered = []
        for s in splits:
            directory_matches = bool(s.partition) and match(s.partition)
            # A file where only earlier versions wrote one, such as above the partition depth or in pt=a=b, reads
            # the values it keeps, so its rows are matched by them.
            if directory_matches or s.legacy_directory:
                filtered.append(replace(s, row_filter=self.partition_filter, directory_matches=directory_matches))
        splits = filtered
    return Plan(_splits=splits)
