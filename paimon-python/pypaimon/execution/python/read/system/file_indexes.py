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

import posixpath
from io import BytesIO
from typing import Optional

import pyarrow

from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.table_paths import manifest_data_file_path
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.python.index.file_index_format import read_file_index_metadata
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.execution.python.read.system.files import _render_partition
from pypaimon.utils.path import resolve_path, to_file_io_path
from pypaimon.execution.python.read.system.definitions import FILE_INDEXES


_FILE_FIELDS = FILE_INDEXES.fields[:3]  # partition, bucket and file_path
_FILE_NAMES = [field.name for field in _FILE_FIELDS]


def _file_predicate(predicate: Predicate) -> Optional[Predicate]:
    if predicate.method in ('and', 'or'):
        children = [_file_predicate(child) for child in predicate.literals]
        if predicate.method == 'and':
            return PredicateBuilder.and_predicates([child for child in children if child is not None])
        # A file may still match an OR branch that depends on the index contents.
        return None if None in children else PredicateBuilder.or_predicates(children)

    if predicate.field not in _FILE_NAMES:
        return None
    index = _FILE_NAMES.index(predicate.field)
    # NOT IN with a Python None never matches, regardless of the other literals.
    if predicate.method == 'notIn' and any(v is None for v in predicate.literals):
        return predicate.new_index(index)

    expected = int if predicate.field == 'bucket' else str
    literals = []
    for literal in predicate.literals or []:
        if literal is None and predicate.method == 'in':
            continue
        value = literal.as_py() if isinstance(literal, pyarrow.Scalar) else literal
        if expected is str and predicate.method in ('equal', 'in') and type(value) is bytes:
            # Arrow compares UTF-8 bytes with strings, but Python equality does not.
            try:
                value = value.decode('utf-8')
            except UnicodeDecodeError:
                return None
        if type(value) is not expected:
            return None
        literals.append(value)
    return Predicate(predicate.method, index, predicate.field, literals)


def build_rows(table, predicate) -> pyarrow.Table:
    file_filter = _file_predicate(predicate) if predicate is not None else None
    schema = PyarrowFieldParser.from_paimon_schema(FILE_INDEXES.fields)
    columns = {name: [] for name in schema.names}
    snapshot = table.resolve_snapshot()
    if snapshot is not None:
        entries = ManifestFileManager(table).read_snapshot(snapshot)
        metadata = table.metadata_reader()
        for entry in entries:
            for row in _index_rows(table, metadata, entry, file_filter):
                for column, value in zip(columns.values(), row):
                    column.append(value)
    return pyarrow.Table.from_pydict(columns, schema=schema)


def _index_rows(table, metadata, entry, file_filter):
    file = entry.file
    index_files = [] if file.embedded_index is not None else [
        name for name in file.extra_files or [] if name.endswith('.index')]
    if file.embedded_index is None and not index_files:
        return

    partition = _render_partition(entry.partition)
    file_path = manifest_data_file_path(metadata.path_factory(), entry)
    if file_filter is not None:
        row = GenericRow([partition, entry.bucket, file_path], _FILE_FIELDS)
        if not evaluate(file_filter, row):
            return
    if len(index_files) > 1:
        raise ValueError("Found more than one file index for {}: {}".format(
            file.file_name, ', '.join(index_files)))

    index_path = None
    try:
        if file.embedded_index is not None:
            container_size = len(file.embedded_index)
            stream = BytesIO(file.embedded_index)
        else:
            index_name = index_files[0]
            index_path = resolve_path(posixpath.dirname(file_path), index_name)
            # The logical URI is displayed as in $files. FileIO needs the
            # physical bucket path to preserve literal partition escapes.
            if file.external_path is not None:
                io_path = to_file_io_path(index_path)
            else:
                io_path = metadata.path_factory().physical_data_file_path(
                    entry.partition.values, entry.bucket, index_name)
            container_size = table.file_io.get_file_size(io_path)
            stream = table.file_io.new_input_stream(io_path)
        with stream:
            indexes = read_file_index_metadata(stream, container_size)
    except (OSError, ValueError) as error:
        raise OSError("Failed to read file index metadata from {}: {}".format(
            index_path or file_path, error)) from error

    storage = 'EMBEDDED' if index_path is None else 'FILE'
    for column, index_type, index_size, empty in indexes:
        yield (partition, entry.bucket, file_path, file.file_size, file.row_count, file.schema_id,
               column, index_type, storage, index_path, index_size, container_size, empty)
