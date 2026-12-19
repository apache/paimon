# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""The ``$file_indexes`` system table."""

import posixpath
from copy import copy
from io import BytesIO
from typing import List, Optional

import pyarrow

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.index.file_index_format import read_file_index_metadata
from pypaimon.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.manifest.manifest_list_manager import ManifestListManager
from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser, RowType
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.system.files_table import _metadata_file_path, _render_partition
from pypaimon.table.system.system_table import SystemTable, metadata_snapshot
from pypaimon.utils.file_store_path_factory import canonical_data_file_path
from pypaimon.utils.path import resolve_path, to_file_io_path


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(4, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(5, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(6, "column_name", AtomicType("STRING", nullable=False)),
    DataField(7, "index_type", AtomicType("STRING", nullable=False)),
    DataField(8, "storage_type", AtomicType("STRING", nullable=False)),
    DataField(9, "index_file_path", AtomicType("STRING", nullable=True)),
    DataField(10, "index_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(11, "index_container_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(12, "is_empty", AtomicType("BOOLEAN", nullable=False)),
])


_FILE_FIELDS = TABLE_TYPE.fields[:3]  # partition, bucket and file_path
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
        return PredicateBuilder.always_false()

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


class FileIndexesTable(SystemTable):
    """One row per column index of a live data file in the selected snapshot."""

    _file_filter: Optional[Predicate] = None

    def system_table_name(self) -> str:
        return "file_indexes"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def primary_keys(self) -> List[str]:
        return ["file_path", "column_name", "index_type"]

    def _with_scan_filter(self, predicate: Predicate) -> "FileIndexesTable":
        file_filter = _file_predicate(predicate)
        if file_filter is None:
            return self
        table = copy(self)
        table._file_filter = file_filter
        return table

    def _build_arrow_table(self) -> pyarrow.Table:
        schema = PyarrowFieldParser.from_paimon_schema(TABLE_TYPE.fields)
        columns = {name: [] for name in schema.names}
        snapshot = metadata_snapshot(self.base_table)
        if snapshot is not None:
            manifests = ManifestListManager(self.base_table).read_all(snapshot)
            entries = ManifestFileManager(self.base_table).read_entries_parallel(manifests)
            for entry in entries:
                for row in self._index_rows(entry):
                    for column, value in zip(columns.values(), row):
                        column.append(value)
        return pyarrow.Table.from_pydict(columns, schema=schema)

    def _index_rows(self, entry):
        file = entry.file
        index_files = [] if file.embedded_index is not None else [
            name for name in file.extra_files or [] if name.endswith('.index')]
        if file.embedded_index is None and not index_files:
            return

        partition = _render_partition(entry.partition)
        file_path = _metadata_file_path(self.base_table, entry)
        if self._file_filter is not None:
            row = GenericRow([partition, entry.bucket, file_path], _FILE_FIELDS)
            if not self._file_filter.test(row):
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
                    io_path = canonical_data_file_path(
                        self.base_table, entry.partition.values, entry.bucket, index_name)
                container_size = self.file_io.get_file_size(io_path)
                stream = self.file_io.new_input_stream(io_path)
            with stream:
                indexes = read_file_index_metadata(stream, container_size)
        except (OSError, ValueError) as error:
            raise OSError("Failed to read file index metadata from {}: {}".format(
                index_path or file_path, error)) from error

        storage = 'EMBEDDED' if index_path is None else 'FILE'
        for column, index_type, index_size, empty in indexes:
            yield (partition, entry.bucket, file_path, file.file_size, file.row_count, file.schema_id,
                   column, index_type, storage, index_path, index_size, container_size, empty)
