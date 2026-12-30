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

"""Validate coverage and cache Python index metadata for Ray workers."""

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import GlobalIndexSearchMode
from pypaimon.schema.data_types import PyarrowFieldParser


_MAX_OPEN_INDEX_FILES = 16
_INDEX_CACHE_BYTES = 32 * 1024 * 1024


def prepare_lookup(table, key):
    from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
        DataEvolutionGlobalIndexScanner,
    )
    from pypaimon.execution.python.globalindex.index_freshness import key_indexes_are_fresh

    if (table.is_primary_key_table or not table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
            or not table.options.get(CoreOptions.ROW_TRACKING_ENABLED)):
        raise ValueError("indexed_lookup_join requires a data-evolution table with row tracking")
    if table.options.query_auth_enabled:
        raise ValueError("indexed_lookup_join does not support query authorization; use an ordinary Ray join")
    if key not in table.field_dict:
        raise ValueError("Lookup key {!r} is not a table column".format(key))
    dtype = PyarrowFieldParser.from_paimon_schema(table.fields).field(key).type
    if not (pa.types.is_signed_integer(dtype) or pa.types.is_string(dtype)):
        raise ValueError("indexed_lookup_join supports only integer or string keys")
    if not table.options.get(py_options.GLOBAL_INDEX_ENABLED):
        raise ValueError("Global indexes are disabled; use an ordinary Ray join")
    snapshot = table.resolve_snapshot()
    if snapshot is None:
        raise ValueError("A complete single-column BTree or Bitmap index is required; use an ordinary Ray join")
    table = table.copy_with_snapshot(snapshot)
    # A past writer may have used IGNORE without persisting it in the table options.
    freshness_view = table.copy_without_time_travel({"global-index.column-update-action": "IGNORE"})
    if not key_indexes_are_fresh(freshness_view, snapshot, [key], None):
        raise ValueError("Lookup key index is stale; rebuild it or use an ordinary Ray join")
    predicate = table.new_read_builder().new_predicate_builder().is_not_null(key)
    scanner = DataEvolutionGlobalIndexScanner.create(table, predicate=predicate, snapshot=snapshot)
    if scanner is None:
        raise ValueError("A complete single-column BTree or Bitmap index is required; use an ordinary Ray join")
    with scanner:
        if scanner.unindexed_ranges(predicate, search_mode=GlobalIndexSearchMode.DETAIL):
            raise ValueError("Lookup index coverage is incomplete; rebuild it or use an ordinary Ray join")
    return table, key


class LookupIndex:
    """Cache shard metadata while bounding open readers independently of batch size."""

    def __init__(self, table, key):
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            is_supported_scalar_index,
        )
        from pypaimon.index.index_file_handler import IndexFileHandler
        from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO, LocalMemoryCacheManager
        from pypaimon.execution.python.utils.file_type import FileType

        # Cache only this scanner's reads, including externally named index files.
        # Scoped scanners still close remote streams after each bounded group.
        self.key = key
        self.snapshot = table.resolve_snapshot()
        self.table = table.copy_with_snapshot(self.snapshot)
        self.table.file_io = CachingFileIO(
            table.file_io, LocalMemoryCacheManager(_INDEX_CACHE_BYTES, 64 * 1024), set(FileType))
        field_id = table.field_dict[key].id
        self.files = [entry.index_file for entry in IndexFileHandler(table).scan(
            self.snapshot, lambda entry: is_supported_scalar_index(entry.index_file)
            and entry.index_file.global_index_meta.index_field_id == field_id)]

    def scan(self, predicate):
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )
        from pypaimon.globalindex.global_index_result import GlobalIndexResult

        result = GlobalIndexResult.create_empty()
        for start in range(0, len(self.files), _MAX_OPEN_INDEX_FILES):
            with DataEvolutionGlobalIndexScanner.create(
                    self.table, index_files=self.files[start:start + _MAX_OPEN_INDEX_FILES],
                    snapshot=self.snapshot) as scanner:
                matches = scanner.scan(predicate)
                if matches is None or not matches.is_exact():
                    raise ValueError("Lookup index cannot evaluate these keys exactly; use an ordinary Ray join")
                result = result.or_(matches)
        return result

    def plan(self, builder, keys):
        predicate = builder.new_predicate_builder().is_in(self.key, keys.to_pylist())
        result = self.scan(predicate)
        if result is None or not result.is_exact():
            raise ValueError("Lookup index cannot evaluate these keys exactly; use an ordinary Ray join")
        return builder.new_scan().with_global_index_result(result).plan()

    def close(self):
        self.files.clear()
