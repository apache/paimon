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

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.metadata import PagedList, Partition
from pypaimon.execution.python.schema_manager import validate_table_schema
from pypaimon.schema.schema import Schema
from pypaimon.table.table import Table


class PythonCatalog(Catalog):
    @staticmethod
    def _source_file_io(options):
        from pypaimon.common.options import Options
        from pypaimon.execution.python.filesystem.source_file_io import SourceFileIO
        return SourceFileIO(Options(options))

    def _validate_table_schema(self, schema: Schema) -> None:
        """Validate a proposed table without creating it, including dry runs."""
        validate_table_schema(schema)


def list_partitions_from_file_system(table: Table) -> 'PagedList[Partition]':
    """List all file-store levels or discover format-table directories in one page."""
    from pypaimon.execution.python.table.format.format_table import FormatTable

    if isinstance(table, FormatTable):
        from pypaimon.execution.python.read.format_table_scan import list_format_partitions
        return PagedList(list_format_partitions(table))

    from pypaimon.execution.python.manifest.partition_listing import partition_entries

    table._require_file_store("partition listing")
    scan = table.new_read_builder().new_scan()
    files = scan._execution.plan_files(include_level0=True)
    metadata = table.metadata_reader()
    return PagedList([
        Partition(spec=metadata.partition_spec(entry.partition), record_count=entry.record_count,
                  file_size_in_bytes=entry.file_size_in_bytes, file_count=entry.file_count,
                  last_file_creation_time=entry.last_file_creation_time or 0, total_buckets=entry.total_buckets)
        for entry in partition_entries(files)
    ])
