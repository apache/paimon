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

"""Check sorted index key encodings before lookup, coverage and replacement."""

from pypaimon.execution.python.globalindex.index_file_utils import index_field_ids
from pypaimon.execution.python.globalindex.key_serializer import _parse_precision
from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.schema.data_types import AtomicType


def sorted_run(file):
    """Sorted files with the same key and table-wide row ID range share coverage."""
    meta = file.global_index_meta
    if meta is None or file.index_type not in ('btree', 'bitmap'):
        return None
    return file.index_type, index_field_ids(meta), meta.row_range_start, meta.row_range_end


def compatible_index_files(table, files):
    excluded = incompatible_sorted_runs(table, files, table.fields)
    return [file for file in files if sorted_run(file) not in excluded] if excluded else files


def _key_types(fields):
    # Renames and nullability changes do not change the serialized keys.
    return {field.id: field.type.type for field in fields if isinstance(field.type, AtomicType)}


def incompatible_sorted_runs(table, files, fields):
    """A key-sorted range can span files. Exclude the entire run if one file is unsafe."""
    current = _key_types(fields)
    schemas = {}
    excluded = set()
    for file in files:
        run = sorted_run(file)
        if run is None or run in excluded:
            continue
        _, keys, _, _ = run
        meta = file.global_index_meta
        if not DataEvolutionIndexSourceMeta.is_data_evolution_meta(meta.source_meta):
            continue
        try:
            source = DataEvolutionIndexSourceMeta.deserialize(meta.source_meta)
        except ValueError:
            excluded.add(run)
            continue
        schema_id = source.source_schema_id
        if schema_id is None or schema_id < 0:
            # Snapshot-only Python writers truncated timestamps to microseconds.
            if any(current.get(key, '').startswith('TIMESTAMP')
                   and _parse_precision(current[key], 6) > 6 for key in keys):
                excluded.add(run)
            continue
        if table is None or schema_id == table.table_schema.id:
            continue
        if schema_id not in schemas:
            schema = table.schema_manager.get_schema(schema_id)
            schemas[schema_id] = _key_types(schema.fields) if schema is not None and schema.id == schema_id else {}
        if any(key not in current or schemas[schema_id].get(key) != current[key] for key in keys):
            excluded.add(run)
    return excluded
