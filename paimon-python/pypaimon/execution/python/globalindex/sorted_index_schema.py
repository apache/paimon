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
from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.globalindex.index_types import BITMAP_IDENTIFIER, BTREE_IDENTIFIER
from pypaimon.schema.data_types import AtomicType, field_data_type

SORTED_INDEX_IDENTIFIERS = (BTREE_IDENTIFIER, BITMAP_IDENTIFIER)


def sorted_run(file):
    """Sorted files with the same key and table-wide row ID range share coverage."""
    meta = file.global_index_meta
    if meta is None or file.index_type not in SORTED_INDEX_IDENTIFIERS:
        return None
    return file.index_type, index_field_ids(meta), meta.row_range_start, meta.row_range_end


def compatible_index_files(table, files):
    excluded = incompatible_sorted_runs(table, files, table.fields)
    return [file for file in files if sorted_run(file) not in excluded] if excluded else files


def _key_types(fields):
    # Renames and nullability changes do not change the serialized keys.
    types = {}
    for field in fields:
        data_type = field_data_type(field)
        if isinstance(data_type, AtomicType):
            types[field.id] = data_type.type
    return types


def _same_keys(current, source, keys):
    return all(key in current and current[key] == source.get(key) for key in keys)


def validate_sorted_index_build(latest, source, keys):
    if source is None or not _same_keys(_key_types(latest.fields), _key_types(source.fields), keys):
        raise RuntimeError("Sorted index key has changed. Reload the table and rebuild the index.")


def validate_sorted_index_adds(latest, get_schema, adds):
    """Validate each distinct staged key against the schema of this commit attempt."""
    checked = set()
    for entry in adds:
        file = entry.index_file
        run = sorted_run(file)
        if run is None:
            continue
        data = file.global_index_meta.source_meta
        if not DataEvolutionIndexSourceMeta.is_data_evolution_meta(data):
            continue
        schema_id = DataEvolutionIndexSourceMeta.deserialize(data).source_schema_id
        if schema_id is None or schema_id < 0 or schema_id == latest.id:
            continue
        keys = run[1]
        if (schema_id, keys) not in checked:
            validate_sorted_index_build(latest, get_schema(schema_id), keys)
            checked.add((schema_id, keys))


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
        data = file.global_index_meta.source_meta
        if not DataEvolutionIndexSourceMeta.is_data_evolution_meta(data):
            if data is None and table is not None and table.table_schema.id > 0:
                excluded.add(run)
            continue
        try:
            schema_id = DataEvolutionIndexSourceMeta.deserialize(data).source_schema_id
        except ValueError:
            excluded.add(run)
            continue
        # A scan snapshot does not identify the schema used by the builder.
        # Older writers also truncated sub-microsecond timestamps.
        if schema_id is None or schema_id < 0:
            excluded.add(run)
            continue
        if table is None or schema_id == table.table_schema.id:
            continue
        if schema_id not in schemas:
            schema = table.schema_manager.get_schema(schema_id)
            schemas[schema_id] = _key_types(schema.fields) if schema is not None and schema.id == schema_id else {}
        if not _same_keys(current, schemas[schema_id], keys):
            excluded.add(run)
    return excluded
