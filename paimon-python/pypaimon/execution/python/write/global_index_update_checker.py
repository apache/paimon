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

from dataclasses import replace
from typing import Dict, Set, Tuple

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.schema.data_file import data_file_fields
from pypaimon.common.options.core_options import CoreOptions, GlobalIndexColumnUpdateAction


def scan_global_index_entries(table, snapshot):

    return IndexManifestFile(table).read_snapshot(
        snapshot, lambda e: e.index_file.global_index_meta is not None
    )


def build_index_delete_msgs(entries) -> list:
    from pypaimon.execution.common.commit_message import CommitMessage

    by_partition = {}
    for e in entries:
        key = tuple(e.partition.values)
        by_partition.setdefault(key, []).append(replace(e, kind=1))
    return [
        CommitMessage(partition=key, bucket=0, new_files=[], index_deletes=dels)
        for key, dels in by_partition.items()
    ]


def _updated_columns_for_commit(table, messages):
    """Resolve physical update columns by field identity across schema changes."""
    if table.options.get(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION) == GlobalIndexColumnUpdateAction.IGNORE:
        return {}
    current = table.table_schema
    schemas = {current.id: current}
    columns = {}
    for message in messages:
        if message.check_from_snapshot is None:
            continue
        for file in message.new_files:
            if file.first_row_id is None and '_ROW_ID' not in (file.write_cols or []):
                continue
            if file.schema_id not in schemas:
                schema = table.schema_manager.get_schema(file.schema_id)
                if schema is None:
                    raise ValueError('Cannot resolve update file schema %s' % file.schema_id)
                schemas[file.schema_id] = schema
            schema = schemas[file.schema_id]
            # None also represents full-row updates and compact normal files.
            # Dedicated Blob/vector files retain their explicit write columns.
            written = {field.id for field in data_file_fields(schema, file.write_cols)}
            if written:
                columns.setdefault(message.partition, set()).update(written)
    return columns


def apply_global_index_update_action(
    table,
    snapshot,
    updated_columns: Dict[Tuple, Set[int]],
    index_deletes=(),
) -> list:
    if snapshot is None or not updated_columns:
        return []
    action = table.options.get(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION)
    if action == GlobalIndexColumnUpdateAction.IGNORE:
        return []
    deleted = {_index_identity(e) for e in index_deletes if e.kind == 1}
    affected = []
    conflicted = set()
    for e in scan_global_index_entries(table, snapshot):
        if _index_identity(e) in deleted:
            continue
        written = updated_columns.get(tuple(e.partition.values))
        if not written:
            continue
        meta = e.index_file.global_index_meta
        matched = written.intersection((meta.index_field_id, *(meta.extra_field_ids or ())))
        if matched:
            affected.append(e)
            conflicted.update(matched)
    if not affected:
        return []
    if action == GlobalIndexColumnUpdateAction.DROP_PARTITION_INDEX:
        return [replace(entry, kind=1) for entry in affected]

    # A coordinator may predate fields written by its workers.
    names = {field.id: field.name for field in table.fields}

    def column_names(ids):
        return sorted(names.get(i, f"field #{i}") for i in ids)

    raise RuntimeError(
        f"Update columns contain globally indexed columns, not supported now.\n"
        f"Updated columns: {column_names(set().union(*updated_columns.values()))}\n"
        f"Conflicted columns: {column_names(conflicted)}"
    )


def _index_identity(entry):
    return (tuple(entry.partition.values), entry.bucket,
            entry.index_file.index_type, entry.index_file.file_name)
