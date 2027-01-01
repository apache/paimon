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

"""Inspect raw manifests without planning a scan or merging ADD and DELETE entries."""


def _check_manifest_name(name):
    if not name or name in ('.', '..') or any(char in name for char in ('/', '\\', '\x00')):
        raise ValueError('Expected a file name within the table manifest directory.')


def list_manifests(table, snapshot, *, kind='all', limit=None):
    from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
    from pypaimon.execution.python.read.system.manifests import manifest_row

    lists = ManifestListManager(table)
    rows = []
    for source in ('base', 'delta', 'changelog') if kind == 'all' else (kind,):
        name = getattr(snapshot, source + '_manifest_list')
        if not name:
            continue
        _check_manifest_name(name)
        for meta in lists.read(name, getattr(snapshot, source + '_manifest_list_size')):
            rows.append({'type': source, 'manifest_list': name, **manifest_row(meta)})
            if len(rows) == limit:
                return rows
    return rows


def inspect_manifest(table, name):
    from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager

    _check_manifest_name(name)
    paths = table.path_factory()
    entries = ManifestFileManager(table).read(name, drop_stats=False)
    return [_manifest_entry_to_dict(table, entry, paths) for entry in entries]


def _row(row, names):
    # An empty stats row can still retain schema fields.
    return {name: row.get_field(i) for i, name in enumerate(names[:len(row)])}


def _stats(stats, names):
    counts = stats.null_counts
    return {
        'min_values': _row(stats.min_values, names),
        'max_values': _row(stats.max_values, names),
        'null_counts': None if counts is None else {
            name: counts[i] if i < len(counts) else None for i, name in enumerate(names)
        },
    }


def _manifest_entry_to_dict(table, entry, paths):
    """Keep all stored file metadata and add the resolved data-file path and format."""
    from dataclasses import fields
    from pypaimon.execution.python.table_paths import manifest_data_file_path
    from pypaimon.utils.path import format_identifier

    meta = entry.file
    file = {field.name: getattr(meta, field.name) for field in fields(meta)}
    key_names = table.trimmed_primary_keys
    if key_names and meta.schema_id != table.schema().id:
        # Key types are stable, but a later schema can rename the key columns.
        schema = table.schema_manager.get_schema(meta.schema_id)
        key_names = [name for name in schema.primary_keys if name not in schema.partition_keys]
    for name in ('min_key', 'max_key'):
        file[name] = _row(file[name], key_names)
    file['key_stats'] = _stats(meta.key_stats, key_names)
    file['value_stats'] = _stats(meta.value_stats, [field.name for field in meta.value_stats.min_values.fields])
    file['file_path'] = file['logical_path'] = manifest_data_file_path(paths, entry)
    file['file_format'] = format_identifier(meta.file_name)
    file['file_source'] = {0: 'APPEND', 1: 'COMPACT'}.get(meta.file_source, meta.file_source)
    return {
        'kind': {0: 'ADD', 1: 'DELETE'}.get(entry.kind, entry.kind),
        'partition': entry.partition.to_dict(),
        'bucket': entry.bucket,
        'total_buckets': entry.total_buckets,
        'file': file,
    }
