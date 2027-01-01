#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Resolve the minimum and maximum column values for each planned split."""

from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.schema.data_types import PyarrowFieldParser


def split_min_max(table, plan, column):
    splits = plan.splits()
    if not _range_stats_trusted(table, splits, column):
        return [(split, None, None) for split in splits]
    field = table.field_dict[column]
    key_type = PyarrowFieldParser.from_paimon_type(field.type)
    files = _manifest_files(table, plan.snapshot_id)
    stats = _manifest_stats_by_file(files, field.id, key_type)
    return [(split, *_split_key_range(split, field.id, key_type, stats)) for split in splits]


def _manifest_files(table, snapshot_id):
    import logging
    try:
        snapshot = table.snapshot(snapshot_id)
        entries = ManifestFileManager(table).read_snapshot(snapshot, drop_stats=False)
    except Exception as error:
        logging.getLogger(__name__).warning("Manifest stats unavailable (%s)", error)
        return ()
    return (entry.file for entry in entries)


def _stats_range(file, stats, field_id, key_type):
    """Read matching field-id/type bounds from manifest stats."""
    min_row, max_row = stats.min_values, stats.max_values
    min_fields = getattr(min_row, "fields", []) or []
    max_fields = getattr(max_row, "fields", []) or []
    idx = next((i for i, field in enumerate(min_fields) if field.id == field_id), None)
    if idx is None or idx >= len(max_fields) or max_fields[idx].id != field_id:
        return None
    try:
        # ORC CHAR statistics can retain padding stripped from decoded values.
        if str(min_fields[idx].type).upper().startswith("CHAR") and _file_identity(file).lower().endswith(".orc"):
            return None
        stored_type = PyarrowFieldParser.from_paimon_type(min_fields[idx].type)
        max_type = PyarrowFieldParser.from_paimon_type(max_fields[idx].type)
        if stored_type != key_type or max_type != key_type:
            return None
        lo, hi = min_row.get_field(idx), max_row.get_field(idx)
    except Exception:
        return None
    return None if lo is None or hi is None else (lo, hi)


def _file_stats_range(file, field_id, key_type):
    """Prefer key stats, then value stats."""
    return (_stats_range(file, file.key_stats, field_id, key_type)
            or _stats_range(file, file.value_stats, field_id, key_type))


def _file_identity(file):
    # External paths disambiguate imported files.
    return file.external_path or file.file_name


def _manifest_stats_by_file(files, field_id, key_type):
    by_file, ambiguous = {}, set()
    for file in files:
        rng = _file_stats_range(file, field_id, key_type)
        if rng is None:
            continue
        identity = _file_identity(file)
        previous = by_file.get(identity)
        if previous is not None and previous != rng:
            ambiguous.add(identity)
        else:
            by_file[identity] = rng
    for identity in ambiguous:
        by_file.pop(identity, None)
    return by_file


def _split_key_range(split, field_id, key_type, manifest_stats):
    """A split can be pruned only when all its files have usable bounds."""
    lo, hi = None, None
    for file in split.files:
        bounds = (_file_stats_range(file, field_id, key_type)
                  or manifest_stats.get(_file_identity(file)))
        if bounds is None:
            return None, None
        lo = bounds[0] if lo is None else min(lo, bounds[0])
        hi = bounds[1] if hi is None else max(hi, bounds[1])
    return lo, hi


def _range_stats_trusted(table, splits, range_col):
    """Whether stored bounds still enclose the read value."""
    from pypaimon.table.source.query_auth_split import QueryAuthSplit

    masked = any(isinstance(s, QueryAuthSplit) and s.auth_result.column_masking
                 and range_col in s.auth_result.column_masking for s in splits)
    # Merge engines may rewrite non-PK values.
    return not masked and not (
        table.primary_keys and range_col not in table.primary_keys)
