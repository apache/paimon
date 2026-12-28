################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
################################################################################

"""Plan distributed row-ID recovery for the Python file store."""

from dataclasses import dataclass, replace
from typing import Dict, List, Tuple

from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.read.split import DataSplit
from pypaimon.schema.data_types import RowType, collect_field_ids
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.special_fields import SpecialFields
from pypaimon.utils.range import Range
from pypaimon.write.commit_message import CommitMessage
from pypaimon.write.row_id_conflict import check_row_id_conflicts, validate_row_id_update_fields


@dataclass(frozen=True)
class _StagedFile:
    message_index: int
    message: CommitMessage
    file: DataFileMeta


def plan_row_id_rewrite(table, update_messages, latest_snapshot, scan_plan):
    if any(message.deleted_files or message.changelog_files for message in update_messages):
        return None
    baseline = next(message.check_from_snapshot for message in update_messages
                    if message.check_from_snapshot is not None and message.check_from_snapshot >= 0)
    base_snapshot = table.metadata_reader().snapshot(baseline)
    if base_snapshot is None:
        return None
    _validate_update_fields(table, update_messages)
    current_splits = list(scan_plan.splits())
    current_files = [
        (split, file)
        for split in current_splits
        for file in split.files
        if _is_normal_row_id_file(file)
    ]
    current_exact_ranges = {
        _range_key(tuple(split.partition.values), split.bucket, file)
        for split, file in current_files
    }

    staged = [
        _StagedFile(index, message, file)
        for index, message in enumerate(update_messages)
        for file in message.new_files
    ]
    if any(
            _is_dedicated_file(item.file)
            and item.file.first_row_id is not None
            and item.file.first_row_id < latest_snapshot.next_row_id
            for item in staged
    ):
        return None

    candidates = [
        item for item in staged
        if _is_rewrite_candidate(
            table,
            item,
            current_exact_ranges,
            latest_snapshot.next_row_id,
        )
    ]
    if not candidates:
        return None
    if not _ranges_are_still_covered(current_files, candidates):
        return None

    # An append can advance the snapshot without changing update file ranges.
    # Ordinary commits retain their own validation; only actual rewrites need
    # this extra check before advancing the conflict baseline.
    _validate_no_logical_conflict(
        table,
        update_messages,
        latest_snapshot,
        base_snapshot,
    )

    candidate_ids = {id(candidate.file) for candidate in candidates}

    remaining_messages = []
    for message in update_messages:
        kept_files = [
            file for file in message.new_files
            if id(file) not in candidate_ids
        ]
        remaining = replace(
            message,
            new_files=kept_files,
            check_from_snapshot=latest_snapshot.id,
        )
        if not remaining.is_empty():
            remaining_messages.append(remaining)

    groups: Dict[Tuple[str, ...], List[_StagedFile]] = {}
    for candidate in candidates:
        groups.setdefault(tuple(_partial_file_write_cols(
            table, candidate.file)), []).append(
            candidate
        )
    tasks = []
    for columns, files in groups.items():
        partitions = {(tuple(item.message.partition), item.message.bucket) for item in files}
        # Keep complete splits, including concurrent partial-column files and
        # dedicated files, from the same snapshot used by the conflict check.
        routing_plan = scan_plan._with_splits([
            split for split in current_splits
            if (tuple(split.partition.values), split.bucket) in partitions
        ])
        splits = [
            DataSplit(files=[item.file],
                      partition=GenericRow(list(item.message.partition), table.partition_keys_fields),
                      bucket=item.message.bucket, raw_convertible=True)
            for item in files
        ]
        tasks.append((list(columns), splits, routing_plan))
    return remaining_messages, len(candidates), tasks


def _validate_update_fields(table, update_messages):
    validate_row_id_update_fields(
        table.schema(), table.metadata_reader().schema,
        (file for message in update_messages for file in message.new_files))


def _validate_no_logical_conflict(
        table,
        update_messages: List[CommitMessage],
        latest_snapshot,
        base_snapshot,
) -> None:
    """Reject non-compaction changes before advancing the rewrite baseline."""
    check_row_id_conflicts(table, update_messages, latest_snapshot.id, base_snapshot.id)


def _is_rewrite_candidate(
        table,
        item: _StagedFile,
        current_exact_ranges,
        next_row_id: int,
) -> bool:
    file = item.file
    if (not _is_normal_row_id_file(file)
            or file.first_row_id >= next_row_id
            or _range_key(item.message.partition, item.message.bucket, file) in current_exact_ranges):
        return False
    write_cols = _partial_file_write_cols(table, file)
    return (
        bool(write_cols)
        and not any(
            SpecialFields.is_system_field(name)
            for name in write_cols
        )
    )


def _partial_file_write_cols(table, file: DataFileMeta):
    schema = (
        table.schema()
        if file.schema_id == table.schema().id
        else table.metadata_reader().schema(file.schema_id)
    )
    if schema is None:
        raise RuntimeError(f"Schema {file.schema_id} not found")
    columns = schema.partial_file_write_cols(file.write_cols)
    if columns is not None and any(SpecialFields.is_system_field(name) for name in columns):
        return columns
    current_fields = {field.id: field for field in table.fields}
    file_fields = {field.name: field for field in schema.fields}
    fields = []
    for name in columns if columns is not None else file_fields:
        if name not in file_fields:
            raise RuntimeError("Column '{}' not found in schema {}".format(name, file.schema_id))
        fields.append(file_fields[name])
    validate_row_id_update_fields(table.schema(), table.metadata_reader().schema, [file])
    if columns is not None:
        for field in fields:
            if isinstance(field.type, RowType):
                written_ids, current_ids = set(), set()
                collect_field_ids(field.type, written_ids)
                collect_field_ids(current_fields[field.id].type, current_ids)
                if not current_ids.issubset(written_ids):
                    # Reading the old file with the current ROW type fills added
                    # children with nulls. A whole-ROW rewrite would publish those
                    # nulls over concurrent partial writes to the new children.
                    raise RuntimeError(
                        "Row-id conflict rewrite cannot expand ROW field '{}' with added nested fields; "
                        "restage the update against the current schema".format(field.name))
    # Resolve renamed fields by identity, including when an old name has been
    # reused. TableRead applies the normal schema-evolution casts to the data.
    return None if columns is None else [current_fields[field.id].name for field in fields]


def _ranges_are_still_covered(current_files, candidates) -> bool:
    current_ranges = {}
    for split, file in current_files:
        key = (tuple(split.partition.values), split.bucket)
        current_ranges.setdefault(key, []).append(file.row_id_range())
    current_ranges = {
        key: Range.sort_and_merge_overlap(ranges, True, True)
        for key, ranges in current_ranges.items()
    }
    for candidate in candidates:
        key = (tuple(candidate.message.partition), candidate.message.bucket)
        if candidate.file.row_id_range().exclude(
                current_ranges.get(key, [])):
            return False
    return True


def _range_key(partition, bucket, file):
    return (
        tuple(partition),
        bucket,
        file.first_row_id,
        file.row_count,
    )


def _is_normal_row_id_file(file) -> bool:
    return file.first_row_id is not None and not _is_dedicated_file(file)


def _is_dedicated_file(file) -> bool:
    return (
        DataFileMeta.is_blob_file(file.file_name)
        or DataFileMeta.is_vector_file(file.file_name)
    )
