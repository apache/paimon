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

from bisect import bisect_left
from dataclasses import dataclass, replace
from typing import Dict, List, NamedTuple, Tuple

from pypaimon.execution.python.schema.data_file import partial_file_write_cols
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.python.write.row_id_plan import row_id_groups
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.read.plan import Plan
from pypaimon.table.source.split import DataSplit
from pypaimon.schema.data_types import RowType, collect_field_ids
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.special_fields import SpecialFields
from pypaimon.utils.range import Range
from pypaimon.execution.common.commit_message import CommitMessage
from pypaimon.execution.python.write.commit.row_id_fields import validate_row_id_update_fields
from pypaimon.execution.common.row_id import check_row_id_conflicts


class RowIdRewriteGroup(NamedTuple):
    columns: List[str]
    staged: Plan
    current: Plan


class RowIdRewritePlan(NamedTuple):
    remaining_messages: List[CommitMessage]
    rewritten_file_count: int
    groups: List[RowIdRewriteGroup]


@dataclass(frozen=True)
class _StagedFile:
    message_index: int
    message: CommitMessage
    file: DataFileMeta


def plan_row_id_rewrite(table, update_messages, latest_snapshot):
    if table.options.get(CoreOptions.DELETION_VECTORS_ENABLED) or latest_snapshot.next_row_id is None:
        return None
    if any(message.deleted_files or message.changelog_files for message in update_messages):
        return None
    baseline = next(message.check_from_snapshot for message in update_messages
                    if message.check_from_snapshot is not None and message.check_from_snapshot >= 0)
    base_snapshot = table.snapshot_manager().get_snapshot_by_id(baseline)
    if base_snapshot is None:
        return None
    _validate_update_fields(table, update_messages)
    scan_table = table.copy_without_time_travel({
        CoreOptions.SCAN_SNAPSHOT_ID.key(): str(latest_snapshot.id),
    })
    scan_plan = (scan_table.new_read_builder()
                 .with_partition_filter(_update_partition_filter(table, update_messages))
                 .new_scan().plan(all_files=True))
    if scan_plan.snapshot_id != latest_snapshot.id:
        return None
    current_splits = scan_plan.splits()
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
    targets = row_id_groups(scan_plan)
    tasks = []
    for columns, files in groups.items():
        # Send complete file groups for intersecting anchors only.
        ranges = Range.sort_and_merge_overlap([item.file.row_id_range() for item in files])
        ends = [r.to for r in ranges]
        current = []
        for start, end, split in targets:
            index = bisect_left(ends, start)
            if index < len(ranges) and ranges[index].from_ <= end:
                current.append(split)
        splits = [
            DataSplit(files=[item.file],
                      partition=GenericRow(list(item.message.partition), table.partition_keys_fields),
                      bucket=item.message.bucket, raw_convertible=True)
            for item in files
        ]
        tasks.append(RowIdRewriteGroup(list(columns), Plan(splits, latest_snapshot.id),
                                       scan_plan._with_splits(current)))
    return RowIdRewritePlan(remaining_messages, len(candidates), tasks)


def _update_partition_filter(table, update_messages):
    if not table.partition_keys:
        return None
    builder = PredicateBuilder(table.partition_keys_fields)
    partitions = {tuple(message.partition) for message in update_messages}
    return builder.or_predicates([
        builder.and_predicates([
            builder.is_null(key) if value is None else builder.equal(key, value)
            for key, value in zip(table.partition_keys, partition)
        ])
        for partition in partitions
    ])


def _validate_update_fields(table, update_messages):
    validate_row_id_update_fields(
        table.schema(), table.schema_manager.get_schema,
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
        else table.schema_manager.get_schema(file.schema_id)
    )
    if schema is None:
        raise RuntimeError(f"Schema {file.schema_id} not found")
    columns = partial_file_write_cols(schema, file.write_cols)
    if columns is not None and any(SpecialFields.is_system_field(name) for name in columns):
        return columns
    current_fields = {field.id: field for field in table.fields}
    file_fields = {field.name: field for field in schema.fields}
    fields = []
    for name in columns if columns is not None else file_fields:
        if name not in file_fields:
            raise RuntimeError("Column '{}' not found in schema {}".format(name, file.schema_id))
        fields.append(file_fields[name])
    validate_row_id_update_fields(table.schema(), table.schema_manager.get_schema, [file])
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
