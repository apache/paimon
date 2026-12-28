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

"""Rebase staged Ray row-id updates after concurrent compaction."""

import logging
import random
import sys
import time
from dataclasses import dataclass
from typing import List, Optional, Sequence

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.table.special_fields import SpecialFields
from pypaimon.write.row_id_conflict import RowIdExistenceConflict
from pypaimon.write.commit_message import CommitMessage

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _RewriteResult:
    update_messages: List[CommitMessage]
    rewritten_file_count: int


def commit_updates_with_compaction_retry(
        table,
        update_messages: Sequence[CommitMessage],
        other_messages: Sequence[CommitMessage],
        *,
        num_partitions: Optional[int],
        ray_remote_args=None,
) -> None:
    """Commit row-id update messages, rebasing stale files with Ray workers."""
    current_updates = list(update_messages)
    other_messages = list(other_messages)
    retry_count = 0
    timeout_millis = table.options.commit_timeout()
    deadline = time.monotonic() + timeout_millis / 1000.0
    rewritten = False
    rewrite_enabled = table.options.data_evolution_row_id_conflict_rewrite_max_size() > 0

    # Ray performs the rebase below without the local driver's size limit.
    commit_table = table.copy_without_time_travel({
        CoreOptions.DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE.key():
            "0 B",
    })
    base_snapshot_ids = _base_snapshot_ids(current_updates)
    latest_snapshot = table.latest_snapshot()
    if (
            rewrite_enabled
            and len(base_snapshot_ids) == 1
            and latest_snapshot is not None
            and latest_snapshot.id != next(iter(base_snapshot_ids))
    ):
        result = _rewrite_updates(
            table,
            current_updates,
            latest_snapshot,
            num_partitions=num_partitions,
            ray_remote_args=ray_remote_args,
            deadline=deadline,
        )
        if result is not None:
            rewritten = True
            current_updates = result.update_messages
            logger.info(
                "Rewrote %d stale row-id update file(s) against snapshot %d "
                "before committing to table %s.",
                result.rewritten_file_count,
                latest_snapshot.id,
                table.identifier,
            )

    # Every outer rebase attempt creates a fresh commit. Preserve the commit
    # user even when a schema refresh requires replacing the write builder.
    write_builder = commit_table.new_batch_write_builder()
    while True:
        commit = None
        conflict = None
        try:
            # DDL need not publish a data snapshot. Validate every staged
            # update, including unchanged ranges and explicitly disabled
            # recovery, against the schema used by this commit attempt.
            current_table = commit_table.copy_with_latest_schema()
            if rewritten:
                remaining_millis = _check_commit_deadline(deadline)
                if timeout_millis < sys.maxsize:
                    # Share the budget without reverting the refreshed write
                    # schema to the schema of a historical scan snapshot.
                    current_table = current_table.copy_without_time_travel({
                        CoreOptions.COMMIT_TIMEOUT.key(): '{} ms'.format(remaining_millis)})
            if current_table is not commit_table:
                commit_table = current_table
                write_builder = commit_table.new_batch_write_builder().with_commit_user(
                    write_builder.commit_user)
            if rewritten:
                _check_commit_deadline(deadline)
            commit = write_builder.new_commit()
            if rewritten:
                _check_commit_deadline(deadline)
            commit.commit(current_updates + other_messages)
        except Exception as error:
            conflict = _find_row_id_conflict(error)
            if conflict is None:
                raise
        finally:
            if commit is not None:
                try:
                    commit.close()
                except Exception as close_error:
                    logger.warning(
                        "Failed to close row-id update commit: %s",
                        close_error,
                        exc_info=close_error,
                    )

        if conflict is None:
            return
        if not rewrite_enabled:
            raise conflict

        if (
                time.monotonic() > deadline
                or retry_count >= table.options.commit_max_retries()
        ):
            raise conflict

        latest_snapshot = table.latest_snapshot()
        if latest_snapshot is None:
            raise conflict

        try:
            result = _rewrite_updates(
                table,
                current_updates,
                latest_snapshot,
                num_partitions=num_partitions,
                ray_remote_args=ray_remote_args,
                deadline=deadline,
            )
        except TimeoutError:
            raise
        except Exception as rewrite_error:
            raise RuntimeError(
                "{} {}".format(conflict, rewrite_error)
            ) from conflict
        if result is None:
            raise conflict

        current_updates = result.update_messages
        rewritten = True
        _check_commit_deadline(deadline)

        logger.info(
            "Rewrote %d stale row-id update file(s) against snapshot %d "
            "before retrying commit to table %s.",
            result.rewritten_file_count,
            latest_snapshot.id,
            table.identifier,
        )
        _retry_wait(table, retry_count)
        retry_count += 1


def _rewrite_updates(
        table,
        update_messages: List[CommitMessage],
        latest_snapshot,
        *,
        num_partitions: Optional[int],
        ray_remote_args=None,
        deadline=None,
) -> Optional[_RewriteResult]:
    if table.options.deletion_vectors_enabled(False):
        return None
    if latest_snapshot.next_row_id is None:
        return None
    if len(_base_snapshot_ids(update_messages)) != 1:
        return None
    table = table.copy_with_latest_schema()
    scan_table = table.copy_without_time_travel({
        CoreOptions.SCAN_SNAPSHOT_ID.key(): str(latest_snapshot.id),
    })
    scan_plan = (scan_table.new_read_builder()
                 .with_partition_filter(_update_partition_filter(table, update_messages))
                 .new_scan().plan_all())
    if scan_plan.snapshot_id != latest_snapshot.id:
        return None
    plan = table._write.plan_row_id_rewrite(table, update_messages, latest_snapshot, scan_plan)
    if plan is None:
        return None
    remaining_messages, file_count, groups = plan
    rewritten_messages = []
    for columns, splits, routing_plan in groups:
        _check_commit_deadline(deadline)
        messages, rewritten_rows, _ = _rewrite_group(
            table,
            list(columns),
            splits,
            latest_snapshot.id,
            num_partitions=num_partitions,
            ray_remote_args=ray_remote_args,
            scan_plan=routing_plan,
        )
        _check_commit_deadline(deadline)
        expected_rows = sum(split.row_count for split in splits)
        if rewritten_rows != expected_rows:
            raise RuntimeError(
                "Distributed row-id conflict rewrite read {} rows from "
                "staged files, expected {}.".format(
                    rewritten_rows,
                    expected_rows,
                )
            )
        rewritten_messages.extend(messages)

    return _RewriteResult(
        update_messages=remaining_messages + rewritten_messages,
        rewritten_file_count=file_count,
    )


def _base_snapshot_ids(update_messages: Sequence[CommitMessage]):
    return {
        message.check_from_snapshot
        for message in update_messages
        if message.check_from_snapshot is not None
        and message.check_from_snapshot >= 0
    }


def _check_commit_deadline(deadline):
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining < 0:
            raise TimeoutError('Row-id update commit timed out before snapshot publication')
        return int(remaining * 1000)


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


def _rewrite_group(
        table,
        columns: List[str],
        splits,
        snapshot_id: int,
        *,
        num_partitions: Optional[int],
        scan_plan,
        ray_remote_args=None,
):
    import ray

    from pypaimon.ray.data_evolution_merge_join import (
        distributed_update_apply,
    )
    from pypaimon.ray.partitioning import _resolve_num_partitions
    from pypaimon.read.datasource.ray_datasource import RayDatasource
    from pypaimon.read.datasource.split_provider import (
        PreResolvedSplitProvider,
    )

    # Match the column order of the shuffle sentinel in distributed_update_apply.
    read_type = [SpecialFields.ROW_ID] + [table.field_dict[name] for name in columns]
    provider = PreResolvedSplitProvider(
        table,
        splits,
        read_type,
    )
    estimated_size_bytes = sum(split.file_size for split in splits)
    estimated_num_rows = sum(split.row_count for split in splits)
    parallelism = max(1, min(
        _resolve_num_partitions(num_partitions, estimated_size_bytes), len(splits)))
    staged_updates = ray.data.read_datasource(
        RayDatasource(provider),
        ray_remote_args=ray_remote_args,
        concurrency=parallelism,
        override_num_blocks=parallelism,
    )
    return distributed_update_apply(
        staged_updates,
        table,
        columns,
        num_partitions=num_partitions,
        ray_remote_args=ray_remote_args,
        base_snapshot_id=snapshot_id,
        estimated_size_bytes=estimated_size_bytes,
        estimated_num_rows=estimated_num_rows,
        scan_plan=scan_plan,
    )


def _find_row_id_conflict(error) -> Optional[RowIdExistenceConflict]:
    seen = set()
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, RowIdExistenceConflict):
            return current
        current = (
            getattr(current, "cause", None)
            or getattr(current, "__cause__", None)
        )
    return None


def _retry_wait(table, retry_count: int) -> None:
    wait_millis = min(
        table.options.commit_min_retry_wait() * (2 ** retry_count),
        table.options.commit_max_retry_wait(),
    )
    jitter = random.randint(0, max(1, int(wait_millis * 0.2)))
    time.sleep((wait_millis + jitter) / 1000.0)
