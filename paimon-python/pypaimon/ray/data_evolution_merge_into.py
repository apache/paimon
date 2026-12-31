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
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""MERGE INTO ... USING ... for Paimon data-evolution tables via Ray Datasets."""

import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence

import pyarrow as pa

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.predicate import Predicate
from pypaimon.execution.common.merge_inputs import MergeActions, _has_selected_read_view
from pypaimon.ray.data_evolution_merge_join import (
    _resolve_matched_num_partitions,
    build_matched_ds,
    build_not_matched_insert_ds,
    build_self_merge_delete_ds,
    _SelfMergeUpdatePlan,
    _MatchedJoin,
    build_self_merge_update_plan,
    distributed_delete_apply,
    distributed_self_merge_update_apply,
    distributed_update_apply,
    distributed_write_collect_msgs,
)
from pypaimon.table.data_evolution_merge_into import OnSpec, WhenMatched, WhenNotMatched
from pypaimon.ray.partitioning import (
    _default_hash_shuffle_parallelism,
    _estimate_dataset_size_bytes,
    _resolve_num_partitions,
)

__all__ = ["merge_into", "WhenMatched", "WhenNotMatched"]

logger = logging.getLogger(__name__)


DATA_EVOLUTION_MERGE_INTO_FILE_PRUNING: ConfigOption[bool] = ConfigOption(
    "data-evolution.merge-into.file-pruning", bool, default_value=True,
    description="Whether MERGE INTO can prune files using matched conditions.")


@dataclass(frozen=True)
class _PrepareCtx:
    """Driver-side MERGE inputs pinned to one target snapshot."""
    target: str
    table: Any
    source_ds: Any
    base_snapshot: Any
    actions: MergeActions
    plan: Any
    catalog_options: Dict[str, str]
    self_merge_scan_predicate: Optional[Predicate] = None

    @property
    def is_self_merge(self):
        return self.actions.self_merge


def merge_into(
    target: str,
    source: Any,
    catalog_options: Dict[str, str],
    *,
    on: OnSpec,
    when_matched: Sequence[WhenMatched] = (),
    when_not_matched: Sequence[WhenNotMatched] = (),
    num_partitions: Optional[int] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
    concurrency: Optional[int] = None,
    read_columns: Optional[Sequence[str]] = None,
) -> Dict[str, int]:
    _require_ray_join()
    requested_num_partitions = num_partitions

    ctx = _prepare(
        target, source, catalog_options,
        list(when_matched), list(when_not_matched), on,
        read_columns,
    )
    source_ds = ctx.source_ds
    materialize_matched_before_routing = _has_upstream_join_or_shuffle(source_ds)
    base_snapshot = ctx.base_snapshot
    target_empty = _is_target_empty(base_snapshot)
    estimated_size_bytes = None
    if num_partitions is None:
        estimated_size_bytes = _estimate_merge_input_size_bytes(
            source_ds, ctx,
        )
    min_partitions = 1
    unknown_num_partitions = None
    data_context = (
        None
        if ctx.is_self_merge
        else getattr(source_ds, "context", None)
    )
    if num_partitions is None and not ctx.is_self_merge:
        unknown_num_partitions = _default_hash_shuffle_parallelism(
            data_context
        )
        if not target_empty:
            min_partitions = unknown_num_partitions
    source_num_partitions = _resolve_num_partitions(
        num_partitions,
        estimated_size_bytes,
        min_partitions=min_partitions,
        unknown_num_partitions=unknown_num_partitions,
        data_context=data_context,
    )

    update_ds, delete_ds, insert_ds = _build_datasets(
        ctx, source_num_partitions, ray_remote_args,
        requested_num_partitions=requested_num_partitions,
        estimated_size_bytes=estimated_size_bytes,
    )
    update_num_partitions = None
    delete_num_partitions = None
    if not ctx.is_self_merge:
        if update_ds is not None:
            update_num_partitions = _resolve_matched_num_partitions(
                requested_num_partitions,
                estimated_size_bytes,
                update_ds,
            )
        if delete_ds is not None:
            delete_num_partitions = _resolve_matched_num_partitions(
                requested_num_partitions,
                estimated_size_bytes,
                delete_ds,
            )

    return _execute_and_commit(
        ctx.table, update_ds, delete_ds, insert_ds, ctx.plan.updates,
        base_snapshot, source_num_partitions,
        ray_remote_args, concurrency,
        update_num_partitions=update_num_partitions,
        delete_num_partitions=delete_num_partitions,
        materialize_matched_before_routing=materialize_matched_before_routing,
    )


def _prepare(
    target, source, catalog_options, when_matched, when_not_matched, on,
    read_columns=None,
) -> _PrepareCtx:
    from pypaimon.catalog.catalog_factory import CatalogFactory

    catalog = CatalogFactory.create(catalog_options)
    table = catalog.get_table(target)
    table._write.check_update_access(table)
    transforms = table._write.merge_transforms()
    read_columns = tuple(dict.fromkeys(read_columns or ()))
    same_table = isinstance(source, str) and source == target
    windowed = _has_selected_read_view(table)
    if windowed:
        from pypaimon.snapshot.time_travel_util import TIME_TRAVEL_KEYS, full_snapshot_options
        if table.is_snapshot_pinned() or any(key in table.options() for key in TIME_TRAVEL_KEYS):
            raise ValueError("MERGE target must be the branch head.")
    actions = transforms.resolve_merge(
        table, on, when_matched, when_not_matched,
        same_view=same_table and not windowed, read_columns=read_columns)

    # Ray may execute the source pipeline to discover its schema.
    source_ds = source_table = source_names = None
    if not actions.self_merge:
        if isinstance(source, str):
            from pypaimon.table.special_fields import SpecialFields

            source_table = table if same_table else catalog.get_table(source)
            source_table._write.check_update_access(source_table)
            source_names = list(source_table.field_names)
            if SpecialFields.ROW_ID.name in actions.source_keys:
                source_names.append(SpecialFields.ROW_ID.name)
        else:
            source_ds = _normalize_source(source, catalog_options)
            source_names = list(_source_schema_or_raise(source_ds).names)

    from pypaimon.common.read_projection import table_arrow_schema
    plan = transforms.plan_merge(table_arrow_schema(table), source_names, actions)
    if source_table is not None and _has_selected_read_view(source_table):
        # Passing a snapshot ID to read_paimon would replace the source window.
        reader = source_table.pin_read_view().new_read_builder().with_projection(plan.source_projection)
        source_ds = reader.new_read().to_ray(reader.new_scan().plan())
    elif source_table is not None:
        snapshot = source_table.latest_snapshot()
        source_ds = _normalize_source(
            source, catalog_options, source_snapshot_id=snapshot.id if snapshot is not None else None,
            projection=plan.source_projection,
        )

    # Mutations always route against the complete target, even when the catalog
    # table also served as a windowed source.
    if windowed:
        table = table.copy_without_time_travel(full_snapshot_options(table.options(), None))

    return _PrepareCtx(
        target=target,
        table=table,
        source_ds=source_ds,
        base_snapshot=table.latest_snapshot(),
        actions=actions,
        plan=plan,
        catalog_options=catalog_options,
        self_merge_scan_predicate=(
            transforms.scan_predicate(plan, table.fields)
            if actions.self_merge and table.options.get(DATA_EVOLUTION_MERGE_INTO_FILE_PRUNING) else None
        ),
    )


def _build_datasets(
    ctx: _PrepareCtx, source_num_partitions, ray_remote_args, *,
    requested_num_partitions: Optional[int] = None,
    estimated_size_bytes: Optional[int] = None,
):
    # Pin every target read to base_snapshot so all branches see the same
    # snapshot the caller observed; otherwise concurrent commits in between
    # would mix data from different snapshots.
    table, target, source_ds = ctx.table, ctx.target, ctx.source_ds
    matched_specs = ctx.actions.matched
    base_snapshot = ctx.base_snapshot
    base_snapshot_id = base_snapshot.id if base_snapshot is not None else None

    update_ds = None
    delete_ds = None
    insert_ds = None
    plan = ctx.plan
    target_empty = _is_target_empty(base_snapshot)
    transforms = table._write.merge_transforms()
    updates = None if target_empty else plan.updates
    deletes = None if target_empty else plan.deletes

    if ctx.is_self_merge:
        if updates is not None:
            update_ds = build_self_merge_update_plan(
                table=table, clauses=matched_specs, projection=updates,
                snapshot_id=base_snapshot_id, scan_predicate=ctx.self_merge_scan_predicate,
                read_columns=ctx.actions.read_columns,
            )
        elif deletes is not None:
            delete_ds = build_self_merge_delete_ds(
                target_identifier=target, clauses=matched_specs, projection=deletes,
                catalog_options=ctx.catalog_options, snapshot_id=base_snapshot_id,
                scan_predicate=ctx.self_merge_scan_predicate,
                ray_remote_args=ray_remote_args, transforms=transforms,
            )
        return update_ds, delete_ds, insert_ds

    # The update projection already includes every WHEN condition. Route
    # the joined rows once so a worker sees all actions for any target row.
    def matched_ds(projection, transform):
        return build_matched_ds(
            target_identifier=target, source_ds=source_ds,
            target_on=ctx.actions.target_keys, source_on=ctx.actions.source_keys,
            projection=projection, transform=transform, catalog_options=ctx.catalog_options,
            num_partitions=requested_num_partitions, estimated_size_bytes=estimated_size_bytes,
            snapshot_id=base_snapshot_id, ray_remote_args=ray_remote_args,
        )

    on_pairs = ctx.actions.source_to_target
    if updates is not None and deletes is not None:
        update_ds = _MatchedJoin(matched_ds(updates, None),
                                 transforms.for_matched(matched_specs, on_pairs, updates.output_schema))
    elif updates is not None:
        update_ds = matched_ds(updates, transforms.for_updates(matched_specs, on_pairs, updates.output_schema))
    elif deletes is not None:
        delete_ds = matched_ds(deletes, transforms.for_deletes(matched_specs, on_pairs, deletes.output_schema))
    if plan.inserts is not None:
        insert_ds = build_not_matched_insert_ds(
            target_identifier=target, source_ds=source_ds, source_on=ctx.actions.source_keys,
            clauses=ctx.actions.inserts, projection=plan.inserts, catalog_options=ctx.catalog_options,
            num_partitions=source_num_partitions, snapshot_id=base_snapshot_id,
            target_empty=target_empty, ray_remote_args=ray_remote_args, transforms=transforms,
        )
    return update_ds, delete_ds, insert_ds


def _execute_and_commit(
    table, update_ds, delete_ds, insert_ds, updates,
    base_snapshot, num_partitions,
    ray_remote_args, concurrency,
    update_num_partitions=None,
    delete_num_partitions=None,
    materialize_matched_before_routing=False,
):
    commit_messages: list = []

    update_msgs: list = []
    num_updated = 0
    delete_msgs: list = []
    num_deleted = 0
    num_inserted = 0
    insert_msgs: list = []
    self_merge_update = isinstance(update_ds, _SelfMergeUpdatePlan)
    update_num_partitions = (
        num_partitions
        if update_num_partitions is None
        else update_num_partitions
    )
    delete_num_partitions = (
        num_partitions
        if delete_num_partitions is None
        else delete_num_partitions
    )

    try:
        if update_ds is not None:
            if isinstance(update_ds, _SelfMergeUpdatePlan):
                update_msgs, num_updated, matched_deletes = (
                    distributed_self_merge_update_apply(
                        update_ds,
                        num_partitions=update_num_partitions,
                        ray_remote_args=ray_remote_args,
                    )
                )
            else:
                update_msgs, num_updated, matched_deletes = (
                    distributed_update_apply(
                        update_ds, table, updates.output_schema,
                        num_partitions=update_num_partitions,
                        ray_remote_args=ray_remote_args,
                        base_snapshot_id=(
                            base_snapshot.id
                            if base_snapshot is not None else None
                        ),
                        materialize_before_routing=(
                            materialize_matched_before_routing
                        ),
                    )
                )
            if matched_deletes is not None:
                delete_ds = matched_deletes
                delete_num_partitions = update_num_partitions
            commit_messages.extend(update_msgs)

        if delete_ds is not None:
            delete_msgs, num_deleted = distributed_delete_apply(
                delete_ds, table,
                num_partitions=delete_num_partitions,
                ray_remote_args=ray_remote_args,
                base_snapshot_id=(
                    base_snapshot.id
                    if base_snapshot is not None else None
                ),
                materialize_before_routing=(
                    materialize_matched_before_routing
                ),
            )
            commit_messages.extend(delete_msgs)

        if insert_ds is not None:
            insert_msgs = distributed_write_collect_msgs(
                insert_ds, table,
                ray_remote_args=ray_remote_args, concurrency=concurrency,
            )
            commit_messages.extend(insert_msgs)
            num_inserted = sum(message.new_files_row_count() for message in insert_msgs)

        all_msgs: list = list(commit_messages)
        if all_msgs:
            if self_merge_update and update_msgs:
                from pypaimon.ray.row_id_conflict_rewriter import (
                    commit_updates_with_compaction_retry,
                )
                commit_updates_with_compaction_retry(
                    table,
                    update_msgs,
                    delete_msgs + insert_msgs,
                    num_partitions=num_partitions,
                    ray_remote_args=ray_remote_args,
                )
            else:
                table_commit = None
                try:
                    table_commit = table.new_batch_write_builder().new_commit()
                    table_commit.commit(all_msgs)
                finally:
                    if table_commit is not None:
                        try:
                            table_commit.close()
                        except Exception as close_error:
                            logger.warning(
                                "Failed to close merge_into commit: %s",
                                close_error,
                                exc_info=close_error,
                            )
    except Exception as e:
        _reraise_inner(e)

    # num_matched = rows that passed a matched condition and changed
    return {
        "num_matched": num_updated + num_deleted,
        "num_inserted": num_inserted,
        "num_unchanged": 0,
    }


def _estimate_merge_input_size_bytes(
    source_ds,
    ctx: "_PrepareCtx",
) -> Optional[int]:
    if ctx.is_self_merge:
        return None
    return _estimate_dataset_size_bytes(source_ds)


def _is_target_empty(snapshot) -> bool:
    return snapshot is None or snapshot.total_record_count == 0


def _require_ray_join() -> None:
    import ray
    from packaging.version import parse

    if parse(ray.__version__) < parse("2.50.0"):
        raise RuntimeError(
            f"this Ray operation requires ray>=2.50; "
            f"installed ray is {ray.__version__}."
        )


def _reraise_inner(err: BaseException) -> None:
    """Unwrap only RayTaskError layers and preserve ordinary exception chains."""
    try:
        from ray.exceptions import RayTaskError, UserCodeException
    except ImportError:
        raise err

    inner = err
    while isinstance(inner, RayTaskError):
        cause = getattr(inner, "cause", None)
        # Ray Data sometimes ships only a generic UDF error as the cause.
        # The outer task error still carries the actual worker traceback.
        if cause is None or cause is inner or isinstance(cause, UserCodeException):
            break
        inner = cause
    if inner is err:
        raise err
    if getattr(inner, "__cause__", None) is not None:
        raise inner
    raise inner from err


def _normalize_source(
    source: Any,
    catalog_options: Dict[str, str],
    source_snapshot_id: Optional[int] = None,
    projection: Optional[List[str]] = None,
):
    import ray.data

    if isinstance(source, ray.data.Dataset):
        return source
    if isinstance(source, str):
        from pypaimon.ray.ray_paimon import read_paimon
        read_kwargs = {}
        if source_snapshot_id is not None:
            read_kwargs["snapshot_id"] = source_snapshot_id
        if projection is not None:
            read_kwargs["projection"] = projection
        return read_paimon(source, catalog_options, _for_merge=True, **read_kwargs)
    if isinstance(source, pa.Table):
        return ray.data.from_arrow(source)
    try:
        import pandas as pd
    except ImportError:
        pd = None
    if pd is not None and isinstance(source, pd.DataFrame):
        return ray.data.from_pandas(source)
    raise TypeError(
        "source must be a ray.data.Dataset, a Paimon table identifier string, "
        f"a pyarrow.Table, or a pandas.DataFrame; got {type(source).__name__}."
    )


def _has_upstream_join_or_shuffle(dataset) -> bool:
    """Best-effort check for a lazy source join or shuffle."""
    try:
        logical_plan = getattr(dataset, "_logical_plan", None)
        operator = getattr(logical_plan, "dag", None)
        pending = [operator] if operator is not None else []
        visited = set()
        while pending:
            operator = pending.pop()
            if id(operator) in visited:
                continue
            visited.add(id(operator))
            operator_name = type(operator).__name__
            if operator_name in {
                "Aggregate", "Join", "RandomShuffle", "Sort",
            }:
                return True
            if operator_name == "Repartition":
                shuffle = getattr(
                    operator, "shuffle", getattr(operator, "_shuffle", False)
                )
                if shuffle:
                    return True
            pending.extend(getattr(operator, "input_dependencies", ()))
    except Exception:
        pass
    return False


def _source_schema_or_raise(source_ds):
    """Get source schema; refuse to proceed if Ray can't tell us the columns."""
    schema = source_ds.schema()
    if schema is None:
        raise ValueError(
            "merge_into could not infer the source schema; pass a "
            "ray.data.Dataset that has been materialized (e.g. via "
            ".materialize()) or constructed from pyarrow/pandas."
        )
    return schema
