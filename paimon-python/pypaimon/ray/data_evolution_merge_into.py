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
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pyarrow as pa

from pypaimon.common.predicate import Predicate
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.ray.data_evolution_merge_join import (
    _resolve_matched_num_partitions,
    build_matched_delete_ds,
    build_matched_update_ds,
    build_not_matched_insert_ds,
    build_self_merge_delete_ds,
    _SelfMergeUpdatePlan,
    build_self_merge_update_plan,
    distributed_delete_apply,
    distributed_self_merge_update_apply,
    distributed_update_apply,
    distributed_write_collect_msgs,
)
from pypaimon.write.merge_inputs import _normalize_on, _prepare_clauses, _validate_source_columns
from pypaimon.write.merge_types import OnSpec, WhenMatched, WhenNotMatched
from pypaimon.write.update_validation import check_update_access
from pypaimon.ray.partitioning import (
    _default_hash_shuffle_parallelism,
    _estimate_dataset_size_bytes,
    _resolve_num_partitions,
)

__all__ = ["merge_into", "WhenMatched", "WhenNotMatched"]

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _PrepareCtx:
    """Bag of values _prepare hands to _build_datasets."""
    target_on_cols: List[str]
    source_on_cols: List[str]
    plan: Any
    full_pa_schema: pa.Schema
    catalog_options: Dict[str, str]
    is_self_merge: bool = False
    self_merge_scan_predicate: Optional[Predicate] = None
    read_columns: Tuple[str, ...] = ()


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

    table, source_ds, matched_specs, not_matched_specs, ctx = _prepare(
        target, source, catalog_options,
        list(when_matched), list(when_not_matched), on,
        read_columns,
    )
    materialize_matched_before_routing = (
        _has_upstream_join_or_shuffle(source_ds)
    )
    base_snapshot = table.latest_snapshot()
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

    update_ds, delete_ds, insert_ds, update_cols_union = _build_datasets(
        table, target, source_ds, matched_specs, not_matched_specs,
        ctx, base_snapshot, source_num_partitions, ray_remote_args,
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
        table, update_ds, delete_ds, insert_ds, update_cols_union,
        base_snapshot, source_num_partitions,
        ray_remote_args, concurrency,
        update_num_partitions=update_num_partitions,
        delete_num_partitions=delete_num_partitions,
        materialize_matched_before_routing=materialize_matched_before_routing,
    )


def _prepare(
    target, source, catalog_options, when_matched, when_not_matched, on,
    read_columns=None,
):
    target_on_cols, source_on_cols = _normalize_on(on)

    from pypaimon.catalog.catalog_factory import CatalogFactory

    catalog = CatalogFactory.create(catalog_options)
    table = catalog.get_table(target)
    check_update_access(table)
    if not table.options.data_evolution_enabled():
        raise ValueError(
            f"merge_into requires 'data-evolution.enabled' = 'true' on '{target}'."
        )
    if not table.options.row_tracking_enabled():
        raise ValueError(
            f"merge_into requires 'row-tracking.enabled' = 'true' on '{target}'."
        )
    if any(c.delete for c in when_matched) and not (
        table.options.deletion_vectors_enabled(False)
    ):
        raise ValueError(
            f"merge_into DELETE requires 'deletion-vectors.enabled' = "
            f"'true' on '{target}'."
        )

    full_target_field_names = list(table.field_names)
    is_self_merge = _is_self_merge(target, source, target_on_cols, source_on_cols)
    matched_specs, not_matched_specs = _prepare_clauses(
        table, when_matched, when_not_matched, target_on_cols, source_on_cols, is_self_merge,
    )
    read_columns = tuple(dict.fromkeys(read_columns or ()))
    has_callable = any(
        callable(value) and not isinstance(value, type)
        for clause in matched_specs
        for value in clause.spec.values()
    )
    if read_columns and not has_callable:
        raise ValueError("read_columns requires a callable SET value.")
    if has_callable:
        for col in read_columns:
            if col not in full_target_field_names:
                raise ValueError(
                    f"Read column {col!r} is not in target '{target}'."
                )

    # Ray may execute the source pipeline to discover its schema.
    source_ds = source_table = source_names = None
    if not is_self_merge:
        if isinstance(source, str):
            source_table = catalog.get_table(source)
            check_update_access(source_table)
            source_names = list(source_table.field_names)
        else:
            source_ds = _normalize_source(source, catalog_options)
            source_names = list(_source_schema_or_raise(source_ds).names)
    _validate_source_columns(table, source_names, source_on_cols, matched_specs, not_matched_specs)

    from pypaimon.schema.data_types import PyarrowFieldParser
    full_pa_schema = PyarrowFieldParser.from_paimon_schema(table.fields)
    transforms = table._write.merge_transforms()
    plan = transforms.plan_merge(
        full_pa_schema, source_names, dict(zip(target_on_cols, source_on_cols)),
        matched_specs, not_matched_specs, read_columns,
    )
    if source_table is not None:
        snapshot = source_table.latest_snapshot()
        source_ds = _normalize_source(
            source, catalog_options, source_snapshot_id=snapshot.id if snapshot is not None else None,
            projection=plan.source_projection,
        )

    ctx = _PrepareCtx(
        target_on_cols=target_on_cols,
        source_on_cols=source_on_cols,
        plan=plan,
        full_pa_schema=full_pa_schema,
        catalog_options=catalog_options,
        is_self_merge=is_self_merge,
        self_merge_scan_predicate=(
            transforms.scan_predicate(plan, table.fields)
            if is_self_merge and table.options.data_evolution_merge_into_file_pruning() else None
        ),
        read_columns=read_columns,
    )
    return table, source_ds, matched_specs, not_matched_specs, ctx


def _is_self_merge(target, source, target_on_cols, source_on_cols) -> bool:
    from pypaimon.table.special_fields import SpecialFields
    row_id_name = SpecialFields.ROW_ID.name
    return (isinstance(source, str)
            and source == target
            and target_on_cols == [row_id_name]
            and source_on_cols == [row_id_name])


def _build_datasets(
    table, target, source_ds, matched_specs, not_matched_specs,
    ctx: "_PrepareCtx", base_snapshot, source_num_partitions, ray_remote_args,
    requested_num_partitions: Optional[int] = None,
    estimated_size_bytes: Optional[int] = None,
):
    # Pin every target read to base_snapshot so all branches see the same
    # snapshot the caller observed; otherwise concurrent commits in between
    # would mix data from different snapshots.
    base_snapshot_id = base_snapshot.id if base_snapshot is not None else None

    update_ds = None
    delete_ds = None
    insert_ds = None
    plan = ctx.plan
    target_empty = _is_target_empty(base_snapshot)
    update_cols_union = [] if target_empty else plan.update_columns
    transforms = table._write.merge_transforms()

    if ctx.is_self_merge:
        if matched_specs and not target_empty:
            if update_cols_union:
                update_ds = build_self_merge_update_plan(
                    table=table,
                    clauses=matched_specs,
                    target_pa_schema=ctx.full_pa_schema,
                    update_cols=update_cols_union,
                    projection=plan.update_target,
                    snapshot_id=base_snapshot_id,
                    scan_predicate=ctx.self_merge_scan_predicate,
                    read_columns=ctx.read_columns,
                )
            if plan.delete_target is not None:
                delete_ds = build_self_merge_delete_ds(
                    target_identifier=target,
                    clauses=matched_specs,
                    catalog_options=ctx.catalog_options,
                    projection=plan.delete_target,
                    snapshot_id=base_snapshot_id,
                    scan_predicate=ctx.self_merge_scan_predicate,
                    ray_remote_args=ray_remote_args,
                    transforms=transforms,
                )
        return update_ds, delete_ds, insert_ds, update_cols_union

    # Mirror Spark: matched/not-matched run as two independent joins
    # (inner / left_anti). One unified left_outer join would force
    # joined.materialize() to feed both branches, which can OOM on large merges.
    if matched_specs and not target_empty:
        if update_cols_union:
            update_ds = build_matched_update_ds(
                target_identifier=target,
                source_ds=source_ds,
                target_on=ctx.target_on_cols,
                source_on=ctx.source_on_cols,
                clauses=matched_specs,
                projection=plan.update_target,
                source_cols=plan.update_source,
                target_pa_schema=ctx.full_pa_schema,
                update_cols=update_cols_union,
                catalog_options=ctx.catalog_options,
                num_partitions=requested_num_partitions,
                estimated_size_bytes=estimated_size_bytes,
                snapshot_id=base_snapshot_id,
                ray_remote_args=ray_remote_args,
                transforms=transforms,
            )
        if plan.delete_target is not None:
            delete_ds = build_matched_delete_ds(
                target_identifier=target,
                source_ds=source_ds,
                target_on=ctx.target_on_cols,
                source_on=ctx.source_on_cols,
                clauses=matched_specs,
                projection=plan.delete_target,
                source_cols=plan.delete_source,
                catalog_options=ctx.catalog_options,
                num_partitions=requested_num_partitions,
                estimated_size_bytes=estimated_size_bytes,
                snapshot_id=base_snapshot_id,
                ray_remote_args=ray_remote_args,
                transforms=transforms,
            )

    if not_matched_specs:
        insert_ds = build_not_matched_insert_ds(
            target_identifier=target,
            source_ds=source_ds,
            target_on=ctx.target_on_cols,
            source_on=ctx.source_on_cols,
            clauses=not_matched_specs,
            source_cols=plan.insert_source,
            target_field_names=ctx.full_pa_schema.names,
            target_pa_schema=ctx.full_pa_schema,
            catalog_options=ctx.catalog_options,
            num_partitions=source_num_partitions,
            snapshot_id=base_snapshot_id,
            target_empty=target_empty,
            ray_remote_args=ray_remote_args,
            transforms=transforms,
        )

    return update_ds, delete_ds, insert_ds, update_cols_union


def _execute_and_commit(
    table, update_ds, delete_ds, insert_ds, update_cols_union,
    base_snapshot, num_partitions,
    ray_remote_args, concurrency,
    update_num_partitions=None,
    delete_num_partitions=None,
    materialize_matched_before_routing=False,
):
    collect_action_row_ids = update_ds is not None and delete_ds is not None
    commit_messages: list = []

    update_msgs: list = []
    num_updated = 0
    update_row_ids = []
    delete_msgs: list = []
    num_deleted = 0
    delete_row_ids = []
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
                update_msgs, num_updated, update_row_ids = (
                    distributed_self_merge_update_apply(
                        update_ds,
                        num_partitions=update_num_partitions,
                        ray_remote_args=ray_remote_args,
                        collect_row_ids=collect_action_row_ids,
                    )
                )
            else:
                update_msgs, num_updated, update_row_ids = (
                    distributed_update_apply(
                        update_ds, table, update_cols_union,
                        num_partitions=update_num_partitions,
                        ray_remote_args=ray_remote_args,
                        base_snapshot_id=(
                            base_snapshot.id
                            if base_snapshot is not None else None
                        ),
                        collect_row_ids=collect_action_row_ids,
                        materialize_before_routing=(
                            materialize_matched_before_routing
                        ),
                    )
                )
            commit_messages.extend(update_msgs)

        if delete_ds is not None:
            delete_msgs, num_deleted, delete_row_ids = distributed_delete_apply(
                delete_ds, table,
                num_partitions=delete_num_partitions,
                ray_remote_args=ray_remote_args,
                base_snapshot_id=(
                    base_snapshot.id
                    if base_snapshot is not None else None
                ),
                collect_row_ids=collect_action_row_ids,
                materialize_before_routing=(
                    materialize_matched_before_routing
                ),
            )
            commit_messages.extend(delete_msgs)

        if collect_action_row_ids:
            _validate_disjoint_action_row_ids(update_row_ids, delete_row_ids)

        if insert_ds is not None:
            insert_msgs = distributed_write_collect_msgs(
                insert_ds, table,
                ray_remote_args=ray_remote_args, concurrency=concurrency,
            )
            commit_messages.extend(insert_msgs)
            num_inserted = sum(
                f.row_count
                for m in insert_msgs
                for f in m.written_files()
                if not DataFileMeta.is_blob_file(f.file_name)
                and not DataFileMeta.is_vector_file(f.file_name)
            )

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
        from ray.exceptions import RayTaskError
    except ImportError:
        raise err

    inner = err
    while isinstance(inner, RayTaskError):
        cause = getattr(inner, "cause", None)
        if cause is None or cause is inner:
            break
        inner = cause
    if inner is err:
        raise err
    if getattr(inner, "__cause__", None) is not None:
        raise inner
    raise inner from err


def _validate_disjoint_action_row_ids(update_row_ids, delete_row_ids) -> None:
    import pyarrow.compute as pc

    chunks = []
    for ids in (update_row_ids, delete_row_ids):
        chunks.extend(ids.chunks if isinstance(ids, pa.ChunkedArray) else [pa.array(ids, type=pa.int64())])
    actions = pa.chunked_array(chunks, type=pa.int64())
    if pc.count_distinct(actions).as_py() != len(actions):
        raise ValueError(
            "MERGE matched multiple source rows to the same target "
            "_ROW_ID. Deduplicate the source before merging."
        )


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
