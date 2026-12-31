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

"""Plan Ray writes, schedule groups and collect worker commit messages."""

import traceback
from typing import TYPE_CHECKING, Any, Dict, Optional

import pyarrow as pa

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.execution.common.write import require_format_columns
from pypaimon.ray.write_schema import _cast_to_table_schema
from pypaimon.common.read_projection import table_arrow_schema
from pypaimon.table.table import Table

if TYPE_CHECKING:
    from pypaimon.ray.datasink import PaimonWriteResult

POSTPONE_BATCH_WRITE_FIXED_BUCKET: ConfigOption[bool] = ConfigOption(
    "postpone.batch-write-fixed-bucket", bool, default_value=True,
    description="Whether to write data into fixed buckets for batch writes to a postpone bucket table.")


def _write_ray(writer, dataset, overwrite=False, concurrency=None, ray_remote_args=None,
               hash_fixed_precluster='auto', static_partition=None):
    """Share Ray coordination without constructing another local data writer."""
    overwrite_partition = writer.static_partition if static_partition is None else static_partition
    return write_paimon_dataset(
        dataset, writer.table, overwrite=overwrite, static_partition=overwrite_partition,
        concurrency=concurrency, ray_remote_args=ray_remote_args,
        hash_fixed_precluster=hash_fixed_precluster,
        **writer._distributed_write_options(overwrite=overwrite or overwrite_partition is not None))


def write_paimon_dataset(
    dataset,
    table,
    *,
    overwrite: bool = False,
    static_partition: Optional[Dict[str, Any]] = None,
    concurrency: Optional[int] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
    hash_fixed_precluster: str = "auto",
    postpone_bucket_planner=None,
    postpone_bucket_plan=None,
) -> Optional["PaimonWriteResult"]:
    """Write a Ray Dataset through the safe path for the table's bucket mode."""
    from pypaimon.ray.shuffle import (
        HASH_FIXED_PRECLUSTER_MAP_GROUPS,
        validate_precluster_mode,
        HASH_FIXED_PRECLUSTER_OFF,
        maybe_apply_repartition,
    )
    from pypaimon.table.bucket_mode import BucketMode
    from pypaimon.ray.datasink import PaimonDatasink

    validate_precluster_mode(hash_fixed_precluster)
    mode = BucketMode.from_table(table)
    postpone = mode == BucketMode.POSTPONE_MODE and (
        postpone_bucket_plan is not None or postpone_bucket_planner is not None or (
            table.options.get(POSTPONE_BATCH_WRITE_FIXED_BUCKET)
            and hash_fixed_precluster != HASH_FIXED_PRECLUSTER_OFF))
    group_keys = (mode == BucketMode.HASH_FIXED and getattr(table, "is_primary_key_table", False)
                  and hash_fixed_precluster == HASH_FIXED_PRECLUSTER_MAP_GROUPS)
    if postpone or group_keys:
        options = {}
        if postpone:
            # A caller-supplied plan is complete, including when it is empty.
            # The router rejects missing partitions just like a local writer.
            plan = postpone_bucket_plan
            if plan is None:
                planner = postpone_bucket_planner
                if planner is None:
                    planner = table._write.create_postpone_bucket_planner(
                        table, overwrite=overwrite or static_partition is not None)
                plan = planner.current_plan()
                if table.partition_keys or not len(plan):
                    dataset, stats = _collect_partition_stats(dataset, planner, table)
                    plan = planner.plan(stats)
            options = dict(bucket_router=table._write.create_input_router(table, plan), postpone_bucket_plan=plan)
        return _write_primary_key_groups(
            dataset, table, overwrite=overwrite, static_partition=static_partition,
            concurrency=concurrency, ray_remote_args=ray_remote_args, **options)

    dataset = maybe_apply_repartition(dataset, table, hash_fixed_precluster)
    datasink = PaimonDatasink(
        table,
        overwrite=overwrite,
        static_partition=static_partition,
    )
    if table._table_type_name == Table.FORMAT_TABLE and datasink._is_overwrite():
        # Ray may go directly to on_write_complete([]) for a filtered dataset.
        # Use its known schema without executing a lazy source a second time.
        schema = dataset.schema(fetch_if_missing=False)
        if schema is not None and isinstance(schema.names, (list, tuple)):
            require_format_columns(table, schema.names)
    dataset.write_datasink(
        datasink,
        concurrency=concurrency,
        ray_remote_args=ray_remote_args,
    )
    return datasink.commit_result


def _ray_map_kwargs(method, concurrency, ray_remote_args, **kwargs):
    import inspect

    if concurrency is not None:
        concurrency_param = inspect.signature(
            method
        ).parameters.get("concurrency")
        if (
            concurrency_param is not None
            and concurrency_param.kind != inspect.Parameter.VAR_KEYWORD
        ):
            kwargs["concurrency"] = concurrency
        else:
            from ray.data._internal.compute import TaskPoolStrategy
            kwargs["compute"] = TaskPoolStrategy(size=concurrency)
    if ray_remote_args:
        kwargs.update(ray_remote_args)
    return kwargs


def _consume_write_results(
    results,
    coordinator,
    message_col,
    error_col=None,
) -> Optional["PaimonWriteResult"]:
    import pickle

    write_returns = []
    errors = []
    try:
        for batch in results.iter_batches(batch_format="pyarrow"):
            messages = batch.column(message_col).to_pylist()
            batch_errors = (
                batch.column(error_col).to_pylist()
                if error_col is not None else [None] * len(messages)
            )
            for blob, error in zip(messages, batch_errors):
                commit_messages = pickle.loads(blob)
                write_returns.append(commit_messages)
                if error is not None:
                    errors.append(error)
        if errors:
            raise RuntimeError(
                "One or more Ray write tasks failed:\n{}".format(
                    "\n".join(errors)
                )
            )
        coordinator.on_write_complete(write_returns)
        return coordinator.commit_result
    except Exception as error:
        coordinator.on_write_failed(error)
        raise


def _collect_partition_stats(dataset, planner, table):
    materialized = dataset.materialize()
    schema = table_arrow_schema(table, runtime=True)
    stats_schema = planner.statistics_schema()

    def statistics(batch):
        stats = planner.input_statistics(_cast_to_table_schema(batch, schema))
        # Ray requires unique names, including when a partition is named row_count.
        return pa.Table.from_arrays(stats.columns, names=[str(i) for i in range(stats.num_columns)])

    partials = materialized.map_batches(statistics, batch_format="pyarrow", zero_copy_batch=True)
    batches = (pa.RecordBatch.from_arrays(batch.columns, schema=stats_schema)
               for part in partials.iter_batches(batch_format="pyarrow") for batch in part.to_batches())
    return materialized, pa.RecordBatchReader.from_batches(stats_schema, batches)


def _write_primary_key_groups(
    dataset,
    table,
    *,
    overwrite: bool,
    static_partition: Optional[Dict[str, Any]],
    concurrency: Optional[int],
    ray_remote_args: Optional[Dict[str, Any]],
    bucket_router=None,
    postpone_bucket_plan=None,
) -> Optional["PaimonWriteResult"]:
    import pickle

    from pypaimon.ray.shuffle import _group_by_partition_bucket
    from pypaimon.ray.datasink import PaimonDatasink

    grouped, bucket_col = _group_by_partition_bucket(
        dataset, table, router=bucket_router
    )
    message_col = "__paimon_commit_messages__"
    error_col = "__paimon_write_error__"

    # Keep the writer inside the group UDF. Ray may split the UDF output
    # into multiple blocks, so only serialized commit messages leave it.
    def _write_group(group: pa.Table) -> pa.Table:
        if group.num_rows == 0:
            return pa.table({
                message_col: pa.array([], type=pa.binary()),
                error_col: pa.array([], type=pa.string()),
            })

        rows = group.drop_columns([bucket_col])
        worker_sink = PaimonDatasink(
            table,
            overwrite=overwrite,
            static_partition=static_partition,
            postpone_bucket_plan=postpone_bucket_plan,
        )
        try:
            commit_messages = worker_sink.write([rows], None)
            error = None
        except Exception:
            commit_messages = []
            error = traceback.format_exc()
        return pa.table({
            message_col: pa.array(
                [pickle.dumps(commit_messages)], type=pa.binary()
            ),
            error_col: pa.array([error], type=pa.string()),
        })

    map_kwargs = _ray_map_kwargs(
        grouped.map_groups,
        concurrency,
        ray_remote_args,
        batch_format="pyarrow",
    )

    messages = grouped.map_groups(_write_group, **map_kwargs)
    coordinator = PaimonDatasink(
        table,
        overwrite=overwrite,
        static_partition=static_partition,
    )
    coordinator.on_write_start()
    return _consume_write_results(
        messages, coordinator, message_col, error_col
    )
