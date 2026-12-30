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

"""
Module to write a Paimon table from a Ray Dataset, by using the Ray Datasink API.
"""

import logging
import traceback
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional

from ray.data.datasource.datasink import Datasink

from ray.util.annotations import DeveloperAPI
from ray.data.block import BlockAccessor, Block
from ray.data._internal.execution.interfaces import TaskContext
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.schema.arrow_schema import arrow_schemas_compatible, read_arrow_schema
from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.write.commit_callback import CommitCallback

if TYPE_CHECKING:
    from pypaimon.table.table import Table
    from pypaimon.table.sink import BatchCommitMessage, BatchWriteBuilder

logger = logging.getLogger(__name__)


POSTPONE_BATCH_WRITE_FIXED_BUCKET: ConfigOption[bool] = ConfigOption(
    "postpone.batch-write-fixed-bucket", bool, default_value=True,
    description="Whether to write data into fixed buckets for batch writes to a postpone bucket table.")


@dataclass(frozen=True)
class PaimonWriteResult:
    """Metadata reported by the exact coordinator commit."""

    row_count: int
    snapshot_id: int


class _SnapshotIdRecorder(CommitCallback):

    def __init__(self):
        self.snapshot_id = None

    def call(self, context):
        self.snapshot_id = context.snapshot.id


class _TaskCommitMessages(list):
    """Commit messages plus the logical rows written by one Ray task."""

    def __init__(self, messages=(), row_count=0):
        super().__init__(messages)
        self.row_count = row_count


def _is_list_like(data_type):
    return (pa.types.is_list(data_type) or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type))


def _is_convertible(source, target) -> bool:
    """Whether the types can hold the same value, leaving lossy values to the cast."""
    types = pa.types
    if source == target or types.is_null(source):
        return True
    if _is_list_like(source) and _is_list_like(target):
        return _is_convertible(source.value_type, target.value_type)
    if types.is_struct(source) and types.is_struct(target):
        return ([field.name for field in source] == [field.name for field in target]
                and all(_is_convertible(s.type, t.type) for s, t in zip(source, target)))
    if types.is_timestamp(source):
        if types.is_timestamp(target):
            return (source.tz is None) == (target.tz is None)
        return source.tz is None and types.is_date32(target)
    return any(all(any(check(t) for check in family) for t in (source, target)) for family in (
        (types.is_integer, types.is_floating),
        (types.is_decimal,),
        (types.is_time,),
        (types.is_string, types.is_large_string),
        (types.is_binary, types.is_large_binary),
    ))


def _is_exact(source, result) -> bool:
    """Detect the rounding that Arrow's safe cast allows, e.g. DOUBLE to FLOAT."""
    if source.type == result.type or pa.types.is_null(source.type):
        return True
    if _is_list_like(source.type):
        return _is_exact(pc.list_flatten(source), pc.list_flatten(result))
    if pa.types.is_struct(source.type):
        return all(_is_exact(pc.struct_field(source, [i]), pc.struct_field(result, [i]))
                   for i in range(source.type.num_fields))
    if not (pa.types.is_floating(source.type) or pa.types.is_date32(result.type)):
        return True
    same = pc.equal(cast_arrow(result, source.type), source)
    if pa.types.is_floating(source.type):
        same = pc.or_(same, pc.is_nan(source))
    return pc.all(same).as_py() is not False


def _tensor_to_list(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """Expose the list storage of Ray's one-dimensional tensor columns."""
    data_type = column.type
    if not isinstance(data_type, pa.BaseExtensionType):
        return column
    # Variable-shaped tensor types report the rank as ndim, fixed-shape ones as shape.
    if getattr(data_type, 'ndim', None) != 1 and len(getattr(data_type, 'shape', ())) != 1:
        return column
    storage = pa.chunked_array([chunk.storage for chunk in column.chunks], type=data_type.storage_type)
    return pc.struct_field(storage, 'data') if pa.types.is_struct(storage.type) else storage


def _cast_to_table_schema(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Restore the table's column types, which Ray re-infers from Python and NumPy values.

    Only exact conversions apply. Any other column stays as it is, so that the
    writer's schema check still rejects it.
    """
    for i, field in enumerate(table.schema):
        if field.name not in target_schema.names:
            continue
        target = target_schema.field(field.name).with_nullable(field.nullable)
        if arrow_schemas_compatible(pa.schema([field]), pa.schema([target]), check_nested_nullability=False):
            continue
        source = _tensor_to_list(table.column(i))
        if not _is_convertible(source.type, target.type):
            continue
        try:
            result = cast_arrow(source, target.type)
            exact = _is_exact(source, result)
        except pa.ArrowException as error:
            exact, reason = False, error
        else:
            reason = "values would be rounded"
        if exact:
            table = table.set_column(i, field.with_type(target.type), result)
        else:
            logger.warning("Column '%s' cannot be converted exactly from %s to %s: %s",
                           field.name, field.type, target.type, reason)
    return table


# Python 3.8 / Ray 2.10: Datasink is not subscriptable at runtime
try:
    _DatasinkBase = Datasink[List["BatchCommitMessage"]]
except TypeError:
    _DatasinkBase = Datasink


@DeveloperAPI
class PaimonDatasink(_DatasinkBase):
    def __init__(
        self,
        table: "Table",
        overwrite: bool = False,
        static_partition: Optional[Dict[str, Any]] = None,
        postpone_bucket_plan=None,
    ):
        self.table = table
        self.overwrite = overwrite
        self.static_partition = static_partition
        self._postpone_bucket_plan = postpone_bucket_plan
        self._table_name = table.identifier.get_full_name()
        self._writer_builder: Optional["BatchWriteBuilder"] = None
        self.commit_result: Optional[PaimonWriteResult] = None

    def _is_overwrite(self) -> bool:
        return self.overwrite or self.static_partition is not None

    def __getstate__(self) -> dict:
        state = self.__dict__.copy()
        return state

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)
        writer_builder = getattr(self, '_writer_builder', None)
        if writer_builder is not None and not hasattr(writer_builder, 'table'):
            self._writer_builder = None
        if not hasattr(self, '_table_name'):
            self._table_name = self.table.identifier.get_full_name()
        if not hasattr(self, 'static_partition'):
            self.static_partition = None
        if not hasattr(self, '_postpone_bucket_plan'):
            self._postpone_bucket_plan = None

    def on_write_start(self, schema=None) -> None:
        logger.info(f"Starting write job for table {self._table_name}")

        self._writer_builder = self.table.new_batch_write_builder()
        if schema is not None:
            self._writer_builder.validate_input_columns(schema.names)
        if self._is_overwrite():
            self._writer_builder = self._writer_builder.overwrite(self.static_partition)

    def write(
        self,
        blocks: Iterable[Block],
        ctx: TaskContext,
    ) -> List["BatchCommitMessage"]:
        commit_messages_list: List["BatchCommitMessage"] = []
        row_count = 0
        table_write = None

        try:
            # Keep the driver's commit user across tasks. Postpone writers need the worker's bucket plan.
            writer_builder = self._writer_builder if self._postpone_bucket_plan is None else None
            if writer_builder is None:
                writer_builder = (self.table.new_postpone_fixed_bucket_write_builder()
                                  if self._postpone_bucket_plan is not None
                                  else self.table.new_batch_write_builder())
                if self._is_overwrite():
                    writer_builder = writer_builder.overwrite(self.static_partition)
                if self._postpone_bucket_plan is not None:
                    writer_builder.with_bucket_plan(self._postpone_bucket_plan)
            table_write = writer_builder.new_write()
            table_write.prepare_for_task()

            target_pa_schema = read_arrow_schema(self.table.fields)

            for block in blocks:
                block_arrow: pa.Table = BlockAccessor.for_block(block).to_arrow()

                if block_arrow.num_rows == 0:
                    if block_arrow.num_columns:
                        writer_builder.validate_input_columns(block_arrow.column_names)
                    continue
                row_count += block_arrow.num_rows

                block_arrow = _cast_to_table_schema(block_arrow, target_pa_schema)

                table_write.write_arrow(block_arrow)

            commit_messages = table_write.prepare_commit()
            commit_messages_list.extend(commit_messages)

            table_write.close()
            table_write = None
            return _TaskCommitMessages(commit_messages_list, row_count)
        except Exception:
            if table_write is not None:
                try:
                    table_write.abort()
                except Exception as abort_error:
                    logger.warning(
                        f"Error aborting worker-side table_write: {abort_error}",
                        exc_info=abort_error
                    )
            # prepare_commit has handed these files off, but a failed close
            # prevents this worker from returning them to the coordinator.
            # Never delete files from CommitMessage on failure.
            # A commit can succeed even when its response raises an exception.
            raise

    @staticmethod
    def _extract_write_returns(write_result: Any):
        """Normalize WriteResult.write_returns (Ray 2.44+) vs list of returns
        (older Ray) into a list of per-task commit-message lists."""
        if hasattr(write_result, "write_returns"):
            return write_result.write_returns
        if isinstance(write_result, list):
            return write_result
        raise TypeError(
            f"Unexpected write_result type {type(write_result).__name__}: "
            "expected object with .write_returns or list of commit message "
            "lists. Refusing to proceed to avoid silent data loss."
        )

    @staticmethod
    def _extract_row_count(write_result: Any, write_returns) -> int:
        if hasattr(write_result, "num_rows"):
            return int(write_result.num_rows)
        return sum(
            int(getattr(messages, "row_count", 0))
            for messages in write_returns
        )

    def on_write_complete(
        self, write_result: Any
    ):
        table_commit = None
        try:
            write_returns = self._extract_write_returns(write_result)
            from pypaimon.write.table_commit import messages_for_commit
            messages = messages_for_commit(self.table, (msg for batch in write_returns for msg in batch))

            if not messages and not self._is_overwrite():
                logger.info("No data to commit (all commit messages are empty)")
                return

            # Ray does not call on_write_start when the input has no blocks.
            if self._writer_builder is None:
                self.on_write_start()

            logger.info(
                f"Committing {len(messages)} commit messages "
                f"for table {self._table_name}"
            )

            table_commit = self._writer_builder.new_commit()
            recorder = _SnapshotIdRecorder()
            # Only snapshot-producing commits report a snapshot ID.
            from pypaimon.table.table import Table
            if (self.table._table_type_name != Table.FORMAT_TABLE
                    and hasattr(table_commit, "add_commit_callback")):
                table_commit.add_commit_callback(recorder)
            table_commit.commit(messages)
            if recorder.snapshot_id is not None:
                self.commit_result = PaimonWriteResult(
                    row_count=self._extract_row_count(
                        write_result, write_returns),
                    snapshot_id=recorder.snapshot_id,
                )

            logger.info(f"Successfully committed write job for table {self._table_name}")
        except Exception as e:
            logger.error(
                f"Error committing write job for table {self._table_name}: {e}",
                exc_info=e
            )
            raise
        finally:
            if table_commit is not None:
                try:
                    table_commit.close()
                except Exception as e:
                    logger.warning(
                        f"Error closing table_commit: {e}",
                        exc_info=e
                    )

    def on_write_failed(self, error: Exception) -> None:
        logger.error(
            f"Write job failed for table {self._table_name}. Error: {error}",
            exc_info=error
        )
        # Do not abort files returned by completed write tasks. Ray or an outer
        # scheduler may replay those commit messages in another attempt.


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
) -> Optional[PaimonWriteResult]:
    """Write a Ray Dataset through the safe path for the table's bucket mode."""
    from pypaimon.ray.shuffle import (
        HASH_FIXED_PRECLUSTER_MAP_GROUPS,
        HASH_FIXED_PRECLUSTER_MODES,
        HASH_FIXED_PRECLUSTER_OFF,
        maybe_apply_repartition,
    )
    from pypaimon.table.bucket_mode import BucketMode

    if hash_fixed_precluster not in HASH_FIXED_PRECLUSTER_MODES:
        raise ValueError(
            "hash_fixed_precluster must be one of {}, got {!r}".format(
                sorted(HASH_FIXED_PRECLUSTER_MODES),
                hash_fixed_precluster,
            )
        )

    if (
        BucketMode.from_table(table) == BucketMode.POSTPONE_MODE
        and (
            postpone_bucket_planner is not None
            or (
                table.options.get(POSTPONE_BATCH_WRITE_FIXED_BUCKET)
                and hash_fixed_precluster != HASH_FIXED_PRECLUSTER_OFF
            )
        )
    ):
        from pypaimon.write.input_adapter import create_input_router, create_postpone_bucket_planner

        planner = (
            postpone_bucket_planner
            if postpone_bucket_planner is not None
            else create_postpone_bucket_planner(
                table, known_num_buckets={}
                if overwrite or static_partition is not None else None)
        )
        plan = planner.current_plan()
        if table.partition_keys or not plan.contains(()):
            dataset, partition_stats = _collect_partition_stats(
                dataset, planner, table
            )
            plan = planner.plan(
                partition_stats,
            )
        return _write_primary_key_groups(
            dataset,
            table,
            overwrite=overwrite,
            static_partition=static_partition,
            concurrency=concurrency,
            ray_remote_args=ray_remote_args,
            bucket_router=create_input_router(table, plan),
            postpone_bucket_plan=plan,
        )

    if (
        hash_fixed_precluster == HASH_FIXED_PRECLUSTER_MAP_GROUPS
        and BucketMode.from_table(table) == BucketMode.HASH_FIXED
        and getattr(table, "is_primary_key_table", False)
    ):
        return _write_primary_key_groups(
            dataset,
            table,
            overwrite=overwrite,
            static_partition=static_partition,
            concurrency=concurrency,
            ray_remote_args=ray_remote_args,
        )

    dataset = maybe_apply_repartition(dataset, table, hash_fixed_precluster)
    datasink = PaimonDatasink(
        table,
        overwrite=overwrite,
        static_partition=static_partition,
    )
    if datasink._is_overwrite():
        # Ray may go directly to on_write_complete([]) for a filtered dataset.
        # Use its known schema without executing a lazy source a second time.
        schema = dataset.schema(fetch_if_missing=False)
        if schema is not None and isinstance(schema.names, (list, tuple)):
            table.new_batch_write_builder().validate_input_columns(schema.names)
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
) -> Optional[PaimonWriteResult]:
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
    schema = read_arrow_schema(table.fields)
    partials = materialized.map_batches(
        lambda batch: planner.partition_statistics(_cast_to_table_schema(batch, schema)),
        batch_format="pyarrow", zero_copy_batch=True)
    return materialized, planner.combine_statistics(partials.iter_batches(batch_format="pyarrow"))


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
) -> Optional[PaimonWriteResult]:
    import pickle

    from pypaimon.ray.shuffle import (
        _group_by_partition_bucket,
    )

    grouped, bucket_col = _group_by_partition_bucket(
        dataset, table, router=bucket_router
    )
    message_col = "__paimon_commit_messages__"
    error_col = "__paimon_write_error__"
    captured_table = table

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
            captured_table,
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
