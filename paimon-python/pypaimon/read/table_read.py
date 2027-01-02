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

from dataclasses import dataclass, fields
from typing import Any, Dict, Iterator, List, Optional, TYPE_CHECKING, Union

import pyarrow

from pypaimon.common.predicate import Predicate
from pypaimon.common import cached_property
from pypaimon.table.source.plan import ScanPlan
from pypaimon.table.source.split import PlannedSplit
from pypaimon.common.read_projection import OutputProjection, output_schema
from pypaimon.schema.data_types import DataField
from pypaimon.table import source
from pypaimon.torch.factory import TorchReadMixin

from pypaimon.common import read_support


if TYPE_CHECKING:
    import pandas
    from pypaimon.table.table import Table


@dataclass(eq=False, repr=False)
class TableRead(TorchReadMixin, source.TableRead):
    """Public read facade selecting the configured execution backend."""

    table: "Table"
    predicate: Optional[Predicate]
    read_type: Optional[List[DataField]] = None
    include_row_kind: bool = False
    output_projection: Optional[OutputProjection] = None
    limit: Optional[int] = None
    update_read: bool = False

    @property
    def fields(self) -> List[DataField]:
        """Return the requested fields or the table's declared fields for a full read."""
        return self.table.fields if self.read_type is None else self.read_type

    @cached_property
    def _execution(self):
        return self.table._read.prepare_read(self)

    def __setattr__(self, name, value):
        if name in TableRead.__dataclass_fields__:
            self.__dict__.pop('_execution', None)
        super().__setattr__(name, value)

    def __getstate__(self):
        # The table and options travel to the worker, the prepared reader stays local.
        state = self.__dict__.copy()
        state.pop('_execution', None)
        slots = {key: getattr(self, key) for cls in type(self).__mro__
                 for key in getattr(cls, '__slots__', ()) if hasattr(self, key)}
        return (state, slots) if slots else state

    def _read_options(self, **overrides):
        """Capture constructor fields without the executor, caches or subclass state."""
        return {field.name: overrides.get(field.name, getattr(self, field.name)) for field in fields(TableRead)}

    def __setstate__(self, state):
        read_support.restore_state(self, state)

    def _read_row_ids(self, plan, row_ids, *, blob_parallelism=None):
        return self.table._read.reader.read_row_ids(self, plan, row_ids, blob_parallelism=blob_parallelism)

    def to_iterator(self, splits: Union[ScanPlan, List[PlannedSplit]]) -> Iterator:
        """Lazily read InternalRows from a scan Plan or its list of splits.

        Rows retain their kind separately from projected fields. Like the
        Python split reader, the iterator reuses its row view and visits splits
        in order. Close the iterator when stopping before exhaustion.

        Named columns and nested paths retain their projection order. Named
        VARIANT extraction expressions require native reading.
        """
        if self.limit is None or self.limit > 0:
            yield from self.table._read.reader.read_rows(self, splits)

    def to_arrow_batch_reader(
            self,
            splits: Union[ScanPlan, List[PlannedSplit]],
            blob_parallelism: Optional[int] = None,
            parallelism: Optional[int] = None) -> pyarrow.ipc.RecordBatchReader:
        """Lazily read batches using bounded native split concurrency.

        ``parallelism`` follows :meth:`to_arrow`: an explicit value overrides
        ``read.parallelism``. When neither is set, the CPU count is the native
        budget; Core bounds actual workers by independent file groups, which
        can include multiple groups within one split. Native workers buffer
        at most one batch each; batches from different split groups are emitted
        as they become ready because
        table reads do not guarantee row order. Python reads remain
        serial. ``blob_parallelism`` follows the backend-specific defaults
        and total worker budget described in :meth:`to_arrow`.
        """
        return self.table._read.reader.arrow_batch_reader(self, splits, parallelism, blob_parallelism)

    def _to_managed_arrow_batch_reader(
            self,
            splits: Union[ScanPlan, List[PlannedSplit]],
            blob_parallelism: Optional[int] = None,
            parallelism: Optional[int] = None):
        """Close the input on early exit, including retained Python generators."""
        return self.table._read.reader.arrow_batch_reader(
            self, splits, parallelism, blob_parallelism, managed=True)

    def to_arrow(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        parallelism: Optional[int] = None,
        blob_parallelism: Optional[int] = None,
    ) -> pyarrow.Table:
        """Read ``splits`` into a single arrow ``Table``.

        Args:
            splits: a scan Plan or its list of splits.
            parallelism: optional runtime override of the
                ``read.parallelism`` table option. ``None`` (default) falls
                back to the table option; when that is also unset the read
                uses the CPU count as the native budget; Core caps actual workers
                by independent file groups. Python reads use
                ``min(number of splits, CPU count)``. ``1``
                keeps reads serial; ``>= 2`` caps the thread pool that reads
                byte-balanced contiguous split groups concurrently and
                assembles the final table in input order. An unfiltered row
                limit caps this further to avoid speculative work. Must be
                ``>= 1``. Note that with ``>= 2`` (or auto)
                and a ``limit`` set, the returned rows are an arbitrary
                subset of the requested size, since which splits fill the row
                quota first is non-deterministic. Reads with BLOB payloads run
                serially when a limit may discard rows, so discarded payloads
                are not fetched by speculative split workers.
            blob_parallelism: maximum concurrent blob range reads within each
                split reader. ``None`` uses the native reader default (8) when the
                extension supports HTTP BLOB retries, otherwise 1. Python reads
                also default to 1. Explicit ``1``
                keeps BLOB reads serial within each split; values must be >= 1.
                Native execution that materializes BLOB payloads caps combined
                range reads at 64 per read. Python reduces per-split concurrency
                toward a total budget of 64, but retains at least one read per
                split worker; more than 64 split workers can exceed that budget.
        """
        return self.table._read.reader.to_arrow(self, splits, parallelism, blob_parallelism)

    def _output_arrow_schema(self):
        """Describe the logical projection without opening a reader."""
        return output_schema(self.table._read.reader.schema_for_read(self), self.output_projection)

    def to_pandas(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        parallelism: Optional[int] = None,
    ) -> "pandas.DataFrame":
        """Read ``splits`` into a pandas ``DataFrame``.

        See :meth:`to_arrow` for the semantics of ``parallelism``.
        """
        arrow_table = self.to_arrow(splits, parallelism=parallelism)
        return arrow_table.to_pandas()

    def to_duckdb(self, splits: List[PlannedSplit], table_name: str,
                  connection: Optional["DuckDBPyConnection"] = None,
                  parallelism: Optional[int] = None) -> "DuckDBPyConnection":
        """Materialize ``splits`` into an in-memory table registered with DuckDB.

        See :meth:`to_arrow` for the semantics of ``parallelism``.
        """
        import duckdb

        con = connection or duckdb.connect(database=":memory:")
        con.register(table_name, self.to_arrow(splits, parallelism=parallelism))
        return con

    def to_ray(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        override_num_blocks: Optional[int] = None,
        **read_args,
    ) -> "ray.data.dataset.Dataset":
        """Convert Paimon table data to Ray Dataset.
        Args:
            splits: Scan plan or list of splits to read from the Paimon table.
            ray_remote_args: Optional kwargs passed to :func:`ray.remote` in read tasks.
                For example, ``{"num_cpus": 2, "max_retries": 3}``.
            concurrency: Optional max number of Ray tasks to run concurrently.
                By default, dynamically decided based on available resources.
            override_num_blocks: Optional override for the number of output blocks.
                You needn't manually set this in most cases.
            **read_args: Additional kwargs passed to the datasource.
                For example, ``per_task_row_limit`` (Ray 2.52.0+).

        See `Ray Data API <https://docs.ray.io/en/latest/data/api/doc/ray.data.read_datasource.html>`_
        for details.
        """
        from pypaimon.ray.datasource import create_ray_dataset
        from pypaimon.ray.split_provider import PreResolvedSplitProvider
        return create_ray_dataset(
            PreResolvedSplitProvider.from_read(self, splits),
            ray_remote_args=ray_remote_args, concurrency=concurrency,
            override_num_blocks=override_num_blocks, read_args=read_args)


__all__ = ["TableRead"]
