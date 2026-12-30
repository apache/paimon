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

from copy import copy
from typing import Any, Callable, Dict, Iterator, List, Optional, TYPE_CHECKING, Union

import pandas
import pyarrow


from pypaimon.common.predicate import Predicate
from pypaimon.read.plan import ScanPlan, resolve_read_input
from pypaimon.read.split import PlannedSplit
from pypaimon.read.read_type import output_schema
from pypaimon.schema.data_types import DataField
from pypaimon.table import source

from pypaimon.read import read_support
from pypaimon.read.constants import ROW_KIND_COLUMN


if TYPE_CHECKING:
    from pypaimon.table.table import Table


class TableRead(source.TableRead):
    """Public read facade selecting the configured execution backend."""

    _row_kind_column = ROW_KIND_COLUMN

    def __init__(
        self,
        table,
        predicate: Optional[Predicate],
        read_type: List[DataField],
        include_row_kind: bool = False,
        output_projection=None,
        limit: Optional[int] = None,
    ):
        self.table: "Table" = table
        self.predicate = predicate
        self.read_type = read_type
        self.output_projection = output_projection
        self.include_row_kind = include_row_kind
        self.limit = limit
        self._execution = table._read_builder_type.prepare_read(self)

    def __setstate__(self, state):
        # Preserve subclass slots when copying or unpickling a dataset.
        attributes, slots = state if isinstance(state, tuple) else (state, {})
        vars(self).update(attributes)
        for name, value in slots.items():
            setattr(self, name, value)
        # Older worker payloads carried only a prepared layout. Rebuild it with
        # the selected backend's current options. Copies can share the caches.
        if not hasattr(self._execution, 'request'):
            self._execution = self.table._read_builder_type.prepare_read(self)
        elif self._execution.request is not self:
            self._execution = copy(self._execution)
            self._execution.request = self

    def to_iterator(self, splits: Union[ScanPlan, List[PlannedSplit]]) -> Iterator:
        """Lazily read InternalRows from a scan Plan or its list of splits.

        Rows retain their kind separately from projected fields. Like the
        Python split reader, the iterator reuses its row view and visits splits
        in order. Close the iterator when stopping before exhaustion.

        Named columns and nested paths retain their projection order. Named
        VARIANT extraction expressions require native reading.
        """
        if self.limit is None or self.limit > 0:
            yield from self._execution.read_rows(resolve_read_input(splits))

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
        return self._execution.to_arrow_batch_reader(
            resolve_read_input(splits), parallelism, blob_parallelism)

    def _to_managed_arrow_batch_reader(
            self,
            splits: Union[ScanPlan, List[PlannedSplit]],
            blob_parallelism: Optional[int] = None,
            parallelism: Optional[int] = None):
        """Close the input on early exit, including retained Python generators."""
        return self._execution.managed_arrow_batch_reader(
            resolve_read_input(splits), parallelism, blob_parallelism)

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
        return self._execution._materialize(resolve_read_input(splits), parallelism, blob_parallelism)

    @property
    def nested_name_paths(self):
        return self.output_projection.nested_name_paths() if self.output_projection else None

    def _output_arrow_schema(self):
        """Describe the logical projection without opening a reader."""
        return output_schema(self._execution.schema_for_read(self.read_type), self.output_projection)

    def to_pandas(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        parallelism: Optional[int] = None,
    ) -> pandas.DataFrame:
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

    def to_torch(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        streaming: bool = False,
        prefetch_concurrency: int = 1,
        *,
        blob_parallelism: Optional[int] = None,
        cache_blob_descriptors: bool = False,
        descriptor_cache_max_bytes: Optional[int] = None,
        batch_format: str = "row",
        batch_size: Optional[int] = None,
        to_tensor_fn: Optional[Callable] = None,
        shuffle: bool = False,
        seed: int = 0,
        buffer_size: int = 1000,
        max_buffer_input_splits: int = 10,
        auto_detect_rank: bool = False,
        sharding_rank: Optional[int] = None,
        sharding_world_size: Optional[int] = None,
    ) -> "torch.utils.data.Dataset":
        """Wrap Paimon table data in a PyTorch Dataset.

        Args:
            splits: Splits to read.
            streaming: Whether to return an iterable dataset. Non-streaming
                eligible data-evolution reads fetch map-style batches lazily
                by row ID.
            prefetch_concurrency: Reader threads per DataLoader worker in row
                format. Binding limits read serially to preserve the selected
                prefix.
            blob_parallelism: Maximum concurrent BLOB range reads per split
                for map-style datasets. None uses automatic concurrency for
                aligned Python OSS BLOB batches with automatic split parallelism.
                Other reads keep the Arrow reader default.
            cache_blob_descriptors: Preload projected scalars and one managed
                BLOB location per row for repeated map-style position reads
                on unfiltered Data Evolution splits.
            descriptor_cache_max_bytes: Limit on retained Arrow data and encoded
                file paths when caching (default 64 MiB). Exceeding this
                limit raises MemoryError during Dataset construction.
            batch_format: ``"row"``, ``"pyarrow"``, or ``"torch"``. Batch
                formats require streaming. Map-style row format supports named
                columns, nested paths and float32 VARIANT extractions. Native
                reads on row-tracked Data Evolution tables can load these
                projections on demand. VARIANT extraction requires native
                reading in both map-style and streaming row formats.
            batch_size: Rows per batch; ``None`` preserves reader batches when
                unshuffled, or emits shuffle blocks of at most buffer_size rows.
            to_tensor_fn: Optional RecordBatch converter for Torch batches.
            shuffle: Whether to shuffle rows in a bounded buffer before output.
            auto_detect_rank: Whether streaming reads shard by DDP rank.
            sharding_rank: Explicit rank in the intended DDP process group.
            sharding_world_size: Explicit size of that process group.
        """
        from pypaimon.torch.factory import create_torch_dataset
        return create_torch_dataset(
            self, splits, streaming=streaming, prefetch_concurrency=prefetch_concurrency,
            blob_parallelism=blob_parallelism, cache_blob_descriptors=cache_blob_descriptors,
            descriptor_cache_max_bytes=descriptor_cache_max_bytes, batch_format=batch_format,
            batch_size=batch_size, to_tensor_fn=to_tensor_fn, shuffle=shuffle, seed=seed,
            buffer_size=buffer_size, max_buffer_input_splits=max_buffer_input_splits,
            auto_detect_rank=auto_detect_rank, sharding_rank=sharding_rank,
            sharding_world_size=sharding_world_size)

    convert_rows_to_arrow_batch = staticmethod(read_support.convert_rows_to_arrow_batch)


__all__ = ["TableRead", "ROW_KIND_COLUMN"]
