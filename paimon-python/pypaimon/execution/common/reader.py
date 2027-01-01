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

from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, TYPE_CHECKING, Union

import pyarrow

from pypaimon.common.predicate import Predicate
from pypaimon.common.read_support import read_options
from pypaimon.table.source.plan import ScanPlan
from pypaimon.table.source.split import PlannedSplit
from pypaimon.common.read_projection import OutputProjection, output_schema
from pypaimon.schema.data_types import DataField
from pypaimon.table import source
from pypaimon.torch.factory import TorchReadMixin


if TYPE_CHECKING:
    import pandas
    from pypaimon.table.table import Table


@dataclass(eq=False, repr=False, frozen=True)
class TableRead(TorchReadMixin, source.TableRead):
    """Captured reader options and Python result conversions for file-store reads."""

    table: "Table"
    predicate: Optional[Predicate]
    read_type: List[DataField]
    include_row_kind: bool = False
    output_projection: Optional[OutputProjection] = None
    limit: Optional[int] = None
    update_read: bool = False

    __getstate__ = read_options

    def to_iterator(self, splits: Union[ScanPlan, List[PlannedSplit]]) -> Iterator:
        """Lazily read InternalRows from a scan Plan or its list of splits.

        Rows retain their kind separately from projected fields. Like the
        Python split reader, the iterator reuses its row view and visits splits
        in order. Close the iterator when stopping before exhaustion.

        Named columns and nested paths retain their projection order. Named
        VARIANT extraction expressions require native reading.
        """
        if self.limit is None or self.limit > 0:
            yield from self._read_rows(splits)

    def to_arrow_batch_reader(
            self,
            splits: Union[ScanPlan, List[PlannedSplit]],
            blob_parallelism: Optional[int] = None,
            parallelism: Optional[int] = None) -> pyarrow.ipc.RecordBatchReader:
        """Stream Arrow batches in readiness order, with optional concurrency limits."""
        return self._arrow_batch_reader(splits, parallelism, blob_parallelism)

    def _to_managed_arrow_batch_reader(self, splits, blob_parallelism=None, parallelism=None):
        """Also close a retained Python generator on early exit."""
        return self._arrow_batch_reader(splits, parallelism, blob_parallelism, managed=True)

    def to_arrow(
        self,
        splits: Union[ScanPlan, List[PlannedSplit]],
        parallelism: Optional[int] = None,
        blob_parallelism: Optional[int] = None,
    ) -> pyarrow.Table:
        """Materialize a plan or split list in the supplied split order.

        Explicit parallelism overrides the table option. A concurrent read with
        a limit may return different subsets depending on the worker schedule.
        """
        return self._materialize(splits, parallelism, blob_parallelism)

    def _output_arrow_schema(self):
        """Describe the logical projection without opening a reader."""
        return output_schema(self._schema_for_read(), self.output_projection)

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
        """Read a plan or explicit splits as a Ray Dataset using the captured options."""
        from pypaimon.ray.datasource import create_ray_dataset
        from pypaimon.ray.split_provider import PreResolvedSplitProvider
        return create_ray_dataset(
            PreResolvedSplitProvider.from_read(self, splits),
            ray_remote_args=ray_remote_args, concurrency=concurrency,
            override_num_blocks=override_num_blocks, read_args=read_args)
