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
Module to read a Paimon table into a Ray Dataset, by using the Ray Datasource API.
"""
import logging
from functools import partial
from typing import Iterable, List, Optional

import pyarrow
from packaging.version import parse
import ray
from ray.data.datasource import Datasource

from pypaimon.read.read_support import close_read_source
from pypaimon.read.datasource.split_provider import (
    CatalogSplitProvider, PreResolvedSplitProvider, SplitProvider,
    _chunk_metadata, _estimated_size, _split_by_size, estimate_split_size,
)
from pypaimon.read.split import Split
from pypaimon.schema.arrow_schema import cast_arrow_read_table

__all__ = ["RayDatasource", "estimate_split_size"]

logger = logging.getLogger(__name__)

# Ray version constants for compatibility
RAY_VERSION_SCHEMA_IN_READ_TASK = "2.48.0"  # Schema moved from BlockMetadata to ReadTask
RAY_VERSION_PER_TASK_ROW_LIMIT = "2.52.0"  # per_task_row_limit parameter introduced


def create_ray_dataset(read, splits, *, ray_remote_args, concurrency, override_num_blocks, read_args):
    """Build a Ray dataset from an already planned table read."""
    if not read._read_input(splits):
        schema = read._output_arrow_schema()
        if read.include_row_kind:
            schema = read._add_row_kind_to_schema(schema)
        return ray.data.from_arrow(pyarrow.Table.from_batches([], schema=schema))

    if override_num_blocks is not None and override_num_blocks < 1:
        raise ValueError(f"override_num_blocks must be at least 1, got {override_num_blocks}")

    datasource = RayDatasource(
        PreResolvedSplitProvider(
            table=read.table,
            splits=splits,
            read_type=read.read_type,
            predicate=read.predicate,
            limit=read.limit,
            output_projection=read.output_projection,
            include_row_kind=read.include_row_kind,
        )
    )
    ds = ray.data.read_datasource(
        datasource,
        ray_remote_args=ray_remote_args,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
        **read_args
    )
    # Each Ray worker applies the per-task limit independently, so N
    # workers can collectively yield up to N * limit rows. Cap the
    # final dataset to the user-visible limit on top.
    if read.limit is not None:
        ds = ds.limit(read.limit)
    return ds


class RayDatasource(Datasource):
    """Ray Data ``Datasource`` implementation for reading Paimon tables.

    Holds a :class:`SplitProvider` that supplies the four planning artefacts
    needed to build read tasks (table, splits, read_type, predicate). Two
    provider implementations exist today:

    * :class:`CatalogSplitProvider` — resolves a fully-qualified table
      identifier through the catalog and runs the ``ReadBuilder`` plan.
      Used by the public :func:`pypaimon.ray.read_paimon` facade.
    * :class:`PreResolvedSplitProvider` — wraps an already-resolved
      ``(table, splits, read_type, predicate)`` tuple. Used by the legacy
      ``TableRead.to_ray()`` bridge to skip a second catalog round-trip.

    Both providers are cheap to instantiate; they defer the catalog
    round-trip and split planning until the first read.
    """

    def __init__(self, split_provider: SplitProvider):
        """Initialize a RayDatasource.

        Args:
            split_provider: The :class:`SplitProvider` that supplies the
                table, splits, read_type, and predicate. Construct one with
                :class:`CatalogSplitProvider` (from a table identifier +
                catalog options) or :class:`PreResolvedSplitProvider` (from
                an already-resolved ``TableRead``).
        """
        self._split_provider = split_provider
        self._schema = None

    def get_name(self) -> str:
        return f"PaimonTable({self._split_provider.display_name()})"

    def _read_input(self):
        provider = self._split_provider
        # Custom providers and grouping hooks own the public list of Split objects.
        if (type(provider) in (CatalogSplitProvider, PreResolvedSplitProvider)
                and self._distribute_splits_into_equal_chunks is _split_by_size):
            return provider.read_input()
        return provider.splits()

    def estimate_inmemory_data_size(self) -> Optional[int]:
        splits = self._read_input()
        if not splits:
            return 0
        return _estimated_size(splits) or None

    # Existing datasources can override grouping without changing the provider.
    _distribute_splits_into_equal_chunks = staticmethod(_split_by_size)

    def get_read_tasks(self, parallelism: int, **kwargs) -> List:
        """Return a list of read tasks that can be executed in parallel."""
        from ray.data.datasource import ReadTask
        from ray.data.block import BlockMetadata

        per_task_row_limit = kwargs.get('per_task_row_limit', None)

        if parallelism < 1:
            raise ValueError(f"parallelism must be at least 1, got {parallelism}")

        # Pull provider state into locals once: avoids capturing self in the
        # ReadTask closure (see ray-project/ray#49107) and amortises the
        # provider-method dispatch over all chunks.
        table = self._split_provider.table()
        predicate = self._split_provider.predicate()
        splits = self._read_input()
        limit = self._split_provider.limit()
        if per_task_row_limit is not None:
            limit = per_task_row_limit if limit is None else min(limit, per_task_row_limit)
        if not splits:
            return []

        if self._schema is None:
            self._schema = self._split_provider.arrow_schema()
        schema = self._schema

        if parallelism > len(splits):
            parallelism = len(splits)
            logger.warning(
                f"Reducing the parallelism to {parallelism}, as that is the number of splits"
            )

        new_read = self._split_provider.reader_factory(limit)

        def _get_read_task(splits: List[Split]) -> Iterable[pyarrow.Table]:
            """Build a reader matching the driver's scan, without capturing the provider."""
            batch_reader = new_read().to_arrow_batch_reader(splits)
            failure = None
            try:
                has_data = False
                for batch in iter(batch_reader.read_next_batch, None):
                    if batch.num_rows == 0:
                        continue
                    has_data = True
                    table = pyarrow.Table.from_batches([batch])
                    yield cast_arrow_read_table(table, schema)

                if not has_data:
                    yield pyarrow.Table.from_arrays(
                        [pyarrow.array([], type=field.type) for field in schema],
                        schema=schema
                    )
            except BaseException as error:
                failure = error
                raise
            finally:
                close_read_source(batch_reader, failure)

        read_tasks = []

        # Distribute splits across tasks using load balancing algorithm
        for chunk_splits in self._distribute_splits_into_equal_chunks(splits, parallelism):
            if not chunk_splits:
                continue

            total_rows, total_size, input_files = _chunk_metadata(chunk_splits, table)

            # For PrimaryKey tables, we can't accurately estimate num_rows before merge
            if table and table.is_primary_key_table:
                num_rows = None  # Let Ray calculate actual row count after merge
            elif predicate is not None:
                num_rows = None  # Can't estimate with predicate filtering
            else:
                num_rows = total_rows
            if num_rows is not None and limit is not None:
                num_rows = min(num_rows, limit)
            size_bytes = total_size if total_size > 0 else None

            metadata_kwargs = {
                'num_rows': num_rows,
                'size_bytes': size_bytes,
                'input_files': input_files if input_files else None,
                'exec_stats': None,  # Will be populated by Ray during execution
            }

            if parse(ray.__version__) < parse(RAY_VERSION_SCHEMA_IN_READ_TASK):
                metadata_kwargs['schema'] = schema

            metadata = BlockMetadata(**metadata_kwargs)

            read_fn = partial(_get_read_task, chunk_splits)
            read_fn.__name__ = "read_paimon_table"
            read_task_kwargs = {
                'read_fn': read_fn,
                'metadata': metadata,
            }

            if parse(ray.__version__) >= parse(RAY_VERSION_SCHEMA_IN_READ_TASK):
                read_task_kwargs['schema'] = schema

            if parse(ray.__version__) >= parse(RAY_VERSION_PER_TASK_ROW_LIMIT) and per_task_row_limit is not None:
                read_task_kwargs['per_task_row_limit'] = per_task_row_limit

            read_tasks.append(ReadTask(**read_task_kwargs))

        return read_tasks
