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

"""Snapshot-pinned distributed lookup of global-index search candidates."""

from copy import copy
from typing import TYPE_CHECKING, Any, Dict, List, Optional
import uuid

from pypaimon.table.special_fields import SpecialFields

if TYPE_CHECKING:
    from ray.data import Dataset

    from pypaimon.read.split import Split
    from pypaimon.read.table_read import TableRead


def read_search_result(query, result, concurrency, remote_args, override_num_blocks):
    import ray

    lookup = copy(query)
    lookup._table = query._table.copy({"blob-as-descriptor": "true"})
    lookup._limit = None  # Candidates already contain the global top-k.

    if query._table.is_primary_key_table:
        # PK splits already select physical positions and carry deletion files.
        builder = lookup._configured_read_builder()
        _validate_projection([field.name for field in builder._output_fields()])
        splits = builder.new_scan().with_global_index_result(result).plan().splits()
        dataset = _read_lookup_splits(
            builder.new_read(), splits, concurrency, remote_args, override_num_blocks)
    else:
        query._require_row_id_scores()
        row_id = SpecialFields.ROW_ID.name
        projection = query._effective_projection()
        lookup._projection = (list(projection) if projection is not None
                              else [field.name for field in query._table.fields])
        _validate_projection(lookup._projection)
        added_row_id = row_id not in lookup._projection
        if added_row_id:
            lookup._projection.append(row_id)
        builder = lookup._configured_read_builder()
        reader = builder.new_read()
        if query._table.options.native_enabled():
            from pypaimon.execution.native.read.native_search_plan import to_native_scored_result
            selection = to_native_scored_result(result)
            empty_result = len(selection) == 0
        else:
            selection = result
            empty_result = result.is_empty()
        if query._metadata_only_result():
            dataset = ray.data.from_arrow(query._read_global_index_result(selection))
        elif empty_result:
            empty = reader._output_arrow_schema().empty_table()
            dataset = ray.data.from_arrow(query._finish_search_result(empty, selection, added_row_id))
        else:
            splits = builder.new_scan().with_global_index_result(selection).plan().splits()
            dataset = _read_lookup_splits(
                reader, splits, concurrency, remote_args, override_num_blocks)

            # Only compact candidate metadata crosses the driver. Payloads remain in
            # worker blocks, including during score attachment and global ordering.
            finish = copy(query)
            finish._sort_by_score = False
            if query._sort_by_score and not query._score_column:
                finish._score_column = "_paimon_search_rank_" + uuid.uuid4().hex

            def finish_batch(batch):
                return finish._finish_search_result(batch, result, False)

            dataset = dataset.map_batches(finish_batch, batch_format="pyarrow")
            empty = finish_batch(reader._output_arrow_schema().empty_table())
            if query._sort_by_score:
                dataset = dataset.sort([finish._score_column, row_id], descending=[True, False])
                if not query._score_column:
                    dataset = dataset.drop_columns([finish._score_column])
                    empty = empty.drop_columns([finish._score_column])
            if added_row_id:
                dataset = dataset.drop_columns([row_id])
                empty = empty.drop_columns([row_id])
            # Sort/map may discard every empty block. Restore the final typed schema.
            dataset = dataset.union(ray.data.from_arrow(empty))
        if query._sort_by_score:
            # Projection tasks after Sort can finish out of order. Preserve the
            # sorted block order through the whole returned Dataset, without
            # changing the process-wide DataContext or unrelated Datasets.
            dataset.context.execution_options.preserve_order = True

    setattr(dataset, "_paimon_blob_table", lookup._table)
    setattr(dataset, "_paimon_blob_columns", query._readable_blob_columns())
    maps, arrays = query._nested_blob_columns()
    setattr(dataset, "_paimon_map_blob_columns", maps)
    setattr(dataset, "_paimon_array_blob_columns", arrays)
    return dataset


def _validate_projection(names):
    if not names or len(set(names)) != len(names):
        raise ValueError("Ray search requires a nonempty projection with unique column names.")


def _read_lookup_splits(
    reader: "TableRead",
    splits: List["Split"],
    concurrency: int,
    remote_args: Dict[str, Any],
    override_num_blocks: Optional[int],
) -> "Dataset":
    from ray.data import DataContext

    from pypaimon.read.datasource.ray_datasource import estimate_split_size

    if override_num_blocks is None and splits:
        # Keep independent file reads parallel even for small search results.
        override_num_blocks = min(len(splits), concurrency)
        target = DataContext.get_current().target_max_block_size
        if target is not None and target > 0:
            size = sum(estimate_split_size(split) for split in splits)
            override_num_blocks = max(override_num_blocks, (size + target - 1) // target)
        concurrency = min(concurrency, override_num_blocks)
    return reader.to_ray(
        splits, concurrency=concurrency, ray_remote_args=remote_args,
        override_num_blocks=override_num_blocks)
