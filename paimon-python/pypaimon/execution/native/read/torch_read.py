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

"""Native row selection and BLOB descriptor caching for Torch datasets."""

from pypaimon.common.read_support import MAX_TOTAL_BLOB_WORKERS


def supports_row_id_projection(read):
    return True


def preload_torch_descriptors(dataset, max_bytes):
    from pypaimon_rust import Plan
    from pypaimon.table.source.split import DataSplit, is_native_split
    from pypaimon.schema.data_types import is_blob_type

    read = dataset.table_read
    projection = read.output_projection
    if projection and (projection.named or projection.columns != [(f.name, [f.name]) for f in read.read_type]):
        raise ValueError("cache_blob_descriptors requires a flat projection")
    if not isinstance(dataset.splits, Plan) and any(
            (s.row_ranges() is not None or s.auth_result() is not None)
            if is_native_split(s) else not isinstance(s, DataSplit) for s in dataset.splits):
        raise ValueError("cache_blob_descriptors requires unrestricted splits")
    data = read._execution.preload_blob_descriptors(dataset._row_id_index, max_bytes)
    name = next(field.name for field in read.read_type if is_blob_type(field.type))
    return data.combine_chunks(), name, data.nbytes


def read_cached_blobs(dataset, refs):
    limit = min(MAX_TOTAL_BLOB_WORKERS, dataset._blob_parallelism or 1)
    return dataset.table_read.table._native_table().file_io().read_blobs(refs, parallelism=limit)


def read_torch_rows(dataset, row_ids):
    batch = dataset._row_id_read._read_row_ids(
        dataset._row_id_index, row_ids, blob_parallelism=dataset._blob_parallelism)
    return batch.remove_column(batch.num_columns - 1).to_pylist()
