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


def prefetch_rows(dataset, splits):
    from pypaimon.execution.native.read.table_read import read_rows
    # One ordered stream shares the row quota across all splits.
    return dataset._row_dicts(read_rows(dataset.table_read, splits, dataset.prefetch_concurrency))


def supports_row_id_projection(read):
    return True


def preload_torch_descriptors(dataset, max_bytes):
    from pypaimon.schema.data_types import field_data_type, is_blob_type

    read = dataset.table_read
    projection = read.output_projection
    if projection and (projection.named or projection.columns != [(f.name, [f.name]) for f in read.fields]):
        raise ValueError("cache_blob_descriptors requires a flat projection")
    data = read._execution.preload_blob_descriptors(dataset._row_id_index, max_bytes)
    name = next(field.name for field in read.fields if is_blob_type(field_data_type(field)))
    return data.combine_chunks(), name, data.nbytes


def read_cached_blobs(dataset, refs):
    limit = min(MAX_TOTAL_BLOB_WORKERS, dataset._blob_parallelism or 1)
    return dataset.table_read.table._native.file_io().read_blobs(refs, parallelism=limit)


def read_torch_rows(dataset, row_ids):
    plan = dataset._row_id_index.select(row_ids, exact=True)
    read = dataset.table_read
    if read.limit is not None:
        # The dataset already applied the positional limit. Reuse one unlimited reader.
        if not hasattr(dataset, '_row_id_read'):
            from pypaimon.read.table_read import TableRead
            dataset._row_id_read = TableRead(**read._read_options(limit=None))
        read = dataset._row_id_read
    return read._read_row_ids(
        plan, row_ids, blob_parallelism=dataset._blob_parallelism).to_pylist()
