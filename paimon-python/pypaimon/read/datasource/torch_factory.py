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

"""Select the PyTorch dataset after validating the requested read mode."""

from pypaimon.read.plan import Plan


def create_torch_dataset(
        read, splits, *, streaming, prefetch_concurrency, blob_parallelism,
        cache_blob_descriptors, descriptor_cache_max_bytes, batch_format,
        batch_size, to_tensor_fn, shuffle, seed, buffer_size, max_buffer_input_splits,
        auto_detect_rank, sharding_rank, sharding_world_size):
    if isinstance(splits, Plan):
        splits = splits._read_input() if streaming else splits._row_id_input(read.table)

    if streaming and (cache_blob_descriptors or descriptor_cache_max_bytes is not None):
        raise ValueError("BLOB descriptor caching requires streaming=False")
    if streaming and blob_parallelism is not None:
        raise ValueError("blob_parallelism requires streaming=False")
    valid_formats = ['pyarrow', 'row', 'torch']
    if batch_format not in valid_formats:
        raise ValueError("batch_format must be one of %s, got %r" % (valid_formats, batch_format))
    if not streaming and (auto_detect_rank or sharding_rank is not None or sharding_world_size is not None):
        raise ValueError("distributed sharding requires streaming=True")
    if batch_size is not None and (
            isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0):
        raise ValueError("batch_size must be a positive int or None")

    if batch_format == 'row':
        if batch_size is not None:
            raise ValueError("batch_size requires batch_format='pyarrow' or 'torch'")
        if to_tensor_fn is not None:
            raise ValueError("to_tensor_fn requires batch_format='torch'")
        if shuffle and not streaming:
            raise ValueError("shuffle=True only supports streaming=True")
        if shuffle and prefetch_concurrency > 1:
            raise ValueError("shuffle=True does not support prefetch_concurrency > 1")
    else:
        if not streaming:
            raise ValueError("batch_format=%r requires streaming=True" % batch_format)
        if batch_format == 'pyarrow' and to_tensor_fn is not None:
            raise ValueError("to_tensor_fn requires batch_format='torch'")
        if to_tensor_fn is not None and not callable(to_tensor_fn):
            raise ValueError("to_tensor_fn must be callable")
        if (isinstance(prefetch_concurrency, bool) or not isinstance(prefetch_concurrency, int)
                or prefetch_concurrency != 1):
            raise ValueError("batch formats require prefetch_concurrency=1")

    from pypaimon.read.datasource import torch_dataset as datasets

    if not streaming:
        return datasets.TorchDataset(
            read, splits, blob_parallelism=blob_parallelism, cache_blob_descriptors=cache_blob_descriptors,
            descriptor_cache_max_bytes=descriptor_cache_max_bytes)

    options = dict(auto_detect_rank=auto_detect_rank, sharding_rank=sharding_rank,
                   sharding_world_size=sharding_world_size)
    if shuffle:
        options.update(seed=seed, buffer_size=buffer_size, max_buffer_input_splits=max_buffer_input_splits)
    if batch_format == 'row':
        if shuffle:
            return datasets.TorchShuffledIterDataset(read, splits, **options)
        return datasets.TorchIterDataset(read, splits, prefetch_concurrency, **options)
    dataset_type = datasets.TorchShuffledBatchIterDataset if shuffle else datasets.TorchBatchIterDataset
    return dataset_type(read, splits, batch_format=batch_format, batch_size=batch_size,
                        to_tensor_fn=to_tensor_fn, **options)
