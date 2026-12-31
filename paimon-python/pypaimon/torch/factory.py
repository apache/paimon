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

from typing import Callable, List, Optional, Union

from pypaimon.table.source.plan import ScanPlan, resolve_read_input, row_id_input
from pypaimon.table.source.split import PlannedSplit


class TorchReadMixin:
    """Build datasets from an existing reader without importing Torch at startup."""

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
        splits = resolve_read_input(splits) if streaming else row_id_input(splits, self.table)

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

        from pypaimon.torch import dataset as datasets

        if not streaming:
            return datasets.TorchDataset(
                self, splits, blob_parallelism=blob_parallelism, cache_blob_descriptors=cache_blob_descriptors,
                descriptor_cache_max_bytes=descriptor_cache_max_bytes)

        options = dict(auto_detect_rank=auto_detect_rank, sharding_rank=sharding_rank,
                       sharding_world_size=sharding_world_size)
        if shuffle:
            options.update(seed=seed, buffer_size=buffer_size, max_buffer_input_splits=max_buffer_input_splits)
        if batch_format == 'row':
            if shuffle:
                return datasets.TorchShuffledIterDataset(self, splits, **options)
            return datasets.TorchIterDataset(self, splits, prefetch_concurrency, **options)
        dataset_type = datasets.TorchShuffledBatchIterDataset if shuffle else datasets.TorchBatchIterDataset
        return dataset_type(self, splits, batch_format=batch_format, batch_size=batch_size,
                            to_tensor_fn=to_tensor_fn, **options)
