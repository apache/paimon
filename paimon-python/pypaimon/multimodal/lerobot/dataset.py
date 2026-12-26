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

"""LeRobot-compatible map-style reads from a multimodal Paimon table."""

import bisect
import copy
import io
import json
import math
import operator
import pickle
import sys
import struct
import uuid
import zlib
from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc

if sys.version_info >= (3, 7):
    from contextvars import ContextVar

    _TEMPORAL_READER = ContextVar("paimon_temporal_reader", default=(None, None))

from pypaimon.data.generic_variant import GenericVariant
from pypaimon.multimodal.lerobot.aggregate import (
    _CONTROLS, _READ_CONTROL_STATS_COLUMN, _READ_CONTROL_STATS_DESCRIPTION,
    _append_stats_arrays, _batch_stats, _merge_stats, _merge_stats_arrays,
)
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.multimodal.lerobot.metadata import (
    _EPISODE_CONTROL_COLUMNS,
    _dataset_fps,
    _positive_integer,
    _COMPANION_OPTION_KEYS,
    _companion_identifier,
    _companion_table_identifiers,
    _tag_snapshot_id,
    _validate_tag_name,
)
from pypaimon.multimodal.lerobot.loader import _DECLARED_NUMERIC_RANGES, _video_fps
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader
from pypaimon.multimodal.lerobot.schema import (
    _NUMERIC_DTYPE_WIDENINGS,
    _feature_field,
    _feature_shape,
    _merge_schemas,
    _require_v3,
    _schema_from_info,
    _validate_lerobot_schema,
    _widen_frame_feature,
)
from pypaimon.multimodal.lerobot.source import _info_dict
from pypaimon.multimodal.table import _target_schema, _time_travel_table
from pypaimon.multimodal.video import VideoFrameCollator, _VideoDecodePool
from pypaimon.multimodal.mp4 import ContainerFrameIndex, _MAX_METADATA_BYTES


# These properties describe source storage or are rebuilt for the merged dataset.
_REBUILT_INFO = {
    "total_frames", "total_episodes", "total_tasks", "total_subtasks", "total_videos",
    "total_chunks", "splits", "data_path", "video_path", "chunks_size",
    "data_files_size_in_mb", "video_files_size_in_mb", "features",
}
_TORCH_DTYPE_NAMES = {
    "bool": "bool",
    "boolean": "bool",
    "int8": "int8",
    "int16": "int16",
    "int32": "int32",
    "int64": "int64",
    "uint8": "uint8",
    "uint16": "uint16",
    "uint32": "uint32",
    "float16": "float16",
    "float32": "float32",
    "float64": "float64",
}

_IMAGE_READ_ATTEMPTS = 3
_MAX_VISUAL_WORKERS = 8

_CONTROL_FEATURES = frozenset({
    "index",
    "episode_index",
    "frame_index",
    "timestamp",
    "task_index",
    "subtask_index",
})


class PaimonDatasetReader(ABC):
    """Read-side implementation for Paimon-backed LeRobot datasets.

    Subclasses provide batched ``read_indices``. Resolved LeRobot metadata
    remains available through :attr:`meta`. Readers must be picklable for
    DataLoader workers.

    Set ``return_uint8=True`` to keep 8-bit visual frames in their decoded
    ``torch.uint8`` representation instead of normalizing them to float32.
    Higher-bit-depth images retain the existing float32 behavior.
    """

    _padding_key_format = "%s_is_pad"

    def __init__(
            self,
            meta,
            *,
            schema=None,
            file_io=None,
            episodes=None,
            image_transforms=None,
            delta_timestamps=None,
            tolerance_s=1e-4,
            blob_parallelism=16,
            video_backend=None,
            video_metadata_cache=None,
            return_uint8=False,
            _resolved_meta=False):
        _require_dataset_python()
        metadata = meta if _resolved_meta else _reader_metadata(meta)
        if schema is not None and not isinstance(schema, pa.Schema):
            raise TypeError(
                "PaimonDatasetReader schema must be a pyarrow.Schema.")
        self.file_io = file_io
        info = self._init_dataset(
            metadata,
            episodes,
            image_transforms,
            delta_timestamps,
            tolerance_s,
            blob_parallelism,
            video_backend,
            return_uint8,
        )
        schema = schema if schema is not None else _schema_from_info(info)
        self.schema = schema
        projection, validation_context, subtasks = \
            self._init_frame_contract(
                schema, info, self._validate_physical_metadata())
        rows = self._open_frame_rows(projection)
        self._set_frame_rows(
            rows, projection, validation_context, subtasks, video_metadata_cache)

    @abstractmethod
    def read_indices(self, indices, columns):
        """Return one row per requested absolute index as a PyArrow Table.

        ``indices`` are unique; result order is unrestricted. Result columns
        must match ``schema`` and contain every requested index exactly once.
        """

    def _validate_physical_metadata(self):
        return False

    def _open_frame_rows(self, projection):
        return None

    def _init_dataset(
            self,
            metadata,
            episodes,
            image_transforms,
            delta_timestamps,
            tolerance_s,
            blob_parallelism,
            video_backend,
            return_uint8):
        self.meta = metadata
        self.repo_id = self.meta.repo_id
        self.image_transforms = image_transforms
        self.delta_timestamps = delta_timestamps
        self.tolerance_s = float(tolerance_s)
        if not math.isfinite(self.tolerance_s) or self.tolerance_s < 0:
            raise ValueError("tolerance_s must be finite and non-negative.")
        self.blob_parallelism = _positive_int(
            blob_parallelism, "blob_parallelism")
        if video_backend not in (None, "torchcodec", "pyav"):
            raise ValueError(
                "video_backend must be None, 'torchcodec', or 'pyav'.")
        self.video_backend = video_backend
        if not isinstance(return_uint8, bool):
            raise TypeError("return_uint8 must be a boolean.")
        self.return_uint8 = return_uint8
        if image_transforms is not None and not callable(image_transforms):
            raise TypeError("image_transforms must be callable or None.")

        info = self._init_metadata()
        self._init_episodes(episodes)
        return info

    def _init_metadata(self):
        info = dict(_metadata_member(self.meta, "info", {}))
        _require_v3(info, self.repo_id)
        self._features = dict(
            _metadata_member(self.meta, "features", info.get("features")))
        if not self._features:
            raise ValueError("LeRobot metadata must define features.")
        self._image_keys = [
            name for name, feature in self._features.items()
            if feature.get("dtype") == "image"
        ]
        self._video_keys = [
            name for name, feature in self._features.items()
            if feature.get("dtype") == "video"
        ]
        self._visual_keys = self._image_keys + self._video_keys

        self._total_frames = int(
            _metadata_member(
                self.meta, "total_frames", info.get("total_frames", -1)))
        self._total_episodes = int(
            _metadata_member(
                self.meta, "total_episodes", info.get("total_episodes", -1)))
        self._total_tasks = int(
            _metadata_member(
                self.meta, "total_tasks", info.get("total_tasks", -1)))
        if self._total_frames < 0 or self._total_episodes < 0:
            raise ValueError(
                "LeRobot metadata must define total_frames and "
                "total_episodes.")
        if self._total_tasks < 0:
            raise ValueError("LeRobot metadata must define total_tasks.")

        fps = _metadata_member(self.meta, "fps", info.get("fps"))
        self._fps = None if fps is None else _dataset_fps(fps)
        return info

    def _init_episodes(self, episodes):
        self._episode_ranges = _episode_ranges(
            self.meta, self._total_frames, self._total_episodes)
        if (self._episode_ranges is None
                and (self._total_frames or self._total_episodes)):
            raise ValueError(
                "LeRobot metadata must define episodes for a non-empty "
                "dataset.")
        self._episode_ends = [end for _, end in self._episode_ranges] \
            if self._episode_ranges is not None else None
        self._episode_fps = _episode_fps(
            self.meta, self._fps, self._total_episodes)
        self.episodes = _selected_episodes(episodes, self._total_episodes)
        selected_rates = [self._episode_fps[index] for index in (
            self.episodes if self.episodes is not None
            else range(self._total_episodes))]
        for name in self._video_keys:
            for fps in set(selected_rates):
                _video_fps({"fps": fps}, self._features[name], name)
        if self._fps is None and selected_rates \
                and len(set(selected_rates)) == 1:
            self._fps = selected_rates[0]
        if self.episodes is not None and self._episode_ranges is None:
            raise ValueError("Episode selection requires episode metadata.")
        self._selected_ranges = None
        if self.episodes is not None:
            # LeRobot exposes the caller's episode order but its Parquet filter
            # returns frames in their stored dataset order.
            range_episodes = sorted(self.episodes)
            self._selected_ranges = [
                self._episode_ranges[index] for index in range_episodes
            ]
            self._selected_ends = []
            size = 0
            for begin, end in self._selected_ranges:
                size += end - begin
                self._selected_ends.append(size)

        self._delta_indices = (
            {fps: _delta_indices(self.delta_timestamps, fps,
                                 self.tolerance_s, self._features)
             for fps in sorted({self._episode_fps[episode] for episode in (
                 self.episodes if self.episodes is not None
                 else range(self._total_episodes))})}
            if self.delta_timestamps else None)
        if self._delta_indices and self._episode_ranges is None:
            raise ValueError("delta_timestamps requires episode metadata.")

    def _set_frame_rows(
            self, rows, projection, validation_context, subtasks, video_metadata_cache=None):
        self._frame_rows = rows
        access = rows if rows is not None else self
        self._snapshot_id = getattr(access, "snapshot_id", None)
        self._read_table = getattr(access, "_table", None)
        self._frame_locator = getattr(access, "_locator", None)
        self._projection = projection
        self._validation_context = validation_context
        self._file_io = getattr(access, "file_io", None)
        if self._video_keys and self._file_io is None:
            raise ValueError(
                "A video-backed PaimonDatasetReader must expose file_io.")
        table_options = getattr(self._read_table, "options", None)
        cache_size = (
            table_options.read_video_max_open_decoders()
            if isinstance(table_options, CoreOptions)
            else CoreOptions.READ_VIDEO_MAX_OPEN_DECODERS.default_value()
        )
        self._video_decode_parallelism = (
            table_options.read_video_decode_parallelism()
            if isinstance(table_options, CoreOptions)
            else CoreOptions.READ_VIDEO_DECODE_PARALLELISM.default_value()
        )
        self._video_decoders_per_payload = (
            table_options.read_video_decoders_per_payload()
            if isinstance(table_options, CoreOptions)
            else CoreOptions.READ_VIDEO_DECODERS_PER_PAYLOAD.default_value()
        )
        codec_threads = (
            table_options.read_video_codec_threads()
            if isinstance(table_options, CoreOptions)
            else CoreOptions.READ_VIDEO_CODEC_THREADS.default_value()
        )
        prefetch_max_bytes = (
            table_options.read_video_prefetch_max_bytes()
            if isinstance(table_options, CoreOptions)
            else CoreOptions.READ_VIDEO_PREFETCH_MAX_BYTES.default_value()
        )
        from pypaimon.table.table_factory import as_rust_table
        video_source = as_rust_table(self._read_table)
        if video_source is None:
            video_source = SimpleNamespace(file_io=self._file_io, options=table_options)
        self._video_decode_pool = _VideoDecodePool()
        self._video_collators = [
            VideoFrameCollator(
                video_source,
                video_column=key,
                decoder_factory=partial(
                    _open_video_decoder, backend=self.video_backend,
                    codec_threads=codec_threads),
                decode_batch_fn=_decode_video_frames,
                output_column=key,
                collate_fn=_identity,
                range_parallelism=self.blob_parallelism,
                metadata_cache=video_metadata_cache,
                max_open_videos=cache_size,
                prefetch_max_bytes=prefetch_max_bytes,
            )
            for key in self._video_keys
        ]
        self._init_delta_projection(validation_context, subtasks)

    def _init_frame_contract(self, target_schema, info, validate_metadata):
        tasks = _metadata_member(self.meta, "tasks")
        subtasks = _metadata_member(self.meta, "subtasks")
        _validate_component_metadata(
            self._features, self._total_tasks, tasks, subtasks)
        source_schema = _schema_from_info(info)
        # Previously imported tensors use VECTOR at the innermost dimension.
        legacy_schema = _schema_from_info(info, legacy_vectors=True)
        source_schema = pa.schema([
            legacy_schema.field(field.name)
            if target_schema.get_field_index(field.name) >= 0
            and target_schema.field(field.name).type == legacy_schema.field(field.name).type
            else field
            for field in source_schema
        ])
        if validate_metadata:
            _validate_lerobot_schema(
                source_schema, target_schema, self.repo_id,
                source_local=self.meta.datasets is not None)
        else:
            _validate_reader_schema(
                source_schema, target_schema, self.repo_id)
        validation_context = _build_frame_validation_context(
            self.meta,
            self._episode_ranges,
            self._episode_fps,
            tasks,
            subtasks,
            source_schema.field("timestamp").type,
        )
        projection = list(self._features)
        missing = set(projection) - set(target_schema.names)
        if missing:
            raise ValueError(
                "LeRobot frame schema is missing fields: %s"
                % sorted(missing))
        return projection, validation_context, subtasks

    def _init_delta_projection(self, validation_context, subtasks):
        self._task_names = validation_context["task_names"]
        self._subtask_names = validation_context["subtask_names"]
        self._delta_projection = None
        if self._delta_indices:
            self._delta_projection = list(dict.fromkeys(
                [
                    "index", "episode_index", "frame_index", "timestamp",
                    "task_index",
                ]
                + (["subtask_index"] if subtasks is not None else [])
                + list(self.delta_timestamps)
            ))

    @property
    def features(self):
        return self._features

    @property
    def fps(self):
        return self._fps

    @property
    def episode_fps(self):
        return self._episode_fps

    @property
    def num_frames(self):
        if self.episodes is None:
            return self._total_frames
        return self._selected_ends[-1] if self._selected_ends else 0

    @property
    def num_episodes(self):
        return self._total_episodes if self.episodes is None \
            else len(self.episodes)

    def __len__(self):
        return self.num_frames

    @property
    def absolute_to_relative_idx(self):
        if self._selected_ranges is None:
            return None
        result = {}
        relative = 0
        for begin, end in self._selected_ranges:
            for absolute in range(begin, end):
                result[absolute] = relative
                relative += 1
        return result

    def get_item(self, index):
        """Return one fully assembled frame."""
        return self.get_items([index])[0]

    def get_items(self, indices):
        """Return fully assembled frames for one batch."""
        reader, padding_format = _TEMPORAL_READER.get()
        return self._get_items(
            indices, return_batch=False, share_memory=False,
            padding_key_format=padding_format if reader is self else self._padding_key_format)

    def _get_batch(self, indices, share_memory, *, padding_key_format=_padding_key_format):
        return self._get_items(
            indices, return_batch=True, share_memory=share_memory, padding_key_format=padding_key_format)

    def _get_items(self, indices, return_batch, share_memory, *, excluded=(),
                   padding_key_format=_padding_key_format):
        dataset_indices = [
            _normalize_index(index, len(self)) for index in indices
        ]
        if not dataset_indices:
            return []
        frame_indices = [
            self._global_index(index) for index in dataset_indices
        ]
        plans = [self._plan(index) for index in frame_indices]

        unique_frame_indices = sorted(set(frame_indices))
        unique_frame_index_set = set(unique_frame_indices)
        delta_indices = sorted({
            position
            for plan in plans
            for positions in plan["windows"].values()
            for position in positions
            if position not in unique_frame_index_set
        })
        lookup_indices = sorted(unique_frame_index_set.union(delta_indices))
        projection = self._projection
        if excluded:
            projection = [name for name in projection if name not in excluded]
        rows = self._read_rows(lookup_indices, projection)
        base_rows = {
            index: rows[index] for index in unique_frame_indices
        }
        delta_rows = {
            index: {
                name: rows[index][name] for name in self._delta_projection
            }
            for index in delta_indices
        } if delta_indices else {}

        _attach_task_labels(
            base_rows, self._task_names, self._subtask_names)
        row_groups = [base_rows, delta_rows]
        if self._file_io is not None:
            image_sources = _image_blob_sources(
                row_groups, self._image_keys)
            for attempt in range(_IMAGE_READ_ATTEMPTS):
                if attempt:
                    _restore_image_blob_sources(image_sources)
                try:
                    _resolve_image_blobs(
                        self._read_table if self._read_table is not None else self._file_io,
                        row_groups,
                        self._image_keys,
                        self.blob_parallelism,
                    )
                    _decode_image_rows(
                        row_groups,
                        self._image_keys,
                        self._features,
                        self.return_uint8,
                    )
                    break
                except OSError:
                    if attempt + 1 == _IMAGE_READ_ATTEMPTS:
                        raise
        else:
            _decode_image_rows(
                row_groups,
                self._image_keys,
                self._features,
                self.return_uint8,
            )

        # Transforms may shrink frames; assemble those windows one sample at a time.
        video_windows = {} if self.image_transforms is not None else _decode_video_windows(
            plans, rows, getattr(self, "_video_collators", ()),
            self._features, self.return_uint8,
            return_batch=return_batch, share_memory=share_memory,
            decoders_per_payload=getattr(
                self, "_video_decoders_per_payload",
                CoreOptions.READ_VIDEO_DECODERS_PER_PAYLOAD.default_value()),
            decode_pool=getattr(self, "_video_decode_pool", None),
            decode_parallelism=getattr(
                self, "_video_decode_parallelism",
                CoreOptions.READ_VIDEO_DECODE_PARALLELISM.default_value()))
        for group in row_groups:
            for row in group.values():
                for key in video_windows:
                    row.pop(key, None)
        _decode_video_rows(
            row_groups, getattr(self, "_video_collators", ()),
            decode_pool=getattr(self, "_video_decode_pool", None),
            decode_parallelism=getattr(
                self, "_video_decode_parallelism",
                CoreOptions.READ_VIDEO_DECODE_PARALLELISM.default_value()))
        converted = {
            position: _torch_row(
                row, self._features, self.return_uint8)
            for position, row in base_rows.items()
        }
        window_keys = {key for plan in plans for key in plan["windows"]}
        converted.update({
            position: _torch_row(
                {key: value for key, value in row.items()
                 if key in window_keys},
                self._features, self.return_uint8)
            for position, row in delta_rows.items()
        })

        import torch
        visual_windows = _stack_visual_windows(
            plans, converted, [key for key in self._visual_keys
                               if key not in video_windows]
        ) if self.image_transforms is None and plans[0]["windows"] else {}
        visual_windows.update(video_windows)
        duplicates = _duplicate_indices(plans)
        depth_units = getattr(self, "_image_depth_units", {})
        if depth_units:
            from lerobot.datasets.video_utils import convert_image_depth_units
        result = []
        for offset, plan in enumerate(plans):
            item = dict(converted[plan["index"]])
            if plan["index"] in duplicates:
                item = {
                    key: value.clone() if torch.is_tensor(value) else value
                    for key, value in item.items()
                }
            for key, positions in plan["windows"].items():
                if key in visual_windows:
                    item[key] = visual_windows[key][offset]
                else:
                    values = [converted[position][key] for position in positions]
                    if _contains_none(values):
                        item[key] = (None if key != "subtask_index"
                                     and all(value is None for value in values) else values)
                    else:
                        item[key] = torch.stack(values)
            for key, mask in plan["padding"].items():
                item[padding_key_format % key] = mask
            if self.image_transforms is not None:
                for key in self._visual_keys:
                    if item.get(key) is not None and key not in getattr(self, "_depth_keys", ()):
                        item[key] = self.image_transforms(item[key])
            if depth_units:
                for key, unit in depth_units.items():
                    value = item.get(key)
                    if isinstance(value, list):
                        converted_values = []
                        for frame in value:
                            entry = {key: frame}
                            if frame is not None:
                                convert_image_depth_units(entry, {key: unit}, self._depth_output_unit)
                            converted_values.append(entry[key])
                        item[key] = converted_values
                    elif value is not None:
                        convert_image_depth_units(item, {key: unit}, self._depth_output_unit)
            result.append(item)
        if return_batch:
            return _collate_lerobot_batch(result, video_windows)
        _pack_nullable_labels(result)
        return result

    def __getitem__(self, index):
        if isinstance(index, slice):
            return self.get_items(range(*index.indices(len(self))))
        return self.get_item(index)

    def __getitems__(self, indices):
        return self.get_items(indices)

    def close(self):
        pool = getattr(self, "_video_decode_pool", None)
        if pool is not None:
            pool.close()
        first_error = None
        for collator in getattr(self, "_video_collators", ()):
            try:
                collator.close()
            except Exception as error:
                if first_error is None:
                    first_error = error
        rows = getattr(self, "_frame_rows", None)
        self._frame_rows = None
        if rows is not None:
            try:
                rows.close()
            except Exception as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def _read_rows(self, indices, projection):
        if not indices:
            return {}
        rows = self._frame_rows if self._frame_rows is not None else self
        return _read_reader_rows(
            rows,
            projection,
            indices,
            self.schema,
            self._validation_context,
            self.tolerance_s,
            self._features,
        )

    def set_image_transforms(self, image_transforms):
        if image_transforms is not None and not callable(image_transforms):
            raise TypeError("image_transforms must be callable or None.")
        self.image_transforms = image_transforms

    def clear_image_transforms(self):
        self.image_transforms = None

    def _global_index(self, index):
        if self._selected_ranges is None:
            return index
        range_index = bisect.bisect_right(self._selected_ends, index)
        previous_end = self._selected_ends[range_index - 1] \
            if range_index else 0
        return self._selected_ranges[range_index][0] + index - previous_end

    def _plan(self, index):
        windows = {}
        padding = {}
        if self._delta_indices:
            episode = bisect.bisect_right(self._episode_ends, index)
            begin, end = self._episode_ranges[episode]
            import torch
            for key, deltas in self._delta_indices[self._episode_fps[episode]].items():
                windows[key] = [
                    min(max(index + delta, begin), end - 1)
                    for delta in deltas
                ]
                padding[key] = torch.BoolTensor([
                    not begin <= index + delta < end for delta in deltas
                ])
        return {"index": index, "windows": windows, "padding": padding}

    def __repr__(self):
        return (
            "%s(repo_id=%r, episodes=%d, frames=%d, features=%r)"
            % (self.__class__.__name__, self.repo_id, self.num_episodes,
               self.num_frames, list(self.features)))


class _PaimonTableDatasetReader(PaimonDatasetReader):

    @staticmethod
    def _load_metadata(table, tag_name, dataset_index, dataset_id):
        return _load_source_dataset(table, tag_name, dataset_index, dataset_id)

    def __init__(
            self,
            table,
            *,
            tag_name=None,
            episodes=None,
            dataset_index=None,
            dataset_id=None,
            image_transforms=None,
            delta_timestamps=None,
            tolerance_s=1e-4,
            blob_parallelism=16,
            video_backend=None,
            video_metadata_cache=None,
            return_uint8=False,
            _source_group=None,
            _source_episodes=None,
            _shared_rows=None):
        self._shared_rows = _shared_rows
        if _source_group is None:
            self._frames_table, meta = self._load_metadata(table, tag_name, dataset_index, dataset_id)
        else:
            self._frames_table, meta = _load_source_dataset(
                table, tag_name, dataset_index, dataset_id, _group=_source_group,
                _episodes=_source_episodes)
        self.dataset_id = getattr(meta, "dataset_id", None)
        self.tag_name = tag_name
        super().__init__(
            meta,
            schema=_target_schema(self._frames_table),
            episodes=episodes,
            image_transforms=image_transforms,
            delta_timestamps=delta_timestamps,
            tolerance_s=tolerance_s,
            blob_parallelism=blob_parallelism,
            video_backend=video_backend,
            video_metadata_cache=video_metadata_cache,
            return_uint8=return_uint8,
            _resolved_meta=True,
        )
        if "dataset_id" in self.meta.__dict__:
            self.meta._stats_loader = partial(
                self.meta._stats_loader, frames_table=self._read_table)

    def read_indices(self, indices, columns):
        return self._frame_rows.read_indices(indices, columns)

    def _validate_physical_metadata(self):
        return True

    def _open_frame_rows(self, projection):
        rows = self._shared_rows
        if rows is None:
            rows = _PaimonTableFrameReader(self._frames_table, columns=projection)
        table_total_frames = getattr(self.meta, "_table_total_frames", self._total_frames)
        if rows.num_rows != table_total_frames:
            raise ValueError(
                "Paimon table has %d rows but metadata declares %d frames."
                % (rows.num_rows, table_total_frames))
        return self._wrap_frame_rows(rows)

    def _wrap_frame_rows(self, rows):
        if self.meta.datasets is not None:
            return _SourceFrameReader(rows, self.dataset_id, self._total_frames,
                                      owns_reader=self._shared_rows is None)
        return rows


class _PaimonMultiTableDatasetReader(_PaimonTableDatasetReader):

    @staticmethod
    def _load_metadata(table, tag_name, dataset_index, dataset_id):
        return _load_dataset(table, tag_name)

    def _wrap_frame_rows(self, rows):
        if self.meta.datasets is not None:
            rows = _SourceEpisodeFrameReader(
                rows, self.meta.datasets,
                getattr(self.meta, "_source_vocabulary_maps", None))
        return rows


class _SourceFrameReader:
    """Read one source's physical keys without translating its local IDs."""

    def __init__(self, reader, dataset_id, num_rows, *, owns_reader=True):
        self._owns_reader = owns_reader
        self._reader = reader
        self._dataset_id = dataset_id
        self.num_rows = num_rows
        self.file_io = reader.file_io
        self.snapshot_id = reader.snapshot_id
        self._table = reader._table
        self._locator = reader._locator

    def read_indices(self, indices, columns):
        keys = [(self._dataset_id, index) for index in indices]
        data = self._reader.read_keys(keys, columns)
        expected = set(keys)
        actual = list(zip(data["dataset_id"].to_pylist(), data["index"].to_pylist()))
        if len(actual) != len(expected) or set(actual) != expected:
            raise ValueError("LeRobot frame keys are missing or duplicated.")
        return data.select(columns)

    def close(self):
        if self._owns_reader:
            self._reader.close()


class _SourceEpisodeFrameReader:
    """Present source-local Episode IDs as ordinals to the training reader."""

    def __init__(self, reader, datasets, vocabulary_maps=None):
        self._reader = reader
        ranges = _source_dataset_ranges(datasets)
        self._physical_ids = [source["id"] for source in datasets]
        self._id_to_ordinal = {value: ordinal
                               for ordinal, value in enumerate(self._physical_ids)}
        self._frame_starts = [source[3] for source in ranges]
        self._frame_ends = [source[4] for source in ranges]
        self._episode_offsets = pa.array(
            [source[1] for source in ranges],
            type=pa.int64())
        self._episode_counts = pa.array(
            [source[2] - source[1] for source in ranges], type=pa.int64())
        self._vocabulary = {}
        for name, sources in (vocabulary_maps or {}).items():
            if any(isinstance(source, dict) for source in sources):
                self._vocabulary[name] = [
                    source if isinstance(source, dict) else dict(enumerate(source))
                    for source in sources]
                continue
            offsets, counts, values = [], [], []
            for source in sources:
                offsets.append(len(values))
                counts.append(len(source))
                values.extend(source)
            self._vocabulary[name] = (
                pa.array(offsets, type=pa.int64()),
                pa.array(counts, type=pa.int64()),
                pa.array(values, type=pa.int64()))
        self.num_rows = reader.num_rows
        self.file_io = reader.file_io
        self.snapshot_id = reader.snapshot_id
        self._table = reader._table
        self._locator = reader._locator

    def read_indices(self, indices, columns):
        mapped = [name for name in self._vocabulary if name in columns]
        projection = list(columns)
        if "dataset_id" not in projection:
            projection.append("dataset_id")
        if "index" not in projection:
            projection.append("index")
        keys = []
        for index in indices:
            dataset_index = bisect.bisect_right(self._frame_ends, index)
            if dataset_index >= len(self._frame_ends) or index < 0:
                raise IndexError("LeRobot frame index %d is out of range." % index)
            keys.append((self._physical_ids[dataset_index],
                         index - self._frame_starts[dataset_index]))
        data = self._reader.read_keys(keys, projection)
        if data.num_rows == 0:
            return data.select(columns)
        expected = set(keys)
        actual = list(zip(data["dataset_id"].to_pylist(),
                          data["index"].to_pylist()))
        if len(actual) != len(expected) or set(actual) != expected:
            raise ValueError("LeRobot frame keys are missing or duplicated.")
        data = data.set_column(
            data.schema.get_field_index("index"), data.schema.field("index"),
            pa.array([self._frame_starts[self._id_to_ordinal[dataset_id]] + local
                      for dataset_id, local in actual], type=pa.int64()))
        source_ids = pa.array([self._id_to_ordinal[value]
                               for value in data["dataset_id"].to_pylist()],
                              type=pa.int64())
        if "episode_index" in columns:
            try:
                local_ids = data["episode_index"]
                offsets = pc.take(self._episode_offsets, source_ids)
                counts = pc.take(self._episode_counts, source_ids)
                valid = pc.and_(pc.greater_equal(local_ids, 0),
                                pc.less(local_ids, counts))
                if valid.null_count or not pc.all(valid).as_py():
                    raise ValueError("LeRobot frame has an invalid source Episode key.")
                ordinals = pc.add_checked(offsets, local_ids)
            except (pa.ArrowInvalid, pa.ArrowIndexError, TypeError) as error:
                raise ValueError("LeRobot frame has an invalid source Episode key.") from error
            data = data.set_column(
                data.schema.get_field_index("episode_index"),
                data.schema.field("episode_index"), ordinals)
        for name in mapped:
            vocabulary = self._vocabulary[name]
            try:
                if isinstance(vocabulary, list):
                    translated = pa.array([vocabulary[source_id][task_id]
                                           for source_id, task_id in zip(
                                               source_ids.to_pylist(), data[name].to_pylist())],
                                          type=pa.int64())
                else:
                    offsets, counts, values = vocabulary
                    local_ids = data[name]
                    if name == "task_index" and local_ids.null_count:
                        raise ValueError("LeRobot frame has an invalid source task_index.")
                    valid = pc.and_(pc.greater_equal(local_ids, 0),
                                    pc.less(local_ids, pc.take(counts, source_ids)))
                    if not pc.all(pc.fill_null(valid, True)).as_py():
                        raise ValueError("LeRobot frame has an invalid source %s." % name)
                    translated = pc.take(
                        values, pc.add_checked(pc.take(offsets, source_ids), local_ids))
            except (KeyError, pa.ArrowInvalid, pa.ArrowIndexError, TypeError) as error:
                raise ValueError("LeRobot frame has an invalid source %s." % name) from error
            data = data.set_column(data.schema.get_field_index(name),
                                   data.schema.field(name), translated)
        return data.select(columns)

    def close(self):
        self._reader.close()


def _official_dataset_type(name):
    from importlib.metadata import PackageNotFoundError, version

    try:
        installed = version("lerobot")
    except PackageNotFoundError:
        return None

    from packaging.version import Version
    if Version(installed).release < (0, 7):
        return None
    from pypaimon.multimodal.lerobot import dataset_adapter

    return getattr(dataset_adapter, name)


class _LeRobotDataset:
    """Map-style facade shared by the single-source and combined readers."""

    _padding_key_format = PaimonDatasetReader._padding_key_format

    def __new__(cls, *args, **kwargs):
        _require_dataset_python()
        if cls is PaimonLeRobotDataset:
            official = _official_dataset_type(cls.__name__)
            if official is not None:
                return object.__new__(official)
        return object.__new__(cls)

    def __init__(
            self,
            table,
            *,
            tag_name=None,
            episodes=None,
            dataset_index=None,
            dataset_id=None,
            image_transforms=None,
            delta_timestamps=None,
            tolerance_s=1e-4,
            blob_parallelism=16,
            video_backend=None,
            video_metadata_cache=None,
            return_uint8=False):
        _require_dataset_python()
        if isinstance(table, PaimonDatasetReader):
            if (
                tag_name is not None
                or episodes is not None
                or dataset_index is not None
                or dataset_id is not None
                or image_transforms is not None
                or delta_timestamps is not None
                or tolerance_s != 1e-4
                or blob_parallelism != 16
                or video_backend is not None
                or video_metadata_cache is not None
                or return_uint8
            ):
                raise ValueError(
                    "Configure Dataset options on PaimonDatasetReader.")
            self.reader = table
        else:
            self.reader = self._reader_class(
                table,
                tag_name=tag_name,
                episodes=episodes,
                dataset_index=dataset_index,
                dataset_id=dataset_id,
                image_transforms=image_transforms,
                delta_timestamps=delta_timestamps,
                tolerance_s=tolerance_s,
                blob_parallelism=blob_parallelism,
                video_backend=video_backend,
                video_metadata_cache=video_metadata_cache,
                return_uint8=return_uint8,
            )

    def __len__(self):
        return len(self.reader)

    def __getitem__(self, index):
        return self.reader[index]

    def __getitems__(self, indices):
        return self.reader.get_items(indices)

    def to_dataloader(self, **kwargs):
        """Create a DataLoader that assembles video windows once per batch."""
        collate_fn = kwargs.pop("collate_fn", None)
        if collate_fn is not None:
            raise ValueError(
                "%s.to_dataloader manages collate_fn." % type(self).__name__)
        from torch.utils.data import DataLoader
        num_workers = kwargs.get("num_workers", 0)
        batched = _LeRobotDataLoaderAdapter(
            self, share_memory=bool(num_workers))
        return DataLoader(batched, collate_fn=_identity, **kwargs)

    @property
    def return_uint8(self):
        return self.reader.return_uint8

    @return_uint8.setter
    def return_uint8(self, value):
        if not isinstance(value, bool):
            raise TypeError("return_uint8 must be a boolean.")
        self.reader.return_uint8 = value

    @property
    def image_transforms(self):
        return self.reader.image_transforms

    @image_transforms.setter
    def image_transforms(self, value):
        self.reader.set_image_transforms(value)

    def set_image_transforms(self, image_transforms):
        self.reader.set_image_transforms(image_transforms)

    def clear_image_transforms(self):
        self.reader.clear_image_transforms()

    def close(self):
        self.reader.close()

    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        reader = self.__dict__.get("reader")
        if reader is None:
            raise AttributeError(name)
        return getattr(reader, name)

    def __repr__(self):
        return repr(self.reader).replace(
            self.reader.__class__.__name__, self.__class__.__name__, 1)


class PaimonLeRobotDataset(_LeRobotDataset):
    """Read one source dataset, retaining its local indices and statistics.

    Select ``dataset_id`` (the stored UUID) or ``dataset_index`` (UUID order)
    when the table group contains multiple sources. ``episodes`` is local to
    that source. A group with one source needs no selector.
    """

    _reader_class = _PaimonTableDatasetReader


class PaimonMultiLeRobotDataset:
    """Combine stored sources with MultiLeRobotDataset on LeRobot 0.7.

    Samples retain source-local IDs and include ``dataset_index``. LeRobot
    0.4 retains the legacy combined view.
    """

    def __new__(cls, *args, **kwargs):
        _require_dataset_python()
        if cls is PaimonMultiLeRobotDataset:
            cls = _official_dataset_type(cls.__name__) or _LegacyPaimonMultiLeRobotDataset
        return object.__new__(cls)


class _LegacyPaimonMultiLeRobotDataset(_LeRobotDataset, PaimonMultiLeRobotDataset):
    """LeRobot 0.4 compatibility for the combined training view."""

    _reader_class = _PaimonMultiTableDatasetReader

    def __init__(
            self,
            table,
            *,
            tag_name=None,
            episodes=None,
            image_transforms=None,
            delta_timestamps=None,
            tolerance_s=1e-4,
            blob_parallelism=16,
            video_backend=None,
            video_metadata_cache=None,
            return_uint8=False):
        super().__init__(
            table, tag_name=tag_name, episodes=episodes,
            image_transforms=image_transforms, delta_timestamps=delta_timestamps,
            tolerance_s=tolerance_s, blob_parallelism=blob_parallelism,
            video_backend=video_backend, video_metadata_cache=video_metadata_cache,
            return_uint8=return_uint8)


class _LeRobotDataLoaderAdapter:

    def __init__(self, dataset, share_memory):
        self.dataset = dataset
        self.share_memory = share_memory

    def __len__(self):
        return len(self.dataset)

    def __getitem__(self, index):
        return self.dataset[index]

    def __getitems__(self, indices):
        # The fused batch path would skip a custom reader's per-sample processing.
        if type(self.dataset.reader).get_items is not PaimonDatasetReader.get_items:
            return _collate_lerobot_batch(self.dataset.__getitems__(indices), video_windows={})
        return self.dataset.reader._get_batch(
            indices, self.share_memory, padding_key_format=self.dataset._padding_key_format)

    @property
    def return_uint8(self):
        return self.dataset.return_uint8

    @return_uint8.setter
    def return_uint8(self, value):
        self.dataset.return_uint8 = value

    @property
    def image_transforms(self):
        return self.dataset.image_transforms

    @image_transforms.setter
    def image_transforms(self, value):
        self.dataset.image_transforms = value

    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        dataset = self.__dict__.get("dataset")
        if dataset is None:
            raise AttributeError(name)
        return getattr(dataset, name)


class _PaimonLeRobotMetadata:

    def __init__(
            self, repo_id, tag_name, info, stats, episodes, tasks,
            subtasks, datasets=None):
        self.repo_id = repo_id
        self.revision = tag_name
        self.info = info
        self.stats = stats
        self.episodes = episodes
        self.tasks = tasks
        self.subtasks = subtasks
        self.datasets = datasets
        self._compress_episodes = False

    @property
    def stats(self):
        loader = self.__dict__.get("_stats_loader")
        if loader is not None:
            self.stats = loader()
        return self.__dict__["stats"]

    @stats.setter
    def stats(self, value):
        self.__dict__["stats"] = value
        self.__dict__.pop("_stats_loader", None)

    def __getstate__(self):
        state = self.__dict__.copy()
        if state.get("_compress_episodes", False):
            # Keep worker-startup payloads small without changing Dataset state.
            state["episodes"] = zlib.compress(
                pickle.dumps(self.episodes, protocol=pickle.HIGHEST_PROTOCOL),
                level=1)
            state["_episodes_zlib"] = True
        return state

    def __setstate__(self, state):
        if state.pop("_episodes_zlib", False):
            state["episodes"] = pickle.loads(zlib.decompress(state["episodes"]))
        self.__dict__.update(state)

    def __getattr__(self, name):
        info = self.__dict__.get("info", {})
        try:
            return info[name]
        except KeyError as error:
            raise AttributeError(name) from error

    @property
    def storage_format(self):
        return "paimon"

    @property
    def image_keys(self):
        return [
            name for name, feature in self.features.items()
            if feature["dtype"] == "image"
        ]

    @property
    def video_keys(self):
        return [
            name for name, feature in self.features.items()
            if feature["dtype"] == "video"
        ]

    @property
    def camera_keys(self):
        return [
            name for name, feature in self.features.items()
            if feature["dtype"] in ("image", "video")
        ]

    @property
    def names(self):
        return {
            name: feature.get("names")
            for name, feature in self.features.items()
        }

    @property
    def shapes(self):
        return {
            name: tuple(feature["shape"])
            for name, feature in self.features.items()
        }

    def get_task_index(self, task):
        if hasattr(self.tasks, "loc"):
            if task not in self.tasks.index:
                return None
            return int(self.tasks.loc[task].task_index)
        try:
            return list(self.tasks).index(task)
        except ValueError:
            return None


def _reader_metadata(metadata):
    info = _metadata_member(metadata, "info")
    if not isinstance(info, Mapping) and not callable(getattr(info, "to_dict", None)):
        raise TypeError(
            "PaimonDatasetReader metadata must contain an info map.")
    info = _info_dict(info)
    features = info.get("features")
    if isinstance(features, Mapping):
        info["features"] = {
            name: dict(feature) for name, feature in features.items()
        }
        for feature in info["features"].values():
            if "shape" in feature:
                feature["shape"] = tuple(feature["shape"])
    stats = _metadata_member(metadata, "stats")
    return _PaimonLeRobotMetadata(
        str(_metadata_member(metadata, "repo_id", "custom-reader")),
        _metadata_member(metadata, "revision"),
        info,
        _numpy_stats(stats) if stats is not None else None,
        _metadata_member(metadata, "episodes"),
        _metadata_member(metadata, "tasks"),
        _metadata_member(metadata, "subtasks"),
        _metadata_member(metadata, "datasets"),
    )


def _source_metadata_columns(datasets_table):
    columns = ["id", "name", "info", "tasks", "subtasks", "stats"]
    schema = _target_schema(datasets_table)
    if _READ_CONTROL_STATS_COLUMN in schema.names:
        field = schema.field(_READ_CONTROL_STATS_COLUMN)
        if (field.metadata or {}).get(b"description") == \
                _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8"):
            columns.append(_READ_CONTROL_STATS_COLUMN)
    return columns


def _load_dataset(table, tag_name, dataset_index=None):
    raw_table = getattr(table, "raw_table", None)
    if raw_table is None:
        raise TypeError("table must be a MultimodalTable.")
    if tag_name is not None:
        _validate_tag_name(tag_name)
    identifiers = _companion_table_identifiers(raw_table)
    catalog = table.catalog
    frames = _component_table(catalog, raw_table, tag_name)
    episodes_table = _component_table(
        catalog, catalog.get_table(identifiers["episodes"]), tag_name)
    source_local_layout = "dataset_id" in _target_schema(episodes_table).names
    datasets_table = _component_table(
        catalog, catalog.get_table(identifiers["datasets"]), tag_name)
    source_columns = _source_metadata_columns(datasets_table)
    source_rows = _read_arrow(datasets_table, source_columns).sort_by("id").to_pylist()
    datasets = ([{key: value for key, value in row.items()
                  if key not in ("tasks", "subtasks", "stats", _READ_CONTROL_STATS_COLUMN)}
                 for row in source_rows] if source_local_layout else None)
    if dataset_index is not None and (datasets is None or dataset_index >= len(datasets)):
        raise ValueError("LeRobot source dataset_index %d does not exist." % dataset_index)
    if source_local_layout and tag_name is None and any(
            row["stats"] is not None and not row.get(_READ_CONTROL_STATS_COLUMN)
            for row in source_rows):
        # Legacy control statistics are read from Episodes on demand.
        snapshot = episodes_table.latest_snapshot()
        if snapshot is not None:
            episodes_table = _time_travel_table(episodes_table, snapshot_id=snapshot.id)
    episodes = _episode_dataset(episodes_table, datasets)
    tasks, task_maps = _source_vocabulary(source_rows, "task")
    source_vocabulary_maps = ({"task_index": task_maps}
                              if source_local_layout else None)
    subtasks, subtask_maps = _source_vocabulary(source_rows, "subtask")
    if source_vocabulary_maps is not None and subtask_maps is not None:
        source_vocabulary_maps["subtask_index"] = subtask_maps

    stats = None
    if dataset_index is not None:
        ranges = _source_dataset_ranges(datasets)
        info = ranges[dataset_index][0]
        for field in _target_schema(frames):
            feature = info["features"].get(field.name)
            if feature is not None:
                _widen_frame_feature(feature, field)
        # Use the selected Dataset's features in the group's index space.
        info.update(total_episodes=ranges[-1][2], total_frames=ranges[-1][4],
                    total_tasks=len(tasks), splits={"train": "0:%d" % ranges[-1][2]})
        if any(item[0].get("fps") != info.get("fps") for item in ranges):
            info["fps"] = None
        if "subtask_index" not in info["features"]:
            subtasks = None
        elif subtasks is not None:
            info["total_subtasks"] = len(subtasks)
    elif source_local_layout:
        info = _merged_source_info(source_rows, tasks, subtasks, _target_schema(frames))
    else:
        info = json.loads(source_rows[0]["info"])
        value = source_rows[0]["stats"]
        stats = _numpy_stats(json.loads(value)) if value is not None else None
    for feature in info.get("features", {}).values():
        feature["shape"] = tuple(feature["shape"])
    metadata = _PaimonLeRobotMetadata(
        str(table.identifier), tag_name, info, stats, episodes, tasks,
        subtasks, datasets)
    if source_local_layout:
        metadata._stats_loader = partial(
            _merged_source_stats, source_rows, episodes_table, dataset_index=dataset_index)
    metadata._source_vocabulary_maps = source_vocabulary_maps
    metadata._compress_episodes = True
    return frames, metadata


def _resolve_group_tables(catalog, frames, tag_name, *, snapshot_ids=None, prefix=None):
    """Resolve managed links on the selected frame snapshot before opening companions."""

    if tag_name is not None:
        _validate_tag_name(tag_name)

    def pin(table, name):
        if snapshot_ids is not None:
            table = _time_travel_table(table, snapshot_id=snapshot_ids[name])
        table = _component_table(catalog, table, tag_name)
        return table.copy_with_snapshot(table.resolve_snapshot())

    frames = pin(frames, "frames")
    if tag_name is not None or snapshot_ids is not None:
        # Time travel retains current runtime options. Resolve only the companion
        # links from the stored schema, including their absence in legacy groups.
        snapshot = frames.resolve_snapshot()
        schema = frames.metadata_reader().schema(snapshot.schema_id)
        if schema is None:
            raise ValueError(f"Missing schema {snapshot.schema_id} for LeRobot frames snapshot {snapshot.id}.")
        frames = frames.copy_without_time_travel({
            key: schema.options.get(key) for key in _COMPANION_OPTION_KEYS.values()
        })
    if prefix is None or any(k in frames.options() for k in _COMPANION_OPTION_KEYS.values()):
        identifiers = _companion_table_identifiers(frames)
    else:
        identifiers = {key: _companion_identifier(prefix, "_" + key) for key in ("episodes", "datasets")}
    episodes = pin(catalog.get_table(identifiers["episodes"]), "episodes")
    datasets = pin(catalog.get_table(identifiers["datasets"]), "datasets")
    return frames, episodes, datasets


def _load_source_group(table, tag_name):
    raw_table = getattr(table, "raw_table", None)
    if raw_table is None:
        raise TypeError("table must be a MultimodalTable.")
    frames, episodes_table, datasets_table = _resolve_group_tables(table.catalog, raw_table, tag_name)
    source_rows = _read_arrow(datasets_table, _source_metadata_columns(datasets_table)).sort_by("id").to_pylist()
    if not source_rows:
        raise ValueError("LeRobot Dataset metadata is required.")
    ranges = _source_dataset_ranges(source_rows)
    return frames, episodes_table, source_rows, ranges


def _load_source_dataset(table, tag_name, dataset_index, dataset_id, _group=None, _episodes=None):
    frames, episodes_table, source_rows, ranges = (
        _load_source_group(table, tag_name) if _group is None else _group)
    table_total_frames = ranges[-1][4]
    source = _select_source(source_rows, dataset_index, dataset_id)
    source_ordinal = dataset_index if dataset_index is not None else source_rows.index(source)
    _, episode_offset, _, frame_offset, _ = ranges[source_ordinal]
    source_local_layout = "dataset_id" in _target_schema(episodes_table).names
    datasets = [{key: source[key] for key in ("id", "name", "info")}] if source_local_layout else None
    episodes = _episode_dataset(
        episodes_table, datasets, dataset_id=source["id"] if source_local_layout else None,
        _data=_episodes)
    tasks, task_maps = _source_vocabulary([source], "task")
    if isinstance(task_maps[0], dict):
        tasks["task_index"] = tasks["task_index"].map(
            {combined: local for local, combined in task_maps[0].items()})
    subtasks, _ = _source_vocabulary([source], "subtask")
    info = json.loads(source["info"])
    for field in _target_schema(frames):
        feature = info["features"].get(field.name)
        if feature is not None:
            _widen_frame_feature(feature, field)
    for feature in info.get("features", {}).values():
        feature["shape"] = tuple(feature["shape"])
    stats = json.loads(source["stats"]) if source["stats"] is not None else None
    control_offsets = {"index": frame_offset, "episode_index": episode_offset}
    if stats is not None and source.get(_READ_CONTROL_STATS_COLUMN):
        for singular in ("task", "subtask"):
            name, kind = singular + "_index", singular + "s"
            if name in stats or not source.get(kind):
                continue
            by_text = {}
            for previous in source_rows[:source_ordinal + 1]:
                for entry in sorted(previous.get(kind) or (), key=lambda row: row[name]):
                    by_text.setdefault(entry[singular], len(by_text))
            offsets = {by_text[entry[singular]] - entry[name] for entry in source[kind]}
            if len(offsets) == 1:
                control_offsets[name] = offsets.pop()
    metadata = _PaimonLeRobotMetadata(
        str(table.identifier), tag_name, info, None, episodes, tasks, subtasks, datasets)
    metadata.dataset_id = source["id"]
    metadata._stats_loader = partial(
        _local_source_stats, source, episodes_table,
        control_offsets=control_offsets)
    metadata._table_total_frames = table_total_frames
    metadata._compress_episodes = True
    return frames, metadata


def _local_source_stats(source, episodes_table, control_offsets=None, frames_table=None):
    if source["stats"] is None:
        return None
    stats = json.loads(source["stats"])
    features = json.loads(source["info"])["features"]
    missing = [name for name in _CONTROLS if name in features and name not in stats]
    summaries = json.loads(source.get(_READ_CONTROL_STATS_COLUMN) or "{}")
    for name, offset in (control_offsets or {}).items():
        if name in missing and name in summaries:
            # Only constant ID shifts can be undone from summary statistics.
            summary = dict(summaries[name])
            for metric in ("min", "max", "mean", "q01", "q10", "q50", "q90", "q99"):
                if summary.get(metric) is not None:
                    summary[metric] = [value - offset for value in summary[metric]]
            stats[name] = summary
            missing.remove(name)
    if "subtask_index" in missing and source.get("subtasks") is None:
        # Unresolved subtask summaries already use the source's original IDs.
        summary = summaries.get("subtask_index")
        if summary is not None:
            stats["subtask_index"] = summary
            missing.remove("subtask_index")
    if missing:
        original = dict(source)
        original.pop(_READ_CONTROL_STATS_COLUMN, None)
        selected = 0 if "dataset_id" in _target_schema(episodes_table).names else None
        derived = _merged_source_stats([original], episodes_table, dataset_index=selected)
        for name in missing:
            if name in derived:
                stats[name] = derived[name]
        missing = [name for name in missing if name not in stats]
    if missing and frames_table is not None:
        stats.update(_local_frame_control_stats(frames_table, source["id"], missing))
    return _numpy_stats(stats)


def _local_frame_control_stats(table, dataset_id, columns):
    builder = table.new_read_builder()
    if "dataset_id" in _target_schema(table).names:
        builder.with_filter(builder.new_predicate_builder().equal("dataset_id", dataset_id))
    builder.with_projection(columns)
    plan = builder.new_scan().plan()
    stats = {}
    with builder.new_read().to_arrow_batch_reader(plan.splits()) as batches:
        for batch in batches:
            for name in columns:
                values = pc.drop_null(batch[name])
                if len(values):
                    summary = _batch_stats(values.to_numpy(zero_copy_only=False))
                    stats[name] = (_merge_stats([stats[name], summary])
                                   if name in stats else summary)
    return stats


def _select_source(sources, dataset_index, dataset_id):
    if dataset_index is not None and dataset_id is not None:
        raise ValueError("Select either dataset_id or dataset_index.")
    if dataset_id is not None:
        if not isinstance(dataset_id, str):
            raise ValueError("dataset_id must be a stored Dataset UUID string.")
        for source in sources:
            if source["id"] == dataset_id:
                return source
        raise ValueError("LeRobot source dataset_id %r does not exist." % dataset_id)
    if dataset_index is None:
        if len(sources) != 1:
            raise ValueError(
                "Multiple LeRobot sources: select dataset_id or dataset_index, "
                "or use PaimonMultiLeRobotDataset to combine them.")
        return sources[0]
    if isinstance(dataset_index, bool) or not isinstance(dataset_index, int) or dataset_index < 0:
        raise ValueError("dataset_index must be a non-negative integer.")
    if dataset_index >= len(sources):
        raise ValueError("LeRobot source dataset_index %d does not exist." % dataset_index)
    return sources[dataset_index]


def _source_vocabulary(sources, singular):
    import pandas as pd

    field = singular + "s"
    index = singular + "_index"
    if not sources:
        raise ValueError("LeRobot Dataset metadata is required for %s." % field)
    values = [source.get(field) for source in sources]
    if all(value is None for value in values) and singular == "subtask":
        return None, None
    unresolved = singular == "subtask" and any(
        value is None and index in json.loads(source["info"])["features"]
        for source, value in zip(sources, values))
    if singular == "subtask":
        values = [value if value is not None else [] for value in values]
    elif any(not value for value in values):
        raise ValueError("LeRobot sources have invalid %s metadata." % field)
    by_text, rows, maps = {}, [], []
    for ordinal, entries in enumerate(values):
        if not isinstance(entries, (list, tuple)):
            raise ValueError("LeRobot source %d has invalid %s metadata." % (ordinal, field))
        labels = {}
        seen = set()
        for entry in entries:
            if not isinstance(entry, dict):
                raise ValueError("LeRobot source %d has invalid %s metadata." % (ordinal, field))
            local, label = entry.get(index), entry.get(singular)
            if not isinstance(local, int) or isinstance(local, bool) or local < 0 or local in labels \
                    or not isinstance(label, str) or label in seen:
                raise ValueError("LeRobot source %d has invalid %s metadata." %
                                 (ordinal, field))
            seen.add(label)
            labels[local] = label
        mapping = {}
        for local, label in sorted(labels.items()):
            if label not in by_text:
                by_text[label] = len(rows)
                rows.append({index: len(rows), singular: label})
            mapping[local] = by_text[label]
        if list(mapping) == list(range(len(mapping))):
            maps.append(list(mapping.values()))
        elif singular == "task":
            maps.append(mapping)
        else:
            raise ValueError("LeRobot source %d has invalid %s metadata." % (ordinal, field))
    if unresolved:
        # Validate known dictionaries before preserving unresolved source IDs.
        return None, None
    frame = pd.DataFrame(rows, columns=[index, singular]).set_index(singular)
    return frame, maps


def _merged_source_info(sources, tasks, subtasks, frame_schema):
    if not sources:
        raise ValueError("LeRobot Dataset metadata is required for info.")
    infos = []
    for ordinal, source in enumerate(sources):
        try:
            info = json.loads(source["info"])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("LeRobot source %d has invalid info." % ordinal) from error
        if not isinstance(info, dict) or not isinstance(info.get("features"), dict):
            raise ValueError("LeRobot source %d has invalid info." % ordinal)
        infos.append(info)
    merged = copy.deepcopy(infos[0])
    merged["features"] = {}
    for info in infos:
        for name, feature in info["features"].items():
            previous = merged["features"].get(name)
            if previous is None:
                merged["features"][name] = copy.deepcopy(feature)
                continue
            previous_dtype = previous["dtype"]
            dtype = feature["dtype"]
            if (_NUMERIC_DTYPE_WIDENINGS.get(previous_dtype, previous_dtype)
                    != _NUMERIC_DTYPE_WIDENINGS.get(dtype, dtype)
                    or _feature_shape(previous, name) != _feature_shape(feature, name)
                    or previous.get("names") != feature.get("names")):
                raise ValueError(
                    "LeRobot feature %s has different definitions across Datasets. "
                    "Use dataset_index to read one Dataset." % name)
    for field in _merge_schemas([_schema_from_info(info) for info in infos], widen_numeric=True):
        if field.name in frame_schema.names:
            _widen_frame_feature(merged["features"][field.name], frame_schema.field(field.name))
        if field.nullable:
            merged["features"][field.name]["nullable"] = True
    for key in list(merged):
        if key not in _REBUILT_INFO and key not in ("codebase_version", "robot_type", "fps") \
                and any(info.get(key) != merged[key] for info in infos):
            del merged[key]
    if any(info.get("robot_type") != merged.get("robot_type") for info in infos):
        merged["robot_type"] = None
    merged.update(total_frames=sum(info["total_frames"] for info in infos),
                  total_episodes=sum(info["total_episodes"] for info in infos),
                  total_tasks=len(tasks))
    merged["splits"] = {"train": "0:%d" % merged["total_episodes"]}
    merged.pop("fps_mode", None)
    mixed_fps = len({info["fps"] for info in infos}) > 1
    if mixed_fps:
        merged["fps"] = None
        for feature in merged["features"].values():
            if feature.get("dtype") != "video":
                continue
            feature.pop("fps", None)
            for key in ("info", "video_info"):
                if isinstance(feature.get(key), dict):
                    feature[key].pop("video.fps", None)
    if subtasks is not None:
        merged["total_subtasks"] = len(subtasks)
    else:
        merged.pop("total_subtasks", None)
    for key in ("total_chunks", "total_videos", "data_path", "video_path",
                "chunks_size", "data_files_size_in_mb", "video_files_size_in_mb"):
        merged.pop(key, None)
    for name, feature in merged["features"].items():
        if feature.get("dtype") != "video":
            continue
        for key in ("info", "video_info"):
            details = [info["features"][name].get(key) for info in infos
                       if name in info["features"]]
            details = [value if isinstance(value, dict) else {} for value in details]
            feature[key] = {k: v for k, v in details[0].items()
                            if all(value.get(k) == v for value in details[1:])}
    return merged


def _dataset_stats_label(source, index):
    return "LeRobot Dataset %d (%s)" % (index, source.get("name") or source["id"])


def _merge_dataset_feature_stats(sources, summaries):
    features = [json.loads(source["info"]).get("features", {}) for source in sources]
    names = dict.fromkeys(name for summary in summaries for name in summary if name not in _CONTROLS)
    merged = {}
    for name in names:
        parts = []
        for index, (source, summary, source_features) in enumerate(zip(sources, summaries, features)):
            if name in summary:
                parts.append((index, summary[name]))
            elif name in source_features:
                raise ValueError(
                    "%s is missing statistics for feature %r. Use dataset_index to read one Dataset."
                    % (_dataset_stats_label(source, index), name))
        if len(parts) == 1:
            merged[name] = parts[0][1]
            continue
        arrays = []
        for index, summary in parts:
            try:
                _append_stats_arrays(arrays, summary)
            except (TypeError, ValueError, OverflowError) as error:
                raise ValueError(
                    "%s has statistics for feature %r that cannot be merged: %s"
                    % (_dataset_stats_label(sources[index], index), name, error)) from error
        merged[name] = _merge_stats_arrays(arrays)
    return merged


def _merged_source_stats(sources, episodes_table, *, dataset_index=None):
    selected = sources if dataset_index is None else [sources[dataset_index]]
    controls = tuple(name for name in _CONTROLS if name != "subtask_index"
                     or all(source.get("subtasks") is not None
                            or name not in json.loads(source["info"])["features"]
                            for source in sources))
    values = [source.get("stats") for source in selected]
    if all(value is None for value in values):
        return None
    for index, (source, value) in enumerate(zip(selected, values)):
        if value is None:
            raise ValueError(
                "%s is missing statistics. Use dataset_index to read one Dataset "
                "or read a group tag with complete statistics."
                % _dataset_stats_label(source, index))
    decoded = [json.loads(value) for value in values]
    merged = ({name: summary for name, summary in decoded[0].items() if name not in _CONTROLS}
              if len(decoded) == 1 else _merge_dataset_feature_stats(selected, decoded))
    raw_subtask_id = None
    if len(selected) == 1 and "subtask_index" not in controls:
        if "subtask_index" in decoded[0]:
            merged["subtask_index"] = decoded[0]["subtask_index"]
        elif selected[0].get("subtasks") is None:
            # Sources imported without a vocabulary already have raw control IDs.
            controls = _CONTROLS
        else:
            raw_subtask_id = selected[0]["id"]
    columns = _target_schema(episodes_table).names
    if "stats" in columns:
        decoded_rows = []
        legacy_ids = {source["id"] for source in selected
                      if not source.get(_READ_CONTROL_STATS_COLUMN)}
        if raw_subtask_id is not None:
            legacy_ids.add(raw_subtask_id)
        legacy_stats = {}
        if legacy_ids:
            builder = episodes_table.new_read_builder().with_projection(["dataset_id", "stats"])
            builder.with_filter(builder.new_predicate_builder().is_in("dataset_id", sorted(legacy_ids)))
            legacy_rows = builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()
            for row in legacy_rows:
                if row["dataset_id"] not in legacy_ids or not row["stats"]:
                    continue
                raw = row["stats"]
                stats = (GenericVariant.from_arrow_struct(raw).to_python()
                         if isinstance(raw, dict) else json.loads(raw))
                legacy_stats.setdefault(row["dataset_id"], []).append(stats)
        ranges = _source_dataset_ranges(sources)
        if dataset_index is not None:
            ranges = [ranges[dataset_index]]
        for source, (_, episode_offset, _, _, _) in zip(selected, ranges):
            raw = source.get(_READ_CONTROL_STATS_COLUMN)
            if raw:
                decoded_rows.append(json.loads(raw))
            else:
                for stats in legacy_stats.get(source["id"], []):
                    episode = stats.get("episode_index")
                    if episode:
                        for name in ("min", "max", "mean"):
                            if episode.get(name) is not None:
                                episode[name] = [value + episode_offset
                                                 for value in episode[name]]
                    decoded_rows.append(stats)
        if raw_subtask_id is not None:
            parts = [row["subtask_index"] for row in legacy_stats.get(raw_subtask_id, [])
                     if row.get("subtask_index", {}).get("count") is not None]
            if parts:
                merged["subtask_index"] = _merge_stats(parts)
        for name in controls:
            parts = [row[name] for row in decoded_rows if name in row
                     and row[name].get("count") is not None]
            if parts:
                merged[name] = _merge_stats(parts)
        return _numpy_stats(merged)
    fields_by_name = {}
    for name in controls + (("subtask_index",) if raw_subtask_id is not None else ()):
        fields = ["stats/%s/%s" % (name, stat)
                  for stat in ("min", "max", "mean", "std", "count")]
        if all(field in columns for field in fields):
            fields_by_name[name] = fields
    projection = [field for fields in fields_by_name.values() for field in fields]
    predicate = None
    if projection and dataset_index is not None:
        projection.append("dataset_id")
        predicate = episodes_table.new_read_builder().new_predicate_builder().equal(
            "dataset_id", selected[0]["id"])
    episode_stats = _read_arrow(episodes_table, projection, predicate) if projection else None
    if episode_stats is not None and dataset_index is not None:
        episode_stats = episode_stats.filter(
            pc.equal(episode_stats["dataset_id"], selected[0]["id"]))
    for name, fields in fields_by_name.items():
        parts = []
        for row in episode_stats.select(fields).to_pylist():
            if row[fields[-1]] is None:
                continue
            parts.append({stat: row[field]
                          for stat, field in zip(("min", "max", "mean", "std", "count"), fields)})
        if parts:
            merged[name] = _merge_stats(parts)
    return _numpy_stats(merged)


def _component_table(catalog, table, tag_name):
    if tag_name is None:
        return table
    snapshot_id = _tag_snapshot_id(catalog, table.identifier, tag_name)
    if snapshot_id is None:
        raise ValueError(
            "Paimon LeRobot component %s is missing tag %s."
            % (table.identifier, tag_name))
    return _time_travel_table(table, tag_name=tag_name)


def _read_arrow(table, projection=None, predicate=None):
    builder = table.new_read_builder()
    if projection is not None:
        builder = builder.with_projection(projection)
    if predicate is not None:
        builder = builder.with_filter(predicate)
    plan = builder.new_scan().plan()
    return builder.new_read().to_arrow(plan.splits())


def _episode_dataset(table, datasets=None, dataset_id=None, _data=None):
    try:
        from datasets import Dataset
    except ImportError as error:
        raise ImportError(
            "PaimonLeRobotDataset requires datasets from "
            "'pypaimon[lerobot]'.") from error

    if datasets is not None:
        # Merged Episodes may contain Arrow extensions unsupported by HF Dataset.
        projection = _EPISODE_CONTROL_COLUMNS + ["dataset_id"]
    else:
        projection = [name for name in _target_schema(table).names
                      if not name.startswith("stats/") and name != "stats"]
    if _data is not None:
        data = _data
        if dataset_id is not None:
            data = data.filter(pc.equal(data["dataset_id"], dataset_id))
    elif dataset_id is None:
        data = _read_arrow(table, projection)
    else:
        predicate = table.new_read_builder().new_predicate_builder().equal("dataset_id", dataset_id)
        data = _read_arrow(table, projection, predicate)
    if datasets is not None:
        physical_ids = [dataset["id"] for dataset in datasets]
        ordinals = pc.index_in(data["dataset_id"],
                               value_set=pa.array(physical_ids, type=pa.string()))
        if ordinals.null_count:
            raise ValueError("LeRobot Episode references an unknown Dataset UUID.")
        ordinals = pc.cast(ordinals, pa.int64())
        data = data.set_column(
            data.schema.get_field_index("dataset_id"),
            pa.field("dataset_index", pa.int64()), ordinals)
        data = data.sort_by([
            ("dataset_index", "ascending"),
            ("episode_index", "ascending"),
        ])
        ranges = _source_dataset_ranges(datasets)
        expected = [
            (index, local)
            for index, (unused, begin, end, frame_begin, frame_end)
            in enumerate(ranges)
            for local in range(end - begin)
        ]
        actual = list(zip(data["dataset_index"].to_pylist(),
                          data["episode_index"].to_pylist()))
        if actual != expected:
            raise ValueError("LeRobot source Episode keys are not contiguous.")
        offsets = pa.array([item[3] for item in ranges], type=pa.int64())
        source_offsets = pc.take(offsets, data["dataset_index"])
        for name in ("dataset_from_index", "dataset_to_index"):
            data = data.set_column(
                data.schema.get_field_index(name), data.schema.field(name),
                pc.add_checked(data[name], source_offsets))
        data = data.set_column(
            data.schema.get_field_index("episode_index"),
            pa.field("episode_index", pa.int64()),
            pa.array(range(data.num_rows), type=pa.int64()))
    else:
        data = data.sort_by("episode_index")
    return Dataset(data)


def _numpy_stats(value):
    if isinstance(value, dict):
        return {name: _numpy_stats(item) for name, item in value.items()}
    import numpy as np
    return np.array(value)


def _metadata_member(metadata, name, default=None):
    value = metadata.get(name) if isinstance(metadata, Mapping) \
        else getattr(metadata, name, None)
    return default if value is None else value


def _episode_rows(episodes, columns):
    if hasattr(episodes, "select_columns"):
        dataset_format = getattr(episodes, "format", None)
        if isinstance(dataset_format, Mapping) and (
                dataset_format.get("type") == "custom"
                or dataset_format.get("columns") != episodes.column_names):
            # Custom transforms can read or create columns.
            for ordinal in range(len(episodes)):
                yield episodes[ordinal]
            return
        columns = [name for name in columns if name in episodes.column_names]
        if columns:
            # Avoid formatting wide statistics columns for every episode.
            projected = episodes.select_columns(columns)
            for batch in projected.iter(batch_size=1024):
                for values in zip(*(batch[name] for name in columns)):
                    yield dict(zip(columns, values))
        else:
            for _ in range(len(episodes)):
                yield {}
    else:
        for ordinal in range(len(episodes)):
            yield episodes.iloc[ordinal] if hasattr(episodes, "iloc") \
                else episodes[ordinal]


def _episode_ranges(metadata, total_frames, total_episodes):
    episodes = _metadata_member(metadata, "episodes")
    if episodes is None:
        return None
    if len(episodes) != total_episodes:
        raise ValueError(
            "LeRobot episode metadata contains %d rows, expected %d."
            % (len(episodes), total_episodes))
    ranges = []
    expected = 0
    columns = ("episode_index", "dataset_from_index", "dataset_to_index", "length")
    for ordinal, row in enumerate(_episode_rows(episodes, columns)):
        try:
            index = operator.index(row["episode_index"])
            begin = operator.index(row["dataset_from_index"])
            end = operator.index(row["dataset_to_index"])
            length = operator.index(row["length"])
        except (KeyError, TypeError) as error:
            raise ValueError(
                "LeRobot episode %d metadata must contain integer controls."
                % ordinal) from error
        if index != ordinal:
            raise ValueError(
                "LeRobot episode row %d has episode_index=%d."
                % (ordinal, index))
        if begin != expected or end <= begin:
            raise ValueError(
                "LeRobot episode %d has invalid frame range [%d, %d)."
                % (ordinal, begin, end))
        if length != end - begin:
            raise ValueError(
                "LeRobot episode %d has length %d, expected %d."
                % (ordinal, length, end - begin))
        ranges.append((begin, end))
        expected = end
    if expected != total_frames:
        raise ValueError(
            "LeRobot episode ranges cover %d frames, expected %d."
            % (expected, total_frames))
    return ranges


def _episode_fps(metadata, fps, total_episodes):
    if _metadata_member(metadata, "datasets") is not None:
        return _source_dataset_fps(metadata, fps, total_episodes)
    if fps is None:
        raise ValueError("LeRobot metadata is missing fps; enable source FPS explicitly.")
    return (fps,) * total_episodes


def _source_dataset_ranges(datasets):
    """Derive source ranges from the original counts in each source's info."""
    result = []
    episode_offset = frame_offset = 0
    previous_id = None
    for ordinal, dataset in enumerate(datasets):
        try:
            identifier = dataset["id"]
            if not isinstance(identifier, str) or str(uuid.UUID(identifier)) != identifier \
                    or uuid.UUID(identifier).version != 7:
                raise ValueError("id must be a canonical UUIDv7 string")
            if previous_id is not None and identifier <= previous_id:
                raise ValueError("id must be unique and sorted")
            previous_id = identifier
            info = json.loads(dataset["info"] if "info" in dataset else dataset["info_json"])
            if not isinstance(info, dict):
                raise ValueError("info must be a JSON object")
            episodes = _positive_integer(info.get("total_episodes"), "total_episodes")
            frames = _positive_integer(info.get("total_frames"), "total_frames")
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("LeRobot source dataset %d metadata is invalid: %s."
                             % (ordinal, error)) from error
        result.append((info, episode_offset, episode_offset + episodes,
                       frame_offset, frame_offset + frames))
        episode_offset += episodes
        frame_offset += frames
    return result


def _source_dataset_fps(metadata, fps, total_episodes):
    datasets = _metadata_member(metadata, "datasets")
    episodes = _metadata_member(metadata, "episodes")
    if not datasets or episodes is None:
        raise ValueError("LeRobot source FPS requires datasets and episodes metadata.")
    rates = []
    ranges = _source_dataset_ranges(datasets)
    for ordinal, (source_info, begin, end, frame_begin, frame_end) in enumerate(ranges):
        if source_info.get("fps") is None:
            raise ValueError("LeRobot source dataset %d is missing fps." % ordinal)
        rate = _dataset_fps(source_info.get("fps"))
        dataset = datasets[ordinal]
        if "fps" in dataset and _positive_integer(dataset["fps"], "source dataset %d fps" % ordinal) != rate:
            raise ValueError("LeRobot source dataset %d has inconsistent fps." % ordinal)
        if fps is not None and rate != fps:
            raise ValueError("LeRobot source dataset %d fps does not match info.fps." % ordinal)
        rates.extend([rate] * (end - begin))
    if len(rates) != total_episodes:
        raise ValueError("LeRobot source datasets do not cover all episodes.")
    columns = ("dataset_index", "dataset_from_index", "dataset_to_index")
    for ordinal, row in enumerate(_episode_rows(episodes, columns)):
        try:
            index = operator.index(row["dataset_index"])
        except (KeyError, TypeError) as error:
            raise ValueError("LeRobot episode %d is missing dataset_index." % ordinal) from error
        if index < 0 or index >= len(datasets):
            raise ValueError("LeRobot episode %d has invalid dataset_index." % ordinal)
        unused, begin, end, frame_begin, frame_end = ranges[index]
        if not begin <= ordinal < end:
            raise ValueError("LeRobot episode %d has invalid dataset_index." % ordinal)
        if ((ordinal == begin and row["dataset_from_index"] != frame_begin)
                or (ordinal == end - 1 and row["dataset_to_index"] != frame_end)):
            raise ValueError("LeRobot source dataset %d has inconsistent frame ranges." % index)
    return tuple(rates)


def _validate_component_metadata(features, total_tasks, tasks, subtasks):
    task_count = 0 if tasks is None else len(tasks)
    if task_count != total_tasks:
        raise ValueError(
            "LeRobot task metadata contains %d rows, expected %d."
            % (task_count, total_tasks))
    has_subtasks = subtasks is not None
    has_subtask_feature = "subtask_index" in features
    if has_subtasks and not has_subtask_feature:
        raise ValueError(
            "Paimon LeRobot subtask metadata does not match the "
            "subtask_index feature.")


def _build_frame_validation_context(
        metadata, episode_ranges, episode_fps, tasks, subtasks, timestamp_type):
    task_names = _index_names(
        tasks, "task_index", allow_sparse=_metadata_member(metadata, "dataset_id") is not None)
    subtask_names = _index_names(subtasks, "subtask_index")
    episode_tasks = _episode_tasks(metadata) \
        if episode_ranges is not None else None
    datasets = _metadata_member(metadata, "datasets")
    if datasets is None:
        timestamp_types = [timestamp_type] * len(episode_fps)
    else:
        timestamp_types = []
        for info, begin, end, _, _ in _source_dataset_ranges(datasets):
            features = info.get("features")
            timestamp = features.get("timestamp") if isinstance(features, dict) else None
            source_type = timestamp_type
            if isinstance(timestamp, dict) and timestamp.get("dtype") is not None:
                source_type = _feature_field("timestamp", timestamp).type
            timestamp_types.extend([source_type] * (end - begin))
    return {
        "episode_ranges": episode_ranges,
        "episode_ends": (
            [end for _, end in episode_ranges]
            if episode_ranges is not None else None),
        "episode_fps": episode_fps,
        "task_names": task_names,
        "subtask_names": subtask_names,
        "episode_tasks": episode_tasks,
        "timestamp_types": timestamp_types,
    }


def _index_names(values, index_field, *, allow_sparse=False):
    if values is None:
        return None
    if len(values) == 0:
        return {}
    if not hasattr(values, "iterrows"):
        return {
            index: str(value) for index, value in enumerate(values)
        }
    try:
        indices = values[index_field]
    except KeyError as error:
        raise ValueError(
            "LeRobot %s metadata must contain integer indices."
            % index_field) from error
    result = {}
    for name, value in zip(values.index, indices):
        try:
            index = operator.index(value)
        except TypeError as error:
            raise ValueError(
                "LeRobot %s metadata must contain integer indices."
                % index_field) from error
        if index in result:
            raise ValueError(
                "LeRobot %s metadata contains duplicate index %d."
                % (index_field, index))
        result[index] = str(name)
    if any(index < 0 for index in result) or (not allow_sparse and sorted(result) != list(range(len(result)))):
        raise ValueError(
            "LeRobot %s metadata indices must be %s."
            % (index_field, "non-negative" if allow_sparse else "contiguous"))
    return result


def _episode_tasks(metadata):
    episodes = _metadata_member(metadata, "episodes")
    if episodes is None:
        return None
    result = []
    for row in _episode_rows(episodes, ("tasks",)):
        tasks = row.get("tasks") if hasattr(row, "get") else None
        if tasks is None:
            result.append(None)
        elif isinstance(tasks, str):
            result.append((tasks,))
        else:
            result.append(tuple(sorted(str(task) for task in tasks)))
    return tuple(result)


def _selected_episodes(episodes, total_episodes=None):
    if episodes is None:
        return None
    selected = []
    seen = set()
    for value in episodes:
        try:
            index = operator.index(value)
        except TypeError as error:
            raise ValueError(
                "episodes must contain integer indices.") from error
        if total_episodes is None:
            if isinstance(value, bool) or index < 0:
                raise ValueError("episodes must contain non-negative integer indices.")
        elif index < 0 or index >= total_episodes:
            raise ValueError(
                "episodes must contain indices in [0, %d)." % total_episodes)
        if index in seen:
            raise ValueError("episodes must not contain duplicate indices.")
        seen.add(index)
        selected.append(index)
    return selected


def _delta_indices(delta_timestamps, fps, tolerance_s, features):
    if delta_timestamps is None:
        return None
    if fps <= 0:
        raise ValueError("LeRobot metadata fps must be positive.")
    result = {}
    for key, timestamps in delta_timestamps.items():
        if key not in features:
            raise ValueError("Unknown LeRobot delta feature: %s" % key)
        deltas = []
        for timestamp in timestamps:
            index = round(float(timestamp) * fps)
            if abs(float(timestamp) - index / fps) > tolerance_s:
                raise ValueError(
                    "delta_timestamps for %s must be multiples of 1/%d."
                    % (key, fps))
            deltas.append(index)
        result[key] = deltas
    return result


def _validate_reader_schema(expected_schema, actual_schema, source):
    for expected_field in expected_schema:
        target_index = actual_schema.get_field_index(expected_field.name)
        if target_index < 0:
            continue
        target_type = actual_schema.field(target_index).type
        if expected_field.type != target_type:
            raise ValueError(
                "LeRobot feature %s from %s expects %s, found %s."
                % (expected_field.name, source, expected_field.type,
                   target_type))


def _read_reader_rows(
        reader, projection, indices, expected_schema, validation_context,
        tolerance_s, features):
    values = reader.read_indices(tuple(indices), tuple(projection))
    if not isinstance(values, pa.Table):
        raise TypeError(
            "PaimonDatasetReader.read_indices() must return a pyarrow.Table.")
    missing = set(projection) - set(values.column_names)
    if missing:
        raise ValueError(
            "PaimonDatasetReader result is missing fields: %s"
            % sorted(missing))
    for name in projection:
        expected_type = expected_schema.field(name).type
        actual_type = values.schema.field(name).type
        if actual_type != expected_type:
            raise ValueError(
                "PaimonDatasetReader field %s expects %s, found %s."
                % (name, expected_type, actual_type))
    rows = _arrow_rows(values.select(projection), features)
    expected = set(indices)
    result = {}
    for row in rows:
        index = _control_index(row, "index", -1)
        if index not in expected or index in result:
            raise ValueError(
                "PaimonDatasetReader returned an unexpected or duplicate "
                "index: %d." % index)
        _validate_control_row(
            index, row, validation_context, tolerance_s)
        result[index] = row
    missing = expected - set(result)
    if missing:
        raise RuntimeError(
            "PaimonDatasetReader did not return indices %s."
            % sorted(missing))
    return result


def _arrow_rows(table, features):
    """Convert indexed Arrow results without expanding tensors to lists."""
    rows = [{} for unused in range(table.num_rows)]
    for name in table.column_names:
        feature = features.get(name)
        if (name not in _CONTROL_FEATURES
                and feature is not None
                and feature.get("dtype") in _TORCH_DTYPE_NAMES):
            values = _numeric_tensor_rows(table.column(name), name, feature)
        else:
            values = table.column(name).to_pylist()
        for row, value in zip(rows, values):
            row[name] = value
    return rows


def _numeric_tensor_rows(column, name, feature):
    import numpy as np
    import torch

    values = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    if values.null_count:
        if feature.get("nullable"):
            valid = pc.is_valid(values)
            converted = iter(_numeric_tensor_rows(pc.filter(values, valid), name, feature))
            return [next(converted) if present else None for present in valid.to_pylist()]
        raise ValueError(
            "LeRobot numeric feature %s contains null values." % name)
    shape = _feature_shape(feature, name)
    if shape not in ((), (1,)):
        for size in shape:
            if pa.types.is_fixed_size_list(values.type):
                if values.type.list_size != size:
                    raise ValueError(
                        "LeRobot feature %s has Arrow type %s, expected "
                        "shape %s." % (name, column.type, shape))
                start = values.offset * size
                values = values.values.slice(start, len(values) * size)
            elif (pa.types.is_list(values.type)
                  or pa.types.is_large_list(values.type)):
                offsets = values.offsets.to_numpy(zero_copy_only=False)
                if not np.all(np.diff(offsets) == size):
                    raise ValueError(
                        "LeRobot feature %s has Arrow type %s, expected "
                        "shape %s." % (name, column.type, shape))
                start = int(offsets[0])
                values = values.values.slice(
                    start, int(offsets[-1]) - start)
            else:
                raise ValueError(
                    "LeRobot feature %s has Arrow type %s, expected shape "
                    "%s." % (name, column.type, shape))
            if values.null_count:
                raise ValueError(
                    "LeRobot numeric feature %s contains null values." % name)
    if not (pa.types.is_integer(values.type)
            or pa.types.is_floating(values.type)
            or pa.types.is_boolean(values.type)):
        raise ValueError(
            "LeRobot numeric feature %s has unsupported Arrow type %s."
            % (name, column.type))
    numpy_values = values.to_numpy(zero_copy_only=False)
    if shape not in ((), (1,)):
        numpy_values = numpy_values.reshape((len(column),) + shape)
    declared_dtype = feature.get("dtype")
    if declared_dtype in ("uint8", "uint16", "uint32", "float16"):
        minimum, maximum = _DECLARED_NUMERIC_RANGES[declared_dtype]
        comparable = numpy_values[np.isfinite(numpy_values)] \
            if declared_dtype == "float16" else numpy_values
        if comparable.size and (comparable.min() < minimum
                                or comparable.max() > maximum):
            raise ValueError(
                "LeRobot numeric feature %s contains a value outside the "
                "%s range [%s, %s]."
                % (name, declared_dtype, minimum, maximum))
    dtype = getattr(torch, _TORCH_DTYPE_NAMES[declared_dtype])
    return torch.tensor(numpy_values, dtype=dtype).unbind(0)


def _validate_control_row(index, row, validation_context, tolerance_s):
    episode = bisect.bisect_right(
        validation_context["episode_ends"], index)
    begin, unused_end = validation_context["episode_ranges"][episode]
    frame = index - begin
    for name, expected in (
            ("index", index),
            ("episode_index", episode),
            ("frame_index", frame)):
        try:
            actual = operator.index(row[name])
        except (KeyError, TypeError) as error:
            raise ValueError(
                "Paimon LeRobot %s at index %d must be an integer."
                % (name, index)) from error
        if actual != expected:
            raise ValueError(
                "Paimon %s at LeRobot index %d is %r; expected %r."
                % (name, index, actual, expected))

    timestamp = row.get("timestamp")
    expected_timestamp = pa.scalar(
        frame / validation_context["episode_fps"][episode],
        type=validation_context["timestamp_types"][episode],
    ).as_py()
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)) \
            or not math.isfinite(float(timestamp)) \
            or not math.isclose(
                float(timestamp), float(expected_timestamp),
                rel_tol=0.0, abs_tol=tolerance_s):
        raise ValueError(
            "Paimon timestamp at LeRobot index %d is %r; expected %r."
            % (index, timestamp, expected_timestamp))

    task = _control_index(row, "task_index", index)
    task_name = (validation_context["task_names"] or {}).get(task)
    if task_name is None:
        raise ValueError(
            "Paimon task_index at LeRobot index %d is absent from metadata: "
            "%r." % (index, task))
    episode_tasks = validation_context["episode_tasks"]
    if episode_tasks is not None and episode_tasks[episode] is not None \
            and task_name not in episode_tasks[episode]:
        raise ValueError(
            "Paimon task at LeRobot index %d is not assigned to Episode %d."
            % (index, episode))
    subtasks = validation_context["subtask_names"]
    if subtasks is not None:
        if "subtask_index" not in row:
            raise ValueError(
                "Paimon subtask_index at LeRobot index %d is missing."
                % index)
        if row["subtask_index"] is not None:
            subtask = _control_index(row, "subtask_index", index)
            if subtask not in subtasks:
                raise ValueError(
                    "Paimon subtask_index at LeRobot index %d is absent from "
                    "metadata: %r." % (index, subtask))


def _control_index(row, name, index):
    try:
        return operator.index(row[name])
    except (KeyError, TypeError) as error:
        raise ValueError(
            "Paimon LeRobot %s at index %d must be an integer."
            % (name, index)) from error


def _duplicate_indices(plans):
    seen = set()
    duplicates = set()
    for plan in plans:
        index = plan["index"]
        if index in seen:
            duplicates.add(index)
        seen.add(index)
    return duplicates


def _resolve_image_blobs(
        source, row_groups, image_keys, parallelism):
    from pypaimon.multimodal.blob_read import fetch_blob_bodies

    values = {key: [] for key in image_keys}
    targets = {key: [] for key in image_keys}
    for rows in row_groups:
        for row in rows.values():
            for key in image_keys:
                if key in row and row[key] is not None:
                    targets[key].append(row)
                    values[key].append(row[key])
    used = [key for key in image_keys if values[key]]
    if not used:
        return
    bodies = fetch_blob_bodies(
        source, values, used, parallelism)
    for key in used:
        for row, body in zip(targets[key], bodies[key]):
            row[key] = body


def _decode_image_rows(row_groups, image_keys, features, return_uint8):
    for rows in row_groups:
        for row in rows.values():
            for key in image_keys:
                if key in row and row[key] is not None:
                    row[key] = _image_tensor(
                        row[key], features[key], return_uint8=return_uint8)


def _image_blob_sources(row_groups, image_keys):
    return [
        (row, key, row[key])
        for rows in row_groups
        for row in rows.values()
        for key in image_keys
        if key in row and row[key] is not None
    ]


def _restore_image_blob_sources(sources):
    for row, key, descriptor in sources:
        row[key] = descriptor


def _attach_task_labels(rows, task_names, subtask_names):
    for row in rows.values():
        task_index = operator.index(row["task_index"])
        row["task"] = task_names[task_index]
        if subtask_names is not None:
            subtask_index = row["subtask_index"]
            row["subtask"] = (None if subtask_index is None
                              else subtask_names[operator.index(subtask_index)])


def _decode_video_windows(
        plans, rows, collators, features, return_uint8, *,
        return_batch=False, share_memory=False, decode_parallelism=1, decode_pool=None,
        decoders_per_payload=1):
    pool = decode_pool if decode_pool is not None else _VideoDecodePool()
    try:
        return _decode_video_windows_with_pool(
            plans, rows, collators, features, return_uint8,
            return_batch=return_batch, share_memory=share_memory,
            decode_parallelism=decode_parallelism, executor=pool.get(decode_parallelism),
            decoders_per_payload=decoders_per_payload)
    finally:
        if decode_pool is None:
            pool.close()


def _partition_video_windows(windows, count):
    """Split windows while bounding duplicate frame requests across decoders."""
    grouped = {}
    for window in windows:
        # Windows with the same requested frames should always share a decoder,
        # even when their output order differs.
        grouped.setdefault(tuple(sorted(set(window[1]))), []).append(window)
    ordered = sorted(grouped.values(), key=lambda group: min(group[0][1]))
    count = min(count, len(ordered))
    serial_frames = len({
        index for _, window in windows for index in window
    })
    while count > 1:
        partitions = [
            [
                window
                for group in ordered[len(ordered) * replica // count:
                                     len(ordered) * (replica + 1) // count]
                for window in group
            ]
            for replica in range(count)
        ]
        parallel_frames = sum(len({
            index for _, window in partition for index in window
        }) for partition in partitions)
        # Bound additional frame requests to 50%. This retains parallelism for
        # mostly independent windows without multiplying highly overlapping IO.
        if 2 * parallel_frames <= 3 * serial_frames:
            return partitions
        count -= 1
    return [windows]


def _decode_video_windows_with_pool(
        plans, rows, collators, features, return_uint8, *,
        return_batch, share_memory, decode_parallelism, executor, decoders_per_payload):
    import torch

    tasks = [c for c in collators if c.video_column in plans[0]["windows"]]
    if not tasks or torch.get_num_threads() > 1:
        return {}
    grad_enabled = torch.is_grad_enabled()
    inference_enabled = torch.is_inference_mode_enabled()

    def decode(collator):
        collator._ensure_process_local_cache()
        key = collator.video_column
        descriptors = {
            position: collator._prepare_row(row)[1]
            for position, row in rows.items() if key in row
        }
        requests = {}
        for offset, plan in enumerate(plans):
            window = [descriptors[p] for p in plan["windows"][key]]
            if not window or any(d is None for d in window):
                return key, None
            payload = window[0].video_descriptor
            # Cross-file windows use the regular frame assembly path.
            if any(d.video_descriptor != payload for d in window):
                return key, None
            requests.setdefault((payload,), []).append((
                offset, [d.frame_index for d in window]))

        if len(requests) == 1 and executor is not None:
            request_key, windows = next(iter(requests.items()))
            count = min(decoders_per_payload, decode_parallelism,
                        collator.max_open_videos, len(windows))
            if count > 1:
                partitions = _partition_video_windows(windows, count)
                if len(partitions) > 1:
                    requests = {
                        request_key + (replica,): partition
                        for replica, partition in enumerate(partitions)
                    }

        def read_frames(decoder, windows):
            get_frames = getattr(decoder, "get_frames_at", None)
            if not callable(get_frames):
                return None
            indices = sorted({i for _, window in windows for i in window})
            with torch.inference_mode(inference_enabled), \
                    torch.set_grad_enabled(grad_enabled):
                return windows, indices, get_frames(indices=indices).data

        output = None if return_batch else [None] * len(plans)
        with torch.inference_mode(inference_enabled), \
                torch.set_grad_enabled(grad_enabled), \
                collator._map_decoders(
                    requests, read_frames, decode_parallelism, executor) as decoded:
            for result in decoded:
                if result is None:
                    return key, None
                windows, indices, frames = result
                if (not torch.is_tensor(frames) or frames.ndim != 4
                        or len(frames) != len(indices)):
                    raise ValueError("Video decoder must return one frame per index.")
                _video_tensor(frames[0], features[key], return_uint8=True)
                # Reorder reused frames once instead of once per window.
                if sum(len(window) for _, window in windows) >= 2 * len(indices):
                    frames = frames.contiguous()
                positions = {index: pos for pos, index in enumerate(indices)}
                if return_batch:
                    window_sizes = {len(window) for _, window in windows}
                    if len(window_sizes) != 1:
                        raise ValueError(
                            "Video batch windows must have the same size.")
                    window_size = next(iter(window_sizes))
                    output_dtype = torch.float32 \
                        if frames.dtype == torch.uint8 and not return_uint8 \
                        else frames.dtype
                    shape = ((len(plans), window_size)
                             + tuple(frames.shape[1:]))
                    if output is None:
                        if share_memory and frames.device.type == "cpu":
                            empty = frames.new_empty(0, dtype=output_dtype)
                            numel = 1
                            for size in shape:
                                numel *= size
                            # Match DataLoader collation: allocate shared storage directly.
                            storage = empty._typed_storage()._new_shared(
                                numel, device=empty.device)
                            output = empty.new(storage).resize_(shape)
                        else:
                            output = torch.empty(
                                shape, dtype=output_dtype, device=frames.device)
                            if share_memory:
                                output.share_memory_()
                    elif tuple(output.shape) != shape \
                            or output.dtype != output_dtype:
                        raise ValueError(
                            "Video batch payloads have incompatible frames.")
                for offset, window in windows:
                    selection = [positions[index] for index in window]
                    start = selection[0]
                    contiguous = selection == list(
                        range(start, start + len(selection)))
                    if return_batch:
                        source = frames[start:start + len(selection)] \
                            if contiguous else frames.index_select(
                                0, torch.tensor(
                                    selection, dtype=torch.long,
                                    device=frames.device))
                        output[offset].copy_(source)
                    elif contiguous:
                        output[offset] = frames[start:start + len(selection)].clone(
                            memory_format=torch.contiguous_format)
                    else:
                        output[offset] = frames.index_select(0, torch.tensor(
                            selection, dtype=torch.long, device=frames.device))
                    if frames.dtype == torch.uint8 and not return_uint8:
                        if return_batch:
                            output[offset].div_(255)
                        else:
                            output[offset] = output[offset].float().div_(255)
        return key, output

    if executor is None or len(tasks) == 1:
        decoded = [decode(task) for task in tasks]
    else:
        with ThreadPoolExecutor(
                max_workers=min(len(tasks), _MAX_VISUAL_WORKERS)) as camera_executor:
            decoded = list(camera_executor.map(decode, tasks))
    return {key: windows for key, windows in decoded if windows is not None}


def _pack_nullable_labels(rows):
    import torch

    labels = [row.get("subtask_index") for row in rows]
    if not any(_contains_none(value) for value in labels):
        return
    tensors = [value for label in labels
               for value in (label if isinstance(label, list) else [label])
               if torch.is_tensor(value)]
    if not tensors:
        return
    # Disjoint views preserve isolation while sharing one storage across IPC.
    packed = torch.cat([value.reshape(-1) for value in tensors])
    views = iter(packed.split([value.numel() for value in tensors]))
    for row, label in zip(rows, labels):
        if isinstance(label, list):
            row["subtask_index"] = [
                next(views).reshape(value.shape) if torch.is_tensor(value) else value
                for value in label]
        elif torch.is_tensor(label):
            row["subtask_index"] = next(views).reshape(label.shape)


def _collate_lerobot_batch(rows, video_windows):
    import torch
    from torch.utils.data import default_collate

    nullable = {}
    if "subtask_index" in rows[0]:
        labels = [row["subtask_index"] for row in rows]
        mask_name = "subtask_index_is_valid"
        while any(mask_name in row for row in rows):
            mask_name = "_" + mask_name
        if any(_contains_none(value) for value in labels):
            def values(label):
                if isinstance(label, list):
                    return [values(value) for value in label]
                return -1 if label is None else label.tolist()

            def validity(label):
                if isinstance(label, list):
                    return [validity(value) for value in label]
                return False if label is None else torch.ones_like(label, dtype=torch.bool).tolist()

            nullable["subtask_index"] = torch.tensor(
                [values(label) for label in labels], dtype=torch.int64, device="cpu")
            nullable[mask_name] = torch.tensor(
                [validity(label) for label in labels], dtype=torch.bool, device="cpu")
        else:
            nullable["subtask_index"] = default_collate(labels)
            nullable[mask_name] = torch.ones_like(
                nullable["subtask_index"], dtype=torch.bool)
    if "subtask" in rows[0] and any(_contains_none(row["subtask"]) for row in rows):
        nullable["subtask"] = [row["subtask"] for row in rows]
    for key in rows[0]:
        if key not in nullable and any(_contains_none(row[key]) for row in rows):
            nullable[key] = [row[key] for row in rows]
    if not video_windows and not nullable:
        return default_collate(rows)
    remaining = [{
        key: value for key, value in row.items()
        if key not in video_windows and key not in nullable
    } for row in rows]
    batch = default_collate(remaining)
    batch.update(nullable)
    batch.update(video_windows)
    return batch


def _contains_none(value):
    if isinstance(value, (list, tuple)):
        return any(_contains_none(item) for item in value)
    return value is None


def _stack_visual_windows(plans, rows, visual_keys):
    import torch

    keys = [key for key in plans[0]["windows"] if key in visual_keys]
    # Let PyTorch handle parallelism when its own thread pool is enabled.
    if len(keys) < 2 or torch.get_num_threads() > 1:
        return {}
    grad_enabled = torch.is_grad_enabled()
    inference_enabled = torch.is_inference_mode_enabled()

    def stack(key):
        with torch.inference_mode(inference_enabled), \
                torch.set_grad_enabled(grad_enabled):
            windows = [[rows[position][key] for position in plan["windows"][key]] for plan in plans]
            return [None if all(value is None for value in window) else window
                    if _contains_none(window) else torch.stack(window) for window in windows]

    with ThreadPoolExecutor(
            max_workers=min(len(keys), _MAX_VISUAL_WORKERS)) as executor:
        return dict(zip(keys, executor.map(stack, keys)))


def _torch_row(row, features, return_uint8=False):
    import torch

    result = dict(row)
    for key, feature in features.items():
        if key not in result:
            continue
        value = result[key]
        if value is None:
            continue
        if feature.get("dtype") == "image" and not torch.is_tensor(value):
            result[key] = _image_tensor(
                value, feature, return_uint8=return_uint8)
        elif feature.get("dtype") == "video":
            result[key] = _video_tensor(
                value, feature, return_uint8=return_uint8)
        elif value is not None and feature.get("dtype") != "string" \
                and not torch.is_tensor(value):
            dtype = getattr(torch, _TORCH_DTYPE_NAMES[feature.get("dtype")])
            result[key] = torch.tensor(value, dtype=dtype)
    return result


def _image_tensor(payload, feature, return_uint8=False):
    if payload is None:
        raise ValueError("LeRobot image feature contains a null frame.")
    from pypaimon.multimodal.window_transforms import (
        _decode_image,
        _image_array_to_tensor,
    )

    expected_shape = _feature_shape(feature, "image")
    if len(expected_shape) != 3:
        raise ValueError(
            "LeRobot image feature must have three dimensions.")
    names = feature.get("names") or []
    payload_shape = expected_shape[1:] + expected_shape[:1] \
        if names and names[0] in ("channel", "channels") \
        else expected_shape
    array = _decode_image(payload)
    if array.shape != payload_shape:
        raise ValueError(
            "LeRobot image payload has shape %s, expected %s."
            % (array.shape, payload_shape))
    return _image_array_to_tensor(array, return_uint8)


def _video_tensor(frame, feature, return_uint8=False):
    import torch

    if not torch.is_tensor(frame):
        raise ValueError("LeRobot video decoder must return a Torch tensor.")
    expected_shape = _feature_shape(feature, "video")
    if len(expected_shape) != 3:
        raise ValueError("LeRobot video feature must have three dimensions.")
    names = feature.get("names") or []
    output_shape = expected_shape if names and names[0] in (
        "channel", "channels"
    ) else expected_shape[2:] + expected_shape[:2]
    if tuple(frame.shape) != output_shape:
        raise ValueError(
            "LeRobot video frame has shape %s, expected %s."
            % (tuple(frame.shape), output_shape)
        )
    if frame.dtype == torch.uint8 and not return_uint8:
        return frame.float().div_(255)
    return frame


def _video_decoder_fallback_errors():
    errors = (ImportError, OSError, RuntimeError, ValueError)
    av = sys.modules.get("av")
    ffmpeg_error = getattr(getattr(av, "error", None), "FFmpegError", None)
    return errors if ffmpeg_error is None else errors + (ffmpeg_error,)


def _open_video_decoder(stream, backend=None, codec_threads=0):
    pyav_options = {"thread_count": codec_threads} if codec_threads else {}
    keyframe_index = getattr(stream, "__dict__", {}).get("video_keyframe_index")
    if keyframe_index is None and isinstance(getattr(stream, "video_length", None), int):
        cache = getattr(stream, "video_metadata_cache", None)
        key = ("container", getattr(stream, "video_metadata_key", None))

        def load_index():
            try:
                source = stream
                hint = getattr(stream, "video_moov_range", (0, 0))
                ranges = getattr(stream, "video_read_ranges", None)
                if 0 < hint[1] <= _MAX_METADATA_BYTES and callable(ranges):
                    source = _RangeBackedVideo(stream.video_length, ranges)
                    source.video_moov_range = hint
                    head = 65536
                    if 0 <= hint[0] and hint[0] + hint[1] <= head:
                        # PyAV may probe past a front-loaded moov. Fetch its
                        # immediate neighborhood in the same range request.
                        head = min(256 * 1024, hint[0] + hint[1] + 128 * 1024)
                    source.prefetch([(0, min(head, stream.video_length)), hint])
                    stream.video_bootstrap = source
                return ContainerFrameIndex(source, stream.video_length)
            finally:
                stream.seek(0)
        try:
            if callable(getattr(cache, "get_or_load", None)):
                keyframe_index = cache.get_or_load(key, load_index)
            else:
                keyframe_index = cache.get(key) if cache is not None else None
                if keyframe_index is None:
                    keyframe_index = load_index()
                    if cache is not None:
                        cache[key] = keyframe_index
        except (ValueError, OSError, RuntimeError, EOFError, OverflowError, IndexError, struct.error):
            bootstrap = getattr(stream, "video_bootstrap", None)
            if bootstrap is not None:
                bootstrap.close()
                stream.video_bootstrap = None
        stream.video_keyframe_index = keyframe_index
    if backend is None and keyframe_index is not None:
        try:
            decoder = _PyAVVideoDecoder(stream, keyframe_index, **pyav_options)
        except _video_decoder_fallback_errors():
            stream.seek(0)
        else:
            return _FallbackVideoDecoder(stream, decoder)
    if backend == "torchcodec" and keyframe_index is not None:
        from pypaimon.multimodal.lerobot.indexed_torchcodec import _IndexedTorchCodecDecoder
        return _IndexedTorchCodecDecoder(stream, keyframe_index, codec_threads)
    if backend in (None, "torchcodec"):
        try:
            return _open_torchcodec_decoder(stream)
        except (ImportError, OSError, RuntimeError):
            if backend == "torchcodec":
                raise
            stream.seek(0)
    return _PyAVVideoDecoder(stream, **pyav_options) if keyframe_index is None \
        else _PyAVVideoDecoder(stream, keyframe_index, **pyav_options)


def _open_torchcodec_decoder(stream):
    try:
        from torchcodec.decoders import VideoDecoder
    except (ImportError, RuntimeError) as error:
        raise ImportError(
            "Video-backed PaimonLeRobotDataset requires TorchCodec from "
            "'pypaimon[lerobot]'."
        ) from error
    try:
        from torchcodec import _core
    except ImportError:
        from torchcodec.decoders import _core  # TorchCodec 0.2

    source = stream
    try:
        decoder = VideoDecoder(source, seek_mode="exact")
    except TypeError:
        # TorchCodec 0.2 accepts bytes but not seekable file-like objects.
        stream.seek(0)
        source = stream.read()
        decoder = VideoDecoder(source, seek_mode="exact")
    metadata = _core.get_container_metadata(decoder._decoder)
    first_video = next(item.stream_index for item in metadata.streams
                       if isinstance(item, _core.VideoStreamMetadata))
    if decoder.stream_index != first_video:
        # Frame ordinals refer to the first video track, not the default track.
        del decoder
        if source is stream:
            stream.seek(0)
        decoder = VideoDecoder(source, stream_index=first_video, seek_mode="exact")
    return decoder


class _FallbackVideoDecoder:

    def __init__(self, stream, decoder):
        self._stream = stream
        self._decoder = decoder
        self._pending = True

    def __getitem__(self, index):
        return self._call("__getitem__", index)

    def get_frames_at(self, *, indices):
        return self._call("get_frames_at", indices=indices)

    def _call(self, method, *args, **kwargs):
        try:
            result = getattr(self._decoder, method)(*args, **kwargs)
        except _video_decoder_fallback_errors() as error:
            if not self._pending:
                raise
            self._pending = False
            close = getattr(self._decoder, "close", None)
            if close is not None:
                close()
            self._stream.seek(0)
            try:
                self._decoder = _open_torchcodec_decoder(self._stream)
            except _video_decoder_fallback_errors():
                raise error
            return getattr(self._decoder, method)(*args, **kwargs)
        self._pending = False
        return result

    def close(self):
        close = getattr(self._decoder, "close", None)
        if close is not None:
            close()


class _RangeBackedVideo(io.RawIOBase):

    _MAX_CACHE_BYTES = 16 * 1024 * 1024

    def __init__(self, length, read_ranges):
        if length < 0:
            raise ValueError("Video length must be non-negative.")
        self._length = length
        self._read_ranges = read_ranges
        self._position = 0
        self._segments = []

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        offset = operator.index(offset)
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self._position + offset
        elif whence == io.SEEK_END:
            position = self._length + offset
        else:
            raise ValueError("Invalid whence: %s" % whence)
        if position < 0:
            raise ValueError("Negative seek position: %s" % position)
        self._position = position
        return position

    def read(self, size=-1):
        read_all = size is None or size < 0
        if read_all:
            end = self._length
        else:
            end = min(self._position + operator.index(size), self._length)
        if self._position >= end:
            return b''
        start = self._position
        chunks = []
        for offset in range(start, end, self._MAX_CACHE_BYTES):
            limit = min(offset + self._MAX_CACHE_BYTES, end)
            self._ensure([(offset, limit - offset)])
            chunks.append(self._cached(offset, limit))
        self._position = end
        return b''.join(chunks)

    def readinto(self, value):
        data = self.read(len(value))
        value[:len(data)] = data
        return len(data)

    def prefetch(self, ranges):
        selected = []
        remaining = self._MAX_CACHE_BYTES
        for offset, length in _merge_video_ranges(ranges):
            if offset < 0 or length < 0 or offset + length > self._length:
                raise ValueError("Video byte range is outside the payload.")
            size = min(length, remaining)
            if size:
                selected.append((offset, size))
                remaining -= size
        self._ensure(selected)

    def clear_cache(self):
        self._segments.clear()

    def close(self):
        self.clear_cache()
        super().close()

    def _ensure(self, ranges):
        requested = []
        for offset, length in _merge_video_ranges(ranges):
            if offset < 0 or length < 0 or offset + length > self._length:
                raise ValueError("Video byte range is outside the payload.")
            requested.extend(self._missing(offset, offset + length))
        missing = _merge_video_ranges(requested)
        if not missing:
            return
        if (sum(end - start for start, end, _ in self._segments)
                + sum(length for _, length in missing) > self._MAX_CACHE_BYTES):
            self._segments.clear()
            missing = _merge_video_ranges(ranges)
        bodies = self._read_ranges(missing)
        if len(bodies) != len(missing):
            raise IOError("Video range reader returned an invalid result count.")
        for (offset, length), body in zip(missing, bodies):
            body = bytes(body)
            if len(body) != length:
                raise IOError(
                    "Video byte range changed while reading: expected %d, "
                    "read %d." % (length, len(body))
                )
            self._segments.append((offset, offset + length, body))
        self._segments.sort(key=lambda value: value[0])

    def _missing(self, start, end):
        missing = []
        position = start
        for segment_start, segment_end, unused_body in self._segments:
            if segment_end <= position:
                continue
            if segment_start >= end:
                break
            if segment_start > position:
                missing.append((
                    position, min(segment_start, end) - position))
            position = max(position, segment_end)
            if position >= end:
                break
        if position < end:
            missing.append((position, end - position))
        return missing

    def _cached(self, start, end):
        result = []
        position = start
        for segment_start, segment_end, body in self._segments:
            if segment_end <= position:
                continue
            if segment_start > position:
                break
            limit = min(segment_end, end)
            result.append(body[
                position - segment_start:limit - segment_start])
            position = limit
            if position == end:
                return b''.join(result)
        raise IOError("Video range cache is incomplete.")


class _PyAVVideoDecoder:

    # Reuse common overlapping delta windows without retaining a whole video.
    _FRAME_CACHE_SIZE = 8

    def __init__(self, stream, keyframe_index=None, thread_count=0):
        try:
            import av
        except ImportError as error:
            raise ImportError(
                "Video-backed PaimonLeRobotDataset requires PyAV from "
                "'pypaimon[lerobot]'."
            ) from error
        self._source = stream
        self._keyframe_index = keyframe_index
        self._thread_count = thread_count
        self._container = None
        self._indexed_source = None
        self._stream = None
        self._next_index = 0
        self._timestamps = []
        self._keyframes = []
        self._cache = OrderedDict()
        self._frames = None
        if keyframe_index is None:
            self._container = av.open(stream)
            self._stream = self._container.streams.video[0]
            self._stream.thread_count = self._thread_count
            self._frames = iter(self._container.decode(self._stream))

    def __getitem__(self, index):
        index = operator.index(index)
        if index < 0:
            raise IndexError("Video frame index %d is out of range." % index)
        frame = self._cache.pop(index, None)
        if frame is not None:
            self._cache[index] = frame
            return frame if self._keyframe_index is not None \
                else self._tensor(frame)

        if self._keyframe_index is not None:
            return self._read_indexed([index])[0]

        indexed = (
            index > 0 and not self._timestamps
            and self._index_packets()
        )
        at_frontier = self._next_index == len(self._timestamps)
        if indexed:
            self._seek(index)
        elif index != self._next_index and not (
                at_frontier and index >= self._next_index):
            self._seek(index)
        try:
            while True:
                frame = next(self._frames)
                if frame.pts is None:
                    continue
                timestamp = frame.pts * (
                    frame.time_base or self._stream.time_base)
                position = bisect.bisect_left(self._timestamps, timestamp)
                if (
                    position < len(self._timestamps)
                    and self._timestamps[position] == timestamp
                ):
                    frame_index = position
                elif self._next_index == len(self._timestamps):
                    frame_index = self._next_index
                    self._timestamps.append(timestamp)
                    if frame.key_frame:
                        self._keyframes.append(frame_index)
                else:
                    continue
                self._next_index = frame_index + 1
                self._remember(frame_index, frame)
                if frame_index == index:
                    return self._tensor(frame)
                if frame_index > index:
                    break
        except StopIteration as error:
            raise IndexError(
                "Video frame index %d is out of range." % index
            ) from error
        raise IndexError("Video frame index %d is out of range." % index)

    def get_frames_at(self, *, indices):
        import torch
        frames = (
            self._read_indexed(indices)
            if self._keyframe_index is not None
            else [self[index] for index in indices]
        )
        return SimpleNamespace(data=torch.stack(frames))

    def _read_indexed(self, indices):
        requested = [operator.index(index) for index in indices]
        if any(index < 0 or (isinstance(self._keyframe_index, ContainerFrameIndex)
                             and index >= len(self._keyframe_index.pts))
               for index in requested):
            raise IndexError("Video frame index is out of range.")
        requested_set = set(requested)
        frames = {
            index: self._cache[index]
            for index in requested_set if index in self._cache
        }
        missing = sorted(requested_set - set(frames))
        if missing:
            try:
                frames.update(self._decode_indexed(missing))
            except (ValueError, RuntimeError):
                if not isinstance(self._keyframe_index, ContainerFrameIndex):
                    raise
                import av
                self.close()
                self._keyframe_index = None
                self._cache.clear()
                self._timestamps = []
                self._keyframes = []
                self._next_index = 0
                self._source.seek(0)
                self._container = av.open(self._source)
                self._stream = self._container.streams.video[0]
                self._stream.thread_count = self._thread_count
                self._frames = iter(self._container.decode(self._stream))
                return [self[index] for index in requested]
        try:
            return [frames[index] for index in requested]
        except KeyError as error:
            raise IndexError(
                "Video frame index %d is out of range." % error.args[0]
            ) from error

    def _decode_indexed(self, indices):
        import av
        groups, unused_ranges = self._indexed_plan(indices)
        decoded = {}
        try:
            if self._container is None:
                self._indexed_source = getattr(self._source, "video_bootstrap", None)
                if self._indexed_source is None:
                    self._indexed_source = _RangeBackedVideo(
                        self._video_length(), self._read_video_ranges)
                else:
                    self._source.video_bootstrap = None
                self._indexed_source.prefetch(
                    [(0, min(65536, self._video_length()))]
                    + list(self._keyframe_index.metadata_ranges))
                self._container = av.open(self._indexed_source)
                self._stream = self._container.streams.video[0]
                self._stream.thread_count = self._thread_count
            for anchor, targets in sorted(groups.items()):
                unused_groups, ranges = self._indexed_plan(targets)
                self._indexed_source.prefetch(ranges)
                self._decode_indexed_group(
                    self._container,
                    self._stream,
                    anchor,
                    sorted(targets),
                    decoded,
                )
            return decoded
        except BaseException:
            self.close()
            raise
        finally:
            if self._indexed_source is not None:
                # Reuse the demuxer without retaining media bytes between batches.
                self._indexed_source.clear_cache()

    def _indexed_plan(self, indices):
        mapping = self._keyframe_index
        groups = {}
        ranges = []
        for index in indices:
            preceding = mapping.preceding(index)
            if preceding < 0:
                raise IndexError(
                    "Video frame index %d is out of range." % index)
            groups.setdefault(preceding, []).append(index)
            # Include one PyAV input buffer beyond the GOP for delayed B-frames.
            # Larger dependencies are still fetched on demand.
            start = mapping.keyframes[preceding][2]
            range_end = preceding + 1
            end = (
                mapping.keyframes[range_end][2]
                if range_end < len(mapping.keyframes)
                else self._video_length()
            )
            end = min(end + 32 * 1024, self._video_length())
            ranges.append((start, end - start))
        return groups, _merge_video_ranges(ranges)

    def _decode_indexed_group(
            self,
            container,
            stream,
            anchor,
            targets,
            decoded):
        anchor_ordinal, anchor_pts, unused_position = (
            self._keyframe_index.keyframes[anchor])
        if isinstance(self._keyframe_index, ContainerFrameIndex):
            if self._keyframe_index.scale * stream.time_base != 1:
                raise ValueError("MP4 time base differs from the decoder.")
        container.seek(
            int(anchor_pts), backward=True, any_frame=False, stream=stream)
        ordinal = anchor_ordinal
        found_anchor = False
        remaining = set(targets)
        found = {}
        for frame in container.decode(stream):
            if not found_anchor:
                if frame.pts != anchor_pts or not frame.key_frame:
                    continue
                found_anchor = True
            if isinstance(self._keyframe_index, ContainerFrameIndex):
                timeline = self._keyframe_index.pts
                if (ordinal >= len(timeline) or frame.pts is None
                        or frame.pts != timeline[int(ordinal)]):
                    raise ValueError("Decoded PTS differs from the MP4 sample table.")
            if ordinal in remaining:
                found[ordinal] = self._tensor(frame)
                remaining.remove(ordinal)
                if not remaining:
                    decoded.update(found)
                    for index, tensor in found.items():
                        self._remember(index, tensor)
                    return
            ordinal += 1
            if ordinal > targets[-1]:
                break
        missing = min(remaining) if remaining else targets[-1]
        raise ValueError(
            "Cannot decode indexed video frame %d from keyframe %d."
            % (missing, anchor_ordinal)
        )

    def _video_length(self):
        length = getattr(self._source, "video_length", None)
        if length is not None:
            return length
        position = self._source.tell()
        try:
            return self._source.seek(0, 2)
        finally:
            self._source.seek(position)

    def _read_video_ranges(self, ranges):
        reader = getattr(self._source, "video_read_ranges", None)
        if callable(reader):
            bodies = reader(ranges)
        else:
            bodies = []
            for offset, length in ranges:
                self._source.seek(offset)
                bodies.append(self._source.read(length))
        if len(bodies) != len(ranges):
            raise IOError("Video range reader returned an invalid result count.")
        for (unused_offset, length), body in zip(ranges, bodies):
            if len(body) != length:
                raise IOError(
                    "Video byte range changed while reading: expected %d, "
                    "read %d." % (length, len(body))
                )
        return bodies

    def _index_packets(self):
        entries = []
        for packet in self._container.demux(self._stream):
            if (packet.pts is None
                    or getattr(packet, "is_discard", False)):
                continue
            timestamp = packet.pts * (
                packet.time_base or self._stream.time_base)
            entries.append((timestamp, packet.is_keyframe))
        if not entries:
            self._container.seek(
                0, backward=True, any_frame=False, stream=self._stream)
            self._frames = iter(self._container.decode(self._stream))
            return False
        entries.sort(key=lambda entry: entry[0])
        self._timestamps = [timestamp for timestamp, unused in entries]
        self._keyframes = [
            index for index, (unused, keyframe) in enumerate(entries)
            if keyframe
        ]
        return True

    def _seek(self, index):
        position = bisect.bisect_right(self._keyframes, index)
        anchor = self._keyframes[position - 1] if position else 0
        timestamp = self._timestamps[anchor]
        self._container.seek(
            round(timestamp / self._stream.time_base),
            backward=True,
            any_frame=False,
            stream=self._stream,
        )
        self._next_index = None
        self._frames = iter(self._container.decode(self._stream))

    def _remember(self, index, frame):
        self._cache.pop(index, None)
        self._cache[index] = frame
        if len(self._cache) > self._FRAME_CACHE_SIZE:
            self._cache.popitem(last=False)

    @staticmethod
    def _tensor(frame):
        import numpy as np
        import torch
        array = np.array(frame.to_ndarray(format="rgb24"), copy=True)
        return torch.from_numpy(array).permute(2, 0, 1)

    def close(self):
        container, self._container = self._container, None
        source, self._indexed_source = self._indexed_source, None
        try:
            if container is not None:
                container.close()
        finally:
            if source is not None:
                self._stream = None
                source.close()


def _merge_video_ranges(ranges):
    merged = []
    for offset, length in sorted(ranges):
        end = offset + length
        if merged and offset <= merged[-1][0] + merged[-1][1]:
            previous_offset, previous_length = merged[-1]
            merged[-1] = (
                previous_offset,
                max(previous_offset + previous_length, end) - previous_offset,
            )
        else:
            merged.append((offset, length))
    return merged


def _decode_video_frames(decoder, frame_indices, unused_rows):
    get_frames_at = getattr(decoder, "get_frames_at", None)
    if get_frames_at is not None:
        return get_frames_at(indices=frame_indices).data
    return [decoder[index] for index in frame_indices]


def _identity(values):
    return values


def _decode_video_rows(
        row_groups, collators, decode_parallelism=_MAX_VISUAL_WORKERS, decode_pool=None):
    tasks = []
    for collator in collators:
        targets = []
        input_rows = []
        for rows in row_groups:
            for index, row in rows.items():
                if collator.video_column in row and row[collator.video_column] is not None:
                    targets.append((rows, index))
                    input_rows.append(row)
        if not input_rows:
            continue
        tasks.append((collator, targets, input_rows))

    if not tasks:
        return
    if decode_parallelism == 1:
        decoded_groups = [collator(rows) for collator, _, rows in tasks]
    else:
        from concurrent.futures import wait

        torch = sys.modules.get("torch")
        if torch is not None:
            grad_enabled = torch.is_grad_enabled()
            inference_enabled = torch.is_inference_mode_enabled()

        def decode(collator, rows):
            if torch is None:
                return collator(rows)
            with torch.inference_mode(inference_enabled), \
                    torch.set_grad_enabled(grad_enabled):
                return collator(rows)

        pool = decode_pool if decode_pool is not None else _VideoDecodePool()
        futures = []
        try:
            executor = pool.get(decode_parallelism)
            for collator, _, rows in tasks:
                futures.append(executor.submit(decode, collator, rows))
            decoded_groups = [future.result() for future in futures]
        finally:
            for future in futures:
                future.cancel()
            wait(futures)
            if decode_pool is None:
                pool.close()

    for (collator, targets, _), decoded in zip(tasks, decoded_groups):
        for (rows, index), row in zip(targets, decoded):
            rows[index][collator.output_column] = row[collator.output_column]


def _normalize_index(index, size):
    index = operator.index(index)
    if index < 0:
        index += size
    if index < 0 or index >= size:
        raise IndexError("PaimonLeRobotDataset index out of range")
    return index


def _require_dataset_python():
    if sys.version_info < (3, 10):
        raise RuntimeError(
            "PaimonLeRobotDataset requires Python 3.10 or newer; "
            "install and run 'pypaimon[lerobot]' on a supported Python "
            "version.")


def _positive_int(value, name):
    try:
        value = operator.index(value)
    except TypeError as error:
        raise ValueError("%s must be a positive integer." % name) from error
    if isinstance(value, bool) or value <= 0:
        raise ValueError("%s must be a positive integer." % name)
    return value
