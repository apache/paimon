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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Ray workers prepare LeRobot files; only the driver commits snapshots."""

import logging
import posixpath
from bisect import bisect_left
from functools import partial
from pathlib import Path

from pyarrow.fs import FileType

from pypaimon.common.options import CoreOptions
from pypaimon.multimodal.lerobot.loader import (
    _abort_messages, _prepare_dataset,
)
from pypaimon.multimodal.lerobot.source import (
    _RemoteLeRobotDataset, _relative_dataset_path, _remote_source_path, _resolved_source,
)

_LOGGER = logging.getLogger(__name__)
_MAX_SOURCE_DIRECTORY_LISTINGS = 32
_AUTO_TASK_BYTES = 8 * 1024 ** 3
_AUTO_REMUX_TASK_BYTES = 4 * 1024 ** 3
_AUTO_TASK_FRAMES = 1_000_000
_AUTO_MAX_PARALLELISM = 16


class _PreparedFiles:
    """Own prepared files until the driver acknowledges receiving them."""

    def __init__(self, table):
        self.table = table
        self.pending = {}
        self.aborted = False

    def register(self, key, messages):
        self.pending[key] = messages
        if self.aborted:
            from pypaimon.multimodal.lerobot.loader import _abort_messages
            _abort_messages(self.table, messages)
            del self.pending[key]

    def acknowledge(self, key):
        self.pending.pop(key, None)

    def abort(self):
        from pypaimon.multimodal.lerobot.loader import _abort_messages
        # Registering after failure must also remove the late worker's files.
        self.aborted = True
        messages = [message for group in self.pending.values() for message in group]
        _abort_messages(self.table, messages)
        self.pending.clear()


def _register_prepared(owner, key, messages):
    import ray
    ray.get(owner.register.remote(key, messages))


def _abort_preparation(ray, owner, pending, table, messages):
    # The actor is not cancelled with the workers. Mark failure first, so a
    # worker preparing after the driver returns also has its files removed.
    try:
        ray.get(owner.abort.remote())
    except Exception:
        logging.exception("Failed to abort unacknowledged LeRobot files.")
    for task in pending:
        try:
            ray.cancel(task)
        except Exception:
            logging.exception("Failed to cancel LeRobot import task.")
    try:
        _abort_messages(table, messages)
    except Exception:
        logging.exception("Failed to abort prepared LeRobot files.")


def _require_ray():
    try:
        import ray
    except ImportError as error:
        raise ImportError("Parallel import requires 'pypaimon[ray,lerobot]'.") from error
    if not ray.is_initialized():
        raise RuntimeError('Call ray.init() before using parallelism > 1 or parallelism="auto".')
    return ray


def _ray_source_uri(source):
    if isinstance(source, str):
        source = source.strip()
        if "://" in source:
            return source
        if source and Path(source).expanduser().is_dir():
            return Path(source).expanduser().resolve().as_uri()
    elif isinstance(source, Path):
        return source.expanduser().resolve().as_uri()
    raise ValueError(
        "Parallel import requires a FileIO URI or shared directory, not a Hub repo_id.")


def _list_file_sizes(source, relatives):
    """Resolve the requested sizes with bounded directory listings."""
    if source is None or source.file_io is None:
        return {}
    try:
        folders = {}
        for relative in relatives:
            folder, name = posixpath.split(relative)
            folders.setdefault(folder, {})[name] = relative
            if len(folders) > _MAX_SOURCE_DIRECTORY_LISTINGS:
                return {}
        result = {}
        for folder, paths in folders.items():
            uri = (_remote_source_path(source.path, folder, "data or video directory", source.file_io)
                   if folder else source.path)
            for entry in source.file_io.list_status(uri):
                relative = paths.get(entry.base_name)
                if relative is not None and entry.type == FileType.File and entry.size is not None and entry.size > 0:
                    result[relative] = int(entry.size)
        return result
    except (OSError, ValueError, KeyError, RuntimeError):
        _LOGGER.debug("Source size listing unavailable; using frame counts to plan Ray groups.")
        return {}


def _source_bytes(info, episodes, video_fields, source, data_paths):
    if source is None or not data_paths:
        return None
    paths = set(data_paths)
    for field in video_fields:
        chunk_key = f"videos/{field}/chunk_index"
        file_key = f"videos/{field}/file_index"
        for chunk, file in {(ep[chunk_key], ep[file_key]) for ep in episodes}:
            relative = info["video_path"].format(video_key=field, chunk_index=chunk, file_index=file)
            paths.add(_relative_dataset_path(relative, "info.video_path"))
    sizes = _list_file_sizes(source, sorted(paths))
    return sum(sizes.values()) if len(sizes) == len(paths) else None


def _task_groups(info, episodes, video_fields, parallelism, *, source=None, data_paths=(), remux=False):
    """Partition contiguous Episodes into ranges balanced by frame count."""
    episode_count = len(episodes)
    if not episode_count:
        return []
    offsets = [0]
    for episode in episodes:
        offsets.append(offsets[-1] + max(1, int(episode.get("length", 1))))
    if parallelism == "auto":
        source_bytes = _source_bytes(info, episodes, video_fields, source, data_paths)
        target_bytes = _AUTO_REMUX_TASK_BYTES if remux and video_fields else _AUTO_TASK_BYTES
        work, target = ((source_bytes, target_bytes) if source_bytes is not None
                        else (offsets[-1], _AUTO_TASK_FRAMES))
        count = min(episode_count, max(1, (work + target // 2) // target))
        _LOGGER.info("LeRobot auto plan: episodes=%d frames=%d source_bytes=%s target_task_bytes=%d tasks=%d",
                     episode_count, offsets[-1], source_bytes, target_bytes, count)
    else:
        count = min(parallelism, episode_count)

    boundaries = [0]
    for index in range(1, count):
        target = (offsets[-1] * index + count - 1) // count
        lower = boundaries[-1] + 1
        upper = episode_count - (count - index)
        boundary = min(upper, bisect_left(offsets, target, lower, upper + 1))
        if boundary > lower and target - offsets[boundary - 1] <= offsets[boundary] - target:
            boundary -= 1
        boundaries.append(boundary)
    boundaries.append(episode_count)
    return [list(range(begin, end)) for begin, end in zip(boundaries, boundaries[1:])]


def _prepare_group(table, source_path, source_options, info, schema,
                   batch_size, metadata, video_fields, episode_indices, transform=None):
    messages = None
    owner = metadata.get("_prepared_files")
    on_prepared = (partial(_register_prepared, owner,
                           (metadata["_source_ordinal"], episode_indices[0]))
                   if owner is not None else None)
    try:
        with _resolved_source(source_path, source_options) as (source, current_info):
            if current_info != info:
                raise ValueError("LeRobot source metadata changed during import.")
            dataset = _RemoteLeRobotDataset(source, info, worker_index=metadata.get("_worker_index"))
            try:
                messages = _prepare_dataset(
                    table, dataset, info, source, schema, batch_size,
                    metadata, video_fields, episode_indices, transform=transform,
                    on_prepared=on_prepared)
            finally:
                dataset.close()
        return messages
    except BaseException:
        # With a registry, ownership outlives this worker, including source
        # closing and Ray result serialization. Only the driver acknowledges it.
        if messages is not None and owner is None:
            try:
                _abort_messages(table, messages)
            except Exception:
                logging.exception("Failed to abort prepared LeRobot files.")
        raise


def _prepare_merged_source(table, source_path, source_options, info, schema,
                           batch_size, metadata, video_fields, mapping, episode_indices):
    from functools import partial
    from pypaimon.multimodal.lerobot.aggregate import _transform_frames

    mapping = dict(mapping, control_stats={})
    messages = _prepare_group(
        table, source_path, source_options, info, schema, batch_size,
        metadata, video_fields, episode_indices, partial(_transform_frames, mapping))
    return messages, mapping["control_stats"]


def _prepare_sources_ray(table, plans, source_options, batch_size, parallelism, max_parallelism=None):
    ray = _require_ray()
    automatic = parallelism == "auto"
    limit = (max_parallelism or _AUTO_MAX_PARALLELISM) if automatic else parallelism
    remux = automatic and table.options.options.get(CoreOptions.WRITE_LEROBOT_REMUX_EPISODES)
    table_ref = ray.put(table)
    owner = ray.remote(num_cpus=0)(_PreparedFiles).remote(table_ref)
    prepare = ray.remote(num_cpus=1, max_retries=0)(_prepare_merged_source)

    def arguments():
        for ordinal, plan in enumerate(plans):
            dataset = plan["dataset"]
            info_ref = ray.put(plan["info"])
            metadata_ref = ray.put({
                "episodes": plan["metadata"]["episodes"],
                "subtask_indices": plan["metadata"]["subtask_indices"],
                "_worker_index": dataset._worker_index() if isinstance(dataset, _RemoteLeRobotDataset) else None,
                "_prepared_files": owner,
                "_source_ordinal": ordinal,
            })
            mapping_ref = ray.put({key: plan[key] for key in (
                "dataset_id", "frame_offset", "episode_offset",
                "task_index", "subtask_index") if key in plan})
            data_paths = (dataset._data_ranges if automatic
                          and isinstance(dataset, _RemoteLeRobotDataset) else ())
            for group in _task_groups(plan["info"], dataset._episodes,
                                      plan["videos"], parallelism, source=plan["source"],
                                      data_paths=data_paths, remux=remux):
                args = (table_ref, plan["source"].path, source_options,
                        info_ref, plan["schema"], batch_size, metadata_ref,
                        plan["videos"], mapping_ref, group)
                yield (ordinal, group[0]), args

    tasks = iter(arguments())
    pending, messages = {}, []
    try:
        exhausted = False
        while pending or not exhausted:
            # Limit concurrency across all sources, not separately per dataset.
            while len(pending) < limit and not exhausted:
                item = next(tasks, None)
                if item is None:
                    exhausted = True
                else:
                    key, args = item
                    pending[prepare.remote(*args)] = key
            if not pending:
                break
            ready, _ = ray.wait(list(pending), num_returns=1)
            task = ready[0]
            key = pending.pop(task)
            prepared, stats = ray.get(task)
            messages.extend(prepared)
            ordinal = key[0]
            plans[ordinal]["control_stats"].update(stats)
            ray.get(owner.acknowledge.remote(key))
        return messages
    except BaseException:
        _abort_preparation(ray, owner, pending, table, messages)
        raise
