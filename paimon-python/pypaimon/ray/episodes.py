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

"""Execute a LeRobot scan using Episode metadata as the only Ray datasource."""

from pypaimon.multimodal.lerobot.episode_scan import _episode_videos, _metadata_windows
from pypaimon.ray.ray_paimon import _require_ray_data
from pypaimon.schema.arrow_schema import cast_arrow_read_table


def _resolve_block(batch, *, frames, dataset_id, names, columns, schema):
    """Resolve all views within a worker without shuffling frame rows."""
    videos = _episode_videos(frames, dataset_id, names, columns, schema)
    for window in _metadata_windows(batch.to_batches()):
        metadata = cast_arrow_read_table(window, schema)
        keys = metadata["episode_index"].to_pylist()
        if any(ep is None or ep < 0 for ep in keys) or len(set(keys)) != len(keys):
            raise ValueError("Duplicate or invalid Episode key.")
        yield videos.resolve(metadata, keys)


def _to_ray(plan, concurrency):
    ray_data = _require_ray_data()
    if not plan.split_count:
        return ray_data.from_arrow(plan.output_schema.empty_table())
    # A single metadata split can still feed several independent video lookups.
    readers = min(plan.split_count, concurrency) if concurrency else None
    workers = min(len(plan.episodes), concurrency) if concurrency and plan.episodes else concurrency
    blocks = max(plan.split_count, workers or 0) if plan.video_columns else plan.split_count
    metadata = plan.read.to_ray(plan.metadata_plan, concurrency=readers, override_num_blocks=blocks)
    if not plan.video_columns:
        return metadata
    return metadata.map_batches(
        _resolve_block, batch_format="pyarrow", batch_size=None, concurrency=workers,
        fn_kwargs=dict(frames=plan.frames, dataset_id=plan.dataset_id, names=plan.video_columns,
                       columns=plan.columns, schema=plan.schema))
