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

from pypaimon.multimodal.lerobot.episode_clips import _control_columns
from pypaimon.multimodal.lerobot.episode_scan import EpisodeVideos
from pypaimon.multimodal.video_clip import VideoClipError


class EpisodeReader(EpisodeVideos):
    @staticmethod
    def read_episode_spans(table, splits, predicate, names):
        from pypaimon_rust.data import lerobot_video_spans
        builder = table.new_read_builder().with_filter(predicate).with_projection(_control_columns(table) + list(names))
        with builder.new_read()._to_managed_arrow_batch_reader(splits, parallelism=1) as batches:
            for batch in batches:
                try:
                    yield from lerobot_video_spans(batch, names)
                except ValueError as error:
                    raise VideoClipError(str(error)) from error
