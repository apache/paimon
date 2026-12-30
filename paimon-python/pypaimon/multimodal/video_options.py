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

"""Video decoding limits and LeRobot export settings."""

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.options.core_options import CoreOptions


WRITE_LEROBOT_REMUX_EPISODES: ConfigOption[bool] = ConfigOption(
    "write.lerobot.remux-episodes", bool, default_value=False,
    description=(
        "Remux each LeRobot Episode without re-encoding. When false, Ray copies task-exclusive MP4s and "
        "remuxes shared files by task."))

READ_VIDEO_MAX_OPEN_DECODERS: ConfigOption[int] = ConfigOption(
    "read.video.max-open-decoders", int, default_value=16,
    description="Maximum cached video decoders per video feature in a PyPaimon LeRobot DataLoader worker.")

READ_VIDEO_MAX_CACHED_FILES: ConfigOption[int] = ConfigOption(
    "read.video.max-cached-files", int, default_value=0,
    description="Maximum cached Arrow S3/OSS video file handles per collator. 0 disables pooling.")

READ_VIDEO_PREFETCH_MAX_BYTES: ConfigOption[int] = ConfigOption(
    "read.video.prefetch-max-bytes", int, default_value=0,
    description=(
        "Encoded video bytes retained by whole-payload prefetch across cached decoders per video "
        "feature and worker. 0 disables prefetch. Decoder buffers, decoded frames and temporary copies "
        "are additional."))

READ_VIDEO_DECODE_PARALLELISM: ConfigOption[int] = ConfigOption(
    "read.video.decode-parallelism", int, default_value=16,
    description=(
        "Maximum concurrent video payload decodes shared by all cameras in a PyPaimon LeRobot Dataset "
        "worker."))

READ_VIDEO_CODEC_THREADS: ConfigOption[int] = ConfigOption(
    "read.video.codec-threads", int, default_value=1,
    description=(
        "FFmpeg threads per PyAV or indexed TorchCodec decoder in a LeRobot worker. 0 keeps automatic "
        "selection; 1 avoids nested codec parallelism."))

READ_VIDEO_DECODERS_PER_PAYLOAD: ConfigOption[int] = ConfigOption(
    "read.video.decoders-per-payload", int, default_value=4,
    description=(
        "Maximum independent decoders for single-payload LeRobot video windows, bounded by "
        "read.video.decode-parallelism and read.video.max-open-decoders."))


def decoder_limit(options, option) -> int:
    if not isinstance(options, CoreOptions):
        return option.default_value()
    minimum = 0 if option in (READ_VIDEO_MAX_CACHED_FILES, READ_VIDEO_CODEC_THREADS,
                              READ_VIDEO_PREFETCH_MAX_BYTES) else 1
    try:
        value = options.get(option)
        if isinstance(options.options.to_map().get(option.key()), (bool, float)) or value < minimum:
            raise ValueError()
    except (TypeError, ValueError) as error:
        requirement = "positive" if minimum else "non-negative"
        raise ValueError(f"{option.key()} must be a {requirement} integer.") from error
    return value
