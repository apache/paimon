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

"""Read one synchronized set of LeRobot video URLs without decoding frames."""

import json
import re
from contextlib import ExitStack, contextmanager
from datetime import timedelta

from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.multimodal.video_clip import VideoClip, VideoClipError


def _catalog(config):
    catalog = config.get("catalog")
    if hasattr(catalog, "get_table"):
        return catalog
    if "catalog_options" in config:
        return CatalogFactory.create(config["catalog_options"])
    if config.get("warehouse"):
        return CatalogFactory.create({"warehouse": config["warehouse"]})
    region = config.get("region")
    if not catalog or not region or not re.fullmatch(r"[a-z0-9-]+", region):
        raise ValueError("Supply a catalog, catalog_options, or a DLF catalog name and region.")
    options = {
        "metastore": "rest",
        "uri": "https://{}-vpc.dlf.aliyuncs.com/".format(region),
        "warehouse": catalog,
        "token.provider": "dlf",
        "dlf.region": region,
    }
    if config.get("token_path"):
        options["dlf.token-path"] = config["token_path"]
    return CatalogFactory.create(options)


def _read(table, columns, dataset=None, episode=None):
    builder = table.new_read_builder()
    if dataset is not None:
        columns = ["dataset_id", "episode_index"] + columns
        predicates = builder.new_predicate_builder()
        builder = builder.with_filter(PredicateBuilder.and_predicates([
            predicates.equal("dataset_id", dataset),
            predicates.equal("episode_index", episode),
        ]))
    builder = builder.with_projection(columns)
    splits = builder.new_scan().plan().splits()
    if splits:
        with builder.new_read().to_arrow_batch_reader(splits, parallelism=1) as reader:
            for batch in reader:
                yield from batch.to_pylist()


def _episode_clips(config, episode_index):
    if type(episode_index) is not int or episode_index < 0:
        raise ValueError("episode_index must be a non-negative integer.")
    fields = config["video_fields"]
    if (not isinstance(fields, (list, tuple)) or not fields
            or not all(isinstance(name, str) and name for name in fields)
            or len(set(fields)) != len(fields)):
        raise ValueError("Supply distinct, ordered video_fields.")
    catalog = _catalog(config)
    prefix = "{}.{}_".format(config["database"], config["group"])
    datasets = catalog.get_table(prefix + "datasets")
    selector = config["dataset"]
    if not isinstance(selector, str) or not selector.strip():
        raise ValueError("Expected a non-empty dataset name or id.")
    matches = [row for row in _read(datasets, ["id", "name", "info"])
               if selector in (row["id"], row["name"])]
    if len(matches) != 1:
        raise ValueError("Expected one exact dataset name or id.")
    dataset = matches[0]["id"]
    features = json.loads(matches[0]["info"])["features"]
    for name in fields:
        if features.get(name, {}).get("dtype") != "video":
            raise ValueError("Unknown video feature for this dataset: {}".format(name))
    episodes = catalog.get_table(prefix + "episodes")
    meta = list(_read(episodes, ["length"], dataset, episode_index))
    if len(meta) != 1:
        raise ValueError("Expected one matching episode.")
    table = catalog.get_table(prefix + "frames").copy({"blob-as-descriptor": "true"})
    rows = sorted(_read(table, ["frame_index"] + list(fields), dataset, episode_index),
                  key=lambda r: r["frame_index"])
    if (not rows or len(rows) != meta[0]["length"]
            or any(r["frame_index"] != i for i, r in enumerate(rows))):
        raise VideoClipError("incomplete_frame_sequence")
    return {field: VideoClip.from_frames(table, (row[field] for row in rows)) for field in fields}


@contextmanager
def read_episode_urls(config, episode_index):
    """Yield signed MP4 URLs in video_fields order and remove the copies on exit.

    The config mapping selects catalog (or catalog_options), database, group,
    dataset and video_fields. Optional staging_oss_prefix, url_ttl_seconds
    and url_internal control staging, lifetime and network reachability.
    The native source dimensions and frame rate are always preserved.
    """
    ttl = config.get("url_ttl_seconds", 900)
    if type(ttl) is not int or ttl <= 0:
        raise ValueError("url_ttl_seconds must be a positive integer.")
    with ExitStack() as stack:
        urls = {}
        for name, clip in _episode_clips(config, episode_index).items():
            stack.enter_context(clip)
            urls[name] = clip.to_presigned_url(
                timedelta(seconds=ttl), staging_prefix=config.get("staging_oss_prefix"),
                internal=config.get("url_internal", False))
        yield urls
