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

"""Public LeRobot import API."""

import numbers
import sys
from typing import Mapping, Optional, Union

from pypaimon.catalog.catalog_exception import TableAlreadyExistException
from pypaimon.multimodal.lerobot.metadata import (
    _COMPANION_OPTION_KEYS,
    _companion_identifier,
    _managed_table_options,
    _validate_tag_name,
)
from pypaimon.multimodal.source_utils import (
    _validated_source_options,
)
from pypaimon.multimodal.lerobot.text_fields import _validated_text_fields


_VIDEO_LAYOUT_ERROR = (
    "LeRobot video import requires a bucket-unaware target table so each "
    "Episode is written by one writer."
)


def load_from_lerobot(connection, table_name, source, *, batch_size=1024, options=None,
                      source_options=None, tag_name=None, parallelism=1, dataset_name=None,
                      extra_dataset_fields=None, schema_evolution=True, append=False,
                      max_parallelism=None, dry_run=False):
    """Import new Datasets; append=True adds them to an existing group."""
    return _load_from_lerobot(
        connection, table_name, source, batch_size=batch_size, options=options,
        source_options=source_options, tag_name=tag_name, parallelism=parallelism,
        dataset_name=dataset_name, extra_dataset_fields=extra_dataset_fields,
        schema_evolution=schema_evolution, append=append, max_parallelism=max_parallelism, dry_run=dry_run)


def append_to_lerobot(connection, table_name, source, *, dataset_id=None, batch_size=1024,
                      source_options=None, tag_name=None, parallelism=1, dataset_name=None,
                      extra_dataset_fields=None, schema_evolution=True, max_parallelism=None, dry_run=False):
    """Append Datasets, or Episodes to dataset_id when specified."""
    if dataset_id is not None:
        if not isinstance(dataset_id, str) or not dataset_id.strip():
            raise ValueError("dataset_id must be an existing Dataset UUID.")
        if dataset_name is not None:
            raise ValueError("dataset_name cannot rename an Episode append destination.")
        if dry_run:
            raise ValueError("dry_run is supported only for Dataset imports.")
    return _load_from_lerobot(
        connection, table_name, source, batch_size=batch_size, source_options=source_options,
        tag_name=tag_name, parallelism=parallelism, dataset_name=dataset_name,
        extra_dataset_fields=extra_dataset_fields, schema_evolution=schema_evolution, append=True,
        dataset_id=dataset_id, max_parallelism=max_parallelism, dry_run=dry_run)


def _load_from_lerobot(
        connection,
        table_name: str,
        source,
        *,
        batch_size: int = 1024,
        options: Optional[Mapping[str, object]] = None,
        source_options: Optional[Mapping[str, object]] = None,
        tag_name: Optional[str] = None,
        parallelism: Union[int, str] = 1,
        dataset_name=None,
        extra_dataset_fields: Optional[Mapping[str, str]] = None,
        schema_evolution: bool = True,
        append: bool = False,
        max_parallelism: Optional[int] = None,
        dry_run: bool = False,
        dataset_id=None,
) -> Optional[dict]:
    """Import one or more LeRobot v3 sources into a new Paimon table group.

    ``table_name`` is the group prefix; frames are stored in ``<table_name>_frames``.
    Schema evolution adds new columns by default and fills missing values with null.
    It also widens compatible frame numbers and one-dimensional array elements
    from float32 to float64 or int32 to int64. Shared columns must have
    compatible storage types and agree on video storage. Each Dataset retains
    its own feature definitions and statistics. ``dataset_name`` is a
    label or an ordered list of labels. ``extra_dataset_fields`` maps columns to relative UTF-8
    text file paths or globs in each source. Globs produce maps keyed by paths
    relative to their static directory prefix, without the final suffix.
    ``_datasets`` retains source metadata. ``tag_name`` pins component snapshots.
    FileIO credentials come from ``source_options``. Use ``append=True`` to
    append to an existing group. ``options`` applies when creating a group.
    An integer parallelism above one or ``parallelism="auto"`` uses Ray.
    In auto mode, ``max_parallelism`` limits how many Ray tasks are outstanding.
    With ``dry_run=True``, return source counts and the proposed table changes.
    The preflight reads source and catalog metadata without creating or altering
    tables. Frame and video payload validation runs during the actual import.
    """
    if sys.version_info < (3, 10):
        raise RuntimeError(
            "load_from_lerobot requires Python 3.10 or newer; install and "
            "run 'pypaimon[lerobot]' on a supported Python version.")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) \
            or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer.")

    if parallelism != "auto" and (
            isinstance(parallelism, bool) or not isinstance(parallelism, int) or parallelism <= 0):
        raise ValueError('parallelism must be a positive integer or "auto".')
    if max_parallelism is not None:
        if isinstance(max_parallelism, bool) or not isinstance(max_parallelism, int) or max_parallelism <= 0:
            raise ValueError("max_parallelism must be a positive integer.")
        if parallelism != "auto":
            raise ValueError('max_parallelism requires parallelism="auto".')
    if not isinstance(schema_evolution, bool):
        raise ValueError("schema_evolution must be a boolean.")
    if not isinstance(dry_run, bool):
        raise ValueError("dry_run must be a boolean.")
    if dataset_name is not None:
        if isinstance(dataset_name, str):
            dataset_name = [dataset_name]
        if not isinstance(dataset_name, (list, tuple)) or len(dataset_name) != (
                len(source) if isinstance(source, (list, tuple)) else 1) \
                or any(not isinstance(name, str) or not name.strip()
                       for name in dataset_name):
            raise ValueError("dataset_name must contain one non-empty name per source.")
        dataset_name = [name.strip() for name in dataset_name]
    if extra_dataset_fields is not None:
        from pypaimon.multimodal.lerobot.aggregate import _DATASETS_SCHEMA
        extra_dataset_fields = _validated_text_fields(extra_dataset_fields, _DATASETS_SCHEMA.names)
    if not isinstance(source, (list, tuple)):
        source = [source]
    if not source:
        raise ValueError("LeRobot sources must not be empty.")
    if tag_name is not None:
        _validate_tag_name(tag_name)
    from pypaimon.multimodal.lerobot.aggregate import _import_sources
    return _import_sources(
        connection, table_name, source, batch_size, options,
        _validated_source_options(source_options), tag_name, parallelism,
        dataset_name, extra_dataset_fields, schema_evolution, append, max_parallelism,
        dry_run=dry_run, dataset_id=dataset_id)


def _validated_counts(info, source):
    total_frames = _required_count(info, "total_frames", source)
    total_episodes = _required_count(info, "total_episodes", source)
    total_tasks = _required_count(info, "total_tasks", source)
    if (total_frames == 0) != (total_episodes == 0):
        raise ValueError(
            "LeRobot metadata %s has inconsistent counts: total_frames=%d "
            "and total_episodes=%d must both be zero or both be positive."
            % (source, total_frames, total_episodes))
    if total_frames == 0:
        raise ValueError(
            "load_from_lerobot requires a non-empty LeRobot Dataset v3.")
    return total_frames, total_episodes, total_tasks


def _required_count(info, name, source):
    if name not in info:
        raise ValueError(
            "LeRobot metadata %s is missing required field %s."
            % (source, name))
    value = info[name]
    if isinstance(value, bool) or not isinstance(value, numbers.Integral) \
            or value < 0:
        raise ValueError(
            "LeRobot metadata %s field %s must be a non-negative integer; "
            "found %r." % (source, name, value))
    return int(value)


def _plan_target_table(connection, table_name, source_schema, options, video_fields):
    from pypaimon.multimodal.connection import _to_paimon_schema, _validate_multimodal_schema
    from pypaimon.schema.schema_manager import _validate_blob_fields, _validate_options, _validate_row_tracking

    identifier = connection._identifier(table_name)
    frames_name = _companion_identifier(identifier, "_frames")
    create_options = dict(options or {})
    configured = create_options.get("video-frame-field")
    if configured is not None:
        requested = {
            name.strip() for name in str(configured).split(",")
            if name.strip()
        }
        if requested != set(video_fields):
            raise ValueError(
                "LeRobot video features %s do not match "
                "'video-frame-field'=%r."
                % (list(video_fields), configured)
            )
    if video_fields:
        if str(create_options.get("bucket", "-1")).strip() != "-1":
            raise ValueError(_VIDEO_LAYOUT_ERROR)
        create_options["video-frame-field"] = ",".join(video_fields)
    managed_options = _managed_table_options(identifier)
    reserved_options = set(_COMPANION_OPTION_KEYS.values()).intersection(
        create_options)
    if reserved_options:
        raise ValueError(
            "%s are managed by load_from_lerobot."
            % sorted(reserved_options))
    create_options.update(managed_options)
    schema = _to_paimon_schema(source_schema, None, create_options, None)
    _validate_multimodal_schema(schema, frames_name)
    _validate_options(schema.options)
    _validate_blob_fields(schema.fields, schema.options, schema.primary_keys, schema.partition_keys)
    _validate_row_tracking(schema.options, schema.primary_keys)
    return frames_name, schema


def _create_target_table(connection, frames_name, schema):
    connection._create_database_for(frames_name)
    try:
        connection.catalog.create_table(frames_name, schema, False)
    except TableAlreadyExistException as error:
        raise ValueError(
            "LeRobot target %s already exists; use a new target table."
            % frames_name
        ) from error
    return connection.get_table(frames_name)
