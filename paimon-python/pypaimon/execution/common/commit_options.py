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

"""Commit settings shared by the Python committer and Ray conflict retries."""

import sys
from datetime import timedelta

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.config_option import ConfigOption


SNAPSHOT_IGNORE_EMPTY_COMMIT: ConfigOption[bool] = ConfigOption(
    "snapshot.ignore-empty-commit", bool,
    description=(
        "Whether to skip append commits without changes. PyPaimon defaults to true; false allows "
        "tagging an empty table."))

COMMIT_MAX_RETRIES: ConfigOption[int] = ConfigOption(
    "commit.max-retries", int, default_value=10,
    description="Maximum number of retries for commit operations.")

COMMIT_TIMEOUT: ConfigOption[timedelta] = ConfigOption(
    "commit.timeout", timedelta,
    description="Timeout for commit operations (e.g., '10s', '5m'). If not set, effectively unlimited.")

COMMIT_MIN_RETRY_WAIT: ConfigOption[timedelta] = ConfigOption(
    "commit.min-retry-wait", timedelta, default_value=timedelta(milliseconds=10),
    description="Minimum wait time between commit retries (e.g., '10ms', '100ms').")

COMMIT_MAX_RETRY_WAIT: ConfigOption[timedelta] = ConfigOption(
    "commit.max-retry-wait", timedelta, default_value=timedelta(seconds=10),
    description="Maximum wait time between commit retries (e.g., '1s', '10s').")

DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE: ConfigOption[MemorySize] = ConfigOption(
    "data-evolution.row-id-conflict-rewrite.max-size", MemorySize,
    default_value=MemorySize.of_mebi_bytes(256),
    description=(
        "Maximum total size of current data files whose row-id ranges PyPaimon may automatically rebase "
        "staged updates against when a concurrent compaction changes file boundaries. Set to 0 B to "
        "disable."))


def _millis(duration: timedelta) -> int:
    # Avoid a float round trip and keep truncation toward zero for sub-millisecond inputs.
    millis = abs(duration) // timedelta(milliseconds=1)
    return -millis if duration.days < 0 else millis


def commit_timeout(options) -> int:
    timeout = options.get(COMMIT_TIMEOUT)
    if timeout is None:
        return sys.maxsize
    return _millis(timeout)


def min_retry_wait(options):
    return _millis(options.get(COMMIT_MIN_RETRY_WAIT))


def max_retry_wait(options):
    return _millis(options.get(COMMIT_MAX_RETRY_WAIT))


def rewrite_max_size(options):
    return options.get(DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE).get_bytes()
