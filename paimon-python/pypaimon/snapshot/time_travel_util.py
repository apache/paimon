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

"""Scan selectors shared by table copies and read requests."""

from typing import Optional

from pypaimon.common.options.core_options import CoreOptions

INCREMENTAL_BETWEEN = "incremental-between"
INCREMENTAL_BETWEEN_TIMESTAMP = "incremental-between-timestamp"
INCREMENTAL_TO_AUTO_TAG = "incremental-to-auto-tag"
SCAN_VERSION = "scan.version"
SCAN_TIMESTAMP_MILLIS = "scan.timestamp-millis"
SCAN_TIMESTAMP = "scan.timestamp"
SCAN_WATERMARK = "scan.watermark"
SCAN_FILE_CREATION_TIME_MILLIS = "scan.file-creation-time-millis"
SCAN_CREATION_TIME_MILLIS = "scan.creation-time-millis"

INCREMENTAL_SCAN_KEYS = [INCREMENTAL_BETWEEN, INCREMENTAL_BETWEEN_TIMESTAMP, INCREMENTAL_TO_AUTO_TAG]
TIME_TRAVEL_KEYS = [
    SCAN_VERSION, CoreOptions.SCAN_SNAPSHOT_ID.key(), CoreOptions.SCAN_TAG_NAME.key(),
    SCAN_WATERMARK, SCAN_TIMESTAMP, SCAN_TIMESTAMP_MILLIS,
]
SCAN_KEYS = TIME_TRAVEL_KEYS + [SCAN_FILE_CREATION_TIME_MILLIS, SCAN_CREATION_TIME_MILLIS]
# Even removing one of these options explicitly selects a new read view.
SNAPSHOT_SELECTION_KEYS = frozenset(SCAN_KEYS + INCREMENTAL_SCAN_KEYS + [CoreOptions.SCAN_MODE.key(), "branch"])


def full_snapshot_options(options: dict, snapshot_id: Optional[int] = None) -> dict:
    """Select a complete snapshot in place of any startup window."""
    selectors = SCAN_KEYS + INCREMENTAL_SCAN_KEYS
    changes = {key: None for key in selectors if key in options}
    changes[CoreOptions.SCAN_MODE.key()] = "from-snapshot" if snapshot_id is not None else "default"
    if snapshot_id is not None:
        changes[CoreOptions.SCAN_SNAPSHOT_ID.key()] = str(snapshot_id)
    return changes
