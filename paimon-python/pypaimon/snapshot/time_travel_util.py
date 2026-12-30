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

"""The util class of resolve snapshot from scan params for time travel."""

import sys
from typing import TYPE_CHECKING, Optional

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.snapshot.snapshot import Snapshot

if TYPE_CHECKING:
    from pypaimon.execution.python.snapshot.time_travel_util import (
        TimeTravelUtil, resolve_creation_timestamp_snapshot, resolve_time_travel_options)

__all__ = [
    "SCAN_KEYS", "full_snapshot_options", "TimeTravelUtil",
    "resolve_creation_timestamp_snapshot", "resolve_time_travel_options",
]

SCAN_KEYS = CoreOptions.TIME_TRAVEL_KEYS + [
    CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(),
    CoreOptions.SCAN_CREATION_TIME_MILLIS.key(),
]


def full_snapshot_options(options: dict, snapshot: Optional[Snapshot]) -> dict:
    """Select a complete snapshot in place of any startup window."""
    selectors = SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS
    changes = {key: None for key in selectors if key in options}
    changes[CoreOptions.SCAN_MODE.key()] = "from-snapshot" if snapshot is not None else "default"
    if snapshot is not None:
        changes[CoreOptions.SCAN_SNAPSHOT_ID.key()] = str(snapshot.id)
    return changes


def __getattr__(name):
    if name.startswith('__'):
        raise AttributeError(name)
    from pypaimon.execution.python.snapshot import time_travel_util
    return getattr(time_travel_util, name)


if sys.version_info < (3, 7):
    from pypaimon import _LazyModule
    sys.modules[__name__].__class__ = _LazyModule
