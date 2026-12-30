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

"""Resolve Java local wall-clock timestamps in the process time zone."""

import time


_GREGORIAN_CYCLE_SECONDS = 146097 * 86400
# Match the finite zone lookup window used by the Native temporal helpers.
_MIN_ZONE_SECONDS = -377705023201
_MAX_ZONE_SECONDS = 253402207200


def _local_offset(seconds):
    # libc can lose DST in very large years. Java's final transition rules
    # repeat every Gregorian 400-year cycle, including month/day/weekday/time.
    # Query an equivalent date in 2370..2770, after recorded transitions.
    if seconds > _MAX_ZONE_SECONDS:
        seconds = seconds % _GREGORIAN_CYCLE_SECONDS + _GREGORIAN_CYCLE_SECONDS
    elif seconds < _MIN_ZONE_SECONDS:
        # Before recorded history Java uses its first wall offset.
        seconds = _MIN_ZONE_SECONDS
    local = time.localtime(seconds)
    offset = getattr(local, 'tm_gmtoff', None)
    if offset is not None:
        return offset
    return -(time.altzone if local.tm_isdst > 0 else time.timezone)


def _local_to_utc_seconds(seconds):
    # Inspect both sides of a possible transition. In an overlap both offsets
    # are valid: Java chooses the earlier instant. In a gap neither is valid:
    # applying the earlier offset shifts the wall clock forward through the gap.
    offsets = {_local_offset(seconds + delta) for delta in (-172800, 0, 172800)}
    candidates = [seconds - offset for offset in offsets]
    valid = [utc for utc in candidates if utc + _local_offset(utc) == seconds]
    return min(valid) if valid else max(candidates)
