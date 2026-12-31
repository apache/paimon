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

import calendar
import time
from datetime import datetime, timedelta
from typing import List


# Unit aliases are shared by option parsing and exact tag retention.
_DURATION_UNITS = (
    ('DAYS', 86_400_000_000_000, ('d', 'day', 'days')),
    ('HOURS', 3_600_000_000_000, ('h', 'hour', 'hours')),
    ('MINUTES', 60_000_000_000, ('m', 'min', 'minute', 'minutes')),
    ('SECONDS', 1_000_000_000, ('s', 'sec', 'second', 'seconds')),
    ('MILLISECONDS', 1_000_000, ('ms', 'milli', 'millisecond', 'milliseconds')),
    ('MICROSECONDS', 1_000, ('µs', 'micro', 'microsecond', 'microseconds')),
    ('NANOSECONDS', 1, ('ns', 'nano', 'nanosecond', 'nanoseconds')),
)
_UNIT_TO_NANOS = {unit: scale for _, scale, units in _DURATION_UNITS for unit in units}


def parse_duration_nanos(text: str) -> int:
    """Parse an exact duration. A bare number denotes milliseconds."""
    if text is None:
        raise ValueError("text cannot be None")
    trimmed = text.strip().lower()
    if not trimmed:
        raise ValueError("argument is an empty- or whitespace-only string")

    pos = 0
    while pos < len(trimmed) and trimmed[pos].isdigit():
        pos += 1
    if not pos:
        raise ValueError("text does not start with a number")
    value = int(trimmed[:pos])
    unit = trimmed[pos:].strip() or 'ms'
    if unit not in _UNIT_TO_NANOS:
        supported = ', '.join(f"{name}: ({' | '.join(units)})" for name, _, units in _DURATION_UNITS)
        raise ValueError(
            f"Time interval unit label '{unit}' does not match any of the recognized units: {supported}")
    return value * _UNIT_TO_NANOS[unit]


def parse_duration(text: str) -> int:
    """Return milliseconds, rounding sub-millisecond values to the nearest even tie."""
    return round(parse_duration_nanos(text), -6) // 1_000_000


# ---------------------------------------------------------------------------
# Codecs for Java temporal types as serialized by Jackson's JavaTimeModule.
#
# These mirror the on-disk JSON shapes that Paimon's Java side reads/writes so
# that a tag file written by pypaimon is interoperable with Java and vice versa
# (see ``org.apache.paimon.tag.Tag`` and ``TagTest``):
#   - ``LocalDateTime`` -> JSON array ``[year, month, day, hour, minute,
#     second, nanoOfSecond]``
#   - ``Duration``      -> JSON number of (fractional) seconds, e.g. ``86400.0``
#
# Resolution note: Python's ``datetime`` / ``timedelta`` are microsecond-based,
# so a Java create-time or duration finer than a microsecond is truncated to
# microseconds on read. Tag granularity is coarse, so this is not a concern in
# practice.
# ---------------------------------------------------------------------------

_NANOS_PER_MICRO = 1000


def submicrosecond_nanos(value: datetime) -> int:
    """Keep only the digits not already represented by datetime.microsecond."""
    # pandas exposes the remainder, while some datetime subclasses expose
    # the entire nanosecond fraction of the second.
    return getattr(value, 'nanosecond', 0) % _NANOS_PER_MICRO


def local_datetime_to_json_array(dt: datetime) -> List[int]:
    """Encode a naive ``datetime`` as Java ``LocalDateTime`` array form.

    Matches Jackson's ``LocalDateTimeSerializer`` byte-for-byte: it always emits
    ``[year, month, day, hour, minute]``, appends ``second`` only when second or
    nanoOfSecond is non-zero, and appends ``nanoOfSecond`` only when it is
    non-zero -- i.e. trailing zero components are omitted. ``json_array_to_local_datetime``
    pads them back, so a shorter array round-trips. Python ``datetime`` only has
    microsecond resolution, so the emitted nanoOfSecond is ``microsecond * 1000``
    (never finer than microseconds).
    """
    nano = dt.microsecond * _NANOS_PER_MICRO
    arr = [dt.year, dt.month, dt.day, dt.hour, dt.minute]
    if dt.second != 0 or nano != 0:
        arr.append(dt.second)
        if nano != 0:
            arr.append(nano)
    return arr


def json_array_to_local_datetime(arr: List[int]) -> datetime:
    """Decode a Java ``LocalDateTime`` array form into a naive ``datetime``.

    Jackson omits trailing zero components, so the array may be shorter than 7;
    missing components default to 0. A Java nanoOfSecond finer than a
    microsecond is truncated to microseconds (Python's resolution limit).
    """
    padded = list(arr) + [0] * (7 - len(arr))
    year, month, day, hour, minute, second, nano = padded[:7]
    return datetime(
        year, month, day, hour, minute, second, nano // _NANOS_PER_MICRO
    )


def duration_to_json_seconds(td: timedelta):
    """Encode a ``timedelta`` as Java ``Duration`` decimal-seconds number."""
    return td.total_seconds()


def json_seconds_to_duration(seconds) -> timedelta:
    """Decode a Java ``Duration`` decimal-seconds number into a ``timedelta``."""
    return timedelta(seconds=seconds)


def local_datetime_to_millis(dt: datetime) -> int:
    """Convert a naive ``LocalDateTime`` to epoch millis, treating it as UTC.

    This is the zone-less / wall-clock conversion: it mirrors Java
    ``Timestamp.fromLocalDateTime`` and feeds the ``$tags`` system table's
    ``create_time`` (a ``TIMESTAMP`` column, which is itself zone-less), so the
    result does NOT depend on the host's time zone. For the REST
    ``GetTagResponse`` epoch-millis ``Long`` use
    :func:`local_datetime_to_system_zone_millis` instead. Uses integer math with
    floored sub-millisecond truncation (matching Java ``Instant.toEpochMilli``),
    so it is exact and correct for pre-epoch instants too.
    """
    return calendar.timegm(dt.timetuple()) * 1000 + dt.microsecond // 1000


def local_datetime_to_system_zone_millis(dt: datetime) -> int:
    """Convert a naive ``LocalDateTime`` to epoch millis in the host's default
    time zone.

    Mirrors Java ``LocalDateTime.atZone(ZoneId.systemDefault()).toInstant()
    .toEpochMilli()`` -- the conversion the REST ``GetTagResponse`` applies to
    ``tagCreateTime`` (see ``RESTFileSystemCatalog#getTag``). Unlike
    :func:`local_datetime_to_millis` (zone-less / UTC, used by the ``$tags``
    Timestamp column), the result depends on the host's local time zone, so the
    two intentionally differ on non-UTC hosts -- exactly as the two Java paths do.
    """
    # A naive datetime.timestamp() interprets dt in the system local zone (via
    # mktime). Take whole seconds first to avoid float rounding, then floor the
    # sub-second part to millis to match Instant.toEpochMilli().
    epoch_seconds = int(dt.replace(microsecond=0).timestamp())
    return epoch_seconds * 1000 + dt.microsecond // 1000


_GREGORIAN_CYCLE_SECONDS = 146097 * 86400
# Match the finite zone lookup window used by the Native temporal helpers.
_MIN_ZONE_SECONDS = -377705023201
_MAX_ZONE_SECONDS = 253402207200


def local_offset(seconds):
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


def local_to_utc_seconds(seconds):
    # Inspect both sides of a possible transition. In an overlap both offsets
    # are valid: Java chooses the earlier instant. In a gap neither is valid:
    # applying the earlier offset shifts the wall clock forward through the gap.
    offsets = {local_offset(seconds + delta) for delta in (-172800, 0, 172800)}
    candidates = [seconds - offset for offset in offsets]
    valid = [utc for utc in candidates if utc + local_offset(utc) == seconds]
    return min(valid) if valid else max(candidates)


def local_to_epoch_millis(millis: int) -> int:
    """Resolve local TIMESTAMP fields in the process time zone, preserving pre-epoch fractions."""
    seconds, fraction = divmod(millis, 1000)
    return local_to_utc_seconds(seconds) * 1000 + fraction
