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
"""Validate the UTC instant format used for permission grants by the Java catalog."""

import re
from typing import Optional


# Java Instant.parse on JDK 8/11 (ISO_INSTANT): case-insensitive, ASCII digits, Z offset only.
_INSTANT = re.compile(
    r"([+-]?)([0-9]{4,10})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"(?:\.([0-9]{0,9}))?[Zz]")
# Instant.MIN and Instant.MAX, in epoch seconds.
_MIN_SECOND = -31557014167219200
_MAX_SECOND = 31556889864403199


def validate_expire_time(expire_time: Optional[str]):
    if expire_time is None:
        return
    nanos = _parse_instant(expire_time)
    if nanos is None:
        raise ValueError("expireTime must be an ISO-8601 UTC instant.")
    if nanos % 1_000_000 != 0:
        raise ValueError("expireTime must have at most millisecond precision.")


def _parse_instant(text: str) -> Optional[int]:
    """The nano-of-second of ``text`` if Java's Instant.parse accepts it, else None."""
    match = _INSTANT.fullmatch(text)
    if match is None:
        return None
    sign, digits = match.group(1), match.group(2)
    # Strict EXCEEDS_PAD: no -0000, and '+' exactly when there are more than four digits.
    if sign == "-":
        if int(digits) == 0:
            return None
    elif (sign == "+") != (len(digits) > 4):
        return None
    year = -int(digits) if sign == "-" else int(digits)
    month, day, hour, minute, second = (int(group) for group in match.group(3, 4, 5, 6, 7))
    nanos = int((match.group(8) or "").ljust(9, "0"))
    days = 0
    # ISO_INSTANT reads 24:00:00 as the next midnight and folds a leap second into :59.
    if (hour, minute, second, nanos) == (24, 0, 0, 0):
        hour, days = 0, 1
    elif (hour, minute, second) == (23, 59, 60):
        second = 59
    if not (1 <= month <= 12 and 1 <= day <= _days_in_month(year, month)
            and hour <= 23 and minute <= 59 and second <= 59):
        return None
    epoch_second = ((_days_from_civil(year, month, day) + days) * 86400
                    + hour * 3600 + minute * 60 + second)
    return nanos if _MIN_SECOND <= epoch_second <= _MAX_SECOND else None


def _days_in_month(year: int, month: int) -> int:
    if month == 2:
        return 29 if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0) else 28
    return 30 if month in (4, 6, 9, 11) else 31


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 in the proleptic Gregorian calendar, for any year."""
    year -= month <= 2
    era = year // 400
    year_of_era = year - era * 400
    day_of_year = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
    return era * 146097 + day_of_era - 719468
