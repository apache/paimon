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

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from pypaimon.common.json_util import json_field_with_codec
from pypaimon.common.time_utils import (
    duration_to_json_seconds,
    json_array_to_local_datetime,
    json_seconds_to_duration,
    local_datetime_to_json_array,
)
from pypaimon.snapshot.snapshot import Snapshot


@dataclass
class Tag(Snapshot):
    """A Snapshot with optional ``tagCreateTime`` and ``tagTimeRetained`` (TTL).

    Both fields mirror Java ``org.apache.paimon.tag.Tag`` and are serialized in
    the same on-disk JSON shape (LocalDateTime as a ``[y, mo, d, h, mi, s, ns]``
    array, Duration as decimal seconds), so tag files round-trip across the Java
    and Python SDKs. They are ``None`` for tags created without a retention.
    """

    tag_create_time: Optional[datetime] = json_field_with_codec(
        "tagCreateTime",
        encoder=local_datetime_to_json_array,
        decoder=json_array_to_local_datetime,
    )
    tag_time_retained: Optional[timedelta] = json_field_with_codec(
        "tagTimeRetained",
        encoder=duration_to_json_seconds,
        decoder=json_seconds_to_duration,
    )

    @staticmethod
    def from_snapshot_and_tag_ttl(
            snapshot: Snapshot,
            tag_time_retained: Optional[timedelta],
            tag_create_time: datetime,
    ) -> "Tag":
        """Build a Tag from a Snapshot plus tag-specific TTL metadata.

        Mirrors Java ``Tag.fromSnapshotAndTagTtl``.
        """
        return Tag(
            **snapshot._snapshot_fields(),
            tag_create_time=tag_create_time,
            tag_time_retained=tag_time_retained,
        )

    def trim_to_snapshot(self) -> Snapshot:
        """Convert this Tag to a Snapshot"""
        return Snapshot(**self._snapshot_fields())
