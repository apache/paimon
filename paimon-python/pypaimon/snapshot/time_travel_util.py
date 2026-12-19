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

from datetime import datetime
from typing import Optional

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.common.time_utils import local_datetime_to_system_zone_millis
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.tag.tag_manager import TagManager

SCAN_KEYS = [
    CoreOptions.SCAN_VERSION.key(),
    CoreOptions.SCAN_SNAPSHOT_ID.key(),
    CoreOptions.SCAN_TAG_NAME.key(),
    CoreOptions.SCAN_WATERMARK.key(),
    CoreOptions.SCAN_TIMESTAMP.key(),
    CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
    CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(),
    CoreOptions.SCAN_CREATION_TIME_MILLIS.key(),
]


def resolve_creation_timestamp_snapshot(snapshot_manager, creation_time_millis):
    """Resolve the first retained snapshot committed at or after the timestamp.

    Expiration can leave gaps in snapshot IDs, so ``previous + 1`` may already
    be gone. Use the next retained snapshot instead of silently widening the
    read to the head. ``None`` means every retained snapshot is older, so the
    caller keeps the latest snapshot and filters files by creation time.
    """
    previous_snapshot_id = snapshot_manager.earlier_than_time_mills(creation_time_millis)
    if previous_snapshot_id is None:
        return None
    starting_snapshot = snapshot_manager.get_snapshot_by_id(previous_snapshot_id + 1)
    if starting_snapshot is not None:
        return starting_snapshot
    latest_snapshot = snapshot_manager.get_latest_snapshot()
    if latest_snapshot is None:
        return None
    for snapshot_id in range(previous_snapshot_id + 2, latest_snapshot.id + 1):
        starting_snapshot = snapshot_manager.get_snapshot_by_id(snapshot_id)
        if starting_snapshot is not None:
            return starting_snapshot
    return None


def _parse_timestamp_to_millis(timestamp_str: str) -> int:
    """Parse a timestamp string to milliseconds since epoch using local timezone.

    Consistent with Java's TimeZone.getDefault() behavior in TimeTravelUtil.

    Supports formats:
    - '2023-12-01 12:00:00'
    - '2023-12-01T12:00:00'
    - '2023-12-01 12:00:00.123'
    """
    formats = [
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
    ]
    for fmt in formats:
        try:
            dt = datetime.strptime(timestamp_str, fmt)
            return local_datetime_to_system_zone_millis(dt)
        except ValueError:
            continue
    raise ValueError(
        f"Cannot parse timestamp '{timestamp_str}'. "
        f"Expected format: 'yyyy-MM-dd HH:mm:ss' or 'yyyy-MM-dd HH:mm:ss.SSS'"
    )


class TimeTravelUtil:
    """The util class of resolve snapshot from scan params for time travel."""

    @staticmethod
    def resolve_snapshot(table):
        """Resolve the table's read view, including an explicitly pinned empty view."""
        if hasattr(table, "_read_snapshot"):
            return table._read_snapshot
        manager = table.snapshot_manager()
        snapshot = TimeTravelUtil.try_travel_to_snapshot(
            table.options.options, table.tag_manager(), manager)
        return snapshot if snapshot is not None else manager.get_latest_snapshot()

    @staticmethod
    def try_travel_to_snapshot(
            options: Options,
            tag_manager: TagManager,
            snapshot_manager=None,
    ) -> Optional[Snapshot]:
        """
        Try to travel to a snapshot based on the options.

        Supports the following time travel options:
        - scan.version: Resolve an existing tag, watermark prefix, or snapshot id
        - scan.tag-name: Travel to a specific tag
        - scan.snapshot-id: Travel to a specific snapshot id
        - scan.timestamp-millis: Travel to the latest snapshot <= the given timestamp (ms)
        - scan.timestamp: Travel by timestamp string (e.g. '2023-12-01 12:00:00')
        - scan.watermark: Travel to the first snapshot with watermark >= the given value
        - scan.file-creation-time-millis: The latest snapshot; the scanner keeps
          only files created at or after the given time
        - scan.creation-time-millis: The first retained snapshot committed at or
          after the given time; falls back to the latest snapshot with the
          file creation-time filter

        Args:
            options: The options containing time travel parameters
            tag_manager: The tag manager
            snapshot_manager: The snapshot manager, required when
                using snapshot-id, timestamp, or watermark based time travel

        Returns:
            The Snapshot to travel to, or None if no time travel option is set.

        Raises:
            ValueError: If more than one time travel option is set, or if the
                required manager is not provided
        """

        values = options.to_map()
        selectors = {key: values[key] for key in SCAN_KEYS if key in values}
        if not selectors:
            return None

        from pypaimon.snapshot.snapshot_manager import SnapshotManager
        if (type(snapshot_manager) is SnapshotManager and type(tag_manager) is TagManager
                and snapshot_manager._table is not None and snapshot_manager._table is tag_manager._table
                and snapshot_manager.branch == tag_manager.branch == snapshot_manager._table.current_branch()
                and tag_manager.file_io is snapshot_manager.file_io):
            native = snapshot_manager._native_history_table()
            if native is not None:
                from pypaimon.catalog.native_catalog import _options_to_native, table_call
                return snapshot_manager._from_native(table_call(native.snapshot_for_scan,
                                                                _options_to_native(selectors)))

        # Java adaptScanVersion resolves tags before watermark prefixes and ids.
        # Work on a copy so table.copy() retains its original effective options.
        if options.contains_key(CoreOptions.SCAN_VERSION.key()):
            values = dict(values)
            version = options.get(CoreOptions.SCAN_VERSION)
            values.pop(CoreOptions.SCAN_VERSION.key())
            tag = tag_manager.get(version)
            if tag is not None:
                values[CoreOptions.SCAN_TAG_NAME.key()] = version
            elif version.startswith('watermark-'):
                values[CoreOptions.SCAN_WATERMARK.key()] = int(version[len('watermark-'):])
            elif version and all('0' <= char <= '9' for char in version):
                values[CoreOptions.SCAN_SNAPSHOT_ID.key()] = version
            else:
                raise ValueError("Cannot find a time travel version for %s" % version)
            options = Options(values)

        scan_handle_keys = [key for key in SCAN_KEYS if options.contains_key(key)]

        if not scan_handle_keys:
            return None

        if len(scan_handle_keys) > 1:
            raise ValueError(f"Only one of the following parameters may be set: {SCAN_KEYS}")

        key = scan_handle_keys[0]
        core_options = CoreOptions(options)

        if key == CoreOptions.SCAN_TAG_NAME.key():
            tag_name = core_options.scan_tag_name()
            tag = tag_manager.get(tag_name)
            if tag is None:
                raise ValueError(f"Tag '{tag_name}' doesn't exist.")
            return tag.trim_to_snapshot()
        elif key == CoreOptions.SCAN_SNAPSHOT_ID.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.snapshot-id"
                )
            snapshot_id = int(core_options.scan_snapshot_id())
            snapshot = snapshot_manager.get_snapshot_by_id(snapshot_id)
            if snapshot is None:
                raise ValueError(f"Snapshot id '{snapshot_id}' doesn't exist.")
            return snapshot
        elif key == CoreOptions.SCAN_TIMESTAMP_MILLIS.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.timestamp-millis"
                )
            timestamp_millis = int(core_options.scan_timestamp_millis())
            snapshot = snapshot_manager.earlier_or_equal_time_mills(timestamp_millis)
            if snapshot is None:
                raise ValueError(
                    f"No snapshot found with timestamp earlier than or equal to {timestamp_millis}ms."
                )
            return snapshot
        elif key == CoreOptions.SCAN_TIMESTAMP.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.timestamp"
                )
            timestamp_str = core_options.scan_timestamp()
            timestamp_millis = _parse_timestamp_to_millis(timestamp_str)
            snapshot = snapshot_manager.earlier_or_equal_time_mills(timestamp_millis)
            if snapshot is None:
                raise ValueError(
                    f"No snapshot found with timestamp earlier than or equal to '{timestamp_str}'."
                )
            return snapshot
        elif key == CoreOptions.SCAN_WATERMARK.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.watermark"
                )
            watermark = int(core_options.scan_watermark())
            snapshot = snapshot_manager.later_or_equal_watermark(watermark)
            if snapshot is None:
                raise ValueError(
                    f"No snapshot found with watermark greater than or equal to {watermark}."
                )
            return snapshot
        elif key == CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.file-creation-time-millis"
                )
            # The scanner itself filters manifest entries by file creation time.
            return snapshot_manager.get_latest_snapshot()
        elif key == CoreOptions.SCAN_CREATION_TIME_MILLIS.key():
            if snapshot_manager is None:
                raise ValueError(
                    "snapshot_manager is required to resolve scan.creation-time-millis"
                )
            creation_time_millis = int(core_options.scan_creation_time_millis())
            snapshot = resolve_creation_timestamp_snapshot(
                snapshot_manager, creation_time_millis)
            return snapshot if snapshot is not None \
                else snapshot_manager.get_latest_snapshot()
        else:
            raise ValueError(f"Unsupported time travel mode: {key}")
