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

"""Backend independent validation for scan options."""

import re

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common.table_options import IncrementalBetweenScanMode


def _validate_scan_mode(table):
    """Validate scan.mode against companion options using a whitelist approach.

    Each StartupMode declares exactly which scan keys are allowed. Any
    scan key present but not in the whitelist for the resolved mode is
    rejected. This matches Java's SchemaValidation mutual-exclusion matrix.
    """
    from pypaimon.common.options.core_options import StartupMode

    core_options = table.options
    mode = py_options.startup_mode(core_options)
    options = core_options.options

    has_timestamp_millis = options.contains(CoreOptions.SCAN_TIMESTAMP_MILLIS)
    has_timestamp = options.contains(CoreOptions.SCAN_TIMESTAMP)
    incremental_keys = [key for key in CoreOptions.INCREMENTAL_SCAN_KEYS if options.contains_key(key)]
    has_file_creation_time = options.contains(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS)
    has_creation_time = options.contains(CoreOptions.SCAN_CREATION_TIME_MILLIS)

    present_keys = []
    if mode == StartupMode.LATEST_DELTA:
        for key in (py_options.INCREMENTAL_BETWEEN_SCAN_MODE, py_options.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT):
            if options.contains(key):
                present_keys.append(key.key())
    present_keys.extend(key for key in CoreOptions.TIME_TRAVEL_KEYS if options.contains_key(key))
    present_keys.extend(incremental_keys)
    if has_file_creation_time:
        present_keys.append(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key())
    if has_creation_time:
        present_keys.append(CoreOptions.SCAN_CREATION_TIME_MILLIS.key())

    # scan.timestamp-millis and scan.timestamp are mutually exclusive
    if has_timestamp_millis and has_timestamp:
        raise ValueError(
            "scan.timestamp-millis and scan.timestamp cannot both be set."
        )

    # Define allowed companion keys per mode
    if mode == StartupMode.FROM_TIMESTAMP:
        allowed = {
            CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
            CoreOptions.SCAN_TIMESTAMP.key(),
        }
        if not (has_timestamp_millis or has_timestamp):
            raise ValueError(
                "scan.mode is 'from-timestamp' but neither "
                "scan.timestamp-millis nor scan.timestamp is set."
            )
    elif mode == StartupMode.FROM_SNAPSHOT_FULL:
        allowed = {CoreOptions.SCAN_SNAPSHOT_ID.key()}
        if allowed.isdisjoint(present_keys):
            raise ValueError(
                "scan.mode is 'from-snapshot-full' but scan.snapshot-id is not set."
            )
    elif mode == StartupMode.FROM_SNAPSHOT:
        allowed = {
            CoreOptions.SCAN_SNAPSHOT_ID.key(),
            CoreOptions.SCAN_TAG_NAME.key(),
            CoreOptions.SCAN_WATERMARK.key(),
            CoreOptions.SCAN_VERSION.key(),
        }
        if allowed.isdisjoint(present_keys):
            raise ValueError(
                "scan.mode is 'from-snapshot' but none of "
                "scan.version, scan.snapshot-id, scan.tag-name, or scan.watermark is set."
            )
    elif mode == StartupMode.INCREMENTAL:
        allowed = set(CoreOptions.INCREMENTAL_SCAN_KEYS)
        if len(incremental_keys) != 1:
            raise ValueError(
                "must set only one key in [incremental-between,incremental-between-timestamp,incremental-to-auto-tag] "
                "when you use incremental for scan.mode"
            )
    elif mode == StartupMode.FROM_FILE_CREATION_TIME:
        allowed = {CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key()}
        if not has_file_creation_time:
            raise ValueError(
                "scan.mode is 'from-file-creation-time' but "
                "scan.file-creation-time-millis is not set."
            )
    elif mode == StartupMode.FROM_CREATION_TIMESTAMP:
        allowed = {CoreOptions.SCAN_CREATION_TIME_MILLIS.key()}
        if not has_creation_time:
            raise ValueError(
                "scan.mode is 'from-creation-timestamp' but "
                "scan.creation-time-millis is not set."
            )
    elif mode == StartupMode.COMPACTED_FULL:
        raise ValueError(
            f"scan.mode '{mode.value}' is not yet supported in pypaimon."
        )
    elif mode in (StartupMode.LATEST_FULL, StartupMode.LATEST, StartupMode.LATEST_DELTA):
        allowed = set()
    else:
        allowed = set()

    # Reject any scan key that's not in the whitelist for this mode
    disallowed = [k for k in present_keys if k not in allowed]
    if disallowed:
        raise ValueError(
            f"scan.mode '{mode.value}' conflicts with: {disallowed}. "
            f"Only {sorted(allowed) if allowed else 'no scan keys'} "
            f"are allowed for this mode."
        )


def _parse_incremental_timestamp_window(value):
    """Numeric milliseconds use Java Long parsing, including its range."""
    parts = value.split(',')
    if len(parts) != 2 or any(re.fullmatch(r'[+-]?[0-9]+', part) is None for part in parts):
        raise ValueError('incremental-between-timestamp requires start(exclusive),end(inclusive) '
                         'in milliseconds, got: ' + value)
    start, end = map(int, parts)
    if not all(-(1 << 63) <= timestamp < (1 << 63) for timestamp in (start, end)):
        raise ValueError('incremental-between-timestamp milliseconds must be signed 64-bit integers')
    return start, end


def validate_scan_options(table):
    """Validate public scan inputs without opening snapshot metadata."""
    from pypaimon.execution.python.snapshot.time_travel_util import SCAN_KEYS, resolve_time_travel_options

    _validate_scan_mode(table)
    options = table.options.options
    if options.contains(CoreOptions.INCREMENTAL_TO_AUTO_TAG):
        raise NotImplementedError("incremental-to-auto-tag is not supported in pypaimon.")
    if options.contains(CoreOptions.INCREMENTAL_BETWEEN):
        start, end = py_options.incremental_between(table.options)
        if not start.strip() or not end.strip():
            raise ValueError("Tag name shouldn't be blank.")
    if options.contains(py_options.INCREMENTAL_BETWEEN_SCAN_MODE):
        options.get(py_options.INCREMENTAL_BETWEEN_SCAN_MODE)
    time_travel_keys = [key for key in SCAN_KEYS if options.contains_key(key)]
    if len(time_travel_keys) > 1:
        resolve_time_travel_options(options, table.tag_manager())
    if not options.contains(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP):
        return None
    if time_travel_keys:
        raise ValueError(
            "incremental-between-timestamp cannot be used together with "
            "point-in-time scan options: %s" % SCAN_KEYS)
    return _parse_incremental_timestamp_window(
        options.get(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP))


def resolve_incremental_snapshot_range(table):
    """Resolve inclusive end and exclusive start IDs for a scan or a pinned read view."""
    window = validate_scan_options(table)
    if table.options.options.contains(CoreOptions.INCREMENTAL_BETWEEN):
        bounds = _resolve_incremental_ids(table)
    elif window is not None:
        bounds = _resolve_incremental_timestamps(table, window)
    else:
        return None
    if bounds is None or not table.is_snapshot_pinned():
        return bounds
    head = table.resolve_snapshot()
    if head is None or bounds[0] >= head.id:
        return None
    return bounds[0], min(bounds[1], head.id)


def _resolve_incremental_timestamps(table, window):
    start_timestamp, end_timestamp = window
    snapshot_manager = table.snapshot_manager()
    latest_snapshot = snapshot_manager.get_latest_snapshot()
    earliest_snapshot = snapshot_manager.try_get_earliest_snapshot() if latest_snapshot is not None else None
    if earliest_snapshot is None or latest_snapshot is None:
        return None
    if start_timestamp > end_timestamp:
        raise ValueError(
            "Ending timestamp %s should be >= starting timestamp %s."
            % (end_timestamp, start_timestamp))
    if (start_timestamp == end_timestamp or start_timestamp > latest_snapshot.time_millis
            or end_timestamp < earliest_snapshot.time_millis):
        return None

    starting_snapshot = snapshot_manager.earlier_or_equal_time_mills(start_timestamp)
    earliest_snapshot = snapshot_manager.try_get_earliest_snapshot()
    if starting_snapshot is None or (earliest_snapshot and earliest_snapshot.time_millis > start_timestamp):
        start_id = earliest_snapshot.id - 1 if earliest_snapshot else -1
    else:
        start_id = starting_snapshot.id
    end_snapshot = snapshot_manager.earlier_or_equal_time_mills(end_timestamp)
    latest_snapshot = snapshot_manager.get_latest_snapshot()
    end_id = end_snapshot.id if end_snapshot else (latest_snapshot.id if latest_snapshot else -1)
    return start_id, end_id


def _resolve_incremental_ids(table):
    start, end = py_options.incremental_between(table.options)
    tag_manager = table.tag_manager()
    start_tag, end_tag = tag_manager.get(start), tag_manager.get(end)
    if start_tag is not None and end_tag is not None:
        start_id, end_id = start_tag.id, end_tag.id
        if not table.options.get(py_options.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT):
            if end_id < start_id:
                raise ValueError(
                    "Tag end %s with snapshot id %s should be >= tag start %s with snapshot id %s"
                    % (end, end_id, start, start_id))
            if start_id == end_id:
                return None
            raise NotImplementedError(
                "Incremental diff between tags is not supported in pypaimon. "
                "Set incremental-between-tag-to-snapshot=true to scan snapshot deltas or changelogs.")
        if table.options.get(py_options.INCREMENTAL_BETWEEN_SCAN_MODE) == IncrementalBetweenScanMode.DIFF:
            raise NotImplementedError("Unsupported incremental scan mode DIFF")
    else:
        try:
            if any(re.fullmatch(r'[+-]?[0-9]+', value) is None for value in (start, end)):
                raise ValueError()
            start_id, end_id = int(start), int(end)
            if not all(-(1 << 63) <= value < (1 << 63) for value in (start_id, end_id)):
                raise ValueError()
        except ValueError:
            raise ValueError(
                "Didn't find two tags for start '%s' and end '%s', and they are not two snapshot Ids. "
                "Please set two tags or two snapshot Ids." % (start, end))
        if end_id < start_id:
            raise ValueError("Ending snapshotId should >= starting snapshotId %s. [%s]" % (end_id, start_id))
        if table.snapshot_manager().get_latest_snapshot() is None or start_id == end_id:
            return None

    snapshot_manager = table.snapshot_manager()
    latest_id = snapshot_manager.get_latest_snapshot().id
    earliest_id = snapshot_manager.try_get_earliest_snapshot(latest_id).id
    if start_id < earliest_id - 1 or end_id > latest_id:
        raise ValueError(
            "The specified scan snapshotId range [%s, %s] is out of available snapshotId range [%s, %s]."
            % (start_id, end_id, earliest_id, latest_id))
    return start_id, end_id
