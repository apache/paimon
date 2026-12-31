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
from typing import List, Optional

from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
from pypaimon.execution.python.write.commit.commit_scanner import merge_entries
from pypaimon.manifest.schema.manifest_entry import ManifestEntry
from pypaimon.execution.python.read.scanner.file_scanner import (FileScanner)
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.table.row.generic_row import GenericRow


@dataclass
class OverwriteChanges:
    table_files: List[ManifestEntry]
    index_adds: List[IndexManifestEntry]
    index_deletes: List[IndexManifestEntry]


class OverwriteChangesProvider:
    """Return file and index changes (DELETE existing + ADD new) for OVERWRITE.

    Existing data files of the target partitions are cached across commit
    retries to avoid repeated full scans. Index entries come from the latest
    snapshot on every attempt, including changes in partitions without data.

    On retry, if the latest snapshot advanced, the cached state is updated by
    applying the target-partition delta manifests. Missing snapshots or
    unreadable deltas fall back to a full scan.
    """

    def __init__(self, table, manifest_list_manager, snapshot_manager,
                 partition_filter, commit_messages):
        self.table = table
        self.manifest_list_manager = manifest_list_manager
        self.snapshot_manager = snapshot_manager
        self.partition_filter = partition_filter
        self.commit_messages = commit_messages

        self._cached_snapshot: Optional[Snapshot] = None
        self._cached_entries: List[ManifestEntry] = []

        # Counters for tests / observability.
        self.full_scan_count = 0
        self.delta_probe_count = 0
        self.delta_apply_count = 0

    def provide(self, latest_snapshot: Optional[Snapshot]) -> OverwriteChanges:
        if latest_snapshot is None:
            # Empty table: nothing existing to delete, just add the new files.
            return self._build_result([], None)

        if self._cached_snapshot is None:
            self._cached_entries = self._full_scan_manifest_entries(latest_snapshot)
            self._cached_snapshot = latest_snapshot
        elif self._cached_snapshot.id > latest_snapshot.id:
            raise RuntimeError(
                f"Cached snapshot id {self._cached_snapshot.id} is greater than "
                f"latest snapshot id {latest_snapshot.id}")
        elif self._cached_snapshot.id < latest_snapshot.id:
            if not self._update_cache(latest_snapshot):
                self._cached_entries = self._full_scan_manifest_entries(latest_snapshot)
            self._cached_snapshot = latest_snapshot
        # cached_snapshot.id == latest_snapshot.id -> reuse cache as-is

        return self._build_result(self._cached_entries, latest_snapshot)

    def _full_scan_manifest_entries(self, latest_snapshot: Snapshot) -> List[ManifestEntry]:
        self.full_scan_count += 1
        return (FileScanner(self.table, lambda: ([], None),
                            partition_predicate=self.partition_filter)
                .with_all_buckets()
                .read_manifest_entries(self.manifest_list_manager.read_all(latest_snapshot)))

    def _update_cache(self, latest_snapshot: Snapshot) -> bool:
        pending_entries = []
        applied_count = 0
        manifest_file_manager = ManifestFileManager(self.table)
        try:
            for snapshot_id in range(self._cached_snapshot.id + 1, latest_snapshot.id + 1):
                self.delta_probe_count += 1
                snapshot = self.snapshot_manager.get_snapshot_by_id(snapshot_id)
                if snapshot is None:
                    return False
                entries = self._read_delta_manifest_entries(snapshot, manifest_file_manager)
                if entries:
                    pending_entries.extend(entries)
                    applied_count += 1
            if pending_entries:
                self._cached_entries = list(
                    merge_entries(self._cached_entries + pending_entries))
            self.delta_apply_count += applied_count
        except Exception:
            # e.g. the snapshot is being expired; a full scan is always safe.
            return False
        return True

    def _read_delta_manifest_entries(
            self, snapshot: Snapshot,
            manifest_file_manager: ManifestFileManager) -> List[ManifestEntry]:
        delta_manifests = self.manifest_list_manager.read_delta(snapshot)
        if not delta_manifests:
            return []
        # Read raw delta entries so DELETE entries from OVERWRITE / COMPACT
        # snapshots are applied instead of being discarded by FileScanner.
        entries = []
        for manifest_file in delta_manifests:
            for entry in manifest_file_manager.read(
                    manifest_file.file_name, file_size=manifest_file.file_size):
                if (self.partition_filter is not None
                        and not evaluate(self.partition_filter, entry.partition)):
                    continue
                entries.append(entry)
        return entries

    def _build_result(self, existing_entries: List[ManifestEntry],
                      latest_snapshot: Optional[Snapshot]) -> OverwriteChanges:
        entries = []
        index_adds = []
        index_deletes = []
        # Existing files of the target partitions become DELETE entries. Build
        # fresh entries so the cached (kind=0) entries are never mutated.
        for entry in existing_entries:
            entries.append(ManifestEntry(
                kind=1,
                partition=entry.partition,
                bucket=entry.bucket,
                total_buckets=entry.total_buckets,
                file=entry.file,
            ))
        # Resolve every index type from this attempt's snapshot. A concurrent
        # writer can replace or add indexes while the data-entry cache remains
        # reusable; deleting only the first attempt's HASH files would miss it.
        if latest_snapshot is not None and latest_snapshot.index_manifest:
            for entry in IndexManifestFile(self.table).read(latest_snapshot.index_manifest):
                if self.partition_filter is None or evaluate(self.partition_filter, entry.partition):
                    index_deletes.append(IndexManifestEntry(
                        kind=1, partition=entry.partition, bucket=entry.bucket,
                        index_file=entry.index_file))
        # New files being written by this overwrite.
        for msg in self.commit_messages:
            index_adds.extend(msg.index_adds)
            index_deletes.extend(msg.index_deletes)
            partition = GenericRow(list(msg.partition), self.table.partition_keys_fields)
            total_buckets = (
                msg.total_buckets
                if msg.total_buckets is not None
                else self.table.total_buckets
            )
            for file in msg.new_files:
                entries.append(ManifestEntry(
                    kind=0,
                    partition=partition,
                    bucket=msg.bucket,
                    total_buckets=total_buckets,
                    file=file,
                ))
        return OverwriteChanges(entries, index_adds, index_deletes)
