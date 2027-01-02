################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Python live-file metadata lookup used by persistent input assignment."""


def resolve_bucket_snapshot(table, base_snapshot_id=None):
    """Capture the same restore point for input assignment and worker writers."""
    if base_snapshot_id == 0:
        return None
    if base_snapshot_id is None:
        return table.latest_snapshot()
    snapshot = table.snapshot_manager().get_snapshot_by_id(base_snapshot_id)
    if snapshot is None:
        raise ValueError("Snapshot id '{}' doesn't exist".format(base_snapshot_id))
    return snapshot


def live_bucket_files(table, partition, keep_stats=False):
    """Restore writer state from all levels of the selected partition, without a SELECT."""
    from pypaimon.execution.python.read.builder import PythonReadBuilder

    # A Python assigner may be restoring metadata from a Native table handle.
    builder = PythonReadBuilder(table)
    if table.partition_keys:
        pb = builder.new_predicate_builder()
        # Equality to NULL cannot locate the files whose sequence we restore.
        builder.with_filter(pb.and_predicates([
            pb.is_null(key) if value is None else pb.equal(key, value)
            for key, value in zip(table.partition_keys, partition)
        ]))
    scanner = builder.new_scan()._file_scanner()
    scanner.skip_level0 = False
    if keep_stats:
        return scanner.plan_files(keep_stats=True)
    return scanner.plan_files()


def dynamic_bucket_data_buckets(table, partition, snapshot):
    from pypaimon.common.options.core_options import CoreOptions

    pinned = table.copy({CoreOptions.SCAN_SNAPSHOT_ID.key(): str(snapshot.id)})
    return {entry.bucket for entry in live_bucket_files(pinned, partition)}
