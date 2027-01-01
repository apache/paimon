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


def bucket_read_builder(table, partition, snapshot):
    """Pin metadata lookup and partition selection without creating a scanner."""
    from pypaimon.common.options.core_options import CoreOptions

    scan_table = table.copy({CoreOptions.SCAN_SNAPSHOT_ID.key(): str(snapshot.id)})
    read_builder = scan_table.new_read_builder()
    if scan_table.partition_keys:
        predicate_builder = read_builder.new_predicate_builder()
        predicates = [
            predicate_builder.is_null(key) if value is None
            else predicate_builder.equal(key, value)
            for key, value in zip(scan_table.partition_keys, partition)
        ]
        read_builder.with_filter(predicate_builder.and_predicates(predicates))
    return read_builder


def dynamic_bucket_data_buckets(table, partition, snapshot):
    from pypaimon.execution.python.read.table_scan import PythonTableScan

    read_builder = bucket_read_builder(table, partition, snapshot)
    # This internal manifest lookup returns no rows and must include every
    # live bucket, independently of a SELECT policy or level-zero read option.
    scanner = PythonTableScan(read_builder.new_scan())._file_scanner()
    scanner.skip_level0 = False
    return {entry.bucket for entry in scanner.plan_files()}
