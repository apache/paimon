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

"""Polling adapters for Native stateful streaming scans."""

from pypaimon.execution.common.stream_cursor import StreamCursor
from pypaimon.execution.native.read.plan import native_stream_scan


class StreamTableScan(StreamCursor):
    """Poll a single Rust plan and guard concurrent close or restore."""

    def __init__(self, table, predicate=None, read_type=None, poll_interval_ms=1000,
                 bucket_filter=None, consumer_id=None):
        super().__init__(poll_interval_ms)
        self._scan = native_stream_scan(
            table, predicate=predicate, read_type=read_type,
            bucket_filter=bucket_filter, consumer_id=consumer_id)

    def checkpoint(self):
        return self._scan.checkpoint()

    def watermark(self):
        return self._scan.watermark()

    def _restore(self, next_snapshot_id):
        self._scan.restore(next_snapshot_id)

    def _notify_checkpoint_complete(self, next_snapshot):
        self._scan.notify_checkpoint_complete(next_snapshot)

    def _plan(self, generation):
        return self._scan.plan()

    def cancel_prefetch(self):
        """Native plans frames on demand, with no speculative frame to cancel."""

    def _close(self):
        """The SDK cursor holds no background resources."""
