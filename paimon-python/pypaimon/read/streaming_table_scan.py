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

"""Public streaming scans selecting Python or Native execution."""

from typing import Callable, Optional

from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.predicate import Predicate
from pypaimon.execution.common.stream_cursor import StreamPolling


class _StreamingScan(StreamPolling):
    """Public lifecycle and polling over one prepared streaming executor."""

    def __init__(self, table, predicate, read_type, poll_interval_ms,
                 bucket_filter, consumer_id, prefetch_enabled=True, diff_threshold=10):
        super().__init__(poll_interval_ms)
        options = getattr(table, 'options', None)
        if (options is not None
                and options.get(CoreOptions.SCAN_MODE) == StartupMode.LATEST_DELTA):
            raise ValueError(
                "scan.mode 'latest-delta' is only supported for batch reads.")
        self.table = table
        self.predicate = predicate
        self._read_type = read_type
        self._bucket_filter = bucket_filter
        self._consumer_id = consumer_id
        self._execution = table._read_builder_type.stream_scan(
            self, poll_interval_ms, prefetch_enabled, diff_threshold)

    def checkpoint(self):
        """Return the next snapshot to consume, without acknowledging it."""
        return self._execution.checkpoint()

    def watermark(self):
        """Return the watermark of the last successfully planned frame."""
        return self._execution.watermark()

    def restore(self, next_snapshot_id=None):
        """Restore a checkpoint, or reset to the configured starting position."""
        self._execution.restore(next_snapshot_id)
        self._pending = None

    def notify_checkpoint_complete(self, next_snapshot):
        """Persist progress only after the caller has processed its plan."""
        self._execution.notify_checkpoint_complete(next_snapshot)

    def plan(self):
        """Plan one available frame without changing execution backends."""
        return self._execution.plan()

    def cancel_prefetch(self):
        self._execution.cancel_prefetch()

    def close(self):
        """Stop polling without acknowledging a frame still owned by the caller."""
        self._pending = None
        self._execution.close()


class AsyncStreamingTableScan(_StreamingScan):
    """Continuous async or synchronous polling with the configured backend.

    ``prefetch_enabled`` controls Python's speculative planning;
    Native plans frames on demand.
    ``diff_threshold`` is retained without replacing physical change events
    with a net snapshot diff.
    """

    def __init__(
        self,
        table,
        predicate: Optional[Predicate] = None,
        poll_interval_ms: int = 1000,
        bucket_filter: Optional[Callable[[int], bool]] = None,
        prefetch_enabled: bool = True,
        diff_threshold: int = 10,
        consumer_id: Optional[str] = None
    ):
        super().__init__(
            table, predicate, None, poll_interval_ms, bucket_filter, consumer_id,
            prefetch_enabled, diff_threshold)


class StreamTableScan(_StreamingScan):
    """Continuous scan with a canonical reader type and configured backend."""

    def __init__(self, table, predicate=None, read_type=None, poll_interval_ms=1000,
                 bucket_filter=None, consumer_id=None):
        super().__init__(table, predicate, read_type, poll_interval_ms, bucket_filter, consumer_id)


__all__ = ['AsyncStreamingTableScan', 'StreamTableScan']
