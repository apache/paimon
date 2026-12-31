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

"""Lifecycle shared by the Python and native stream cursors."""

import asyncio
from typing import AsyncGenerator, Iterator

from pypaimon.table.source.plan import ScanPlan


class StreamCursor:
    """Own polling, pending acknowledgements and the current planning generation."""

    def __init__(self, poll_interval_ms, scan=None):
        self._scan = scan
        self.poll_interval = poll_interval_ms / 1000.0

    def checkpoint(self):
        """Return the next snapshot to consume, without acknowledging it."""
        return self._scan.checkpoint()

    def watermark(self):
        """Return the watermark of the last successfully planned frame."""
        return self._scan.watermark()

    @property
    def next_snapshot_id(self):
        return self.checkpoint()

    @next_snapshot_id.setter
    def next_snapshot_id(self, next_snapshot_id):
        self.restore(next_snapshot_id)

    # Only the polling iterator owns an unacknowledged frame. A cursor used
    # through plan() alone never creates pending progress.
    _pending = None

    @property
    def _pending_consumer_snapshot(self):
        return self._pending[1] if self._pending is not None else None

    def _flush_pending_consumer(self):
        if self._pending_consumer_snapshot is not None:
            self.notify_checkpoint_complete(self._pending_consumer_snapshot)
            self._pending = None

    async def stream(self) -> AsyncGenerator[ScanPlan, None]:
        """Poll public controls and acknowledge a yielded frame on resume."""
        owner = object()
        try:
            while True:
                self._flush_pending_consumer()
                checkpoint = self.checkpoint()
                plan = self.plan()
                if plan is None:
                    next_snapshot = self.checkpoint()
                    if next_snapshot is not None and next_snapshot != checkpoint:
                        self._pending = (owner, next_snapshot)
                        self._flush_pending_consumer()
                    await asyncio.sleep(self.poll_interval)
                    continue
                self._pending = (owner, self.checkpoint())
                yield plan
        except (GeneratorExit, asyncio.CancelledError):
            if self._pending is not None and self._pending[0] is owner:
                self._pending = None
                self.cancel_prefetch()
            raise

    def stream_sync(self) -> Iterator[ScanPlan]:
        """Synchronously poll this scan and close its asynchronous iterator."""
        loop = asyncio.new_event_loop()
        iterator = self.stream()
        try:
            while True:
                yield loop.run_until_complete(iterator.__anext__())
        finally:
            try:
                loop.run_until_complete(iterator.aclose())
            finally:
                loop.close()

    # A concurrent restore can advance the generation, but must never reopen a closed cursor.
    _closed = False
    _generation = 0

    def _require_open(self):
        if self._closed:
            raise RuntimeError("stream scan is closed")

    def _check_generation(self, generation):
        self._require_open()
        if self._generation != generation:
            raise RuntimeError("stream scan was restored during planning")

    def plan(self):
        self._require_open()
        generation = self._generation
        plan = self._plan(generation)
        self._check_generation(generation)
        return plan

    def restore(self, next_snapshot_id=None):
        self._require_open()
        self._restore(next_snapshot_id)
        self._generation += 1
        self._pending = None

    def notify_checkpoint_complete(self, next_snapshot):
        self._require_open()
        self._notify_checkpoint_complete(next_snapshot)

    def close(self):
        if not self._closed:
            self._closed = True
            self._pending = None
            self._close()

    def _plan(self, generation):
        return self._scan.plan()

    def _restore(self, next_snapshot_id):
        self._scan.restore(next_snapshot_id)

    def _notify_checkpoint_complete(self, next_snapshot):
        self._scan.notify_checkpoint_complete(next_snapshot)

    def cancel_prefetch(self):
        """Only the Python cursor prefetches frames."""

    def _close(self):
        """A synchronous scan has no background resources."""
