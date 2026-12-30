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

from pypaimon.read.streaming_table_scan import _StreamPolling


class StreamCursor(_StreamPolling):
    """Keep a single generation for direct and public planning calls."""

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
