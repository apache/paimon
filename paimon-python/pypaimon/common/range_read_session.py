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

"""Bounded I/O resources for repeated reads of immutable snapshot files."""
import os
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor


def _init_process_state():
    global SESSION_INIT_LOCK, _idle_budget
    SESSION_INIT_LOCK = threading.Lock()
    _idle_budget = threading.BoundedSemaphore(64)


# Module initialization runs once, even for concurrent first reads. A forked
# worker must not inherit a held lock or permits consumed by its parent.
_init_process_state()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_init_process_state)
elif hasattr(os, 'fork'):
    # Python 3.6 DataLoader workers use multiprocessing's fork hooks.
    from multiprocessing.util import register_after_fork
    register_after_fork(_init_process_state, lambda init: init())


class RangeReadSession:
    """Own a process-local executor and a bounded collection of idle streams."""

    def __init__(self, capacity):
        self.pid = os.getpid()
        self.executor = ThreadPoolExecutor(max_workers=capacity)
        self._lock = threading.Lock()
        self._budget = _idle_budget
        self._idle = OrderedDict()
        self._capacity = capacity
        self._closed = False

    def acquire(self, file_io, path):
        # A checked-out stream belongs to exactly one lane until released.
        with self._lock:
            for key in reversed(self._idle):
                if key[0] == path:
                    self._budget.release()
                    return self._idle.pop(key)
        return file_io.new_input_stream(path)

    def release(self, path, stream):
        with self._lock:
            if not self._closed:
                # Never wait for an idle slot. If the shared budget is full,
                # recycle our oldest slot or close the returning stream.
                if len(self._idle) < self._capacity and self._budget.acquire(blocking=False):
                    self._idle[(path, id(stream))] = stream
                    return
                if self._idle:
                    _, old = self._idle.popitem(last=False)
                    self._idle[(path, id(stream))] = stream
                    stream = old
        stream.close()

    def close(self):
        if self.pid != os.getpid():
            return
        self.executor.shutdown()
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, OrderedDict()
        error = None
        for stream in idle.values():
            self._budget.release()
            try:
                stream.close()
            except Exception as exc:
                if error is None:
                    error = exc
        if error is not None:
            raise error
