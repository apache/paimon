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
import weakref
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress


_MAX_IDLE_STREAMS = 64


def _idle_limit(capacity):
    # Reserve one full batch each for BLOB and concurrent scalar reads.
    requested = int(os.environ.get('PYPAIMON_TORCH_MAX_IDLE_STREAMS', _MAX_IDLE_STREAMS))
    limit = min(_MAX_IDLE_STREAMS, max(0, requested))
    try:
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY:
            return min(limit, max(0, soft - 2 * capacity))
    except (ImportError, AttributeError, OSError):
        pass
    return limit


class _IdleStreams:
    """Coordinate idle stream ownership and fork across datasets in one process."""

    def __init__(self):
        # A dataset finalizer can re-enter close() during allocation.
        self.condition = threading.Condition(threading.RLock())
        self.sessions = weakref.WeakSet()
        self.count = 0
        self.closing = 0
        self.forking = False

    def drain(self):
        streams = []
        for session in list(self.sessions):
            streams.extend(session._idle.values())
            session._idle.clear()
        self.count = 0
        return streams


def _close_streams(streams):
    error = None
    for stream in streams:
        try:
            stream.close()
        except Exception as exc:
            if error is None:
                error = exc
    if error is not None:
        raise error


def _init_process_state():
    global SESSION_INIT_LOCK, _pool
    SESSION_INIT_LOCK = threading.Lock()
    _pool = _IdleStreams()


def _before_fork():
    # Serialize concurrent forks and stop caching returns until the fork
    # finishes. Close native streams outside the cache lock in the parent.
    with _pool.condition:
        # A concurrent close may have detached idle streams but not closed them yet.
        _pool.condition.wait_for(lambda: not _pool.forking and not _pool.closing)
        _pool.forking = True
        streams = _pool.drain()
    with suppress(Exception):
        _close_streams(streams)


def _after_fork_in_parent():
    with _pool.condition:
        _pool.forking = False
        _pool.condition.notify_all()


# Module initialization runs once, even for concurrent first reads. A forked
# worker must not inherit a held lock or idle streams from its parent.
_init_process_state()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(before=_before_fork, after_in_parent=_after_fork_in_parent,
                        after_in_child=_init_process_state)
elif hasattr(os, 'fork'):
    # Python 3.6 multiprocessing only provides a child hook. Never acquire
    # locks inherited from the parent.
    from multiprocessing.util import register_after_fork

    def _after_fork(init):
        streams = _pool.drain()
        init()
        with suppress(Exception):
            _close_streams(streams)

    register_after_fork(_init_process_state, _after_fork)


class RangeReadSession:
    """Own a process-local executor and a bounded collection of idle streams."""

    def __init__(self, capacity, *, auto_oss=False):
        self.pid = os.getpid()
        self._limit = _idle_limit(capacity)
        self.auto_oss = auto_oss
        if auto_oss:
            # Overlap object-store latency without exceeding the reader budget.
            try:
                cpus = len(os.sched_getaffinity(0))
            except (AttributeError, OSError):
                cpus = os.cpu_count() or 1
            capacity = min(capacity, 8 * max(1, cpus))
        self.executor = ThreadPoolExecutor(max_workers=capacity)
        self._idle = OrderedDict()
        self.capacity = capacity
        self._closed = False
        with _pool.condition:
            _pool.sessions.add(self)

    def acquire(self, file_io, path):
        # A checked-out stream belongs to exactly one lane until released.
        with _pool.condition:
            for key in reversed(self._idle):
                if key[0] == path:
                    _pool.count -= 1
                    return self._idle.pop(key)
        return file_io.new_input_stream(path)

    def release(self, path, stream):
        with _pool.condition:
            if not self._closed and not _pool.forking:
                # Never wait for an idle slot. If the shared budget is full,
                # recycle our oldest slot or close the returning stream.
                if len(self._idle) < self.capacity and _pool.count < self._limit:
                    self._idle[(path, id(stream))] = stream
                    _pool.count += 1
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
        with _pool.condition:
            self._closed = True
            if not self._idle:
                return
            idle, self._idle = self._idle, OrderedDict()
            _pool.count -= len(idle)
            _pool.closing += 1
        try:
            _close_streams(idle.values())
        finally:
            with _pool.condition:
                _pool.closing -= 1
                _pool.condition.notify_all()
