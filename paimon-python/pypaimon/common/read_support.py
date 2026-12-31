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

"""Shared reader ownership, row selection and read options."""

import os
from typing import Optional


MAX_TOTAL_BLOB_WORKERS = 64


def auto_oss_blob_parallelism(capacity: int) -> int:
    """Overlap OSS latency within the reader budget and this worker's CPU affinity."""
    try:
        cpus = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        cpus = os.cpu_count() or 1
    return min(capacity, 8 * max(1, cpus))


def restore_state(obj, state):
    """Restore both normal attributes and slots declared by reader subclasses."""
    attributes, slots = state if isinstance(state, tuple) else (state, {})
    vars(obj).update(attributes)
    for name, value in slots.items():
        setattr(obj, name, value)


def close_read_source(source, primary_error=None):
    """Close a stream without replacing a failure from reading or adapting it."""
    try:
        close = getattr(source, 'close', None)
        if close is not None:
            close()
    except BaseException:
        # GeneratorExit is ordinary early cancellation, rather than a read
        # failure: an explicit close must still surface its own cleanup error.
        if primary_error is None or isinstance(primary_error, GeneratorExit):
            raise


def close_read_sources(*sources, primary_error=None):
    """Release all resources in order, keeping the first reportable failure."""
    failure = None
    for source in sources:
        try:
            close_read_source(source, primary_error)
        except BaseException as error:
            if failure is None:
                failure = error
    if failure is not None:
        raise failure


def _resolve_blob_parallelism(runtime: Optional[int]) -> int:
    if runtime is None:
        return 1
    if runtime < 1:
        raise ValueError(f"blob_parallelism must be >= 1, got {runtime}")
    return runtime
