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

import logging
import threading
import time
from typing import Optional

logger = logging.getLogger(__name__)


class RESTCommitLease:
    """One publication attempt. Measure validity from request start, including network time."""

    def __init__(self, api, identifier, table_uuid, commit_user):
        if not table_uuid or not commit_user:
            raise ValueError("A commit lease requires a table UUID and commit user.")
        self.api = api
        self.identifier = identifier
        self.table_uuid = table_uuid
        self.commit_user = commit_user
        self._stop = threading.Event()
        self._worker = None
        self._failure = None

    def acquire(self, timeout_seconds: Optional[float] = None) -> bool:
        started = time.monotonic()
        deadline = None if timeout_seconds is None else started + timeout_seconds
        try:
            grant = self.api.acquire_commit_lock(
                self.identifier, self.table_uuid, self.commit_user, deadline=deadline)
            if grant.acquired is False:
                return False
            self._validate(grant)
            self._duration = grant.lease_millis / 1000
            self._deadline = started + self._duration
            self.check_valid()
            worker = threading.Thread(target=self._renew, name="paimon-commit-lease", daemon=True)
            worker.start()
            self._worker = worker
            return True
        except BaseException as exc:
            # The server may have granted the lease even if the response was lost.
            expired = deadline is not None and time.monotonic() >= deadline
            self.close(deadline)
            if expired and isinstance(exc, Exception):
                raise TimeoutError("Timed out acquiring REST commit lease for {}".format(self.identifier)) from exc
            raise

    def _validate(self, grant):
        if (grant.acquired is not True or grant.commit_user != self.commit_user
                or type(grant.lease_millis) is not int or grant.lease_millis <= 0):
            raise RuntimeError("Invalid REST commit lease grant.")

    def _renew(self):
        try:
            while not self._stop.wait(self._duration / 3):
                self.check_valid()
                started = time.monotonic()
                grant = self.api.acquire_commit_lock(self.identifier, self.table_uuid, self.commit_user, renew=True)
                if self._stop.is_set():
                    return
                self.check_valid()
                self._validate(grant)
                if grant.lease_millis / 1000 != self._duration:
                    raise RuntimeError("REST commit lease duration changed.")
                self._deadline = started + self._duration
        except Exception as exc:
            self._failure = exc

    def check_valid(self):
        if self._failure is not None:
            raise RuntimeError("REST commit lease renewal failed.") from self._failure
        if time.monotonic() >= self._deadline:
            raise RuntimeError("REST commit lease expired.")

    def close(self, deadline: Optional[float] = None):
        if self._stop.is_set():
            return
        self._stop.set()
        # Do not join a daemon blocked in a renewal RPC. Release immediately.
        # Renewal only extends an existing lease and cannot acquire a new one.
        try:
            if deadline is None:
                self.api.release_commit_lock(self.identifier, self.table_uuid, self.commit_user)
            else:
                # Allow one short best-effort cleanup after a lost acquire response.
                self.api.release_commit_lock(self.identifier, self.table_uuid, self.commit_user,
                                             deadline=max(deadline, time.monotonic() + 0.01))
        except Exception:
            # A release failure must not turn a published snapshot into a retry.
            logger.warning("Failed to release REST commit lease for %s", self.identifier, exc_info=True)
