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

from pypaimon.api.rest_exception import (AlreadyExistsException, BadRequestException, ForbiddenException,
                                         NoSuchResourceException, NotAuthorizedException)

logger = logging.getLogger(__name__)

# The cleanup release runs on a helper thread. Leave it enough time to be
# scheduled and sent after the acquire deadline has already passed.
_CLEANUP_RELEASE_BUDGET_SECONDS = 0.1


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
        self._commit_deadline = None

    def acquire(self, *, deadline: Optional[float] = None) -> bool:
        started = time.monotonic()
        self._commit_deadline = deadline
        try:
            grant = self.api.acquire_commit_lock(
                self.identifier, self.table_uuid, self.commit_user, deadline=deadline)
            if grant.acquired is False:
                return False
            self._validate(grant)
            self._lease_millis = grant.lease_millis
            self._deadline = started + self._lease_millis / 1000
            self.check_valid()
            worker = threading.Thread(target=self._renew, name="paimon-commit-lease", daemon=True)
            worker.start()
            self._worker = worker
            return True
        except (BadRequestException, NotAuthorizedException, ForbiddenException,
                NoSuchResourceException, AlreadyExistsException):
            # A definitive rejection needs no cleanup, even at the deadline.
            raise
        except BaseException as exc:
            # The server may have granted the lease even if the response was lost.
            expired = deadline is not None and time.monotonic() >= deadline
            self.close()
            if expired and isinstance(exc, Exception):
                raise TimeoutError("Timed out acquiring REST commit lease for {}".format(self.identifier)) from exc
            raise

    def _validate(self, grant):
        if (grant.acquired is not True or grant.commit_user != self.commit_user
                or type(grant.lease_millis) is not int or grant.lease_millis <= 0):
            raise RuntimeError("Invalid REST commit lease grant.")

    def _renew(self):
        try:
            # A slow renewal leaves less than a full lease interval to renew again.
            while not self._stop.wait(max(0, self._deadline - time.monotonic()) / 3):
                self.check_valid()
                started = time.monotonic()
                new_deadline = started + self._lease_millis / 1000
                deadline = new_deadline
                if self._commit_deadline is not None:
                    deadline = min(deadline, self._commit_deadline)
                grant = self.api.acquire_commit_lock(
                    self.identifier, self.table_uuid, self.commit_user, renew=True, deadline=deadline)
                if self._stop.is_set():
                    return
                self._validate(grant)
                if grant.lease_millis != self._lease_millis:
                    raise RuntimeError("REST commit lease duration changed.")
                # A successful renewal may arrive after the previous lease
                # expired locally. Validate against the new request start.
                self._deadline = new_deadline
                self.check_valid()
        except Exception as exc:
            self._failure = exc

    def check_valid(self):
        if self._stop.is_set():
            raise RuntimeError("REST commit lease is closed.")
        if self._failure is not None:
            raise RuntimeError("REST commit lease renewal failed.") from self._failure
        if time.monotonic() >= self._deadline:
            raise RuntimeError("REST commit lease expired.")

    def close(self):
        if self._stop.is_set():
            return
        self._stop.set()
        # Do not join a daemon blocked in a renewal RPC. Release immediately.
        # Renewal only extends an existing lease and cannot acquire a new one.
        try:
            deadline = self._commit_deadline
            if deadline is None:
                self.api.release_commit_lock(self.identifier, self.table_uuid, self.commit_user)
            else:
                # Allow one short best-effort cleanup after a lost acquire response.
                self.api.release_commit_lock(
                    self.identifier, self.table_uuid, self.commit_user,
                    deadline=max(deadline, time.monotonic() + _CLEANUP_RELEASE_BUDGET_SECONDS))
        except Exception:
            # A release failure must not turn a published snapshot into a retry.
            logger.warning("Failed to release REST commit lease for %s", self.identifier, exc_info=True)
