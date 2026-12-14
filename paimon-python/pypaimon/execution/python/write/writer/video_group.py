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

class VideoGroupRollingPolicy:
    """Tracks deferred rolling at physical-video group boundaries."""

    def __init__(self, mixed_media=False):
        self.mixed_media = mixed_media
        self.current_group = None
        self.pending_roll = False

    def should_roll_before(self, next_group) -> bool:
        if not self.pending_roll or self.current_group == next_group:
            return False
        if not self.mixed_media or next_group is None:
            return True
        # Only retain uninterrupted payloads present when the roll was requested.
        self.current_group = tuple(old if old == new else None
                                   for old, new in zip(self.current_group, next_group))
        return not any(payload is not None for payload in self.current_group)

    def record(self, group) -> None:
        if not self.pending_roll:
            self.current_group = group

    def defer_roll(self) -> bool:
        if self.current_group is None:
            return False
        self.pending_roll = True
        return True

    def reset(self) -> None:
        self.current_group = None
        self.pending_roll = False
