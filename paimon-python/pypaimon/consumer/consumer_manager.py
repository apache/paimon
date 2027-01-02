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

from abc import ABC, abstractmethod
from typing import Optional

from pypaimon.branch.branch_manager import BRANCH_PREFIX, DEFAULT_MAIN_BRANCH, BranchManager
from pypaimon.consumer.consumer import Consumer

__all__ = ['BRANCH_PREFIX', 'DEFAULT_MAIN_BRANCH', 'ConsumerManager']

_branch_path = BranchManager.branch_path
_normalize_branch = BranchManager.normalize_branch
_is_main_branch = BranchManager.is_main_branch


class ConsumerManager(ABC):
    """Access streaming read progress through table.consumer_manager()."""

    @abstractmethod
    def consumer(self, consumer_id: str) -> Optional[Consumer]:
        """Return the saved progress, or None for an unknown consumer."""

    @abstractmethod
    def reset_consumer(self, consumer_id: str, consumer: Consumer) -> None:
        """Save the next snapshot to read for this consumer."""

    @abstractmethod
    def with_branch(self, branch: Optional[str]) -> 'ConsumerManager':
        """Access consumers on another branch, or on main when branch is None."""
