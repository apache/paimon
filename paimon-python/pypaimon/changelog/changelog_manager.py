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
from typing import Iterator, List, Optional

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.changelog.changelog import Changelog
from pypaimon.common.file_io import FileIO


class ChangelogManager(ABC):
    """Access long-lived changelogs through table.changelog_manager()."""

    CHANGELOG_PREFIX = "changelog-"

    def __init__(self, file_io: FileIO, table_path: str, branch: Optional[str] = None):
        self.file_io = file_io
        self.table_path = table_path
        self.branch = BranchManager.normalize_branch(branch)

    def long_lived_changelog_path(self, snapshot_id: int) -> str:
        return f"{self.changelog_directory()}/{self.CHANGELOG_PREFIX}{snapshot_id}"

    def changelog_directory(self) -> str:
        return f"{BranchManager.branch_path(self.table_path, self.branch)}/changelog"

    @abstractmethod
    def list_changelog_ids(self) -> List[int]:
        """List changelog IDs in ascending order."""

    @abstractmethod
    def changelog(self, snapshot_id: int) -> Changelog:
        """Read the changelog for a snapshot."""

    def changelogs(self) -> Iterator[Changelog]:
        for snapshot_id in self.list_changelog_ids():
            yield self.changelog(snapshot_id)
