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

from typing import Iterator, Optional

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.changelog.changelog import Changelog
from pypaimon.common.file_io import FileIO


class ChangelogManager:
    """Branch-relative paths for long-lived changelogs."""

    CHANGELOG_PREFIX = "changelog-"

    def __new__(cls, *args, **kwargs):
        if cls is ChangelogManager:
            from pypaimon.execution.python.changelog_manager import PythonChangelogManager
            cls = PythonChangelogManager
        return super().__new__(cls)

    def __init__(self, file_io: FileIO, table_path: str, branch: Optional[str] = None):
        self.file_io = file_io
        self.table_path = table_path
        self.branch = BranchManager.normalize_branch(branch)

    def long_lived_changelog_path(self, snapshot_id: int) -> str:
        return f"{self.changelog_directory()}/{self.CHANGELOG_PREFIX}{snapshot_id}"

    def changelog_directory(self) -> str:
        return f"{BranchManager.branch_path(self.table_path, self.branch)}/changelog"

    def changelogs(self) -> Iterator[Changelog]:
        """Get an iterator over all changelogs, sorted by ID.

        Yields:
            Changelog instances in ascending order of ID
        """
        for snapshot_id in self.list_changelog_ids():
            yield self.changelog(snapshot_id)
