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

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.tag.tag import Tag

TAG_PREFIX = "tag-"


class TagManager(ABC):
    """Access tags through table.tag_manager()."""

    def __init__(self, table_path: str, branch: Optional[str] = None):
        self.table_path = table_path.rstrip('/')
        self.branch = BranchManager.normalize_branch(branch)

    def tag_directory(self) -> str:
        return f"{BranchManager.branch_path(self.table_path, self.branch)}/tag"

    def tag_path(self, tag_name: str) -> str:
        """Return the path of a tag file."""
        return f"{self.tag_directory()}/{TAG_PREFIX}{tag_name}"

    @abstractmethod
    def get(self, tag_name: str) -> Optional[Tag]:
        """Return the tag, or None if it does not exist."""

    def get_or_throw(self, tag_name: str) -> Tag:
        """Return the tag or raise ValueError if it does not exist."""
        tag = self.get(tag_name)
        if tag is None:
            raise ValueError(f"Tag '{tag_name}' doesn't exist.")
        return tag
