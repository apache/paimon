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

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.common.file_io import FileIO
from pypaimon.tag.tag import Tag

TAG_PREFIX = "tag-"


class TagManager:
    """Branch-relative tag paths shared by both backends."""

    def __new__(cls, *args, **kwargs):
        if cls is TagManager:
            from pypaimon.execution.python.tag_manager import PythonTagManager
            cls = PythonTagManager
        return super().__new__(cls)

    def __init__(self, file_io: FileIO, table_path: str, branch: str = "main"):
        self.file_io = file_io
        self.table_path = table_path.rstrip('/')
        self.branch = BranchManager.normalize_branch(branch)

    def tag_directory(self) -> str:
        return f"{BranchManager.branch_path(self.table_path, self.branch)}/tag"

    def tag_path(self, tag_name: str) -> str:
        """Return the path of a tag file."""
        return f"{self.tag_directory()}/{TAG_PREFIX}{tag_name}"

    def get_or_throw(self, tag_name: str) -> Tag:
        """
        Return the tag or throw exception indicating the tag not found.

        Args:
            tag_name: Name of the tag

        Returns:
            Tag instance

        Raises:
            ValueError: If tag doesn't exist
        """
        tag = self.get(tag_name)
        if tag is None:
            raise ValueError(f"Tag '{tag_name}' doesn't exist.")
        return tag
