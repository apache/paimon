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
import os
from datetime import datetime, timedelta
from typing import Optional

from pypaimon.common.file_io import FileIO
from pypaimon.common.json_util import JSON
from pypaimon.common.time_utils import parse_duration_nanos
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.tag.tag import Tag

logger = logging.getLogger(__name__)

TAG_PREFIX = "tag-"


class TagManager:
    """
    Manager for Tag files.
    
    This class manages tag files stored in the table's tag directory.
    Tags are essentially named snapshots that can be used for time travel queries.
    """

    def __init__(self, file_io: FileIO, table_path: str, branch: str = "main", *, table=None):
        """
        Initialize TagManager.
        
        Args:
            file_io: FileIO instance for file operations
            table_path: Path to the table root directory
            branch: Branch name, defaults to "main"
        """
        self.file_io = file_io
        self.table_path = table_path.rstrip('/')
        self.branch = self._normalize_branch(branch)
        self._table = table

    def _native_table(self):
        if (self._table is None or self._table.file_io is not self.file_io
                or self.branch != self._table.current_branch()):
            return None
        return self._table._native_metadata_table()

    @staticmethod
    def _native_snapshot(snapshot, time_retained):
        from pypaimon.catalog.native_catalog import validate_tag_retention
        from pypaimon_rust.datafusion import Snapshot as NativeSnapshot
        validate_tag_retention(time_retained)
        return NativeSnapshot._from_json(JSON.to_json(snapshot))

    @staticmethod
    def _normalize_branch(branch: str) -> str:
        """Normalize branch name."""
        if not branch or branch == "main":
            return "main"
        return branch

    def _branch_path(self) -> str:
        """Get the branch path."""
        if self.branch == "main":
            return self.table_path
        return f"{self.table_path}/branch/branch-{self.branch}"

    def tag_directory(self) -> str:
        """Return the root directory of tags."""
        return f"{self._branch_path()}/tag"

    def tag_path(self, tag_name: str) -> str:
        """Return the path of a tag file."""
        return f"{self.tag_directory()}/{TAG_PREFIX}{tag_name}"

    def tag_exists(self, tag_name: str) -> bool:
        """Check if a tag exists."""
        native = self._native_table()
        if native is not None:
            return native.tag_exists(tag_name)

        path = self.tag_path(tag_name)
        return self.file_io.exists(path)

    def get(self, tag_name: str) -> Optional[Tag]:
        """
        Return the tag or None if the tag file not found.
        
        Args:
            tag_name: Name of the tag
            
        Returns:
            Tag instance or None if not found
        """
        if not tag_name or tag_name.isspace():
            raise ValueError("Tag name shouldn't be blank.")

        native = self._native_table()
        if native is not None:
            content = native.get_tag_json(tag_name)
            return None if content is None else JSON.from_json(content, Tag)

        path = self.tag_path(tag_name)
        if not self.file_io.exists(path):
            return None

        content = self.file_io.read_file_utf8(path)
        return JSON.from_json(content, Tag)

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

    def create_tag(
            self,
            snapshot: Snapshot,
            tag_name: str,
            ignore_if_exists: bool = False,
            time_retained: Optional[str] = None
    ) -> None:
        """
        Create a tag from given snapshot and save it in the storage.

        Args:
            snapshot: The snapshot to tag
            tag_name: Name for the tag
            ignore_if_exists: If True, don't raise error if tag already exists
            time_retained: Optional retention (e.g. ``"1d"``, ``"12h"``); when
                set, the tag carries a create-time and TTL.

        Raises:
            ValueError: If tag_name is blank or tag already exists (when ignore_if_exists=False)
        """
        if not tag_name or tag_name.isspace():
            raise ValueError("Tag name shouldn't be blank.")

        native = self._native_table()
        if native is not None:
            from pypaimon.catalog.native_catalog import table_call
            return table_call(native.create_tag, tag_name, ignore_if_exists=ignore_if_exists,
                              time_retained=time_retained, snapshot=self._native_snapshot(snapshot, time_retained))

        if self.tag_exists(tag_name):
            if ignore_if_exists:
                return
            raise ValueError(f"Tag '{tag_name}' already exists.")

        self._create_or_replace_tag(snapshot, tag_name, time_retained)

    def list_tags(self):
        """List all tags."""
        native = self._native_table()
        if native is not None:
            return native.list_tag_names()

        result = []
        for tag_file in self.file_io.list_status(self.tag_directory()):
            tag_file_name = None
            if hasattr(tag_file, 'base_name'):
                tag_file_name = tag_file.base_name
            else:
                try:
                    tag_file_name = os.path.basename(tag_file)
                except TypeError:
                    tag_file_name = None
            # Like the Java TagManager, skip files without the tag prefix,
            # such as .DS_Store.
            if not (tag_file_name or '').startswith(TAG_PREFIX):
                continue
            _, tag = tag_file_name.split("-", 1)
            result.append(tag)
        return result

    def _create_or_replace_tag(
            self,
            snapshot: Snapshot,
            tag_name: str,
            time_retained: Optional[str] = None
    ) -> None:
        """
        Internal method to create or replace a tag.
        """
        tag_path = self.tag_path(tag_name)

        # Ensure tag directory exists
        tag_dir = self.tag_directory()
        if not self.file_io.exists(tag_dir):
            self.file_io.mkdirs(tag_dir)

        # Mirror Java TagManager.createOrReplaceTag: when no retention is set,
        # write the plain Snapshot JSON (no tag-specific fields) so the file
        # stays readable by older readers. Only write the richer Tag JSON when a
        # retention (and thus a create-time) is present.
        if time_retained is not None:
            # parse_duration_nanos keeps sub-millisecond units exactly. Python's
            # timedelta is microsecond-resolution, so reject sub-microsecond
            # retentions (e.g. "1ns") instead of silently writing a zero-TTL tag.
            nanos = parse_duration_nanos(time_retained)
            micros, sub_micro = divmod(nanos, 1000)
            if sub_micro:
                raise ValueError(
                    f"time_retained '{time_retained}' specifies sub-microsecond "
                    f"precision, which pypaimon cannot represent (Python timedelta "
                    f"resolution is microseconds). Use a value of at least 1 microsecond."
                )
            retained = timedelta(microseconds=micros)
            tag = Tag.from_snapshot_and_tag_ttl(snapshot, retained, datetime.now())
            content = JSON.to_json(tag)
        else:
            content = JSON.to_json(snapshot)

        self.file_io.overwrite_file_utf8(tag_path, content)

    def delete_tag(self, tag_name: str) -> bool:
        """
        Delete a tag.

        Args:
            tag_name: Name of the tag to delete

        Returns:
            True if tag was deleted, False if tag didn't exist
        """
        if not tag_name or tag_name.isspace():
            raise ValueError("Tag name shouldn't be blank.")

        native = self._native_table()
        if native is not None:
            return native.delete_tag(tag_name)

        tag = self.get(tag_name)
        if tag is None:
            logger.warning(f"Tag '{tag_name}' doesn't exist.")
            return False

        path = self.tag_path(tag_name)
        self.file_io.delete_quietly(path)
        return True

    def replace_tag(
            self,
            snapshot: Snapshot,
            tag_name: str,
            time_retained: Optional[str] = None
    ) -> None:
        """
        Replace an existing tag with a new snapshot.

        Args:
            snapshot: The new snapshot to associate with the tag
            tag_name: Name of the tag to replace
            time_retained: Optional retention (e.g. ``"1d"``); when set, the
                replaced tag carries a create-time and TTL.

        Raises:
            ValueError: If tag_name is blank or tag doesn't exist
        """
        if not tag_name or tag_name.isspace():
            raise ValueError("Tag name shouldn't be blank.")

        native = self._native_table()
        if native is not None:
            from pypaimon.catalog.native_catalog import table_call
            return table_call(native.replace_tag, tag_name, time_retained=time_retained,
                              snapshot=self._native_snapshot(snapshot, time_retained))

        if not self.tag_exists(tag_name):
            raise ValueError(f"Tag '{tag_name}' doesn't exist.")

        self._create_or_replace_tag(snapshot, tag_name, time_retained)

    def rename_tag(self, old_name: str, new_name: str) -> None:
        """
        Rename a tag.

        Args:
            old_name: Current name of the tag
            new_name: New name for the tag

        Raises:
            ValueError: If old_name or new_name is blank, old_name doesn't exist,
                       or new_name already exists
            RuntimeError: If the rename operation fails
        """
        if not old_name or old_name.isspace():
            raise ValueError("Old tag name shouldn't be blank.")

        if not new_name or new_name.isspace():
            raise ValueError("New tag name shouldn't be blank.")

        native = self._native_table()
        if native is not None:
            from pypaimon.catalog.native_catalog import table_call
            return table_call(native.rename_tag, old_name, new_name)

        # Check if old tag exists
        if not self.tag_exists(old_name):
            raise ValueError(f"Tag '{old_name}' doesn't exist.")

        # Check if new tag already exists
        if self.tag_exists(new_name):
            raise ValueError(f"Tag '{new_name}' already exists.")

        # Rename the tag file from old name to new name
        old_path = self.tag_path(old_name)
        new_path = self.tag_path(new_name)
        if not self.file_io.rename(old_path, new_path):
            raise RuntimeError(f"Failed to rename tag from '{old_name}' to '{new_name}'")

        logger.info(f"Tag renamed from '{old_name}' to '{new_name}'.")
