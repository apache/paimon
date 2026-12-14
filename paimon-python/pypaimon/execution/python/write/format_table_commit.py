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

from typing import List

from pypaimon.table.format.format_table import FormatTable
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage


def _replaced_paths(commit_messages: List[FormatTableCommitMessage]) -> List[str]:
    """The files that an overwrite replaces. A directory listed by one writer can hold the new files of another, or
    of a partition below it, which are kept."""
    written = {path for msg in commit_messages for path in msg.written_paths}
    return list(dict.fromkeys(
        path for msg in commit_messages for path in msg.replaced_paths if path not in written))


class PythonFormatTableCommit:
    """Commit for format table: the files are written by FormatTableWrite, and the files that an overwrite
    replaces are deleted here, once every file of the write is written."""

    def __init__(self, table: FormatTable):
        self.table = table
        self._committed = False

    def commit(self, commit_messages: List[FormatTableCommitMessage]) -> None:
        if self._committed:
            raise RuntimeError("FormatTableCommit supports only one commit.")
        # A commit that fails to delete a file is retried with the same messages, by this commit or another, and
        # deletes the files that remain; it is not aborted, as the new files replace the deleted ones.
        file_io = self.table.file_io
        for path in _replaced_paths(commit_messages):
            # A file left in place would read next to the rows that replace it, so the commit fails instead.
            try:
                deleted = file_io.delete(path, False)
            except FileNotFoundError:
                continue
            if not deleted and file_io.exists(path):
                raise RuntimeError(f"Failed to delete {path}, which the overwrite of {self.table.identifier} replaces")
        self._committed = True

    def abort(self, commit_messages: List[FormatTableCommitMessage]) -> None:
        if self._committed:
            return
        # Messages that a commit deleted any of the replaced files of, such as one that failed, are committed again
        # rather than aborted: the new files replace the deleted ones. A file deleted otherwise, such as by another
        # overwrite of the partition, cannot be told apart, so no file is deleted either. Messages that another
        # commit committed are not aborted, as in Java.
        replaced = _replaced_paths(commit_messages)
        if replaced:
            gone = [path for path, exists in self.table.file_io.exists_batch(replaced).items() if not exists]
            if gone:
                raise RuntimeError(
                    f"Cannot abort the overwrite of {self.table.identifier}: {len(gone)} of the files it replaces, "
                    f"such as {gone[0]}, are deleted, as by a commit of the same messages. Commit again with the "
                    f"same messages to finish the overwrite.")
        # Every file is tried; one that stays would read as rows of the table, so the abort fails then.
        stayed = []
        for msg in commit_messages:
            for path in msg.written_paths:
                try:
                    if self.table.file_io.exists(path):
                        self.table.file_io.delete(path, False)
                    if not self.table.file_io.exists(path):
                        continue
                except Exception:
                    pass
                stayed.append(path)
        if stayed:
            raise RuntimeError(f"Failed to delete {len(stayed)} new files of {self.table.identifier}, such as "
                               f"{stayed[0]}; abort again with the same messages")

    def close(self) -> None:
        pass
