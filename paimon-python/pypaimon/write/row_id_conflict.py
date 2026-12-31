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

"""Structured row-ID conflicts shared by both backends."""

from typing import TYPE_CHECKING

from pypaimon.execution.common.row_id import (
    _restore_row_id_conflict, check_row_id_conflicts, conflict_message, message_snapshot,
)

__all__ = ['RowIdRewriteGroup', 'RowIdRewritePlan', 'RowIdExistenceConflict',
           'message_snapshot', 'check_row_id_conflicts']


if TYPE_CHECKING:
    from pypaimon.execution.python.write.row_id_rewrite import RowIdRewriteGroup, RowIdRewritePlan


def __getattr__(name):
    # Resolve legacy imports and pickles without loading Python execution on native workers.
    if name in ('RowIdRewriteGroup', 'RowIdRewritePlan'):
        from pypaimon.execution.python.write import row_id_rewrite
        return getattr(row_id_rewrite, name)
    raise AttributeError(name)


class RowIdExistenceConflict(RuntimeError):
    """A staged row-id file no longer matches the current base-file layout."""

    def __init__(self, entry):
        self.entry = entry
        self._initialize(entry.file.file_name, entry.file.first_row_id,
                         entry.file.row_count, entry.bucket)

    @classmethod
    def _from_fields(cls, file_name, first_row_id, row_count, bucket,
                     current_first_row_id=None, current_row_count=None):
        error = cls.__new__(cls)
        error.entry = None
        error._initialize(file_name, first_row_id, row_count, bucket,
                          current_first_row_id, current_row_count)
        return error

    def _initialize(self, file_name, first_row_id, row_count, bucket,
                    current_first_row_id=None, current_row_count=None):
        self.file_name = file_name
        self.first_row_id = first_row_id
        self.row_count = row_count
        self.bucket = bucket
        self.current_first_row_id = current_first_row_id
        self.current_row_count = current_row_count
        super().__init__(conflict_message(file_name, first_row_id, row_count, bucket,
                                          current_first_row_id, current_row_count))

    def __reduce__(self):
        # Ray transports errors between worker processes. RuntimeError's
        # default reduction would pass the formatted message as a file entry.
        return (_restore_row_id_conflict, (
            self.entry, self.file_name, self.first_row_id, self.row_count,
            self.bucket, self.current_first_row_id, self.current_row_count))
