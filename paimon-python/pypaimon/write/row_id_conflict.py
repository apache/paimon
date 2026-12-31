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


class RowIdExistenceConflict(RuntimeError):
    """A staged row-ID file no longer matches the current base-file layout."""

    def __init__(self, file_name, first_row_id, row_count, bucket,
                 current_first_row_id=None, current_row_count=None, entry=None):
        from pypaimon.execution.common.row_id import conflict_message
        self.file_name = file_name
        self.first_row_id = first_row_id
        self.row_count = row_count
        self.bucket = bucket
        self.current_first_row_id = current_first_row_id
        self.current_row_count = current_row_count
        self.entry = entry
        super().__init__(conflict_message(file_name, first_row_id, row_count, bucket,
                                          current_first_row_id, current_row_count))

    def __reduce__(self):
        return type(self), (self.file_name, self.first_row_id, self.row_count, self.bucket,
                            self.current_first_row_id, self.current_row_count, self.entry)
