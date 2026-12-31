################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

from typing import Dict, List, Optional


class TableQueryAuthResult:

    def __init__(self, filter: Optional[List[str]], column_masking: Optional[Dict[str, str]]):
        # A blank rule is a malformed response, not the absence of one: skipping it would read
        # every row or return the column unmasked, so refuse the read as Java does.
        if filter is not None and not isinstance(filter, list):
            raise ValueError(
                "Row filter must be a list, not {}; refusing to read.".format(
                    type(filter).__name__))
        if column_masking is not None and not isinstance(column_masking, dict):
            raise ValueError(
                "Column masking must be a map, not {}; refusing to read.".format(
                    type(column_masking).__name__))
        for rule in filter or []:
            if not rule:
                raise ValueError(
                    "Row filter cannot be empty; refusing to read rather than returning "
                    "every row.")
        for column, transform in (column_masking or {}).items():
            if not column:
                raise ValueError("Column masking target cannot be empty; refusing to read.")
            if not transform:
                raise ValueError(
                    "Column masking on '{}' cannot be empty; refusing to read rather than "
                    "returning the column unmasked.".format(column))
        self.filter = filter
        self.column_masking = column_masking

    @property
    def has_restrictions(self):
        return bool(self.filter) or bool(self.column_masking)
