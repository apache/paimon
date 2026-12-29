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

from typing import Optional

from pypaimon.branch.branch_manager import BRANCH_PREFIX, DEFAULT_MAIN_BRANCH, BranchManager

__all__ = ['BRANCH_PREFIX', 'DEFAULT_MAIN_BRANCH', 'ConsumerManager']

_branch_path = BranchManager.branch_path
_normalize_branch = BranchManager.normalize_branch
_is_main_branch = BranchManager.is_main_branch


class ConsumerManager:
    """Manages consumer state stored at {table_path}/consumer/consumer-{id}."""

    CONSUMER_PREFIX = "consumer-"

    def __new__(cls, *args, **kwargs):
        if cls is ConsumerManager:
            from pypaimon.execution.python.consumer_manager import PythonConsumerManager
            cls = PythonConsumerManager
        return super().__new__(cls)

    def __init__(self, file_io, table_path: str,
                 branch: Optional[str] = None):
        self._file_io = file_io
        self._table_path = table_path
        self._branch = BranchManager.normalize_branch(branch)
