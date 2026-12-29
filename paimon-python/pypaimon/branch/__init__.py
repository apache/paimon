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

import sys

from .branch_manager import BranchManager, DEFAULT_MAIN_BRANCH
from .catalog_branch_manager import CatalogBranchManager

__all__ = ['BranchManager', 'DEFAULT_MAIN_BRANCH', 'CatalogBranchManager', 'FileSystemBranchManager']

if sys.version_info[:2] < (3, 7):
    from pypaimon.execution.python.filesystem_branch_manager import FileSystemBranchManager


def __getattr__(name):
    if name == 'FileSystemBranchManager':
        from pypaimon.execution.python.filesystem_branch_manager import FileSystemBranchManager
        return FileSystemBranchManager
    raise AttributeError(name)
