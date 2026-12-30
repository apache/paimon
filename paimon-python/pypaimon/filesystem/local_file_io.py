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

__all__ = ['LocalFileIO', 'FuseLocalFileIO']

if sys.version_info < (3, 7):
    from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO, FuseLocalFileIO


def __getattr__(name):
    if name not in __all__:
        raise AttributeError(name)
    from pypaimon.execution.python.filesystem import local_file_io
    return getattr(local_file_io, name)
