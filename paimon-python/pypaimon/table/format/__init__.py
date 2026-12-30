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
from importlib import import_module

_EXPORTS = {
    "FormatDataSplit": "pypaimon.table.format.format_data_split",
    "FormatTable": "pypaimon.table.format.format_table",
    "Format": "pypaimon.table.format.format",
    "FormatReadBuilder": "pypaimon.table.format.format_read_builder",
    "FormatTableScan": "pypaimon.table.format.format_table_scan",
    "FormatTableRead": "pypaimon.table.format.format_table_read",
    "FormatBatchWriteBuilder": "pypaimon.table.format.format_batch_write_builder",
    "FormatTableWrite": "pypaimon.table.format.format_table_write",
    "FormatTableCommit": "pypaimon.table.format.format_table_commit",
}
__all__ = list(_EXPORTS)


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(name)
    value = getattr(import_module(_EXPORTS[name]), name)
    globals()[name] = value
    return value


if sys.version_info < (3, 7):
    from pypaimon import _LazyModule
    sys.modules[__name__].__class__ = _LazyModule
