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

"""Shared read options and the serialized options type for fixed-schema tables."""

import sys
from typing import Dict

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.snapshot import time_travel_util
from pypaimon.table.table import Table, TableOptions

__all__ = ['SimpleTable', 'validate_simple_table_read']

if sys.version_info < (3, 7):
    from pypaimon.execution.python.table.simple_table import SimpleTable


class _SimpleTableOptions(TableOptions):
    def __call__(self) -> Dict[str, str]:
        # Format, object and Iceberg tables historically expose a mutable map.
        return self.to_map()


def validate_simple_table_read(table: Table) -> None:
    options = table.options()
    mode = options.get(CoreOptions.SCAN_MODE.key(), "default")
    if (any(options.get(key) is not None for key in time_travel_util.SCAN_KEYS + time_travel_util.INCREMENTAL_SCAN_KEYS)
            or mode not in ("default", "latest-full", "full", "latest")):
        raise table._unsupported("time travel or incremental scans")


def __getattr__(name):
    if name == "SimpleTable":
        from pypaimon.execution.python.table.simple_table import SimpleTable
        return SimpleTable
    raise AttributeError(name)
