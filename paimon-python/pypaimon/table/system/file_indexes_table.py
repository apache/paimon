# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""The ``$file_indexes`` system table."""

from typing import List

from pypaimon.table.system.system_table import SystemTable


class FileIndexesTable(SystemTable):
    """One row per column index of a live data file in the selected snapshot."""

    def system_table_name(self) -> str:
        return "file_indexes"

    def _primary_keys(self) -> List[str]:
        return ["file_path", "column_name", "index_type"]
