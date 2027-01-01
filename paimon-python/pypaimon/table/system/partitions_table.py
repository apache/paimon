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

"""The ``$partitions`` system table — aggregated partition stats."""

from typing import List

from pypaimon.table.system.system_table import SystemTable


class PartitionsTable(SystemTable):
    """The ``$partitions`` system table.

    The filesystem flow aggregates from manifest entries; catalog-owned
    columns (``created_at``, ``created_by``, ``updated_by``, ``options``,
    ``done``) are filled with placeholders because the filesystem
    catalog does not track them.
    """

    def system_table_name(self) -> str:
        return "partitions"

    def _primary_keys(self) -> List[str]:
        return ["partition"]
