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

"""
Module to write a Paimon table from a Ray Dataset, by using the Ray Datasink API.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from ray.data.datasource.datasink import Datasink

from ray.util.annotations import DeveloperAPI

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.ray.write import write_paimon_dataset
from pypaimon.ray.write_task import DatasinkTasks
from pypaimon.ray.write_task import _TaskCommitMessages  # noqa: F401 - unpickle existing worker results

if TYPE_CHECKING:
    from pypaimon.table.table import Table
    from pypaimon.table.sink import BatchCommitMessage, BatchWriteBuilder

__all__ = ['PaimonDatasink', 'PaimonWriteResult', 'write_paimon_dataset']

POSTPONE_BATCH_WRITE_FIXED_BUCKET: ConfigOption[bool] = ConfigOption(
    "postpone.batch-write-fixed-bucket", bool, default_value=True,
    description="Whether to write data into fixed buckets for batch writes to a postpone bucket table.")


@dataclass(frozen=True)
class PaimonWriteResult:
    """Metadata reported by the exact coordinator commit."""

    row_count: int
    snapshot_id: int


# Python 3.8 / Ray 2.10: Datasink is not subscriptable at runtime
try:
    _DatasinkBase = Datasink[List["BatchCommitMessage"]]
except TypeError:
    _DatasinkBase = Datasink


@DeveloperAPI
class PaimonDatasink(DatasinkTasks, _DatasinkBase):
    def __init__(
        self,
        table: "Table",
        overwrite: bool = False,
        static_partition: Optional[Dict[str, Any]] = None,
        postpone_bucket_plan=None,
    ):
        self.table = table
        self.overwrite = overwrite
        self.static_partition = static_partition
        self._postpone_bucket_plan = postpone_bucket_plan
        self._table_name = table.identifier.get_full_name()
        self._writer_builder: Optional["BatchWriteBuilder"] = None
        self.commit_result: Optional[PaimonWriteResult] = None
