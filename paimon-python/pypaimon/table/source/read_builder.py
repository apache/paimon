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

"""Batch read interfaces shared by data tables and system tables."""

from abc import ABC, abstractmethod
from typing import List, TYPE_CHECKING

if TYPE_CHECKING:
    import pandas
    import pyarrow

    from pypaimon.common.predicate import Predicate
    from pypaimon.common.predicate_builder import PredicateBuilder
    from pypaimon.read.plan import Plan
    from pypaimon.schema.data_types import DataField


class TableScan(ABC):
    @abstractmethod
    def plan(self) -> "Plan":
        """Plan the splits to pass to the corresponding reader."""

    def plan_all(self) -> "Plan":
        """Plan a full read. Scans with access policies must authorize all columns."""
        return self.plan()


class TableRead(ABC):
    @abstractmethod
    def to_arrow(self, splits) -> "pyarrow.Table":
        """Read the planned splits into an Arrow table."""

    def to_arrow_batch_reader(self, splits) -> "pyarrow.RecordBatchReader":
        """Return a batch reader. Implementations can override this to stream the splits."""
        import pyarrow
        table = self.to_arrow(splits)
        return pyarrow.ipc.RecordBatchReader.from_batches(table.schema, table.to_batches())

    def to_pandas(self, splits) -> "pandas.DataFrame":
        return self.to_arrow(splits).to_pandas()


class ReadBuilder(ABC):
    """Configure a scan and a reader for the same table and projection."""

    @abstractmethod
    def with_projection(self, projection: List[str]) -> "ReadBuilder":
        """Select columns by name."""

    @abstractmethod
    def with_limit(self, limit: int) -> "ReadBuilder":
        """Limit the number of rows returned."""

    def with_filter(self, predicate: "Predicate") -> "ReadBuilder":
        raise NotImplementedError("%s does not support filtering." % type(self).__name__)

    @abstractmethod
    def read_type(self) -> List["DataField"]:
        """Return the fields to read after applying the projection."""

    def new_predicate_builder(self) -> "PredicateBuilder":
        from pypaimon.common.predicate_builder import PredicateBuilder
        return PredicateBuilder(self.read_type())

    def explain(self, verbose: bool = False):
        raise NotImplementedError("%s does not support scan explanations." % type(self).__name__)

    def output_projection(self):
        """Return any additional output mapping needed after reading the fields."""
        return None

    @abstractmethod
    def new_scan(self) -> TableScan:
        """Create a scan with the current settings."""

    @abstractmethod
    def new_read(self) -> TableRead:
        """Create a reader with the current settings."""
