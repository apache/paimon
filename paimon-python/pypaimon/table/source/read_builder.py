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
from typing import Dict, List, TYPE_CHECKING, Union

if TYPE_CHECKING:
    import pandas
    import pyarrow

    from pypaimon.common.predicate import Predicate
    from pypaimon.common.predicate_builder import PredicateBuilder
    from pypaimon.table.source.plan import ScanPlan
    from pypaimon.schema.data_types import DataField


class TableScan(ABC):
    @abstractmethod
    def plan(self, *, all_files: bool = False) -> "ScanPlan":
        """Plan splits for the reader, retaining scan filters and limits.

        On file-store tables, all_files=True includes level-zero files and all
        matching Data Evolution column files. This applies only to the current
        call and requires unrestricted access.
        """

    def list_partition_entries(self):
        """Return physical file statistics for each selected partition."""
        raise NotImplementedError("This scan does not support partition listing")


class TableRead(ABC):
    @abstractmethod
    def to_arrow(self, splits) -> "pyarrow.Table":
        """Read the planned splits into an Arrow table."""

    def to_arrow_batch_reader(self, splits) -> "pyarrow.RecordBatchReader":
        """Return a batch reader. Implementations can override this to stream the splits."""
        import pyarrow
        from pypaimon.table.source.plan import resolve_read_input
        table = self.to_arrow(resolve_read_input(splits))
        return pyarrow.ipc.RecordBatchReader.from_batches(table.schema, table.to_batches())

    def to_pandas(self, splits) -> "pandas.DataFrame":
        return self.to_arrow(splits).to_pandas()


class _NamedTableRead(TableRead):
    """Apply top-level aliases after the table's own filtering and projection."""

    def __init__(self, reader, columns):
        self.reader = reader
        self.columns = columns

    def to_arrow(self, splits):
        result = self.reader.to_arrow(splits)
        return result.select([path[0] for _, path in self.columns]).rename_columns(
            [alias for alias, _ in self.columns])


class ReadBuilder(ABC):
    """Configure a scan and a reader for the same table and projection."""

    _output_projection = None

    def with_projection(self, projection: Union[List[str], Dict[str, str]]) -> "ReadBuilder":
        """Select columns by name, optionally mapping output names to source columns."""
        if isinstance(projection, dict):
            from pypaimon.common.read_projection import OutputProjection
            if not projection or not all(isinstance(k, str) and k and isinstance(v, str) and v
                                         for k, v in projection.items()):
                raise ValueError("Expected a non-empty mapping of output names to column names")
            from copy import copy
            sources = list(dict.fromkeys(projection.values()))
            fields = copy(self).with_projection(sources).read_type()
            missing = set(sources).difference(field.name for field in fields)
            if missing:
                raise ValueError("Unknown projection columns: %s" % sorted(missing))
            self._projection = sources
            self._output_projection = OutputProjection(
                [(alias, [name]) for alias, name in projection.items()], named=True)
        else:
            self._projection = list(projection) if projection is not None else None
            self._output_projection = None
        return self

    def _project_reader(self, reader: TableRead) -> TableRead:
        if self._output_projection is None:
            return reader
        return _NamedTableRead(reader, self._output_projection.columns)

    def arrow_schema(self):
        """Arrow types of the columns before output aliases are applied."""
        return self.schema_for_fields(self.read_type())

    @staticmethod
    def schema_for_fields(fields, *, runtime=False):
        if runtime:
            from pypaimon.schema.arrow_schema import read_arrow_schema
            return read_arrow_schema(fields)
        from pypaimon.schema.data_types import PyarrowFieldParser
        return PyarrowFieldParser.from_paimon_schema(fields)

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
        return self._output_projection

    @abstractmethod
    def new_scan(self) -> TableScan:
        """Create a scan with the current settings."""

    @abstractmethod
    def new_read(self) -> TableRead:
        """Create a reader with the current settings."""
