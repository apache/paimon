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

from typing import Dict, List, Optional

import pyarrow

from pypaimon.table.format.format_commit_message import FormatTableCommitMessage
from pypaimon.table.format.format_table import FormatTable


class FormatTableWrite:
    """Public batch writer for a format table."""

    def __init__(
        self,
        table: FormatTable,
        overwrite: bool = False,
        static_partitions: Optional[Dict[str, str]] = None,
    ):
        from pypaimon.execution.native.file_table import native_enabled
        if native_enabled(table, write=True):
            from pypaimon.execution.native.format_table import NativeFormatTableWrite
            self._execution = NativeFormatTableWrite(table, overwrite, static_partitions)
        else:
            from pypaimon.execution.python.write.format_table_write import PythonFormatTableWrite
            self._execution = PythonFormatTableWrite(table, overwrite, static_partitions)

    @property
    def table(self):
        return self._execution.table

    @table.setter
    def table(self, table):
        self._execution.table = table

    def write_arrow(self, data: pyarrow.Table) -> None:
        for batch in data.to_batches():
            self.write_arrow_batch(batch)

    def write_arrow_batch(self, data: pyarrow.RecordBatch) -> None:
        return self._execution.write_arrow_batch(data)

    def write_pandas(self, df) -> None:
        from pypaimon.schema.data_types import PyarrowFieldParser
        schema = PyarrowFieldParser.from_paimon_schema(self.table.fields)
        self.write_arrow_batch(pyarrow.RecordBatch.from_pandas(df, schema=schema))

    def prepare_commit(self) -> List[FormatTableCommitMessage]:
        return self._execution.prepare_commit()

    def close(self) -> None:
        return self._execution.close()
