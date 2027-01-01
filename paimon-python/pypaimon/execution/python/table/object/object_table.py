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

from typing import Dict, Optional

from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.schema.table_schema import TableSchema
from pypaimon.execution.python.table.simple_table import SimpleTable


# Fixed schema matching Java ObjectTable.SCHEMA
OBJECT_TABLE_FIELD_NAMES = ["path", "name", "length", "mtime", "atime", "owner"]


class ObjectTable(SimpleTable):
    """An object table refers to a directory that contains multiple objects (files).

    Object table provides metadata indexes for unstructured data objects in this
    directory, allowing users to analyze unstructured data in Object Storage.

    This is a read-only table. Write operations are not supported.
    """

    _table_type_name = SimpleTable.OBJECT_TABLE

    def __init__(
        self,
        file_io: FileIO,
        identifier: Identifier,
        table_schema: TableSchema,
        location: str,
        options: Optional[Dict[str, str]] = None,
        comment: Optional[str] = None,
        uuid: Optional[str] = None,
    ):
        from pypaimon.execution.python.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA

        super().__init__(file_io, identifier, table_schema, location, options, comment, uuid)
        # The catalog may have no columns. The reader always produces the fixed object schema.
        self.fields = PyarrowFieldParser.to_paimon_schema(OBJECT_TABLE_ARROW_SCHEMA)
        self.field_names = list(OBJECT_TABLE_FIELD_NAMES)
        self.partition_keys = []

    def new_read_builder(self):
        from pypaimon.execution.python.table.object.object_read_builder import ObjectReadBuilder
        return ObjectReadBuilder(self)
