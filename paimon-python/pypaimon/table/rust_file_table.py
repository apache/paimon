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

"""Format and Object tables backed by a Rust catalog handle."""

from pypaimon.table.format.format_table import FormatTable
from pypaimon.table.object.object_table import ObjectTable


class _RustFileTable:
    def __init__(self, file_io, identifier, schema, location, environment, **kwargs):
        self.table_path = location
        self.catalog_environment = environment
        super().__init__(file_io, identifier, schema, location, uuid=environment.uuid, **kwargs)

    @staticmethod
    def current_branch():
        return 'main'


class RustFormatTable(_RustFileTable, FormatTable):
    def new_read_builder(self):
        from pypaimon.execution.native.file_table import RustFormatReadBuilder
        return RustFormatReadBuilder(self)

    def new_batch_write_builder(self):
        from pypaimon.execution.native.format_table import RustFormatWriteBuilder
        return RustFormatWriteBuilder(self)


class RustObjectTable(_RustFileTable, ObjectTable):
    def new_read_builder(self):
        from pypaimon.execution.native.file_table import RustObjectReadBuilder
        return RustObjectReadBuilder(self)
