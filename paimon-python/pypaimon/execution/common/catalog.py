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

from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.common.identifier import Identifier
from pypaimon.table.table import Table


def load_table(identifier, load_data_table) -> Table:
    """Resolve a system table against the selected backend's base table and branch."""
    if not isinstance(identifier, Identifier):
        identifier = Identifier.from_string(identifier)
    if not identifier.is_system_table():
        return load_data_table(identifier)

    from pypaimon.table.system import system_table_loader
    base = load_data_table(Identifier.create(
        identifier.get_database_name(), identifier.get_table_name(), branch=identifier.get_branch_name()))
    try:
        base._require_file_store("system tables")
    except NotImplementedError:
        raise TableNotExistException(identifier) from None
    table = system_table_loader.load(identifier.get_system_table_name(), base)
    if table is None:
        raise TableNotExistException(identifier)
    return table
