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

"""Helpers shared across catalog implementations."""

import re
from typing import Optional

from pypaimon.catalog.catalog import Catalog, _responses
from pypaimon.common.identifier import Identifier
from pypaimon.table.table import Table


def is_valid_function_name(name: str) -> bool:
    return bool(name and re.fullmatch(r'(?=.*[A-Za-z])[A-Za-z0-9._-]+', name))


def check_function_name(name: str) -> None:
    if not is_valid_function_name(name):
        from pypaimon.catalog.catalog_exception import IllegalArgumentError
        raise IllegalArgumentError("Invalid function name: " + str(name))


def get_table_if_exists(catalog, identifier):
    """Return None only when the requested table or its database is missing."""
    from pypaimon.catalog.catalog_exception import DatabaseNotExistException, TableNotExistException
    from pypaimon.common.native_support import is_native_catalog_error
    try:
        return catalog.get_table(identifier)
    except (DatabaseNotExistException, TableNotExistException):
        return None
    except ValueError as error:
        if is_native_catalog_error(error, 404, 'TABLE', 'DATABASE'):
            return None
        raise


def load_table(identifier, load_data_table) -> Table:
    """Resolve a system table against the selected backend's base table and branch."""
    if not isinstance(identifier, Identifier):
        identifier = Identifier.from_string(identifier)
    if not identifier.is_system_table():
        return load_data_table(identifier)

    from pypaimon.catalog.catalog_exception import TableNotExistException
    from pypaimon.table.system import system_table_loader
    base = load_data_table(Identifier.create(
        identifier.get_database_name(), identifier.get_table_name(), branch=identifier.get_branch_name()))
    try:
        base.metadata_reader()
    except NotImplementedError:
        raise TableNotExistException(identifier) from None
    table = system_table_loader.load(identifier.get_system_table_name(), base)
    if table is None:
        raise TableNotExistException(identifier)
    return table


def encoded_branch_name(identifier: Identifier) -> Optional[str]:
    """The branch in the encoded name of ``identifier``, as in ``t$branch_dev``, or None.

    ``Identifier(db, t, branch='main')``, in any case, is encoded as and equal to
    ``db.t``, so it has none. ``t$branch_MAIN`` names a branch ``MAIN``.
    """
    without_branch = Identifier(
        identifier.get_database_name(), identifier.get_table_name(),
        system_table=identifier.get_system_table_name())
    return None if identifier == without_branch else identifier.get_branch_name()


def check_not_branch(identifier: Identifier, method: str) -> None:
    """Mirrors Java ``CatalogUtils.checkNotBranch``.

    Unlike Java, ``Identifier(db, t, branch='main')`` is accepted, see
    ``encoded_branch_name``.
    """
    if encoded_branch_name(identifier) is not None:
        raise ValueError(
            "Cannot '{}' for branch table '{}', please modify the table with the default branch."
            .format(method, identifier.get_full_name()))


def check_not_system_database(name: str) -> None:
    """Mirrors Java ``CatalogUtils.checkNotSystemDatabase``."""
    if name == Catalog.SYSTEM_DATABASE_NAME:
        raise ValueError("Can't do operation on system database.")


def check_not_system_table(identifier: Identifier, method: str) -> None:
    """Mirrors Java ``CatalogUtils.checkNotSystemTable``."""
    if identifier.get_database_name() == Catalog.SYSTEM_DATABASE_NAME or identifier.is_system_table():
        raise ValueError(
            "Cannot '{}' for system table '{}', please use data table."
            .format(method, identifier.get_full_name()))


def list_partitions_from_file_system(table: Table) -> '_responses.PagedList[_responses.Partition]':
    """Convert the selected scan's partition entries to a single catalog page.

    Mirrors Java CatalogUtils.listPartitionsFromFileSystem for file stores and format tables.
    """
    from pypaimon.api.api_response import PagedList, Partition

    scan = table.new_read_builder().new_scan()
    # Include partitions whose files are all at level zero, even with deletion vectors.
    if table.options.batch_scan_skip_level0():
        scan.file_scanner.skip_level0 = False
    return PagedList(elements=[
        Partition(spec=entry.spec, record_count=entry.record_count, file_size_in_bytes=entry.file_size_in_bytes,
                  file_count=entry.file_count, last_file_creation_time=entry.last_file_creation_time,
                  total_buckets=entry.total_buckets)
        for entry in scan.list_partition_entries()
    ])
