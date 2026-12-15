################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Paimon catalog and table wrappers for Daft's Catalog/Table interfaces."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pypaimon.catalog.catalog import Catalog as InnerCatalog
from pypaimon.catalog.catalog_exception import (
    DatabaseNotExistException,
    TableNotExistException,
)
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.common.identifier import Identifier as TableIdentifier
from pypaimon.table.table import Table as InnerTable

from daft.catalog import Catalog, Function, Identifier, NotFoundError, Properties, Schema, Table

if TYPE_CHECKING:
    from collections.abc import Callable

    from daft.dataframe import DataFrame
    from daft.io.partitioning import PartitionField


class PaimonCatalog(Catalog):
    _inner: InnerCatalog
    _name: str
    _catalog_options: dict[str, str]

    def __init__(
        self,
        inner: InnerCatalog,
        name: str = "paimon",
        catalog_options: dict[str, str] | None = None,
    ) -> None:
        self._inner = inner
        self._name = name
        if catalog_options is not None:
            self._catalog_options = catalog_options
        else:
            opts = getattr(inner, "catalog_options", None)
            if opts is None:
                ctx = getattr(inner, "context", None)
                opts = getattr(ctx, "options", None) if ctx is not None else None
            self._catalog_options = opts.to_map() if opts is not None and hasattr(opts, "to_map") else {}

    @property
    def name(self) -> str:
        return self._name

    def _database_name(self, ident: Identifier) -> str:
        if isinstance(self._inner, RESTCatalog) and isinstance(ident, Identifier):
            return ".".join(ident)
        return _to_paimon_ident(ident)

    def _table_identifier(self, ident: Identifier) -> TableIdentifier | str | None:
        if isinstance(self._inner, RESTCatalog) and isinstance(ident, Identifier):
            parts = tuple(ident)
            if len(parts) < 2:
                return None
            # Daft also uses get_table for writes. All operations are catalog-relative,
            # even if the first namespace component matches the catalog name.
            return TableIdentifier(".".join(parts[:-1]), parts[-1])
        return _to_paimon_table_ident(ident)

    def _namespace_identifier(self, database: str) -> Identifier:
        if isinstance(self._inner, RESTCatalog):
            return Identifier(*database.split("."))
        return Identifier(database)

    ###
    # create_*
    ###

    def _create_function(self, ident: Identifier, function: Function | Callable[..., Any]) -> None:
        raise NotImplementedError("Paimon does not support function registration.")

    def _create_namespace(self, ident: Identifier) -> None:
        db_name = self._database_name(ident)
        self._inner.create_database(db_name, ignore_if_exists=False)

    def _create_table(
        self,
        ident: Identifier,
        schema: Schema,
        properties: Properties | None = None,
        partition_fields: list[PartitionField] | None = None,
    ) -> Table:
        import pypaimon

        pa_schema = schema.to_pyarrow_schema()
        partition_keys = [pf.field.name for pf in (partition_fields or [])]
        primary_keys = list((properties or {}).get("primary_keys", []))
        options = {k: str(v) for k, v in (properties or {}).items() if k != "primary_keys"} if properties else {}

        paimon_schema = pypaimon.Schema.from_pyarrow_schema(
            pa_schema,
            partition_keys=partition_keys,
            primary_keys=primary_keys,
            options=options,
        )

        paimon_ident = self._table_identifier(ident)
        if paimon_ident is None:
            raise ValueError(f"Expected a database and table name, got {ident}")
        self._inner.create_table(paimon_ident, paimon_schema, ignore_if_exists=False)

        inner_table = self._inner.get_table(paimon_ident)
        return PaimonTable(inner_table, catalog_options=self._catalog_options)

    ###
    # drop_*
    ###

    def _drop_namespace(self, ident: Identifier) -> None:
        db_name = self._database_name(ident)
        try:
            self._inner.drop_database(db_name, ignore_if_not_exists=False)
        except DatabaseNotExistException as ex:
            raise NotFoundError(f"Namespace '{db_name}' not found.") from ex

    def _drop_table(self, ident: Identifier) -> None:
        paimon_ident = self._table_identifier(ident)
        if paimon_ident is None:
            raise NotFoundError(f"Table '{ident}' not found.")
        try:
            self._inner.drop_table(paimon_ident, ignore_if_not_exists=False)
        except TableNotExistException as ex:
            raise NotFoundError(f"Table '{paimon_ident}' not found.") from ex

    ###
    # has_*
    ###

    def _has_namespace(self, ident: Identifier) -> bool:
        db_name = self._database_name(ident)
        try:
            self._inner.get_database(db_name)
            return True
        except DatabaseNotExistException:
            return False

    def _has_table(self, ident: Identifier) -> bool:
        paimon_ident = self._table_identifier(ident)
        if paimon_ident is None:
            return False
        try:
            self._inner.get_table(paimon_ident)
            return True
        except (TableNotExistException, DatabaseNotExistException):
            return False

    ###
    # get_*
    ###

    def _get_function(self, ident: Identifier) -> Function:
        raise NotFoundError(f"Function '{ident}' not found in catalog '{self.name}'")

    def _get_table(self, ident: Identifier) -> PaimonTable:
        paimon_ident = self._table_identifier(ident)
        if paimon_ident is None:
            raise NotFoundError(f"Table '{ident}' not found.")
        try:
            inner = self._inner.get_table(paimon_ident)
            return PaimonTable(inner, catalog_options=self._catalog_options)
        except (TableNotExistException, DatabaseNotExistException) as ex:
            raise NotFoundError() from ex

    ###
    # list_*
    ###

    def _list_namespaces(self, pattern: str | None = None) -> list[Identifier]:
        databases: list[str] = self._inner.list_databases()
        return [self._namespace_identifier(db) for db in databases if pattern is None or db.startswith(pattern)]

    def _list_tables(self, pattern: str | None = None) -> list[Identifier]:
        result = []
        for db in self._inner.list_databases():
            for table_name in self._inner.list_tables(db):
                ident = Identifier(*self._namespace_identifier(db), table_name)
                if pattern is None or str(ident).startswith(pattern):
                    result.append(ident)
        return result


class PaimonTable(Table):
    _inner: InnerTable
    _catalog_options: dict[str, str]

    def __init__(self, inner: InnerTable, catalog_options: dict[str, str] | None = None) -> None:
        self._inner = inner
        self._catalog_options = catalog_options or {}

    @property
    def name(self) -> str:
        identifier = self._inner.identifier
        return identifier.object

    @property
    def primary_keys(self) -> list[str]:
        return list(self._inner.primary_keys)

    @property
    def partition_keys(self) -> list[str]:
        return list(self._inner.partition_keys)

    @property
    def is_primary_key_table(self) -> bool:
        return self._inner.is_primary_key_table

    @property
    def bucket_count(self) -> int:
        return self._inner.total_buckets

    @property
    def table_options(self) -> dict[str, str]:
        return dict(self._inner.options.options.to_map())

    def schema(self) -> Schema:
        return self.read().schema()

    def read(self, **options: Any) -> DataFrame:
        from pypaimon.daft.daft_paimon import _read_table

        Table._validate_options("Paimon read", options, set())
        return _read_table(self._inner, catalog_options=self._catalog_options)

    def explain_scan(
        self,
        *,
        filters: Any = None,
        partition_filters: Any = None,
        columns: list[str] | None = None,
        limit: int | None = None,
        io_config=None,
        verbose: bool = False,
    ) -> Any:
        from pypaimon.daft.daft_paimon import _explain_table

        return _explain_table(
            self._inner,
            catalog_options=self._catalog_options,
            filters=filters,
            partition_filters=partition_filters,
            columns=columns,
            limit=limit,
            io_config=io_config,
            verbose=verbose,
        )

    def append(self, df: DataFrame, **options: Any) -> None:
        from pypaimon.daft.daft_paimon import _write_table

        Table._validate_options("Paimon write", options, set())
        _write_table(df, self._inner, mode="append")

    def overwrite(self, df: DataFrame, **options: Any) -> None:
        from pypaimon.daft.daft_paimon import _write_table

        Table._validate_options("Paimon write", options, set())
        _write_table(df, self._inner, mode="overwrite")

    def truncate(self) -> None:
        """Remove all data from this table."""
        write_builder = self._inner.new_batch_write_builder()
        table_commit = write_builder.new_commit()
        try:
            table_commit.truncate_table()
        finally:
            table_commit.close()

    def truncate_partitions(self, partitions: list[dict[str, str]]) -> None:
        """Remove data from specific partitions."""
        write_builder = self._inner.new_batch_write_builder()
        table_commit = write_builder.new_commit()
        try:
            table_commit.truncate_partitions(partitions)
        finally:
            table_commit.close()


def _to_paimon_ident(ident: Identifier) -> str:
    """Convert a Daft identifier to a pypaimon identifier string.

    - 1 part  (namespace/table,)    -> 'namespace_or_table'
    - 2 parts (db, table)           -> 'db.table'
    - 3 parts (catalog, db, table)  -> 'db.table'  (catalog prefix stripped)
    """
    if isinstance(ident, Identifier):
        parts = tuple(ident)
        if len(parts) == 3:
            return f"{parts[1]}.{parts[2]}"
        if len(parts) == 2:
            return f"{parts[0]}.{parts[1]}"
        return str(parts[0])
    return ident


def _to_paimon_table_ident(ident: Identifier) -> str | None:
    """Convert a Daft table identifier to Paimon's required db.table form."""
    if isinstance(ident, Identifier):
        parts = tuple(ident)
        if len(parts) == 3:
            return f"{parts[1]}.{parts[2]}"
        if len(parts) == 2:
            return f"{parts[0]}.{parts[1]}"
        return None
    return ident
