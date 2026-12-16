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

from typing import List, Optional, Union
from urllib.parse import urlparse

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_exception import DatabaseNotExistException, TableNotExistException
from pypaimon.catalog.database import Database
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.table.file_store_table import FileStoreTable


_INPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonInputFormat"
_OUTPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonOutputFormat"
_LOCATION_PROPERTY = "paimon_location"


class HiveCatalog(Catalog):
    """Read Paimon tables registered in a Hive Metastore."""

    def __init__(self, catalog_options: Options,
                 catalog_context: Optional[CatalogContext] = None):
        if not catalog_options.contains(CatalogOptions.WAREHOUSE):
            raise ValueError("Hive catalog requires 'warehouse'")
        if not catalog_options.contains(CatalogOptions.URI):
            raise ValueError("Hive catalog requires a Thrift 'uri'")
        self.catalog_options = catalog_options
        self.catalog_context = catalog_context or CatalogContext.create_from_options(catalog_options)
        self.warehouse = catalog_options.get(CatalogOptions.WAREHOUSE)
        self._endpoints = []
        for uri in catalog_options.get(CatalogOptions.URI).split(","):
            parsed = urlparse(uri.strip())
            if (parsed.scheme != "thrift" or not parsed.hostname or parsed.username
                    or parsed.password or parsed.path or parsed.query or parsed.fragment):
                raise ValueError("Hive catalog URI must be thrift://host:port")
            self._endpoints.append((parsed.hostname, parsed.port or 9083))
        self._cache_manager = CachingFileIO.create_cache_manager(catalog_options)

    def _metastore(self):
        return _MetastoreConnection(self._endpoints)

    @staticmethod
    def _not_found():
        try:
            from pymetastore.hive_metastore.ttypes import NoSuchObjectException
        except ImportError as exc:
            raise ImportError("Hive catalog requires 'pypaimon[hive]'") from exc
        return NoSuchObjectException

    @staticmethod
    def _identifier(identifier: Union[str, Identifier]) -> Identifier:
        return identifier if isinstance(identifier, Identifier) else Identifier.from_string(identifier)

    @staticmethod
    def _is_paimon(table) -> bool:
        sd = getattr(table, "sd", None)
        return (sd is not None and sd.inputFormat == _INPUT_FORMAT
                and sd.outputFormat == _OUTPUT_FORMAT)

    def _hms_table(self, identifier: Identifier):
        try:
            with self._metastore() as hms:
                table = hms.get_table(identifier.get_database_name(), identifier.get_table_name())
        except self._not_found() as exc:
            raise TableNotExistException(identifier) from exc
        if not self._is_paimon(table):
            raise TableNotExistException(identifier)
        return table

    def _location(self, table) -> str:
        properties = table.parameters or {}
        location = (properties.get(_LOCATION_PROPERTY)
                    if str(self.catalog_options.to_map().get("location-in-properties", "false")).lower() == "true"
                    else None)
        location = location or (table.sd.location if table.sd else None)
        if not location:
            raise ValueError("Hive Paimon table has no location: {}.{}".format(
                table.dbName, table.tableName))
        return location

    def list_databases(self) -> List[str]:
        with self._metastore() as hms:
            return sorted(hms.get_all_databases())

    def get_database(self, name: str) -> Database:
        try:
            with self._metastore() as hms:
                database = hms.get_database(name)
        except self._not_found() as exc:
            raise DatabaseNotExistException(name) from exc
        return Database(name, database.parameters or {}, database.description)

    def list_tables(self, database_name: str) -> List[str]:
        try:
            with self._metastore() as hms:
                hms.get_database(database_name)
                names = hms.get_all_tables(database_name)
                tables = []
                for start in range(0, len(names), 300):
                    batch = hms.get_table_objects_by_name(database_name, names[start:start + 300])
                    tables.extend(table.tableName for table in batch if self._is_paimon(table))
                return sorted(tables)
        except self._not_found() as exc:
            raise DatabaseNotExistException(database_name) from exc

    def get_table(self, identifier: Union[str, Identifier]):
        identifier = self._identifier(identifier)
        if identifier.is_system_table():
            from pypaimon.table.system import system_table_loader
            base_identifier = Identifier.create(
                identifier.get_database_name(), identifier.get_table_name(),
                branch=identifier.get_branch_name())
            table = system_table_loader.load(
                identifier.get_system_table_name(), self.get_table(base_identifier))
            if table is None:
                raise TableNotExistException(identifier)
            return table
        hms_table = self._hms_table(identifier)
        path = self._location(hms_table)
        file_io = CachingFileIO.wrap_with_caching_if_needed(
            FileIO.get(path, self.catalog_options), self.catalog_options, self._cache_manager)
        schema = SchemaManager(file_io, path, branch=identifier.get_branch_name_or_default()).latest()
        if schema is None:
            raise TableNotExistException(identifier)
        from pypaimon.catalog.hive_catalog_loader import HiveCatalogLoader
        environment = HiveCatalogEnvironment(
            identifier=identifier,
            catalog_loader=HiveCatalogLoader(self.catalog_context),
            supports_version_management=False,
            catalog_context=self.catalog_context)
        return HiveReadOnlyTable(file_io, identifier, path, schema, environment)

    def get_table_path(self, identifier: Union[str, Identifier]) -> str:
        return self._location(self._hms_table(self._identifier(identifier)))

    def get_table_schema(self, identifier: Union[str, Identifier]):
        return self.get_table(identifier).schema()

    def list_partitions_paged(self, identifier, max_results=None, page_token=None,
                              partition_name_pattern=None):
        from pypaimon.catalog.catalog_utils import list_partitions_from_file_system
        return list_partitions_from_file_system(
            self.get_table(identifier), max_results, page_token, partition_name_pattern)

    @staticmethod
    def _unsupported(*args, **kwargs):
        raise NotImplementedError("PyPaimon Hive catalog is read-only")

    create_database = _unsupported
    drop_database = _unsupported
    create_table = _unsupported
    drop_table = _unsupported
    alter_table = _unsupported
    load_snapshot = _unsupported
    commit_snapshot = _unsupported


class HiveReadOnlyTable(FileStoreTable):
    """Keep Hive catalog reads separate from unsupported writes."""

    @staticmethod
    def _unsupported(*args, **kwargs):
        raise NotImplementedError("PyPaimon Hive catalog is read-only")

    new_batch_write_builder = _unsupported
    new_stream_write_builder = _unsupported
    new_postpone_fixed_bucket_write_builder = _unsupported
    new_snapshot_commit = _unsupported
    create_tag = _unsupported
    delete_tag = _unsupported
    rename_tag = _unsupported
    replace_tag = _unsupported
    rename_branch = _unsupported
    rollback_to = _unsupported
    rollback_to_timestamp = _unsupported
    create_global_index = _unsupported
    drop_global_index = _unsupported


class HiveCatalogEnvironment(CatalogEnvironment):
    def snapshot_loader(self):
        return None

    def copy(self, identifier):
        return HiveCatalogEnvironment(
            identifier=identifier,
            uuid=None,
            catalog_loader=self.catalog_loader,
            supports_version_management=False,
            catalog_context=self.catalog_context())


class _MetastoreConnection:
    def __init__(self, endpoints):
        self.endpoints = endpoints
        self.connection = None

    def __enter__(self):
        try:
            from pymetastore.metastore import HMS
            from thrift.transport.TTransport import TTransportException
        except ImportError as exc:
            raise ImportError("Hive catalog requires 'pypaimon[hive]'") from exc
        last_error = None
        for host, port in self.endpoints:
            candidate = HMS.create(host=host, port=port)
            try:
                client = candidate.__enter__()
            except (OSError, TTransportException) as exc:
                last_error = exc
                candidate.__exit__(None, None, None)
                continue
            self.connection = candidate
            return client.client
        raise OSError("Cannot connect to any Hive Metastore URI") from last_error

    def __exit__(self, exc_type, exc_value, traceback):
        self.connection.__exit__(exc_type, exc_value, traceback)
