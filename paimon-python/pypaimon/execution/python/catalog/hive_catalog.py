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
from pypaimon.common.file_io import _is_local_path
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import CoreOptions, Options
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.time_utils import parse_duration
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.filesystem.resolving_file_io import ResolvingFileIO
from pypaimon.read.stream_read_builder import StreamReadBuilder
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.execution.python.file_store_table import FileStoreTable


_INPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonInputFormat"
_OUTPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonOutputFormat"
_LOCATION_PROPERTY = "paimon_location"
_SOCKET_TIMEOUT = "hive.metastore.client.socket.timeout"
_HIVE_IMPORT_ERROR = "Hive catalog requires 'pypaimon[hive]'"


def _unsupported(*args, **kwargs):
    raise NotImplementedError("PyPaimon Hive catalog is read-only")


class HiveCatalog(Catalog):
    """Read Paimon tables registered in a Hive Metastore."""

    def __init__(self, catalog_options: Options,
                 catalog_context: Optional[CatalogContext] = None):
        self.warehouse = catalog_options.get(CatalogOptions.WAREHOUSE)
        if not self.warehouse or not self.warehouse.strip():
            raise ValueError("Hive catalog requires 'warehouse'")
        uris = catalog_options.get(CatalogOptions.URI)
        if not uris or not uris.strip():
            raise ValueError("Hive catalog requires a Thrift 'uri'")
        self.catalog_options = catalog_options
        self.catalog_context = catalog_context or CatalogContext.create_from_options(catalog_options)
        self._endpoints = []
        for uri in uris.split(","):
            parsed = urlparse(uri.strip())
            port = parsed.port
            if (parsed.scheme != "thrift" or not parsed.hostname or parsed.username
                    or parsed.password or parsed.path or parsed.query or parsed.fragment or port == 0):
                raise ValueError("Hive catalog URI must be thrift://host:port")
            self._endpoints.append((parsed.hostname, 9083 if port is None else port))
        timeout = str(catalog_options.to_map().get(_SOCKET_TIMEOUT, "60s")).strip()
        self._socket_timeout_ms = int(timeout) * 1000 if timeout.isdigit() else parse_duration(timeout)
        if self._socket_timeout_ms <= 0:
            raise ValueError("Hive Metastore socket timeout must be positive")
        self._cache_manager = CachingFileIO.create_cache_manager(catalog_options)

    def _metastore(self, endpoint):
        return _MetastoreConnection(endpoint, self._socket_timeout_ms)

    def _read_hms(self, operation):
        try:
            from thrift.transport.TTransport import TTransportException
        except ImportError as exc:
            raise ImportError(_HIVE_IMPORT_ERROR) from exc

        last_error = None
        for endpoint in self._endpoints:
            try:
                with self._metastore(endpoint) as hms:
                    return operation(hms)
            except (OSError, TTransportException) as exc:
                last_error = exc
        raise OSError("Cannot read from any Hive Metastore URI") from last_error

    @staticmethod
    def _not_found():
        try:
            from pymetastore.hive_metastore.ttypes import NoSuchObjectException, UnknownDBException
        except ImportError as exc:
            raise ImportError(_HIVE_IMPORT_ERROR) from exc
        return NoSuchObjectException, UnknownDBException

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
            table = self._read_hms(lambda hms: hms.get_table(
                identifier.get_database_name(), identifier.get_table_name()))
        except self._not_found() as exc:
            raise TableNotExistException(identifier) from exc
        if not self._is_paimon(table):
            raise TableNotExistException(identifier)
        return table

    def _storage_location(self, properties, default):
        if str(self.catalog_options.to_map().get("location-in-properties", "false")).lower() == "true":
            return (properties or {}).get(_LOCATION_PROPERTY) or default
        return default

    def _location(self, identifier: Identifier, table) -> str:
        location = self._storage_location(table.parameters, table.sd.location if table.sd else None)
        return location or (
            f"{self.warehouse.rstrip('/')}/"
            f"{identifier.get_database_name()}{Catalog.DB_SUFFIX}/"
            f"{identifier.get_table_name()}")

    def list_databases(self) -> List[str]:
        return sorted(self._read_hms(lambda hms: hms.get_all_databases()))

    def get_database(self, name: str) -> Database:
        try:
            database = self._read_hms(lambda hms: hms.get_database(name))
        except self._not_found() as exc:
            raise DatabaseNotExistException(name) from exc
        options = dict(database.parameters or {})
        if database.description is not None:
            options[Catalog.COMMENT_PROP] = database.description
        if database.ownerName is not None:
            options[Catalog.OWNER_PROP] = database.ownerName
        location = self._storage_location(options, database.locationUri)
        if location is not None:
            options[Catalog.DB_LOCATION_PROP] = location
        return Database(name, options, database.description)

    def list_tables(self, database_name: str) -> List[str]:
        def read(hms):
            hms.get_database(database_name)
            names = hms.get_all_tables(database_name)
            tables = []
            for start in range(0, len(names), 300):
                batch = hms.get_table_objects_by_name(database_name, names[start:start + 300])
                tables.extend(table.tableName for table in batch if self._is_paimon(table))
            return sorted(tables)

        try:
            return self._read_hms(read)
        except self._not_found() as exc:
            raise DatabaseNotExistException(database_name) from exc

    def get_table(self, identifier: Union[str, Identifier]):
        identifier = self._identifier(identifier)
        if self.catalog_options.contains(CoreOptions.SCAN_FALLBACK_BRANCH):
            raise ValueError(f"Unsupported CoreOption {CoreOptions.SCAN_FALLBACK_BRANCH}")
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
        path = self._location(identifier, hms_table)
        file_io = HiveReadOnlyFileIO(path, self.catalog_options, self._cache_manager)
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
        identifier = self._identifier(identifier)
        return self._location(identifier, self._hms_table(identifier))

    def get_table_schema(self, identifier: Union[str, Identifier]):
        return self.get_table(identifier).schema()

    def list_partitions_paged(self, identifier, max_results=None, page_token=None,
                              partition_name_pattern=None):
        from pypaimon.catalog.catalog_utils import list_partitions_from_file_system
        if partition_name_pattern is not None:
            raise NotImplementedError("Hive catalog does not support partition name patterns.")
        return list_partitions_from_file_system(self.get_table(identifier))

    create_database = _unsupported
    drop_database = _unsupported
    create_table = _unsupported
    drop_table = _unsupported
    alter_table = _unsupported
    load_snapshot = _unsupported
    commit_snapshot = _unsupported


class HiveReadOnlyTable(FileStoreTable):
    """Keep Hive catalog reads separate from unsupported writes."""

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

    def new_stream_read_builder(self):
        return _HiveStreamReadBuilder(self)


class _HiveStreamReadBuilder(StreamReadBuilder):
    with_consumer_id = _unsupported


class HiveReadOnlyFileIO(ResolvingFileIO):
    """Route reads through the table's FileIO and reject writes from metadata managers."""

    def __init__(self, path, options, cache):
        super().__init__(options)
        self._cache_manager = cache
        self._table_path = path
        self._resolving = options.get(CatalogOptions.RESOLVING_FILE_IO_ENABLED)

    def is_object_store(self) -> bool:
        return not _is_local_path(self._table_path) and urlparse(self._table_path).scheme not in ('hdfs', 'viewfs')

    def _get_fileio(self, path):
        return super()._get_fileio(path if self._resolving else self._table_path)

    def _create_fileio(self, path):
        return CachingFileIO.wrap_with_caching_if_needed(
            super()._create_fileio(path), self._options, self._cache_manager)

    new_output_stream = _unsupported
    try_to_write_atomic = _unsupported
    delete = _unsupported
    delete_quietly = _unsupported
    delete_files_quietly = _unsupported
    delete_directory_quietly = _unsupported
    mkdirs = _unsupported
    check_or_mkdirs = _unsupported
    rename = _unsupported
    write_file = _unsupported
    overwrite_file_utf8 = _unsupported
    copy_file = _unsupported
    copy_files = _unsupported
    write_parquet = _unsupported
    write_orc = _unsupported
    write_avro = _unsupported
    write_mosaic = _unsupported
    # OSS presigning can materialize a new object.
    create_blob_presigned_url = _unsupported
    _presign_video_clip = _unsupported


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
    def __init__(self, endpoint, timeout_ms):
        self.endpoint = endpoint
        self.timeout_ms = timeout_ms
        self.transport = None

    def __enter__(self):
        try:
            from pymetastore.hive_metastore import ThriftHiveMetastore
            from thrift.protocol import TBinaryProtocol
            from thrift.transport import TSocket, TTransport
        except ImportError as exc:
            raise ImportError(_HIVE_IMPORT_ERROR) from exc
        socket = TSocket.TSocket(*self.endpoint)
        socket.setTimeout(self.timeout_ms)
        self.transport = TTransport.TBufferedTransport(socket)
        try:
            self.transport.open()
        except BaseException:
            self.transport.close()
            raise
        protocol = TBinaryProtocol.TBinaryProtocol(self.transport)
        return ThriftHiveMetastore.Client(protocol)

    def __exit__(self, exc_type, exc_value, traceback):
        self.transport.close()
