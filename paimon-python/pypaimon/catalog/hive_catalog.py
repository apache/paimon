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
from pypaimon.common.time_utils import parse_duration
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.filesystem.resolving_file_io import ResolvingFileIO
from pypaimon.read.stream_read_builder import StreamReadBuilder
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.table.file_store_table import FileStoreTable


_INPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonInputFormat"
_OUTPUT_FORMAT = "org.apache.paimon.hive.mapred.PaimonOutputFormat"
_LOCATION_PROPERTY = "paimon_location"
_SOCKET_TIMEOUT = "hive.metastore.client.socket.timeout"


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
        timeout = str(catalog_options.to_map().get(_SOCKET_TIMEOUT, "60s")).strip()
        self._socket_timeout_ms = int(timeout) * 1000 if timeout.isdigit() else parse_duration(timeout)
        if self._socket_timeout_ms <= 0:
            raise ValueError("Hive Metastore socket timeout must be positive")
        self._cache_manager = CachingFileIO.create_cache_manager(catalog_options)

    def _metastore(self, endpoint):
        return _MetastoreConnection(endpoint, self._socket_timeout_ms)

    def _read_hms(self, operation):
        from thrift.transport.TTransport import TTransportException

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
            table = self._read_hms(lambda hms: hms.get_table(
                identifier.get_database_name(), identifier.get_table_name()))
        except self._not_found() as exc:
            raise TableNotExistException(identifier) from exc
        if not self._is_paimon(table):
            raise TableNotExistException(identifier)
        return table

    def _location(self, identifier: Identifier, table) -> str:
        properties = table.parameters or {}
        location = (properties.get(_LOCATION_PROPERTY)
                    if str(self.catalog_options.to_map().get("location-in-properties", "false")).lower() == "true"
                    else None)
        location = location or (table.sd.location if table.sd else None)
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
        if database.locationUri is not None:
            options[Catalog.DB_LOCATION_PROP] = database.locationUri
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
        if self.catalog_options.get(CatalogOptions.RESOLVING_FILE_IO_ENABLED):
            file_io = _HiveResolvingFileIO(self.catalog_options, self._cache_manager)
        else:
            file_io = _hive_file_io(path, self.catalog_options, self._cache_manager)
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

    def _copy_with_schema(self, schema, identifier, catalog_environment):
        return HiveReadOnlyTable(
            self.file_io, identifier, self.table_path, schema, catalog_environment)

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

    def new_stream_read_builder(self):
        return _HiveStreamReadBuilder(self)


class _HiveStreamReadBuilder(StreamReadBuilder):
    def with_consumer_id(self, consumer_id):
        raise NotImplementedError("PyPaimon Hive catalog is read-only")


class _ReadOnlyOperations:
    @staticmethod
    def _unsupported(*args, **kwargs):
        raise NotImplementedError("PyPaimon Hive catalog is read-only")

    new_output_stream = _unsupported
    try_to_write_atomic = _unsupported
    delete = _unsupported
    delete_quietly = _unsupported
    delete_files_quietly = _unsupported
    delete_directory_quietly = _unsupported
    mkdirs = _unsupported
    rename = _unsupported
    write_file = _unsupported
    overwrite_file_utf8 = _unsupported
    copy_file = _unsupported
    copy_files = _unsupported
    write_parquet = _unsupported
    write_orc = _unsupported
    write_avro = _unsupported
    write_mosaic = _unsupported


def _hive_file_io(path, options, cache):
    return HiveReadOnlyFileIO(CachingFileIO.wrap_with_caching_if_needed(
        FileIO.get(path, options), options, cache))


class _HiveResolvingFileIO(_ReadOnlyOperations, ResolvingFileIO):
    def __init__(self, options, cache):
        super().__init__(options)
        self._cache_manager = cache

    def _create_fileio(self, path: str) -> FileIO:
        return _hive_file_io(path, self._options, self._cache_manager)


class HiveReadOnlyFileIO(_ReadOnlyOperations, FileIO):
    """Prevent managers reached through a Hive table from modifying its files."""

    def __init__(self, delegate: FileIO):
        self._delegate = delegate

    def __getstate__(self):
        return self.__dict__.copy()

    def __getattr__(self, name):
        delegate = self.__dict__.get('_delegate')
        if delegate is None:
            raise AttributeError(name)
        return getattr(delegate, name)

    def new_input_stream(self, path):
        return self._delegate.new_input_stream(path)

    def get_file_status(self, path):
        return self._delegate.get_file_status(path)

    def list_status(self, path):
        return self._delegate.list_status(path)

    def exists(self, path):
        return self._delegate.exists(path)

    def get_file_size(self, path):
        return self._delegate.get_file_size(path)

    def to_filesystem_path(self, path):
        return self._delegate.to_filesystem_path(path)

    def create_blob_presigned_url(self, *args, **kwargs):
        return self._delegate.create_blob_presigned_url(*args, **kwargs)

    def _presign_video_clip(self, *args, **kwargs):
        return self._delegate._presign_video_clip(*args, **kwargs)

    def close(self):
        return self._delegate.close()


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
            raise ImportError("Hive catalog requires 'pypaimon[hive]'") from exc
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
