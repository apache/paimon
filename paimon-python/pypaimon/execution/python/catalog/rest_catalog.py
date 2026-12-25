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

from contextlib import closing
from copy import deepcopy
from typing import Any, Callable, Dict, List, Optional, Union

from pypaimon.api.api_response import PagedList, Partition
from pypaimon.api.rest_api import RESTApi
from pypaimon.api.rest_exception import NoSuchResourceException, ForbiddenException, NotImplementedException
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.catalog.catalog_exception import TableNotExistException, TableNoPermissionException
from pypaimon.catalog.rest.abstract_rest_catalog import AbstractRESTCatalog
from pypaimon.catalog.rest.table_metadata import TableMetadata
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table import table_factory
from pypaimon.table.format.format_table import FormatTable, Format
from pypaimon.table.iceberg.iceberg_table import IcebergTable
from pypaimon.table.object.object_table import ObjectTable
from pypaimon.table.table import Table


FORMAT_TABLE_TYPE = "format-table"
ICEBERG_TABLE_TYPE = "iceberg-table"
OBJECT_TABLE_TYPE = "object-table"


class RESTCatalog(AbstractRESTCatalog):
    def __init__(self, context: CatalogContext, config_required: Optional[bool] = True):
        api = RESTApi(context.options, config_required)
        super().__init__(context.with_options(api.options), api)

    def catalog_loader(self):
        """
        Create and return a RESTCatalogLoader for this catalog.

        Returns:
            A RESTCatalogLoader instance configured with this catalog's context
        """
        from pypaimon.catalog.rest.rest_catalog_loader import RESTCatalogLoader
        return RESTCatalogLoader(self.context)

    def _create_table(self, identifier, schema):
        if schema is not None:
            schema = self._infer_schema_if_external_paimon_table(schema)
        self.rest_api.create_table(identifier, schema)

    def _infer_schema_if_external_paimon_table(self, schema: Schema) -> Schema:
        table_type = schema.options.get(CoreOptions.TYPE.key(), 'table').strip().lower()
        path = schema.options.get(CoreOptions.PATH.key())
        if table_type != 'table' or path is None:
            return schema

        latest = SchemaManager(self.file_io_from_options(path), path).latest()
        if latest is None:
            return schema

        existing = deepcopy(latest).to_schema()
        SchemaManager.check_schema_for_external_table(existing, schema)
        if schema.options.get(self.OWNER_PROP) is not None:
            existing.options[self.OWNER_PROP] = schema.options[self.OWNER_PROP]
        existing.options[CoreOptions.PATH.key()] = path
        return existing

    def drop_partitions(
        self,
        identifier: Union[str, Identifier],
        partitions: List[Dict[str, str]],
    ) -> None:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        if not partitions:
            raise ValueError("Partitions list cannot be empty.")
        table = self.get_table(identifier)
        try:
            with closing(table.new_batch_write_builder().new_commit()) as commit:
                commit.truncate_partitions(partitions)
        except NotImplementedError as error:
            raise ValueError(
                f"drop_partitions is not supported for table type '{type(table).__name__}'."
            ) from error

    def list_partitions_paged(
            self,
            identifier: Union[str, Identifier],
            max_results: Optional[int] = None,
            page_token: Optional[str] = None,
            partition_name_pattern: Optional[str] = None,
    ) -> PagedList[Partition]:
        if not isinstance(identifier, Identifier):
            identifier = Identifier.from_string(identifier)
        try:
            return self.rest_api.list_partitions_paged(
                identifier,
                max_results,
                page_token,
                partition_name_pattern
            )
        except NoSuchResourceException as e:
            raise TableNotExistException(identifier) from e
        except ForbiddenException as e:
            raise TableNoPermissionException(identifier) from e
        except NotImplementedException as unsupported:
            # The local fallback reads manifests. Preserve the server error for
            # tables without this metadata and propagate actual storage errors.
            from pypaimon.catalog.catalog_utils import list_partitions_from_file_system

            table = self.get_table(identifier)
            try:
                table.metadata_reader()
            except NotImplementedError:
                raise unsupported from None
            return list_partitions_from_file_system(table)

    def load_table(self,
                   identifier: Identifier,
                   internal_file_io: Callable[[str], Any],
                   external_file_io: Callable[[str], Any],
                   metadata_loader: Callable[[Identifier], TableMetadata],
                   ) -> Table:
        metadata = metadata_loader(identifier)
        schema = metadata.schema
        table_type = schema.options.get(CoreOptions.TYPE.key(), "").strip().lower()
        if table_type == FORMAT_TABLE_TYPE:
            return self._create_format_table(identifier, metadata, internal_file_io, external_file_io)
        data_file_io = external_file_io if metadata.is_external else internal_file_io
        if table_type == ICEBERG_TABLE_TYPE:
            return self._create_iceberg_table(identifier, metadata, data_file_io)
        if table_type == OBJECT_TABLE_TYPE:
            return self._create_object_table(identifier, metadata, data_file_io)
        catalog_env = CatalogEnvironment(
            identifier=identifier,
            uuid=metadata.uuid,
            catalog_loader=None if metadata.is_external else self.catalog_loader(),
            supports_version_management=True,
            rest_table_response=getattr(metadata, 'rest_table_response', None),
            catalog_context=self.context
        )
        # Use the path from server response directly (do not trim scheme)
        table_path = schema.options.get(CoreOptions.PATH.key())
        table = self.create(data_file_io(table_path),
                            table_path,
                            schema,
                            catalog_env)
        return table

    def _create_format_table(self,
                             identifier: Identifier,
                             metadata: TableMetadata,
                             internal_file_io: Callable[[str], Any],
                             external_file_io: Callable[[str], Any],
                             ) -> FormatTable:
        schema = metadata.schema
        location = schema.options.get(CoreOptions.PATH.key())
        if not location:
            raise ValueError("Format table schema must have path option")
        data_file_io = external_file_io if metadata.is_external else internal_file_io
        file_io = data_file_io(location)
        file_format = schema.options.get(CoreOptions.FILE_FORMAT.key(), "parquet")
        fmt = Format.parse(file_format)
        return FormatTable(
            file_io=file_io,
            identifier=identifier,
            table_schema=schema,
            location=location,
            format=fmt,
            options=dict(schema.options),
            comment=schema.comment,
            uuid=metadata.uuid,
        )

    def _create_iceberg_table(self,
                              identifier: Identifier,
                              metadata: TableMetadata,
                              file_io: Callable[[str], Any],
                              ) -> IcebergTable:
        schema = metadata.schema
        location = schema.options.get(CoreOptions.PATH.key())
        file_io = file_io(location)
        return IcebergTable(
            file_io=file_io,
            identifier=identifier,
            table_schema=schema,
            location=location,
            options=dict(schema.options),
            comment=schema.comment,
            uuid=metadata.uuid,
        )

    def _create_object_table(self,
                             identifier: Identifier,
                             metadata: TableMetadata,
                             file_io: Callable[[str], Any],
                             ) -> ObjectTable:
        schema = metadata.schema
        location = schema.options.get(CoreOptions.PATH.key())
        file_io = file_io(location)
        return ObjectTable(
            file_io=file_io,
            identifier=identifier,
            table_schema=schema,
            location=location,
            options=dict(schema.options),
            comment=schema.comment,
            uuid=metadata.uuid,
        )

    @staticmethod
    def create(file_io: FileIO,
               table_path: str,
               table_schema: TableSchema,
               catalog_environment: CatalogEnvironment
               ) -> Table:
        """Create a table with dynamic options and a catalog environment."""
        return table_factory.create_table(
            file_io, catalog_environment.identifier, table_path, table_schema, catalog_environment)
