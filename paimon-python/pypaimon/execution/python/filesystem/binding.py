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

"""Describe an explicitly supplied Python FileIO without opening its storage."""

import os
from urllib.parse import urlsplit

from pypaimon.common.options.config import OssOptions
from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
from pypaimon.execution.python.filesystem.local_file_io import FuseLocalFileIO, LocalFileIO
from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO
from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO


# Custom subclasses cannot be reconstructed from properties without losing overrides.
_SCHEMA_FILE_IO = (LocalFileIO, PyArrowFileIO, ResolvingFileIO)


class PythonFileIOBinding:
    def __init__(self, file_io):
        self.file_io = file_io
        self.delegate = file_io._delegate if type(file_io) is CachingFileIO else file_io

    def is_local(self):
        return type(self.file_io) is LocalFileIO

    def supports_catalog(self, *, rest):
        from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
        kind = type(self.delegate)
        return kind in _SCHEMA_FILE_IO or kind is OssFileIO or (rest and kind is FuseLocalFileIO)

    def standalone_table(self, table, create):
        """A manually supplied FileIO can change credentials independently of the table."""
        if type(self.file_io) not in _SCHEMA_FILE_IO:
            from pypaimon.common.native_support import unsupported_native
            unsupported_native('this catalog or FileIO')
        properties = self.file_io.properties.to_map()
        storage = self.storage_identity(table.table_path, properties)
        if storage is None:
            return create(table, properties)
        identity = (self.file_io, table.identifier, table.table_path, storage)
        schema = table.table_schema
        if (table._native is not None and table._native_schema == (schema, schema.options)
                and getattr(table, '_standalone_binding', None) == (identity, properties)):
            return table._native
        properties = properties.copy()
        native = create(table, properties)
        table._native = native
        table._native_schema = (schema, schema.options.copy())
        table._standalone_binding = (identity, properties)
        return native

    def fuse_identifier(self, table, *, rest):
        if not isinstance(self.delegate, FuseLocalFileIO):
            return None
        if type(self.delegate) is not FuseLocalFileIO or not rest:
            raise RuntimeError('Native reads cannot reconstruct custom FUSE FileIO')
        loader = table.catalog_environment.catalog_loader
        return self.delegate._catalog_identifier(table, loader.context().options)

    def copied_fuse_uuid(self, table):
        """Recover the original REST table identity for a copied FUSE view."""
        try:
            source = self.fuse_identifier(table, rest=True)
        except (ValueError, RuntimeError):
            return None
        if table._native is not None and source == table._file_io_identifier and source != table.identifier:
            return table._native.uuid()

    @staticmethod
    def storage_identity(path, options):
        """Only local paths and explicitly credentialed OSS clients can be reused."""
        if os.path.isabs(path):
            return ()
        uri = urlsplit(path)
        if uri.scheme == 'file' and not uri.netloc and uri.path.startswith('/'):
            return ()
        if uri.scheme != 'oss' or not all(options.get(option.key()) for option in (
                OssOptions.OSS_ENDPOINT, OssOptions.OSS_ACCESS_KEY_ID, OssOptions.OSS_ACCESS_KEY_SECRET)):
            return None
        impl = str(options.get(OssOptions.OSS_IMPL.key(), 'legacy')).lower()
        if impl == 'jindo':
            return os.environ.get('JINDOSDK_LIBRARY_PATH'), os.environ.get('JINDOSDK_HOME')
        return () if impl in ('legacy', 'cpp') else None
