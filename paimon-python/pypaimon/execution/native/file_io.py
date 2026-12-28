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

import os
from types import SimpleNamespace

from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.filesystem.token_file_io import TokenFileIO


class TableFileIO(TokenFileIO):
    """Use the bound Rust table for reads and storage metadata.

    Only explicit Python filesystem operations such as presigning need
    an SDK-specific client. They share the table's refreshing token.
    """

    def __init__(self, table, options):
        self.table = table
        self.path = table.location()
        self.properties = options

    def _file_io_with_token(self, minimum_validity_millis=0):
        data = self.table._storage_token(minimum_validity_millis)
        options = self.properties
        token = None
        if data is not None:
            values, expiry = data
            token = SimpleNamespace(expire_at_millis=expiry)
            if minimum_validity_millis and not self._has_remaining_lifetime(token, minimum_validity_millis):
                raise ValueError("Requested URL validity exceeds the remaining REST credential lifetime.")
            options = Options({**options.to_map(), **values})
        return FileIO.get(self.path, options), token

    def new_input_stream(self, path):
        from pypaimon.table.row.blob import BlobDescriptor
        return self.table.open_blob(BlobDescriptor(str(path), 0, -1).serialize())

    def get_file_status(self, path):
        status = self.table.file_status(str(path))
        if status is None:
            raise FileNotFoundError(path)
        return _status(status)

    def list_status(self, path):
        return [_status(status) for status in self.table.list_status(str(path))]

    def exists(self, path):
        return self.table.file_status(str(path)) is not None

    @property
    def uri_reader_factory(self):
        from pypaimon.common.uri_reader import UriReaderFactory
        return UriReaderFactory(self.properties)

    @property
    def filesystem(self):
        return self.file_io().filesystem


def _status(item):
    from pyarrow.fs import FileType
    path, directory, size, modified = item
    return SimpleNamespace(path=path, original_path=path, base_name=os.path.basename(path),
                           type=FileType.Directory if directory else FileType.File,
                           size=None if directory else size, mtime_ns=modified,
                           mtime=None if modified is None else modified / 1e9)
