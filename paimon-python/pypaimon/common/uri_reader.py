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

import io
from abc import ABC, abstractmethod
from dataclasses import dataclass
from threading import Lock
from typing import Any, Optional, Union
from urllib.parse import urlparse, ParseResult

import requests
from cachetools import LRUCache

from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions


class UriReader(ABC):
    @classmethod
    def from_http(cls) -> 'HttpUriReader':
        return HttpUriReader()

    @classmethod
    def from_file(cls, file_io: Any) -> 'FileUriReader':
        return FileUriReader(file_io)

    @classmethod
    def get_file_path(cls, uri: str):
        parsed_uri = urlparse(uri)
        if parsed_uri.scheme == 'file':
            return parsed_uri.path
        elif parsed_uri.scheme and parsed_uri.scheme != '':
            return f"{parsed_uri.netloc}{parsed_uri.path}"
        else:
            return uri

    @abstractmethod
    def new_input_stream(self, uri: str):
        pass


class FileUriReader(UriReader):

    def __init__(self, file_io: Any):
        self._file_io = file_io

    @property
    def file_io(self) -> Any:
        return self._file_io

    def new_input_stream(self, uri: str):
        try:
            return self._file_io.new_input_stream(uri)
        except Exception as e:
            raise IOError(f"Failed to read file {uri}: {e}")


class HttpUriReader(UriReader):

    def new_input_stream(self, uri: str):
        try:
            response = requests.get(uri)
            if response.status_code != 200:
                raise RuntimeError(f"Failed to read HTTP URI {uri} status code {response.status_code}")
            return io.BytesIO(response.content)
        except Exception as e:
            raise RuntimeError(f"Failed to read HTTP URI {uri}: {e}")


@dataclass(frozen=True)
class UriKey:
    scheme: Optional[str]
    authority: Optional[str]


class UriReaderFactory:

    def __init__(self, catalog_options: Union[Options, dict]) -> None:
        self.catalog_options = catalog_options if isinstance(catalog_options, Options) else Options(catalog_options)
        self._file_reader = None
        self._lock = Lock()
        # FileIOs created by this factory. Do not close them on LRU eviction:
        # live BlobRefs may still hold the corresponding UriReader.
        self._owned_file_ios = []
        self._readers = LRUCache(CatalogOptions.BLOB_FILE_IO_DEFAULT_CACHE_SIZE)

    @staticmethod
    def from_file_io(file_io: Any) -> 'UriReaderFactory':
        """Reuse the supplied FileIO for non-HTTP URIs without taking ownership of close()."""
        factory = UriReaderFactory({})
        factory._file_reader = UriReader.from_file(file_io)
        return factory

    def create(self, input_uri: str) -> UriReader:
        try:
            parsed_uri = urlparse(input_uri)
        except Exception as e:
            raise ValueError(f"Invalid URI: {input_uri}") from e

        if self._file_reader is not None and parsed_uri.scheme not in ('http', 'https'):
            return self._file_reader
        key = UriKey(parsed_uri.scheme, parsed_uri.netloc or None)
        # Cache hits also update the LRU order.
        with self._lock:
            reader = self._readers.get(key)
            if reader is None:
                reader = self._new_reader(parsed_uri)
                self._readers[key] = reader
            return reader

    def _new_reader(self, parsed_uri: ParseResult) -> UriReader:
        if parsed_uri.scheme in ('http', 'https'):
            return UriReader.from_http()
        try:
            # Import FileIO here to avoid circular imports
            from pypaimon.common.file_io import FileIO
            uri_string = parsed_uri.geturl()
            file_io = FileIO.get(uri_string, self.catalog_options)
            self._owned_file_ios.append(file_io)
            return UriReader.from_file(file_io)
        except Exception as e:
            raise RuntimeError(f"Failed to create reader for URI {parsed_uri.geturl()}") from e

    def clear_cache(self) -> None:
        with self._lock:
            file_ios, self._owned_file_ios = self._owned_file_ios, []
            self._readers.clear()
        first_error = None
        for file_io in file_ios:
            try:
                file_io.close()
            except Exception as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    def close(self) -> None:
        self.clear_cache()

    def get_cache_size(self) -> int:
        with self._lock:
            return len(self._readers)

    def __getstate__(self):
        return {'catalog_options': self.catalog_options, '_file_reader': self._file_reader}

    def __setstate__(self, state):
        self.__init__(state['catalog_options'])
        self._file_reader = state.get('_file_reader')
