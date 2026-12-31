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

"""Public vector index reader with lazy index loading."""

from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.options import Options
from pypaimon.globalindex.global_index_reader import _BatchVectorReader
from pypaimon.globalindex.global_index_meta import range_vector_index_file


class VindexVectorGlobalIndexReader(_BatchVectorReader):
    """Query a vindex file using the configured native.enabled setting."""

    def __init__(self, file_io, index_path, io_metas, options=None):
        from pypaimon.execution.common.vindex_reader import LazyVindexReader

        self._file_io = file_io
        self._index_path = index_path
        self._io_meta = range_vector_index_file(io_metas)
        self._options = dict(options or {})
        self._native = Options(self._options).get(CatalogOptions.NATIVE_ENABLED)
        self._options.pop(CatalogOptions.NATIVE_ENABLED.key(), None)
        self._handle = LazyVindexReader()

    def _create_backend(self):
        args = self._file_io, self._index_path, [self._io_meta], self._options
        if self._native:
            from pypaimon.execution.native.read.vindex_reader import create_native_vindex_reader
            return create_native_vindex_reader(*args)
        from pypaimon.execution.python.globalindex.vindex.vindex_vector_global_index_reader import (
            PythonVindexVectorGlobalIndexReader,
        )
        return PythonVindexVectorGlobalIndexReader(*args)

    def _ensure_loaded(self):
        self._handle.load(self._create_backend)

    def _run_search(self, vectors, limit, include_row_ids, query_options):
        return self._handle.backend._run_search(vectors, limit, include_row_ids, query_options)

    def vector_metric(self):
        self._ensure_loaded()
        return self._handle.backend.vector_metric()

    @property
    def _reader(self):
        return getattr(self._handle.backend, '_reader', None)

    @property
    def _index_input(self):
        return getattr(self._handle.backend, '_index_input', None)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        from pypaimon.common.read_support import close_read_source
        close_read_source(self, exc_val)

    def close(self):
        self._handle.close()
