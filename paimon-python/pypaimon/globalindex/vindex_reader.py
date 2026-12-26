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

import threading

from pypaimon.common.native_support import require_native
from pypaimon.common.options.config import CatalogOptions
from pypaimon.common.options.options import Options
from pypaimon.globalindex.global_index_reader import GlobalIndexReader, _completed_future
from pypaimon.globalindex.global_index_meta import range_vector_index_file


class VindexVectorGlobalIndexReader(GlobalIndexReader):
    """Query a vindex file using the configured native.enabled setting."""

    def __init__(self, file_io, index_path, io_metas, options=None):
        self._file_io = file_io
        self._index_path = index_path
        self._io_meta = range_vector_index_file(io_metas)
        self._options = dict(options or {})
        self._native = Options(self._options).get(CatalogOptions.NATIVE_ENABLED)
        self._options.pop(CatalogOptions.NATIVE_ENABLED.key(), None)
        self._backend = None
        self._load_lock = threading.RLock()
        self._generation = 0

    def visit_vector_search(self, vector_search):
        results = self._run_search(
            [vector_search.vector],
            vector_search.limit,
            vector_search.include_row_ids,
            vector_search.options,
        )
        return _completed_future(results[0])

    def visit_batch_vector_search(self, batch_vector_search):
        results = self._run_search(
            batch_vector_search.vectors,
            batch_vector_search.limit,
            batch_vector_search.include_row_ids,
            batch_vector_search.options,
        )
        return _completed_future(results)

    def _ensure_loaded(self):
        if self._backend is not None:
            return
        with self._load_lock:
            if self._backend is not None:
                return
            generation = self._generation
            args = self._file_io, self._index_path, [self._io_meta], self._options
            if self._native:
                from pypaimon.execution.native.read.vindex_reader import create_native_vindex_reader
                reader = require_native(create_native_vindex_reader(*args), 'Vindex reader')
            else:
                from pypaimon.execution.python.globalindex.vindex.vindex_vector_global_index_reader import (
                    PythonVindexVectorGlobalIndexReader,
                )
                reader = PythonVindexVectorGlobalIndexReader(*args)
            # FileIO initialization can reenter the public reader's close().
            # Its candidate must then be released instead of being published.
            if generation == self._generation:
                reader._ensure_loaded()
            if generation != self._generation:
                cancelled = RuntimeError('Vector index reader closed during initialization')
                try:
                    reader.close()
                except BaseException as error:
                    raise cancelled from error
                raise cancelled
            self._backend = reader

    def _run_search(self, vectors, limit, include_row_ids, query_options):
        if include_row_ids is not None and include_row_ids.is_empty():
            return [None] * len(vectors)
        self._ensure_loaded()
        return self._backend._run_search(vectors, limit, include_row_ids, query_options)

    def vector_metric(self):
        self._ensure_loaded()
        return self._backend.vector_metric()

    @property
    def _reader(self):
        return None if self._backend is None else self._backend._reader

    @property
    def _index_input(self):
        return None if self._backend is None else self._backend._index_input

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def close(self):
        with self._load_lock:
            self._generation += 1
            reader, self._backend = self._backend, None
        if reader is not None:
            reader.close()
