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

"""Vector index queries delegated to the Rust reader."""

from pypaimon.globalindex.global_index_reader import _BatchVectorReader
from pypaimon.execution.native.read.native_search_plan import NativeScoredResult
from pypaimon.execution.common.vindex_input import VindexReaderResources, _filter_bytes
from pypaimon.execution.native.table import _options_to_native


def _native_reader_type():
    from pypaimon_rust.datafusion import VindexVectorGlobalIndexReader
    return VindexVectorGlobalIndexReader


def create_native_vindex_reader(file_io, index_path, io_metas, options=None):
    reader_type = _native_reader_type()
    return NativeVindexVectorGlobalIndexReader(file_io, index_path, io_metas, options, reader_type)


class NativeVindexVectorGlobalIndexReader(VindexReaderResources, _BatchVectorReader):
    """Rust owns vector validation, filtering, query options and scoring."""

    def __init__(self, file_io, index_path, io_metas, options, reader_type):
        super().__init__(file_io, index_path, io_metas, options)
        self._reader_type = reader_type

    def _create_reader(self, index_input, file_path):
        return self._reader_type(
            index_input, file_path, self._io_meta.file_size,
            _options_to_native(self._options))

    def _run_search(self, vectors, limit, include_row_ids, query_options):
        results = self._reader.search_scored(
            vectors, limit, filter_bytes=_filter_bytes(include_row_ids),
            options=_options_to_native(query_options or {}))
        return [NativeScoredResult(hit.to_global(0)) if hit is not None else None for hit in results]

    def vector_metric(self):
        self._ensure_loaded()
        return self._reader.metric()
