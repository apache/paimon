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

from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions


class CatalogContext:
    def __init__(self, options: Options, hadoop_conf, prefer_loader,
                 fallback_io_loader, blob_index_cache=None):
        if isinstance(options, dict):
            options = Options(options)
        self.options = options
        self._cache_size = options.get(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE)
        self._cache = {} if blob_index_cache is None else {'index': blob_index_cache}
        self.hadoop_conf = hadoop_conf
        self.prefer_io_loader = prefer_loader
        self.fallback_io_loader = fallback_io_loader

    def __setstate__(self, state):
        if 'blob_index_cache' in state:
            state['_cache'] = {'index': state.pop('blob_index_cache')}
            state['_cache_size'] = state['options'].get(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE)
        self.__dict__.update(state)

    @property
    def blob_index_cache(self):
        if 'index' not in self._cache:
            from pypaimon.execution.python.common.blob_index_cache import BlobIndexCache
            return self._cache.setdefault('index', BlobIndexCache(self._cache_size))
        return self._cache['index']

    @blob_index_cache.setter
    def blob_index_cache(self, cache):
        self._cache = {'index': cache}

    @staticmethod
    def create(options: Options, hadoop_conf, prefer_loader, fallback_io_loader,
               blob_index_cache=None):
        return CatalogContext(
            options,
            hadoop_conf,
            prefer_loader,
            fallback_io_loader,
            blob_index_cache,
        )

    @staticmethod
    def create_from_options(options: Options):
        return CatalogContext(options, None, None, None)

    def with_options(self, options: Options):
        context = CatalogContext(options, self.hadoop_conf, self.prefer_io_loader, self.fallback_io_loader)
        cache = self._cache.get('index')
        size = cache.max_size_bytes if cache is not None else self._cache_size.get_bytes()
        if size == context._cache_size.get_bytes():
            # Copies made before the first Python read share the same lazy cache.
            context._cache = self._cache
        return context
