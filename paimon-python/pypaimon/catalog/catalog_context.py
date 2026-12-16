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

from pypaimon.common.blob_index_cache import BlobIndexCache
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions


class CatalogContext:
    def __init__(self, options: Options, hadoop_conf, prefer_loader,
                 fallback_io_loader, blob_index_cache=None):
        if isinstance(options, dict):
            options = Options(options)
        self.options = options
        self.blob_index_cache = blob_index_cache
        if self.blob_index_cache is None:
            self.blob_index_cache = BlobIndexCache(
                options.get(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE))
        self.hadoop_conf = hadoop_conf
        self.prefer_io_loader = prefer_loader
        self.fallback_io_loader = fallback_io_loader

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
        if isinstance(options, dict):
            options = Options(options)
        if options is self.options:
            return self
        max_size = options.get(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE).get_bytes()
        cache = (
            self.blob_index_cache
            if self.blob_index_cache.max_size_bytes == max_size
            else None
        )
        return CatalogContext(
            options,
            self.hadoop_conf,
            self.prefer_io_loader,
            self.fallback_io_loader,
            cache,
        )

    def native_catalog_enabled(self):
        return self.options is not None and self.options.get(CatalogOptions.NATIVE_ENABLED)

    def native_catalog(self, metastore, options=None):
        """Resolve lazily so catalog construction also works without the extension."""
        if not self.native_catalog_enabled():
            return None
        from pypaimon.catalog.native_catalog import native_catalog
        return native_catalog(self, metastore, options)
