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

from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.execution.python.common.options import CatalogOptions
from pypaimon.execution.python.common.blob_index_cache import BlobIndexCache


class PythonCatalogContext(CatalogContext):
    """Share parsed BLOB indexes across a Python catalog and its dependency reads."""

    def __init__(self, options, parent=None):
        super().__init__(options)
        size = self.options.get(CatalogOptions.CACHE_BLOB_INDEX_MAX_SIZE)
        cache = getattr(parent, 'blob_index_cache', None)
        if cache is None or cache.max_size_bytes != size.get_bytes():
            cache = BlobIndexCache(size)
        self.blob_index_cache = cache

    @classmethod
    def from_context(cls, context):
        return context if isinstance(context, cls) else cls(context.options)
