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

"""Rust catalogs selected once by CatalogFactory and shared by table loaders."""

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.catalog.native_catalog import (
    _ProcessLocalHandles, _options_to_native, native_filesystem_path, native_filesystem_supported,
)
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions


class RustCatalogLoader(CatalogLoader):
    """Carry resolved catalog options to workers without serializing clients or locks."""

    def __init__(self, context, config_required):
        self.metastore = context.options.get(CatalogOptions.METASTORE)
        self._context = context
        self._handles = _ProcessLocalHandles()
        if self.metastore == 'rest' and config_required:
            from pypaimon_rust.datafusion import PaimonCatalog
            catalog = PaimonCatalog(self._options(), config_required=True)
            self._context = context.with_options(Options(catalog.rest_options()))
            options = self._options()
            self._handles.get_or_create(options, lambda: catalog, variant=tuple(sorted(options.items())))

    def context(self):
        return self._context

    def _options(self):
        options = _options_to_native(self._context.options.to_map())
        options['metastore'] = self.metastore
        return options

    def native_catalog(self, options=None):
        properties = self._options()
        effective = dict(properties if options is None else options, metastore=self.metastore)
        if self.metastore == 'filesystem':
            effective['warehouse'] = native_filesystem_path(effective['warehouse'])

        def create():
            from pypaimon_rust.datafusion import PaimonCatalog
            return PaimonCatalog(effective, config_required=False)

        # Read-only and writable OSS implementations need distinct clients.
        return self._handles.get_or_create(properties, create, variant=tuple(sorted(effective.items())))

    def load(self):
        if self.metastore == 'rest':
            from pypaimon.execution.native.rest_catalog import RustRESTCatalog
            return RustRESTCatalog(self)
        from pypaimon.catalog.rust_filesystem_catalog import RustFileSystemCatalog
        return RustFileSystemCatalog(self)


class RustCatalog(Catalog):
    """Common lifetime for the filesystem and REST bindings of PaimonCatalog."""

    def __init__(self, loader):
        self._loader = loader
        self.context = loader.context()
        loader.native_catalog()

    @property
    def _native(self):
        return self._loader.native_catalog()

    @staticmethod
    def try_create(context, config_required=True):
        if context.options.get(CatalogOptions.METASTORE) == 'filesystem':
            warehouse = context.options.get(CatalogOptions.WAREHOUSE)
            if not warehouse or not native_filesystem_supported(warehouse):
                return None
        try:
            from pypaimon_rust.datafusion import PaimonCatalog  # noqa: F401
        except ImportError:
            return None
        return RustCatalogLoader(context, config_required).load()

    def catalog_loader(self):
        return self._loader

    def __reduce__(self):
        return self._loader.load, ()
