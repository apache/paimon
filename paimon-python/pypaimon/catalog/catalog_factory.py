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

from collections.abc import MutableMapping
from typing import Dict

from pypaimon.common.options import Options
from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.common.options.config import CatalogOptions


_NATIVE_CATALOGS = ("filesystem", "rest", "hive")


class _CatalogRegistry(MutableMapping):
    """Resolve built-in backends on lookup while exposing actual catalog classes."""

    def __init__(self):
        self._lazy = object()
        self._entries = dict.fromkeys(("filesystem", "jdbc", "rest", "hive"), self._lazy)

    def __getitem__(self, key):
        entry = self._entries[key]
        return self._builtin(key) if entry is self._lazy else entry

    @staticmethod
    def _builtin(key):
        if key == "filesystem":
            from pypaimon.execution.python.catalog.filesystem_catalog import FileSystemCatalog
            return FileSystemCatalog
        if key == "hive":
            from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
            return RustCatalog
        if key == "jdbc":
            from pypaimon.execution.python.catalog.jdbc_catalog import JdbcCatalog
            return JdbcCatalog
        from pypaimon.execution.python.catalog.rest_catalog import RESTCatalog
        return RESTCatalog

    def __setitem__(self, key, value):
        # Restoring the registry from a copy must also restore native selection.
        if key in _NATIVE_CATALOGS and value is self._builtin(key):
            value = self._lazy
        self._entries[key] = value

    def is_builtin(self, key):
        return self._entries[key] is self._lazy

    def __delitem__(self, key):
        del self._entries[key]

    def __contains__(self, key):
        return key in self._entries

    def __iter__(self):
        return iter(self._entries)

    def __len__(self):
        return len(self._entries)

    def copy(self):
        return dict(self)

    __copy__ = copy


class CatalogFactory:

    CATALOG_REGISTRY = _CatalogRegistry()

    @staticmethod
    def create(catalog_options: Dict) -> Catalog:
        return CatalogFactory._create(Options(catalog_options))

    @staticmethod
    def create_from_context(
            context: CatalogContext,
            config_required: bool = True
    ) -> Catalog:
        """Open a new catalog. Only the Python REST client uses config_required."""
        return CatalogFactory._create(context.options, context, config_required=config_required)

    @staticmethod
    def _create(options, context=None, config_required=True):
        registry = CatalogFactory.CATALOG_REGISTRY
        identifier = options.get(CatalogOptions.METASTORE)
        if identifier not in registry:
            raise ValueError(
                "Unknown catalog identifier: {}. Available types: {}".format(identifier, list(registry)))

        # Choose Rust before resolving a lazy Python catalog class. Custom
        # registrations always use their own constructors.
        if (identifier in _NATIVE_CATALOGS and registry.is_builtin(identifier)
                and options.get(CatalogOptions.NATIVE_ENABLED)):
            from pypaimon.common.native_support import unsupported_native
            from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
            from pypaimon.execution.native.runtime import native_runtime_available
            if not native_runtime_available():
                unsupported_native('pypaimon-rust is unavailable')
            context = context or CatalogContext.create_from_options(options)
            return RustCatalog.create(context)

        if identifier == "hive" and registry.is_builtin(identifier):
            raise NotImplementedError("Hive catalog requires native.enabled=true.")

        catalog_class = registry[identifier]
        if context is None:
            if identifier in ("rest", "jdbc"):
                return catalog_class(CatalogContext.create_from_options(options))
            return catalog_class(options)
        if identifier == "filesystem":
            return catalog_class(options, context)
        if identifier == "rest":
            return catalog_class(context, config_required=config_required)
        return catalog_class(context)
