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
from pypaimon.catalog.filesystem_catalog import FileSystemCatalog
from pypaimon.common.options.config import CatalogOptions


class _CatalogRegistry(MutableMapping):
    """Resolve built-in backends on lookup while exposing actual catalog classes."""

    def __init__(self):
        self._lazy = object()
        self._entries = {"filesystem": FileSystemCatalog, "jdbc": self._lazy, "rest": self._lazy}

    def __getitem__(self, key):
        entry = self._entries[key]
        if entry is not self._lazy:
            return entry
        if key == "jdbc":
            from pypaimon.catalog.jdbc_catalog import JdbcCatalog
            return JdbcCatalog
        from pypaimon.catalog.rest.rest_catalog import RESTCatalog
        return RESTCatalog

    def __setitem__(self, key, value):
        self._entries[key] = value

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
        identifier = catalog_options.get(CatalogOptions.METASTORE.key(), "filesystem")
        catalog_class = CatalogFactory.CATALOG_REGISTRY.get(identifier)
        if catalog_class is None:
            raise ValueError("Unknown catalog identifier: {}. "
                             "Available types: {}".format(identifier, list(CatalogFactory.CATALOG_REGISTRY.keys())))
        if identifier in ("jdbc", "rest"):
            return catalog_class(CatalogContext.create_from_options(Options(catalog_options)))
        return catalog_class(Options(catalog_options))

    @staticmethod
    def create_from_context(
            context: CatalogContext,
            config_required: bool = True
    ) -> Catalog:
        identifier = context.options.get(CatalogOptions.METASTORE)
        catalog_class = CatalogFactory.CATALOG_REGISTRY.get(identifier)
        if catalog_class is None:
            raise ValueError(
                "Unknown catalog identifier: {}. Available types: {}".format(
                    identifier, list(CatalogFactory.CATALOG_REGISTRY.keys())))
        if identifier == "filesystem":
            return catalog_class(context.options, context)
        if identifier == "rest":
            return catalog_class(context, config_required=config_required)
        return catalog_class(context)
