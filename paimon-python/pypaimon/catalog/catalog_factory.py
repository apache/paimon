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

from typing import Dict

from pypaimon.catalog.catalog import Catalog
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.common.options import Options
from pypaimon.common.options.config import CatalogOptions


class CatalogFactory:
    # Custom registrations take precedence over either built-in backend.
    CATALOG_REGISTRY = {}

    @staticmethod
    def create(catalog_options: Dict) -> Catalog:
        return CatalogFactory._create(Options(catalog_options))

    @staticmethod
    def create_from_context(context: CatalogContext) -> Catalog:
        return CatalogFactory._create(context.options, context)

    @staticmethod
    def _create(options, context=None):
        metastore = options.get(CatalogOptions.METASTORE)
        if metastore not in CatalogFactory.CATALOG_REGISTRY and options.get(CatalogOptions.NATIVE_ENABLED):
            from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
            return RustCatalog.create(options)

        from pypaimon.execution.python.catalog.catalog_factory import create_catalog
        return create_catalog(options, context)
