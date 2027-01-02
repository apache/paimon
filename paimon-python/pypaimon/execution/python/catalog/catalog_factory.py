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
from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.common.options.config import CatalogOptions


def create_catalog(options, context=None):
    if context is not None:
        return create_from_context(context)
    metastore = options.get(CatalogOptions.METASTORE)
    catalog = _catalog_class(metastore)
    if metastore in ("rest", "jdbc"):
        return catalog(CatalogContext(options))
    return catalog(options)


def create_from_context(context, config_required=True):
    """Dependency reads reuse the Python catalog's resolved REST options."""
    metastore = context.options.get(CatalogOptions.METASTORE)
    catalog = _catalog_class(metastore)
    if metastore == "filesystem":
        return catalog(context.options, context)
    if metastore == "rest":
        return catalog(context, config_required=config_required)
    return catalog(context)


def _catalog_class(metastore):
    registry = CatalogFactory.CATALOG_REGISTRY
    if metastore in registry:
        return registry[metastore]
    if metastore == "filesystem":
        from pypaimon.execution.python.catalog.filesystem_catalog import FileSystemCatalog
        return FileSystemCatalog
    if metastore == "rest":
        from pypaimon.execution.python.catalog.rest_catalog import RESTCatalog
        return RESTCatalog
    if metastore == "jdbc":
        from pypaimon.execution.python.catalog.jdbc_catalog import JdbcCatalog
        return JdbcCatalog
    if metastore == "hive":
        raise NotImplementedError("Hive catalog requires native.enabled=true.")

    available = ["filesystem", "jdbc", "rest", "hive"]
    available.extend(name for name in registry if name not in available)
    raise ValueError("Unknown catalog identifier: {}. Available types: {}".format(metastore, available))
