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

import sys

from pypaimon.common.options.config_option import ConfigOption


class CatalogOptions:
    NATIVE_ENABLED = ConfigOption(
        "native.enabled", bool, default_value=sys.version_info >= (3, 10),
        description=(
            "Use Rust for the catalog, table metadata, planning, reads, writes and commits. Unsupported "
            "operations fail."))
    METASTORE = ConfigOption("metastore", str, default_value="filesystem", description="Metastore type")
    WAREHOUSE = ConfigOption("warehouse", str, description="Warehouse path")
    DATA_TOKEN_ENABLED = ConfigOption(
        "data-token.enabled", bool, default_value=False,
        description="Enable data token")
    BLOB_FILE_IO_DEFAULT_CACHE_SIZE = 2 ** 31 - 1


class FuseOptions:
    """FUSE configuration options."""

    FUSE_ENABLED = ConfigOption(
        "fuse.enabled", bool, default_value=False,
        description="Whether to enable FUSE local path mapping")
