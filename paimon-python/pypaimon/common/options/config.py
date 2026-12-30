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

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.config_option import ConfigOption


class CatalogOptions:
    NATIVE_ENABLED = ConfigOption(
        "native.enabled", bool, default_value=sys.version_info >= (3, 10),
        description=(
            "Use Rust for the catalog, table metadata, planning, reads, writes and commits. Unsupported "
            "operations fail."))
    CACHE_BLOB_INDEX_MAX_SIZE = ConfigOption(
        "cache.blob-index.max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(64),
        description="Maximum estimated Python BLOB index cache size per catalog.")

    URI = ConfigOption("uri", str, description="Catalog URI")
    METASTORE = ConfigOption("metastore", str, default_value="filesystem", description="Metastore type")
    WAREHOUSE = ConfigOption("warehouse", str, description="Warehouse path")
    FILE_FORMAT_METADATA_CACHE_MAX_SIZE = ConfigOption(
        "file-format.metadata-cache.max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(50),
        description=(
            "Maximum estimated size of reusable PyArrow Dataset metadata cached in the current process. Set "
            "to 0 to disable and clear the cache."))
    TOKEN_PROVIDER = ConfigOption("token.provider", str, description="Token provider")
    TOKEN = ConfigOption("token", str, description="Authentication token")
    DATA_TOKEN_ENABLED = ConfigOption(
        "data-token.enabled", bool, default_value=False,
        description="Enable data token")
    DLF_REGION = ConfigOption("dlf.region", str, description="DLF region")
    DLF_ACCESS_KEY_ID = ConfigOption("dlf.access-key-id", str, description="DLF access key ID")
    DLF_ACCESS_KEY_SECRET = ConfigOption("dlf.access-key-secret", str, description="DLF access key secret")
    DLF_ACCESS_SECURITY_TOKEN = ConfigOption("dlf.security-token", str, description="DLF security token")
    DLF_TOKEN_PATH = ConfigOption("dlf.token-path", str, description="DLF token file path")
    DLF_OSS_ENDPOINT = ConfigOption("dlf.oss-endpoint", str, description="DLF OSS endpoint")
    DLF_TOKEN_LOADER = ConfigOption("dlf.token-loader", str, description="DLF token loader")
    DLF_TOKEN_ECS_ROLE_NAME = ConfigOption("dlf.token-ecs-role-name", str, description="DLF ECS role name")
    DLF_TOKEN_ECS_METADATA_URL = ConfigOption("dlf.token-ecs-metadata-url", str, description="DLF ECS metadata URL")
    DLF_SIGNING_ALGORITHM = ConfigOption(
        "dlf.signing-algorithm", str, default_value="default",
        description=(
            "DLF signing algorithm. Options: 'default' (for VPC endpoint), 'openapi-v4' (ACS4-HMAC-SHA256, "
            "for DlfNext/2026-01-18), 'openapi' (the earlier ROA HMAC-SHA1 scheme). If not set, will be "
            "automatically selected based on endpoint host."))
    PREFIX = ConfigOption("prefix", str, description="Prefix")
    HTTP_USER_AGENT_HEADER = ConfigOption(
        "header.User-Agent", str,
        description="The User-Agent of REST catalog requests, replacing Paimon's unified one")
    USER_AGENT_MODULE = ConfigOption(
        "user-agent.module", str,
        description="The module of Paimon's unified User-Agent, 'pypaimon/<version>' by default")
    USER_AGENT_FEATURES = ConfigOption(
        "user-agent.features", str,
        description="Space-separated features of Paimon's unified User-Agent")
    USER_AGENT_EXTENDED = ConfigOption(
        "user-agent.extended", str,
        description="Free text appended to Paimon's unified User-Agent")
    SYNC_ALL_PROPERTIES = ConfigOption(
        "sync-all-properties", bool, default_value=True,
        description="Sync all table properties to the catalog metastore")
    RESOLVING_FILE_IO_ENABLED = ConfigOption(
        "resolving-file-io.enabled", bool, default_value=False,
        description=(
            "Whether to enable resolving file IO. When enabled, Paimon dynamically selects the appropriate "
            "FileIO based on the URI scheme of the given path, allowing read/write to external storage "
            "paths such as OSS or S3."))
    BLOB_FILE_IO_DEFAULT_CACHE_SIZE = 2 ** 31 - 1


class FuseOptions:
    """FUSE configuration options."""

    FUSE_ENABLED = ConfigOption(
        "fuse.enabled", bool, default_value=False,
        description="Whether to enable FUSE local path mapping")

    FUSE_ROOT = ConfigOption("fuse.root", str, description="FUSE mounted local root path, e.g., /mnt/fuse/warehouse")

    FUSE_VALIDATION_MODE = ConfigOption(
        "fuse.validation-mode", str, default_value="strict",
        description="Validation mode: strict, warn, or none")

    FUSE_MODE = ConfigOption(
        "fuse.mode", str, default_value="pvfs",
        description=(
            "FUSE path mode: 'pvfs' uses database/table logical names, 'raw' uses URI path segments "
            "directly"))
