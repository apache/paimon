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

"""Catalog, storage and field options used by Python execution."""

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.config import CatalogOptions as SharedCatalogOptions
from pypaimon.common.options.config_option import ConfigOption


def field_option(options, field, suffix, value_type, default=None):
    """Read a typed per-field option from the table's CoreOptions."""
    return options.get(ConfigOption(f"fields.{field}.{suffix}", value_type), default)


def map_storage_layout(options, field):
    return field_option(options, field, "map.storage-layout", str, "default").lower()


class OssOptions:
    OSS_IMPL = ConfigOption(
        "fs.oss.impl", str, default_value="jindo",
        description="OSS filesystem implementation: legacy, jindo, or cpp (native reads only)")
    OSS_PYTHON_IMPL = ConfigOption(
        "fs.oss.python.impl", str, default_value="jindo",
        description="Python OSS implementation when fs.oss.impl=cpp: jindo or legacy")
    OSS_JINDO_PREAD_MAX_SIZE = ConfigOption(
        "fs.oss.jindo.pread-max-size", MemorySize, default_value=MemorySize.of_bytes(0),
        description=(
            "Max size of a Jindo read after a seek that uses pread instead of the read-ahead stream. 0 "
            "disables it."))
    OSS_ACCESS_KEY_ID = ConfigOption("fs.oss.accessKeyId", str, description="OSS access key ID")
    OSS_ACCESS_KEY_SECRET = ConfigOption("fs.oss.accessKeySecret", str, description="OSS access key secret")
    OSS_SECURITY_TOKEN = ConfigOption("fs.oss.securityToken", str, description="OSS security token")
    OSS_ENDPOINT = ConfigOption("fs.oss.endpoint", str, description="OSS endpoint")
    OSS_REGION = ConfigOption("fs.oss.region", str, description="OSS region")
    OSS_SSE_METHOD = ConfigOption(
        "fs.oss.server-side-encryption", str,
        description="OSS atomic metadata encryption method: AES256, KMS or SM4")
    OSS_SSE_KMS_KEY_ID = ConfigOption(
        "fs.oss.server-side-encryption-key-id", str,
        description="KMS key ID for OSS atomic metadata encryption")
    OSS_SSE_DATA_ENCRYPTION = ConfigOption(
        "fs.oss.server-side-data-encryption", str,
        description="Data encryption algorithm for OSS atomic metadata encryption: SM4, with KMS only")
    OSS_SSE_ALGORITHM = ConfigOption(
        "fs.oss.server-side-encryption-algorithm", str,
        description="Legacy OSS atomic metadata encryption method; used when the other SSE options are unset")


class S3Options:
    CHECKSUM_COMPATIBILITY_AUTO_CONFIGURE = ConfigOption(
        "fs.s3.checksum-compatibility.auto-configure", bool, default_value=True,
        description="Apply a process-wide optional-checksum default for PyArrow OSS/custom S3 clients.")
    S3_ACCESS_KEY_ID = ConfigOption("fs.s3.accessKeyId", str, description="S3 access key ID")
    S3_ACCESS_KEY_SECRET = ConfigOption("fs.s3.accessKeySecret", str, description="S3 access key secret")
    S3_SECURITY_TOKEN = ConfigOption("fs.s3.securityToken", str, description="S3 security token")
    S3_ENDPOINT = ConfigOption("fs.s3.endpoint", str, description="S3 endpoint")
    S3_REGION = ConfigOption("fs.s3.region", str, description="S3 region")


class GcsOptions:
    GCS_ACCESS_TOKEN = ConfigOption(
        "gcs.access-token", str,
        description="GCS access token. If not set, ADC (Application Default Credentials) is used automatically.")
    GCS_ACCESS_TOKEN_EXPIRATION = ConfigOption(
        "gcs.access-token.expiration", str,
        description="ISO 8601 expiration datetime for the GCS access token. Required when gcs.access-token is set.")
    GCS_PROJECT_ID = ConfigOption("gcs.project-id", str, description="GCP project ID for GCS requests.")


class JdbcCatalogOptions:
    CATALOG_KEY = ConfigOption("catalog-key", str, default_value="jdbc", description="Custom JDBC catalog store key.")


class PVFSOptions:
    CACHE_ENABLED = ConfigOption("cache-enabled", bool, default_value="true", description="Enable cache")
    TABLE_CACHE_TTL = ConfigOption("cache.expire-after-write", int, default_value=1800, description="Table cache TTL")
    DEFAULT_TABLE_CACHE_TTL = 1800
    DEFAULT_CACHE_SIZE = 2 ** 31 - 1


class FileIOOptions:
    READ_COALESCE_MAX_LANES_PER_PATH = ConfigOption(
        "file-io.read-coalesce.max-lanes-per-path", int, default_value=16,
        description=(
            "Maximum concurrent streams per file in a Python range read. Increasing this can help skewed "
            "batches at the cost of extra file opens."))
    READ_COALESCE_MAX_GAP = ConfigOption(
        "file-io.read-coalesce.max-gap", MemorySize, default_value=MemorySize.of_mebi_bytes(1),
        description="Maximum gap between same-file ranges merged into one read.")
    READ_COALESCE_MAX_BLOCK = ConfigOption(
        "file-io.read-coalesce.max-block", MemorySize, default_value=MemorySize.of_mebi_bytes(8),
        description=(
            "Maximum span for coalescing same-file ranges, except when an individual range is larger. "
            "Individual ranges are not split."))


class HdfsOptions:
    HDFS_CLIENT_IMPL = ConfigOption(
        "hdfs.client.impl", str, default_value="native",
        description=(
            "HDFS FileIO backend. Supported values: 'native' (default, uses hdfs-native protocol client, no "
            "Hadoop install required), 'pyarrow' (legacy, requires HADOOP_HOME / libhdfs / JVM)."))
    HDFS_CLIENT_FALLBACK_TO_PYARROW = ConfigOption(
        "hdfs.client.fallback-to-pyarrow", bool, default_value=True,
        description=(
            "When the native backend fails to initialise (e.g. missing wheel or unsupported platform), fall "
            "back to the pyarrow backend instead of raising."))
    HDFS_CONF_DIR = ConfigOption(
        "hdfs.conf-dir", str,
        description=(
            "Directory containing core-site.xml / hdfs-site.xml that the native client should load. "
            "Defaults to $HADOOP_CONF_DIR."))

    HDFS_CONFIG_PREFIX = "hdfs.config."
    HDFS_NATIVE_CONFIG_KEY_PREFIXES = ("dfs.", "fs.", "hadoop.", "ipc.", "io.")


class SecurityOptions:
    KERBEROS_PRINCIPAL = ConfigOption(
        "security.kerberos.login.principal", str,
        description="Kerberos principal name associated with the keytab")
    KERBEROS_KEYTAB = ConfigOption(
        "security.kerberos.login.keytab", str,
        description="Absolute path to a Kerberos keytab file that contains the user credentials")
    KERBEROS_USE_TICKET_CACHE = ConfigOption(
        "security.kerberos.login.use-ticket-cache", bool, default_value=True,
        description="Whether to read from the Kerberos ticket cache")


class CatalogOptions(SharedCatalogOptions):
    DATA_TOKEN_ENABLED = ConfigOption(
        SharedCatalogOptions.DATA_TOKEN_ENABLED_KEY, bool, default_value=False, description="Enable data token")
    CACHE_BLOB_INDEX_MAX_SIZE = ConfigOption(
        "cache.blob-index.max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(64),
        description="Maximum estimated Python BLOB index cache size per catalog.")
    URI = ConfigOption("uri", str, description="Catalog URI")
    FILE_FORMAT_METADATA_CACHE_MAX_SIZE = ConfigOption(
        "file-format.metadata-cache.max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(50),
        description=(
            "Maximum estimated size of reusable PyArrow Dataset metadata cached in the current process. Set "
            "to 0 to disable and clear the cache."))
    TOKEN_PROVIDER = ConfigOption("token.provider", str, description="Token provider")
    TOKEN = ConfigOption("token", str, description="Authentication token")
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


class FuseOptions:
    FUSE_ENABLED = ConfigOption(
        SharedCatalogOptions.FUSE_ENABLED_KEY, bool, default_value=False,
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
