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

from enum import Enum

from pypaimon.common.options.options import Options
from pypaimon.common.options.config_option import ConfigOption


class StartupMode(str, Enum):
    """
    Startup mode for scan operations.
    """
    DEFAULT = "default"
    LATEST_FULL = "latest-full"
    FULL = "full"
    LATEST = "latest"
    LATEST_DELTA = "latest-delta"
    COMPACTED_FULL = "compacted-full"
    FROM_TIMESTAMP = "from-timestamp"
    FROM_SNAPSHOT = "from-snapshot"
    FROM_SNAPSHOT_FULL = "from-snapshot-full"
    FROM_CREATION_TIMESTAMP = "from-creation-timestamp"
    FROM_FILE_CREATION_TIME = "from-file-creation-time"
    INCREMENTAL = "incremental"


class GlobalIndexColumnUpdateAction(str, Enum):
    THROW_ERROR = "THROW_ERROR"
    DROP_PARTITION_INDEX = "DROP_PARTITION_INDEX"
    IGNORE = "IGNORE"


class GlobalIndexSearchMode(str, Enum):
    FAST = "fast"
    FULL = "full"
    DETAIL = "detail"


class CoreOptions(Options):
    """Core options for Paimon tables."""

    # Keys shared with input adapters. The execution backend resolves the values.
    CHANGELOG_PRODUCER_KEY = "changelog-producer"
    AUTO_CREATE_KEY = "auto-create"
    GLOBAL_INDEX_BUILD_PARALLELISM_KEY = "global-index.build.parallelism"

    TYPE: ConfigOption[str] = ConfigOption(
        "type", str, default_value="table",
        description="Specify what type of table this is.")

    BUCKET: ConfigOption[int] = ConfigOption(
        "bucket", int, default_value=-1,
        description=(
            "Bucket number for file store. If bucket is -1, the parallelism of sink determines the bucket "
            "number: write a record to the file corresponding to the hash value of one or more fields. When "
            "creating table, bucket number must be specified."))

    BUCKET_KEY: ConfigOption[str] = ConfigOption(
        "bucket-key", str,
        description=(
            "Specify the hash key by bucket-key. By default, if there is a primary key, the primary key "
            "will be used; if there is no primary key, the full row will be used. In this case, the sink "
            "parallelism must be set to the bucket number."))

    PRIMARY_KEY_NULLABLE: ConfigOption[bool] = ConfigOption(
        "primary-key.nullable", bool, default_value=False,
        description=(
            "Whether primary key fields can contain null values. Null values use null-safe equality when "
            "records are merged."))

    DYNAMIC_BUCKET_MAX_BUCKETS: ConfigOption[int] = ConfigOption(
        "dynamic-bucket.max-buckets", int, default_value=-1,
        description="In dynamic bucket mode, max buckets per partition. It must be -1 or between 1 and 32768.")

    # File format options
    FILE_FORMAT: ConfigOption[str] = ConfigOption(
        "file.format", str, default_value="parquet",
        description="Specify the message format of data files.")

    BLOB_AS_DESCRIPTOR: ConfigOption[bool] = ConfigOption(
        "blob-as-descriptor", bool, default_value=False,
        description="Whether to return blob values as serialized BlobDescriptor bytes when reading.")

    VIDEO_FRAME_FIELD: ConfigOption[str] = ConfigOption(
        "video-frame-field", str,
        description=(
            "Comma-separated scalar BLOB fields whose logical values are frames in encoded videos packed "
            "into '.video' files. Payload boundaries may be nested across fields, but every change must "
            "occur at a logical episode boundary."))

    BLOB_DESCRIPTOR_FIELD: ConfigOption[str] = ConfigOption(
        "blob-descriptor-field", str,
        description=(
            "Comma-separated BLOB field names that should be stored as serialized BlobDescriptor bytes "
            "inline in normal data files."))

    BLOB_VIEW_FIELD: ConfigOption[str] = ConfigOption(
        "blob-view-field", str,
        description="Comma-separated field names to treat as BLOB view fields.")

    BLOB_VIEW_RESOLVE_ENABLED: ConfigOption[bool] = ConfigOption(
        "blob-view.resolve.enabled", bool, default_value=True,
        description=(
            "Whether to resolve blob-view-field values from upstream tables at read time. Set to false to "
            "preserve BlobViewStruct references when forwarding blob view values to another blob-view "
            "table."))

    VECTOR_FILE_FORMAT: ConfigOption[str] = ConfigOption(
        "vector.file.format", str,
        description="Store VECTOR type columns separately in the specified file format.")

    DATA_FILE_PATH_DIRECTORY: ConfigOption[str] = ConfigOption(
        "data-file.path-directory", str,
        description="Specify the path directory of data files.")
    # Scan options
    SCAN_MODE: ConfigOption[StartupMode] = ConfigOption(
        "scan.mode", StartupMode, default_value=StartupMode.DEFAULT,
        description=(
            "Scan startup mode for the table. 'default' resolves the actual mode from other scan options. "
            "'latest-full' reads the latest snapshot then streams changes. 'latest' only streams changes "
            "without an initial snapshot. 'latest-delta' reads newly changed files from the latest "
            "snapshot. 'from-timestamp' reads from a specific timestamp. 'from-snapshot' reads from a "
            "specific snapshot. 'incremental' reads incremental changes between two snapshots/tags."))

    SCAN_TAG_NAME: ConfigOption[str] = ConfigOption(
        "scan.tag-name", str,
        description="Optional tag name used in case of 'from-snapshot' scan mode.")

    SCAN_SNAPSHOT_ID: ConfigOption[int] = ConfigOption(
        "scan.snapshot-id", int,
        description="Optional snapshot id used in case of 'from-snapshot' or 'from-snapshot-full' scan mode.")

    DELETION_VECTORS_ENABLED: ConfigOption[bool] = ConfigOption(
        "deletion-vectors.enabled", bool, default_value=False,
        description="Whether to enable deletion vectors.")

    ROW_TRACKING_ENABLED: ConfigOption[bool] = ConfigOption(
        "row-tracking.enabled", bool, default_value=False,
        description="Whether to enable row tracking.")

    DATA_EVOLUTION_ENABLED: ConfigOption[bool] = ConfigOption(
        "data-evolution.enabled", bool, default_value=False,
        description="Whether to enable data evolution.")

    # Global Index options
    GLOBAL_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
        "global-index.search-mode", GlobalIndexSearchMode,
        description="Fallback search mode for global index queries.")

    SCALAR_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
        "scalar-index.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FULL,
        description=(
            "Search mode for ordinary Data Evolution scalar batch scans. An explicit setting also serves as "
            "a fallback for scalar prefilters."))

    GLOBAL_INDEX_COLUMN_UPDATE_ACTION: ConfigOption[GlobalIndexColumnUpdateAction] = ConfigOption(
        "global-index.column-update-action", GlobalIndexColumnUpdateAction,
        default_value=GlobalIndexColumnUpdateAction.THROW_ERROR,
        description=(
            "Defines the action to take when an update modifies columns that are covered by a global index. "
            "IGNORE leaves existing index files unchanged and may make the index stale."))

    QUERY_AUTH_ENABLED: ConfigOption[bool] = ConfigOption(
        "query-auth.enabled", bool, default_value=False,
        description="Whether to enable query auth.")

    def __init__(self, options):
        super().__init__(options.to_map() if isinstance(options, Options) else options)

    @classmethod
    def from_dict(cls, options: dict) -> 'CoreOptions':
        return cls(options)

    def file_format(self, default=None):
        return self.get(CoreOptions.FILE_FORMAT, default).lower()

    def blob_descriptor_fields(self, default=None):
        # Java's fallback key applies only when the canonical key is absent.
        if self.contains_key(CoreOptions.BLOB_DESCRIPTOR_FIELD.key()):
            value = self.get(CoreOptions.BLOB_DESCRIPTOR_FIELD, default)
        else:
            value = self.to_map().get('blob.stored-descriptor-fields', default)
        return CoreOptions.parse_field_set(value)

    def blob_view_fields(self, default=None):
        value = self.get(CoreOptions.BLOB_VIEW_FIELD, default)
        return CoreOptions.parse_field_set(value)

    def video_frame_fields(self, default=None):
        value = self.get(CoreOptions.VIDEO_FRAME_FIELD, default)
        return CoreOptions.parse_field_set(value)

    @staticmethod
    def parse_field_set(value):
        if value is None:
            return set()
        if isinstance(value, str):
            return {field.strip() for field in value.split(",") if field.strip()}
        if isinstance(value, (list, set, tuple)):
            return {str(field).strip() for field in value if str(field).strip()}
        return set()

    def scalar_scan_search_mode(self):
        if self.contains(CoreOptions.SCALAR_INDEX_SEARCH_MODE):
            return self.get(CoreOptions.SCALAR_INDEX_SEARCH_MODE)
        return self.get(CoreOptions.GLOBAL_INDEX_SEARCH_MODE) or CoreOptions.SCALAR_INDEX_SEARCH_MODE.default_value()

    @property
    def query_auth_enabled(self) -> bool:
        return self.get(CoreOptions.QUERY_AUTH_ENABLED)
