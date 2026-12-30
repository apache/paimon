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
from datetime import timedelta
from enum import Enum
from typing import List

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.options import Options
from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.options.options_utils import OptionsUtils


# Java String.trim() leaves non-breaking spaces in column names intact.
JAVA_TRIM_CHARACTERS = "".join(chr(codepoint) for codepoint in range(0x21))


class ChangelogProducer(str, Enum):
    """
    Available changelog producer modes.
    """
    NONE = "none"
    INPUT = "input"
    FULL_COMPACTION = "full-compaction"
    LOOKUP = "lookup"


class MergeEngine(str, Enum):
    """
    Specifies the merge engine for table with primary key.
    """
    DEDUPLICATE = "deduplicate"
    PARTIAL_UPDATE = "partial-update"
    SPARSE_UPDATE = "sparse-update"
    AGGREGATE = "aggregation"
    FIRST_ROW = "first-row"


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


class CoreOptions:
    """Core options for Paimon tables."""

    # Basic options
    AUTO_CREATE: ConfigOption[bool] = ConfigOption(
        "auto-create", bool, default_value=False,
        description="Whether to auto create table.")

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

    POSTPONE_BATCH_WRITE_FIXED_BUCKET: ConfigOption[bool] = ConfigOption(
        "postpone.batch-write-fixed-bucket", bool, default_value=True,
        description="Whether to write data into fixed buckets for batch writes to a postpone bucket table.")

    POSTPONE_DEFAULT_BUCKET_NUM: ConfigOption[int] = ConfigOption(
        "postpone.default-bucket-num", int,
        description=(
            "Exact bucket count for new postpone partitions and overwrite writes. Takes precedence over "
            "automatic bucket estimation."))

    # File format options
    FILE_FORMAT_PARQUET = "parquet"
    FILE_FORMAT: ConfigOption[str] = ConfigOption(
        "file.format", str, default_value=FILE_FORMAT_PARQUET,
        description="Specify the message format of data files.")

    BLOB_AS_DESCRIPTOR: ConfigOption[bool] = ConfigOption(
        "blob-as-descriptor", bool, default_value=False,
        description="Whether to return blob values as serialized BlobDescriptor bytes when reading.")

    BLOB_FIELD: ConfigOption[str] = ConfigOption(
        "blob-field", str,
        description="Comma-separated column names that should be stored as blob type.")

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

    VECTOR_FIELD: ConfigOption[str] = ConfigOption(
        "vector-field", str,
        description="Comma-separated column names that should be stored as vector type.")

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

    INCREMENTAL_BETWEEN: ConfigOption[str] = ConfigOption(
        "incremental-between", str,
        description="Read changes between start snapshot (exclusive) and end snapshot (inclusive).")

    INCREMENTAL_BETWEEN_TIMESTAMP: ConfigOption[str] = ConfigOption(
        "incremental-between-timestamp", str,
        description="The timestamp range for incremental reading.")

    INCREMENTAL_TO_AUTO_TAG: ConfigOption[str] = ConfigOption(
        "incremental-to-auto-tag", str,
        description="Read changes between an earlier auto-created tag and the specified end tag (inclusive).")

    INCREMENTAL_SCAN_KEYS = [
        INCREMENTAL_BETWEEN.key(),
        INCREMENTAL_BETWEEN_TIMESTAMP.key(),
        INCREMENTAL_TO_AUTO_TAG.key(),
    ]

    SCAN_TAG_NAME: ConfigOption[str] = ConfigOption(
        "scan.tag-name", str,
        description="Optional tag name used in case of 'from-snapshot' scan mode.")

    SCAN_VERSION: ConfigOption[str] = ConfigOption(
        "scan.version", str,
        description="Time-travel version: tag name, watermark-<value>, or snapshot id; tags take precedence.")

    SCAN_SNAPSHOT_ID: ConfigOption[int] = ConfigOption(
        "scan.snapshot-id", int,
        description="Optional snapshot id used in case of 'from-snapshot' or 'from-snapshot-full' scan mode.")

    SCAN_TIMESTAMP_MILLIS: ConfigOption[int] = ConfigOption(
        "scan.timestamp-millis", int,
        description=(
            "Optional timestamp in milliseconds used for time travel to the latest snapshot equal to or "
            "earlier than the given timestamp."))

    SCAN_TIMESTAMP: ConfigOption[str] = ConfigOption(
        "scan.timestamp", str,
        description=(
            "Optional timestamp string (e.g. '2023-12-01 12:00:00') used for time travel. Will be converted "
            "to milliseconds internally."))

    SCAN_WATERMARK: ConfigOption[int] = ConfigOption(
        "scan.watermark", int,
        description=(
            "Optional watermark used for time travel to the first snapshot with watermark greater than or "
            "equal to the given value."))

    # Point-in-time selectors are dynamic only, matching Java CoreOptions.
    TIME_TRAVEL_KEYS = [
        SCAN_VERSION.key(),
        SCAN_SNAPSHOT_ID.key(),
        SCAN_TAG_NAME.key(),
        SCAN_WATERMARK.key(),
        SCAN_TIMESTAMP.key(),
        SCAN_TIMESTAMP_MILLIS.key(),
    ]

    SCAN_FILE_CREATION_TIME_MILLIS: ConfigOption[int] = ConfigOption(
        "scan.file-creation-time-millis", int,
        description="After configuring this time, only the data files created after this time will be read.")

    SCAN_CREATION_TIME_MILLIS: ConfigOption[int] = ConfigOption(
        "scan.creation-time-millis", int,
        description="Optional timestamp used in case of 'from-creation-timestamp' scan mode.")

    DELETION_VECTORS_ENABLED: ConfigOption[bool] = ConfigOption(
        "deletion-vectors.enabled", bool, default_value=False,
        description="Whether to enable deletion vectors.")

    INDEX_FILE_IN_DATA_FILE_DIR: ConfigOption[bool] = ConfigOption(
        "index-file-in-data-file-dir", bool, default_value=False,
        description="Whether to store bucket index files in the data file directory.")

    CHANGELOG_PRODUCER: ConfigOption[ChangelogProducer] = ConfigOption(
        "changelog-producer", ChangelogProducer, default_value=ChangelogProducer.NONE,
        description="The changelog producer for streaming reads. Options: none, input, full-compaction, lookup.")

    MERGE_ENGINE: ConfigOption[MergeEngine] = ConfigOption(
        "merge-engine", MergeEngine, default_value=MergeEngine.DEDUPLICATE,
        description=(
            "Specify the merge engine for table with primary key. Options: deduplicate, partial-update, "
            "sparse-update, aggregation, first-row."))

    IGNORE_DELETE: ConfigOption[bool] = ConfigOption(
        "ignore-delete", bool, default_value=False,
        description="Whether to ignore delete records.")

    SEQUENCE_FIELD: ConfigOption[str] = ConfigOption(
        "sequence.field", str,
        description=(
            "The field that generates the sequence number for primary key table, the sequence number "
            "determines which data is the most recent."))

    # Commit options
    COMMIT_USER_PREFIX: ConfigOption[str] = ConfigOption(
        "commit.user-prefix", str,
        description="The prefix for commit user.")

    SNAPSHOT_IGNORE_EMPTY_COMMIT: ConfigOption[bool] = ConfigOption(
        "snapshot.ignore-empty-commit", bool,
        description=(
            "Whether to skip append commits without changes. PyPaimon defaults to true; false allows "
            "tagging an empty table."))

    COMMIT_MAX_RETRIES: ConfigOption[int] = ConfigOption(
        "commit.max-retries", int, default_value=10,
        description="Maximum number of retries for commit operations.")

    COMMIT_TIMEOUT: ConfigOption[timedelta] = ConfigOption(
        "commit.timeout", timedelta,
        description="Timeout for commit operations (e.g., '10s', '5m'). If not set, effectively unlimited.")

    COMMIT_MIN_RETRY_WAIT: ConfigOption[timedelta] = ConfigOption(
        "commit.min-retry-wait", timedelta, default_value=timedelta(milliseconds=10),
        description="Minimum wait time between commit retries (e.g., '10ms', '100ms').")

    COMMIT_MAX_RETRY_WAIT: ConfigOption[timedelta] = ConfigOption(
        "commit.max-retry-wait", timedelta, default_value=timedelta(seconds=10),
        description="Maximum wait time between commit retries (e.g., '1s', '10s').")

    ROW_TRACKING_ENABLED: ConfigOption[bool] = ConfigOption(
        "row-tracking.enabled", bool, default_value=False,
        description="Whether to enable row tracking.")

    DATA_EVOLUTION_ENABLED: ConfigOption[bool] = ConfigOption(
        "data-evolution.enabled", bool, default_value=False,
        description="Whether to enable data evolution.")

    DATA_EVOLUTION_MERGE_INTO_FILE_PRUNING: ConfigOption[bool] = ConfigOption(
        "data-evolution.merge-into.file-pruning", bool, default_value=True,
        description="Whether MERGE INTO can prune files using matched conditions.")

    DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED: ConfigOption[bool] = ConfigOption(
        "data-evolution.write-cols-optimization.enabled", bool, default_value=False,
        description=(
            "Whether to omit write columns from data file metadata when a data evolution file contains all "
            "non-dedicated columns. Readers always support the omitted metadata, but writing it is disabled "
            "by default for compatibility with older readers."))

    DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE: ConfigOption[MemorySize] = ConfigOption(
        "data-evolution.row-id-conflict-rewrite.max-size", MemorySize,
        default_value=MemorySize.of_mebi_bytes(256),
        description=(
            "Maximum total size of current data files whose row-id ranges PyPaimon may automatically rebase "
            "staged updates against when a concurrent compaction changes file boundaries. Set to 0 B to "
            "disable."))

    # Global Index options
    GLOBAL_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
        "global-index.search-mode", GlobalIndexSearchMode,
        description="Fallback search mode for global index queries.")

    SCALAR_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
        "scalar-index.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FULL,
        description=(
            "Search mode for ordinary Data Evolution scalar batch scans. An explicit setting also serves as "
            "a fallback for scalar prefilters."))

    SCALAR_INDEX_PREFILTER_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
        "scalar-index.prefilter.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FAST,
        description=(
            "Search mode for scalar prefilters in vector and full-text search. If unset, use an explicit "
            "scalar-index.search-mode, then an explicit global-index.search-mode, then fast."))

    GLOBAL_INDEX_BUILD_PARALLELISM: ConfigOption[int] = ConfigOption(
        "global-index.build.parallelism", int, default_value=1,
        description=(
            "Number of global index shards built concurrently by the local builder, including native "
            "builds. Each shard may also use native worker threads, so increase this value conservatively."))

    GLOBAL_INDEX_COLUMN_UPDATE_ACTION: ConfigOption[GlobalIndexColumnUpdateAction] = ConfigOption(
        "global-index.column-update-action", GlobalIndexColumnUpdateAction,
        default_value=GlobalIndexColumnUpdateAction.THROW_ERROR,
        description=(
            "Defines the action to take when an update modifies columns that are covered by a global index. "
            "IGNORE leaves existing index files unchanged and may make the index stale."))

    READ_PARALLELISM: ConfigOption[int] = ConfigOption(
        "read.parallelism", int,
        description=(
            "Parallelism for reading splits within a single TableRead call. When unset (the default), reads "
            "auto-scale to min(number of splits, CPU count). Set to 1 to force serial reads, or to a "
            "specific value >= 1 to cap the thread pool that reads splits concurrently and assembles the "
            "result in input order. Has no effect when fewer than 2 splits are passed."))

    QUERY_AUTH_ENABLED: ConfigOption[bool] = ConfigOption(
        "query-auth.enabled", bool, default_value=False,
        description="Whether to enable query auth.")

    PARTITION_DEFAULT_NAME: ConfigOption[str] = ConfigOption(
        "partition.default-name", str, default_value="__DEFAULT_PARTITION__",
        description="The default partition name in case the dynamic partition column value is null/empty string.")

    PARTITION_GENERATE_LEGACY_NAME: ConfigOption[bool] = ConfigOption(
        "partition.legacy-name", bool, default_value=True,
        description="Use legacy Java toString partition names; otherwise use casts to string.")

    def __init__(self, options: Options):
        self.options = options

    def get(self, key: ConfigOption, default=None):
        return self.options.get(key, default)

    def set(self, key: ConfigOption, value):
        self.options.set(key, value)

    @staticmethod
    def from_dict(options: dict) -> 'CoreOptions':
        return CoreOptions(Options(options))

    @staticmethod
    def primary_key_nullable_from_dict(options: dict) -> bool:
        return Options(options).get(CoreOptions.PRIMARY_KEY_NULLABLE)

    def bucket(self, default=None):
        return self.options.get(CoreOptions.BUCKET, default)

    def file_format(self, default=None):
        return self.options.get(CoreOptions.FILE_FORMAT, default).lower()

    def blob_as_descriptor(self, default=None):
        return self.options.get(CoreOptions.BLOB_AS_DESCRIPTOR, default)

    def blob_descriptor_fields(self, default=None):
        # Java's fallback key applies only when the canonical key is absent.
        if self.options.contains_key(CoreOptions.BLOB_DESCRIPTOR_FIELD.key()):
            value = self.options.get(CoreOptions.BLOB_DESCRIPTOR_FIELD, default)
        else:
            value = self.options.to_map().get('blob.stored-descriptor-fields', default)
        return CoreOptions.parse_field_set(value)

    def blob_view_fields(self, default=None):
        value = self.options.get(CoreOptions.BLOB_VIEW_FIELD, default)
        return CoreOptions.parse_field_set(value)

    def video_frame_fields(self, default=None):
        value = self.options.get(CoreOptions.VIDEO_FRAME_FIELD, default)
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

    def with_vector_format(self) -> bool:
        return self.options.contains(CoreOptions.VECTOR_FILE_FORMAT)

    def row_tracking_enabled(self, default=None):
        return self.options.get(CoreOptions.ROW_TRACKING_ENABLED, default)

    def data_evolution_enabled(self, default=None):
        return self.options.get(CoreOptions.DATA_EVOLUTION_ENABLED, default)

    def data_evolution_row_id_conflict_rewrite_max_size(self, default=None):
        value = self.options.get(
            CoreOptions.DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE,
            default,
        )
        return value.get_bytes()

    def deletion_vectors_enabled(self, default=None):
        return self.options.get(CoreOptions.DELETION_VECTORS_ENABLED, default)

    def merge_engine(self, default=None):
        return self.options.get(CoreOptions.MERGE_ENGINE, default)

    def sequence_field(self) -> List[str]:
        """User-defined sequence fields, in declaration order. Empty list
        when ``sequence.field`` is unset. Mirrors Java
        ``CoreOptions.sequenceField()``.
        """
        raw = self.options.get(CoreOptions.SEQUENCE_FIELD)
        if not raw:
            return []
        # Mirror Java ``CoreOptions.sequenceField()``
        # (``Arrays.stream(s.split(',')).map(String::trim)``): Java's
        # ``String.split(",")`` drops *trailing* empty segments (so ``'ts,'``
        # yields ``['ts']``) but keeps interior ones, and each segment is
        # then trimmed. So an interior empty segment (``'ts,,ts2'``) survives
        # as an empty field name that ``check_sequence_field_valid`` rejects,
        # while a trailing comma is tolerated.
        segments = raw.split(",")
        while segments and segments[-1] == "":
            segments.pop()
        return [name.strip(JAVA_TRIM_CHARACTERS) for name in segments]

    def ignore_delete(self) -> bool:
        raw = self.options.to_map()
        fallback_keys = (
            "ignore-delete", "first-row.ignore-delete",
            "deduplicate.ignore-delete",
            "partial-update.ignore-delete",
        )
        for key in fallback_keys:
            val = raw.get(key)
            if val is not None:
                return OptionsUtils.convert_to_boolean(val)
        return False

    def commit_timeout(self) -> int:
        timeout = self.options.get(CoreOptions.COMMIT_TIMEOUT)
        if timeout is None:
            return sys.maxsize
        return int(timeout.total_seconds() * 1000)

    def commit_min_retry_wait(self) -> int:
        wait = self.options.get(CoreOptions.COMMIT_MIN_RETRY_WAIT)
        return int(wait.total_seconds() * 1000)

    def commit_max_retry_wait(self) -> int:
        wait = self.options.get(CoreOptions.COMMIT_MAX_RETRY_WAIT)
        return int(wait.total_seconds() * 1000)

    def scalar_scan_search_mode(self):
        return self.family_index_search_mode(CoreOptions.SCALAR_INDEX_SEARCH_MODE)

    def family_index_search_mode(self, option, default=None):
        if self.options.contains(option):
            return self.options.get(option, default)
        global_mode = self.get(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)
        return global_mode if global_mode is not None else self.options.get(option, default)

    @property
    def query_auth_enabled(self) -> bool:
        return self.options.get(CoreOptions.QUERY_AUTH_ENABLED)
