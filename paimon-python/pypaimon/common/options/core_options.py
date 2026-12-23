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

import json
import sys
import warnings
from datetime import timedelta
from enum import Enum
from typing import Dict, List, Optional
from urllib.parse import urlparse

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.options import Options
from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.options.config_options import ConfigOptions
from pypaimon.common.options.options_utils import OptionsUtils


# Java String.trim() leaves non-breaking spaces in column names intact.
JAVA_TRIM_CHARACTERS = "".join(chr(codepoint) for codepoint in range(0x21))


class ExternalPathStrategy(str, Enum):
    """
    Strategy for selecting external paths.
    """
    NONE = "none"
    ROUND_ROBIN = "round-robin"
    SPECIFIC_FS = "specific-fs"
    ENTROPY_INJECT = "entropy-inject"
    WEIGHTED = "weight-robin"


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


class SortOrder(str, Enum):
    """
    Specifies the order of ``sequence.field``. Mirrors Java
    ``CoreOptions.SortOrder``.
    """
    ASCENDING = "ascending"
    DESCENDING = "descending"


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


class IncrementalBetweenScanMode(str, Enum):
    AUTO = "auto"
    DELTA = "delta"
    CHANGELOG = "changelog"
    DIFF = "diff"


class GlobalIndexColumnUpdateAction(str, Enum):
    THROW_ERROR = "THROW_ERROR"
    DROP_PARTITION_INDEX = "DROP_PARTITION_INDEX"
    IGNORE = "IGNORE"


class GlobalIndexSearchMode(str, Enum):
    FAST = "fast"
    FULL = "full"
    DETAIL = "detail"


class NestedKeyNullStrategy(str, Enum):
    """Strategy for handling rows whose nested-key contains null values."""
    MERGE = "merge"
    IGNORE = "ignore"
    ERROR = "error"


class CoreOptions:
    """Core options for Paimon tables."""

    # Options that define the table's structure/identity and cannot be changed
    # once the table has snapshots. Mirrors the @Immutable annotated options in
    # the Java org.apache.paimon.CoreOptions (IMMUTABLE_OPTIONS).
    IMMUTABLE_OPTIONS: frozenset = frozenset([
        "type",
        "bucket-key",
        "bucket-function.type",
        "bucket-function.provider",
        "data-file.path-directory",
        "merge-engine",
        "sequence.snapshot-ordering",
        "aggregation.remove-record-on-delete",
        "partial-update.remove-record-on-sequence-group",
        "rowkind.field",
        "primary-key",
        "primary-key.nullable",
        "partition",
        "dynamic-bucket.initial-buckets",
        "force-lookup",
        "row-tracking.enabled",
        "data-evolution.enabled",
        "index-file-in-data-file-dir",
        "blob-field",
        "video-frame-field",
        "blob-descriptor-field",
        "blob-view-field",
        "pk-clustering-override",
    ])

    # File format constants
    FILE_FORMAT_ORC: str = "orc"
    FILE_FORMAT_AVRO: str = "avro"
    FILE_FORMAT_PARQUET: str = "parquet"
    FILE_FORMAT_BLOB: str = "blob"
    FILE_FORMAT_VIDEO: str = "video"
    FILE_FORMAT_VORTEX: str = "vortex"
    FILE_FORMAT_ROW: str = "row"
    FILE_FORMAT_MOSAIC: str = "mosaic"

    # Field agg constants
    FIELDS_PREFIX = "fields"
    DISTINCT = "distinct"
    LIST_AGG_DELIMITER = "list-agg-delimiter"
    SUM_FAIL_ON_OVERFLOW = "sum.fail-on-overflow"
    IGNORE_RETRACT = "ignore-retract"
    PRODUCT_FAIL_ON_OVERFLOW = "product.fail-on-overflow"
    NESTED_KEY = "nested-key"
    NESTED_KEY_NULL_STRATEGY = "nested-key-null-strategy"
    NESTED_SEQUENCE_FIELD = "nested-sequence-field"
    COUNT_LIMIT = "count-limit"
    MERGE_MAP_TS_FIELD = "ts-field"
    MERGE_MAP_OVERWRITE_ON_EQUAL_TS = "overwrite-on-equal-ts"
    MAP_STORAGE_LAYOUT = "map.storage-layout"
    MAP_SHARED_SHREDDING_MAX_COLUMNS = "map.shared-shredding.max-columns"
    MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY = \
        "map.shared-shredding.column-placement-policy"

    # Basic options
    AUTO_CREATE: ConfigOption[bool] = (
        ConfigOptions.key("auto-create")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to auto create table.")
    )

    PATH: ConfigOption[str] = (
        ConfigOptions.key("path")
        .string_type()
        .no_default_value()
        .with_description("The file path of this table in the filesystem.")
    )

    TYPE: ConfigOption[str] = (
        ConfigOptions.key("type")
        .string_type()
        .default_value("table")
        .with_description("Specify what type of table this is.")
    )

    BRANCH: ConfigOption[str] = (
        ConfigOptions.key("branch")
        .string_type()
        .default_value("main")
        .with_description("The branch name of this table.")
    )

    BUCKET: ConfigOption[int] = (
        ConfigOptions.key("bucket")
        .int_type()
        .default_value(-1)
        .with_description(
            "Bucket number for file store. If bucket is -1, the parallelism of "
            "sink determines the bucket number: write a record to the file corresponding to the "
            "hash value of one or more fields. When creating table, bucket number must be specified."
        )
    )

    BUCKET_KEY: ConfigOption[str] = (
        ConfigOptions.key("bucket-key")
        .string_type()
        .no_default_value()
        .with_description(
            "Specify the hash key by bucket-key. "
            "By default, if there is a primary key, the primary key will be used; "
            "if there is no primary key, the full row will be used. "
            "In this case, the sink parallelism must be set to the bucket number."
        )
    )

    PRIMARY_KEY_NULLABLE: ConfigOption[bool] = (
        ConfigOptions.key("primary-key.nullable")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether primary key fields can contain null values. Null values "
            "use null-safe equality when records are merged."
        )
    )

    DYNAMIC_BUCKET_TARGET_ROW_NUM: ConfigOption[int] = (
        ConfigOptions.key("dynamic-bucket.target-row-num")
        .int_type()
        .default_value(2000000)
        .with_description(
            "In dynamic bucket mode (bucket=-1), target row number per bucket; "
            "when exceeded, a new bucket is created (aligned with Java SimpleHashBucketAssigner)."
        )
    )

    DYNAMIC_BUCKET_MAX_BUCKETS: ConfigOption[int] = (
        ConfigOptions.key("dynamic-bucket.max-buckets")
        .int_type()
        .default_value(-1)
        .with_description(
            "In dynamic bucket mode, max buckets per partition. It must be -1 "
            "or between 1 and 32768."
        )
    )

    POSTPONE_BATCH_WRITE_FIXED_BUCKET: ConfigOption[bool] = (
        ConfigOptions.key("postpone.batch-write-fixed-bucket")
        .boolean_type()
        .default_value(True)
        .with_description(
            "Whether to write data into fixed buckets for batch writes to a "
            "postpone bucket table."
        )
    )

    POSTPONE_BATCH_WRITE_FIXED_BUCKET_MAX_PARALLELISM: ConfigOption[int] = (
        ConfigOptions.key("postpone.batch-write-fixed-bucket.max-parallelism")
        .int_type()
        .default_value(2048)
        .with_description(
            "Maximum bucket number inferred for a postpone batch write."
        )
    )

    POSTPONE_DEFAULT_BUCKET_NUM: ConfigOption[int] = (
        ConfigOptions.key("postpone.default-bucket-num")
        .int_type()
        .no_default_value()
        .with_description(
            "Exact bucket count for new postpone partitions and overwrite writes. "
            "Takes precedence over automatic bucket estimation."
        )
    )

    POSTPONE_TARGET_ROW_NUM_PER_BUCKET: ConfigOption[int] = (
        ConfigOptions.key("postpone.target-row-num-per-bucket")
        .long_type()
        .no_default_value()
        .with_description(
            "Target row number per bucket when batch writing a postpone "
            "partition without real bucket data."
        )
    )

    POSTPONE_TARGET_SIZE_PER_BUCKET: ConfigOption[MemorySize] = (
        ConfigOptions.key("postpone.target-size-per-bucket")
        .memory_type()
        .default_value(MemorySize.parse("1 gb"))
        .with_description(
            "Target uncompressed input size per bucket when batch writing a "
            "postpone partition without real bucket data. This option is "
            "ignored when postpone.target-row-num-per-bucket is configured."
        )
    )

    SCAN_MANIFEST_PARALLELISM: ConfigOption[int] = (
        ConfigOptions.key("scan.manifest.parallelism")
        .int_type()
        .default_value(16)
        .with_description("The parallelism for scanning manifest files.")
    )

    MANIFEST_SIDECAR_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("manifest.sidecar.enabled")
        .boolean_type()
        .no_default_value()
        .with_description("Enable sidecar pruning on reads. Defaults to manifest-sort.enabled when unset.")
    )

    MANIFEST_SORT_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("manifest-sort.enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Manifest sort setting. Also supplies the default for manifest sidecar reads.")
    )

    MANIFEST_COMPRESSION: ConfigOption[str] = (
        ConfigOptions.key("manifest.compression")
        .string_type()
        .default_value("zstd")
        .with_description("Default file compression for manifest.")
    )

    MANIFEST_TARGET_FILE_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("manifest.target-file-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(8))
        .with_description("Suggested file size of a manifest file.")
    )

    # File format options
    PARQUET_WRITE_PAGE_INDEX_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("parquet.write-page-index.enabled")
        .boolean_type()
        .no_default_value()
        .with_description(
            "Whether Python Parquet writers write page indexes. Enabled by default on PyArrow >= 13, "
            "disabled on older versions. Explicit true requires PyArrow >= 13. "
            "Only affects newly written files; independent of read-side index filtering."
        )
    )

    FILE_FORMAT: ConfigOption[str] = (
        ConfigOptions.key("file.format")
        .string_type()
        .default_value(FILE_FORMAT_PARQUET)
        .with_description("Specify the message format of data files.")
    )

    FILE_COMPRESSION: ConfigOption[str] = (
        ConfigOptions.key("file.compression")
        .string_type()
        .default_value("zstd")
        .with_description("Default file compression format. For faster read and write, it is recommended to use zstd.")
    )

    FILE_COMPRESSION_ZSTD_LEVEL: ConfigOption[int] = (
        ConfigOptions.key("file.compression.zstd-level")
        .int_type()
        .default_value(1)
        .with_description(
            "Default file compression zstd level. For higher compression rates, it can be configured to 9, "
            "but the read and write speed will significantly decrease."
        )
    )

    FILE_COMPRESSION_PER_LEVEL: ConfigOption[Dict[str, str]] = (
        ConfigOptions.key("file.compression.per.level")
        .map_type()
        .default_value({})
        .with_description(
            "Define different compression policies for different level LSM data files, "
            "you can add the level and the corresponding compression type."
        )
    )

    FILE_FORMAT_PER_LEVEL: ConfigOption[Dict[str, str]] = (
        ConfigOptions.key("file.format.per.level")
        .map_type()
        .default_value({})
        .with_description(
            "Define different format types for different level LSM data files, "
            "you can add the level and the corresponding format type."
        )
    )

    FILE_BLOCK_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("file.block-size")
        .memory_type()
        .no_default_value()
        .with_description("Define the data block size.")
    )

    MOSAIC_STATS_COLUMNS: ConfigOption[str] = (
        ConfigOptions.key("mosaic.stats-columns")
        .string_type()
        .default_value("")
        .with_description(
            "Comma-separated list of column names to collect statistics for. "
            "Empty means no statistics collection."
        )
    )

    VORTEX_COMPACT_ENCODINGS: ConfigOption[bool] = (
        ConfigOptions.key("vortex.compact-encodings")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether Python writers use the compact Vortex encodings, which make files smaller "
            "and reads somewhat slower. Java writers always use the default encodings.")
    )

    VORTEX_WRITE_EDITION: ConfigOption[str] = (
        ConfigOptions.key("vortex.write.edition")
        .string_type()
        .default_value("core2025.10.0")
        .with_description(
            "The Vortex edition that writers use. An edition sets the encodings and layouts that "
            "a file can contain, and each edition has a minimum Vortex version that can read it. "
            "The default, core2025.10.0, is readable by Paimon 2.0 and 2.1 in Java and in "
            "PyPaimon. Set a newer edition, for example core2026.08.3, only after all readers of the table use a "
            "Vortex version that reads it. After a file is written with a newer edition, older "
            "readers cannot read it, so a roll back of the readers then also needs a rewrite of "
            "these files.")
    )

    MOSAIC_NUM_BUCKETS: ConfigOption[int] = (
        ConfigOptions.key("mosaic.num-buckets")
        .int_type()
        .no_default_value()
        .with_description("Number of column buckets for parallel IO.")
    )

    METADATA_STATS_MODE: ConfigOption[str] = (
        ConfigOptions.key("metadata.stats-mode")
        .string_type()
        .default_value("truncate(16)")
        .with_description("Metadata statistics mode: none, counts, full or truncate(N).")
    )

    BLOB_AS_DESCRIPTOR: ConfigOption[bool] = (
        ConfigOptions.key("blob-as-descriptor")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to return blob values as serialized BlobDescriptor bytes when reading.")
    )

    BLOB_FIELD: ConfigOption[str] = (
        ConfigOptions.key("blob-field")
        .string_type()
        .no_default_value()
        .with_description("Comma-separated column names that should be stored as blob type.")
    )

    VIDEO_FRAME_FIELD: ConfigOption[str] = (
        ConfigOptions.key("video-frame-field")
        .string_type()
        .no_default_value()
        .with_description(
            "Comma-separated scalar BLOB fields whose logical values are "
            "frames in encoded videos packed into '.video' files. Payload "
            "boundaries may be nested across fields, but every change must "
            "occur at a logical episode boundary."
        )
    )

    BLOB_DESCRIPTOR_FIELD: ConfigOption[str] = (
        ConfigOptions.key("blob-descriptor-field")
        .string_type()
        .no_default_value()
        .with_description(
            "Comma-separated BLOB field names that should be stored as serialized BlobDescriptor bytes "
            "inline in normal data files."
        )
    )

    BLOB_VIEW_FIELD: ConfigOption[str] = (
        ConfigOptions.key("blob-view-field")
        .string_type()
        .no_default_value()
        .with_description("Comma-separated field names to treat as BLOB view fields.")
    )

    BLOB_VIEW_RESOLVE_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("blob-view.resolve.enabled")
        .boolean_type()
        .default_value(True)
        .with_description(
            "Whether to resolve blob-view-field values from upstream tables at "
            "read time. Set to false to preserve BlobViewStruct references when "
            "forwarding blob view values to another blob-view table."
        )
    )

    VECTOR_FIELD: ConfigOption[str] = (
        ConfigOptions.key("vector-field")
        .string_type()
        .no_default_value()
        .with_description("Comma-separated column names that should be stored as vector type.")
    )

    TARGET_FILE_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("target-file-size")
        .memory_type()
        .no_default_value()
        .with_description("The target file size for data files.")
    )

    TARGET_FILE_ROW_NUM: ConfigOption[int] = (
        ConfigOptions.key("target-file-row-num")
        .long_type()
        .default_value((1 << 63) - 1)
        .with_description(
            "Target number of rows per newly written data file. PyPaimon format-table "
            "and data-evolution append-table writers split files at this limit; "
            "primary-key, blob and vector writers fail fast when this option is enabled."
        )
    )

    BLOB_TARGET_FILE_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("blob.target-file-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(256))
        .with_description("The target file size for blob files.")
    )

    BLOB_COPY_BUFFER_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("blob.copy-buffer-size")
        .memory_type()
        .default_value(MemorySize.of_kibi_bytes(256))
        .with_description("Buffer size used when copying BLOB payloads into BLOB files.")
    )

    VECTOR_FILE_FORMAT: ConfigOption[str] = (
        ConfigOptions.key("vector.file.format")
        .string_type()
        .no_default_value()
        .with_description("Store VECTOR type columns separately in the specified file format.")
    )

    VECTOR_TARGET_FILE_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("vector.target-file-size")
        .memory_type()
        .no_default_value()
        .with_description("Target file size for vector data. Default is the same as target-file-size.")
    )

    DATA_FILE_PREFIX: ConfigOption[str] = (
        ConfigOptions.key("data-file.prefix")
        .string_type()
        .default_value("data-")
        .with_description("Specify the file name prefix of data files.")
    )

    DATA_FILE_PATH_DIRECTORY: ConfigOption[str] = (
        ConfigOptions.key("data-file.path-directory")
        .string_type()
        .no_default_value()
        .with_description("Specify the path directory of data files.")
    )
    # Scan options
    SCAN_MODE: ConfigOption[StartupMode] = (
        ConfigOptions.key("scan.mode")
        .enum_type(StartupMode)
        .default_value(StartupMode.DEFAULT)
        .with_description(
            "Scan startup mode for the table. "
            "'default' resolves the actual mode from other scan options. "
            "'latest-full' reads the latest snapshot then streams changes. "
            "'latest' only streams changes without an initial snapshot. "
            "'latest-delta' reads newly changed files from the latest snapshot. "
            "'from-timestamp' reads from a specific timestamp. "
            "'from-snapshot' reads from a specific snapshot. "
            "'incremental' reads incremental changes between two snapshots/tags."
        )
    )

    SCAN_FALLBACK_BRANCH: ConfigOption[str] = (
        ConfigOptions.key("scan.fallback-branch")
        .string_type()
        .no_default_value()
        .with_description("The fallback branch for scanning.")
    )

    INCREMENTAL_BETWEEN: ConfigOption[str] = (
        ConfigOptions.key("incremental-between")
        .string_type()
        .no_default_value()
        .with_description("Read changes between start snapshot (exclusive) and end snapshot (inclusive).")
    )

    INCREMENTAL_BETWEEN_SCAN_MODE: ConfigOption[IncrementalBetweenScanMode] = (
        ConfigOptions.key("incremental-between-scan-mode")
        .enum_type(IncrementalBetweenScanMode)
        .default_value(IncrementalBetweenScanMode.AUTO)
        .with_description("Scan mode for incremental changes between snapshots.")
    )

    INCREMENTAL_BETWEEN_TIMESTAMP: ConfigOption[str] = (
        ConfigOptions.key("incremental-between-timestamp")
        .string_type()
        .no_default_value()
        .with_description("The timestamp range for incremental reading.")
    )

    INCREMENTAL_TO_AUTO_TAG: ConfigOption[str] = (
        ConfigOptions.key("incremental-to-auto-tag")
        .string_type()
        .no_default_value()
        .with_description("Read changes between an earlier auto-created tag and the specified end tag (inclusive).")
    )

    INCREMENTAL_SCAN_KEYS = [
        INCREMENTAL_BETWEEN.key(),
        INCREMENTAL_BETWEEN_TIMESTAMP.key(),
        INCREMENTAL_TO_AUTO_TAG.key(),
    ]

    INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT: ConfigOption[bool] = (
        ConfigOptions.key("incremental-between-tag-to-snapshot")
        .boolean_type()
        .default_value(False)
        .with_description("Read incremental changes between the snapshots corresponding to the tags.")
    )

    SCAN_TAG_NAME: ConfigOption[str] = (
        ConfigOptions.key("scan.tag-name")
        .string_type()
        .no_default_value()
        .with_description("Optional tag name used in case of 'from-snapshot' scan mode.")
    )

    SCAN_VERSION: ConfigOption[str] = (
        ConfigOptions.key("scan.version")
        .string_type()
        .no_default_value()
        .with_description("Time-travel version: tag name, watermark-<value>, or snapshot id; tags take precedence.")
    )

    SCAN_SNAPSHOT_ID: ConfigOption[int] = (
        ConfigOptions.key("scan.snapshot-id")
        .long_type()
        .no_default_value()
        .with_description(
            "Optional snapshot id used in case of 'from-snapshot' or "
            "'from-snapshot-full' scan mode."
        )
    )

    SCAN_TIMESTAMP_MILLIS: ConfigOption[int] = (
        ConfigOptions.key("scan.timestamp-millis")
        .long_type()
        .no_default_value()
        .with_description(
            "Optional timestamp in milliseconds used for time travel to the "
            "latest snapshot equal to or earlier than the given timestamp."
        )
    )

    SCAN_TIMESTAMP: ConfigOption[str] = (
        ConfigOptions.key("scan.timestamp")
        .string_type()
        .no_default_value()
        .with_description(
            "Optional timestamp string (e.g. '2023-12-01 12:00:00') used for "
            "time travel. Will be converted to milliseconds internally."
        )
    )

    SCAN_WATERMARK: ConfigOption[int] = (
        ConfigOptions.key("scan.watermark")
        .long_type()
        .no_default_value()
        .with_description(
            "Optional watermark used for time travel to the first snapshot "
            "with watermark greater than or equal to the given value."
        )
    )

    # Point-in-time selectors are dynamic only, matching Java CoreOptions.
    TIME_TRAVEL_KEYS = [
        SCAN_VERSION.key(),
        SCAN_SNAPSHOT_ID.key(),
        SCAN_TAG_NAME.key(),
        SCAN_WATERMARK.key(),
        SCAN_TIMESTAMP.key(),
        SCAN_TIMESTAMP_MILLIS.key(),
    ]

    @staticmethod
    def validate_schema_option(key: str) -> None:
        if key in CoreOptions.TIME_TRAVEL_KEYS or key == 'log.scan.timestamp-millis':
            raise ValueError(
                f"Option '{key}' can only be used as a dynamic option and cannot be stored in the table schema.")

    SCAN_FILE_CREATION_TIME_MILLIS: ConfigOption[int] = (
        ConfigOptions.key("scan.file-creation-time-millis")
        .long_type()
        .no_default_value()
        .with_description(
            "After configuring this time, only the data files created after this time will be read."
        )
    )

    SCAN_CREATION_TIME_MILLIS: ConfigOption[int] = (
        ConfigOptions.key("scan.creation-time-millis")
        .long_type()
        .no_default_value()
        .with_description(
            "Optional timestamp used in case of 'from-creation-timestamp' scan mode."
        )
    )

    SOURCE_SPLIT_TARGET_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("source.split.target-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(128))
        .with_description("The target size of a source split when scanning a table.")
    )

    SOURCE_SPLIT_OPEN_FILE_COST: ConfigOption[MemorySize] = (
        ConfigOptions.key("source.split.open-file-cost")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(4))
        .with_description(
            "The estimated cost to open a file, used when scanning a table. "
            "It is used to avoid opening too many small files."
        )
    )
    DELETION_VECTORS_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("deletion-vectors.enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to enable deletion vectors.")
    )

    DELETION_VECTORS_MERGE_ON_READ: ConfigOption[bool] = (
        ConfigOptions.key("deletion-vectors.merge-on-read")
        .boolean_type()
        .default_value(False)
        .with_description("Whether batch reads merge level-0 files when deletion vectors are enabled.")
    )

    INDEX_FILE_IN_DATA_FILE_DIR: ConfigOption[bool] = (
        ConfigOptions.key("index-file-in-data-file-dir")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to store bucket index files in the data file directory.")
    )

    SCAN_NATIVE_PLAN_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("scan.native-plan.enabled")
        .boolean_type()
        .default_value(True)
        .with_description("Plan splits via the native (pypaimon_rust) planner "
                          "instead of the Python manifest scanner; the pypaimon "
                          "reader still reads the files.")
    )

    READ_NATIVE_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("read.native.enabled")
        .boolean_type()
        .default_value(True)
        .with_description("Read data via pypaimon_rust and return PyArrow batches. "
                          "This also requests native split planning unless explicitly disabled; unsupported "
                          "routes fall back to pypaimon.")
    )

    COMMIT_NATIVE_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("commit.native.enabled")
        .boolean_type()
        .default_value(True)
        .with_description("Commit append and batch overwrite messages via pypaimon_rust. Unsupported "
                          "operations use Python before any native commit is attempted.")
    )

    WRITE_NATIVE_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("write.native.enabled")
        .boolean_type()
        .default_value(True)
        .with_description("Write Arrow data via pypaimon_rust when the table and "
                          "writer API are supported. Unsupported routes use Python "
                          "before any native data is written.")
    )

    CHANGELOG_PRODUCER: ConfigOption[ChangelogProducer] = (
        ConfigOptions.key("changelog-producer")
        .enum_type(ChangelogProducer)
        .default_value(ChangelogProducer.NONE)
        .with_description("The changelog producer for streaming reads. "
                          "Options: none, input, full-compaction, lookup.")
    )

    CHANGELOG_FILE_FORMAT: ConfigOption[str] = (
        ConfigOptions.key("changelog-file.format")
        .string_type()
        .no_default_value()
        .with_description("Specify the file format of changelog files. "
                          "Currently parquet, avro and orc are supported.")
    )

    MERGE_ENGINE: ConfigOption[MergeEngine] = (
        ConfigOptions.key("merge-engine")
        .enum_type(MergeEngine)
        .default_value(MergeEngine.DEDUPLICATE)
        .with_description("Specify the merge engine for table with primary key. "
                          "Options: deduplicate, partial-update, sparse-update, aggregation, first-row.")
    )

    IGNORE_DELETE: ConfigOption[bool] = (
        ConfigOptions.key("ignore-delete")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to ignore delete records.")
    )

    SEQUENCE_FIELD: ConfigOption[str] = (
        ConfigOptions.key("sequence.field")
        .string_type()
        .no_default_value()
        .with_description("The field that generates the sequence number for "
                          "primary key table, the sequence number determines "
                          "which data is the most recent.")
    )

    SEQUENCE_FIELD_SORT_ORDER: ConfigOption[SortOrder] = (
        ConfigOptions.key("sequence.field.sort-order")
        .enum_type(SortOrder)
        .default_value(SortOrder.ASCENDING)
        .with_description("Specify the order of sequence.field.")
    )

    # Commit options
    COMMIT_USER_PREFIX: ConfigOption[str] = (
        ConfigOptions.key("commit.user-prefix")
        .string_type()
        .no_default_value()
        .with_description("The prefix for commit user.")
    )

    SNAPSHOT_IGNORE_EMPTY_COMMIT: ConfigOption[bool] = (
        ConfigOptions.key("snapshot.ignore-empty-commit")
        .boolean_type()
        .no_default_value()
        .with_description(
            "Whether to skip append commits without changes. "
            "PyPaimon defaults to true; false allows tagging an empty table."
        )
    )

    REST_COMMIT_LOCK_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("rest.commit.lock-enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Whether the REST catalog supports commit leases for this table.")
    )

    REST_COMMIT_RETRY_ACQUIRE_LOCK: ConfigOption[bool] = (
        ConfigOptions.key("rest.commit.retry-acquire-lock")
        .boolean_type()
        .default_value(False)
        .with_description("Acquire a REST commit lease on publication retries. Requires "
                          "rest.commit.lock-enabled on the table. The first attempt is optimistic.")
    )

    COMMIT_DISCARD_DUPLICATE_FILES: ConfigOption[bool] = (
        ConfigOptions.key("commit.discard-duplicate-files")
        .boolean_type()
        .default_value(False)
        .with_description("Discard files already present in the current snapshot on append. "
                          "Requires scanning the affected partitions at commit time.")
    )

    COMMIT_MAX_RETRIES: ConfigOption[int] = (
        ConfigOptions.key("commit.max-retries")
        .int_type()
        .default_value(10)
        .with_description("Maximum number of retries for commit operations.")
    )

    COMMIT_TIMEOUT: ConfigOption[timedelta] = (
        ConfigOptions.key("commit.timeout")
        .duration_type()
        .no_default_value()
        .with_description("Timeout for commit operations (e.g., '10s', '5m'). If not set, effectively unlimited.")
    )

    COMMIT_MIN_RETRY_WAIT: ConfigOption[timedelta] = (
        ConfigOptions.key("commit.min-retry-wait")
        .duration_type()
        .default_value(timedelta(milliseconds=10))
        .with_description("Minimum wait time between commit retries (e.g., '10ms', '100ms').")
    )

    COMMIT_MAX_RETRY_WAIT: ConfigOption[timedelta] = (
        ConfigOptions.key("commit.max-retry-wait")
        .duration_type()
        .default_value(timedelta(seconds=10))
        .with_description("Maximum wait time between commit retries (e.g., '1s', '10s').")
    )

    ROW_TRACKING_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("row-tracking.enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to enable row tracking.")
    )

    ROW_TRACKING_PARTITION_GROUP_ON_COMMIT: ConfigOption[bool] = (
        ConfigOptions.key("row-tracking.partition-group-on-commit")
        .boolean_type()
        .default_value(True)
        .with_description(
            "When row-tracking is enabled, whether to group new file metas "
            "by partition before commit, so that assigned row IDs are "
            "contiguous within each partition."
        )
    )

    DATA_EVOLUTION_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("data-evolution.enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to enable data evolution.")
    )

    DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("data-evolution.write-cols-optimization.enabled")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether to omit write columns from data file metadata when a "
            "data evolution file contains all non-dedicated columns. Readers "
            "always support the omitted metadata, but writing it is disabled "
            "by default for compatibility with older readers."
        )
    )

    DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("data-evolution.row-id-conflict-rewrite.max-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(256))
        .with_description(
            "Maximum total size of current data files whose row-id ranges "
            "PyPaimon may automatically rebase staged updates against when "
            "a concurrent compaction changes file boundaries. Set to 0 B "
            "to disable."
        )
    )

    DATA_EVOLUTION_ROW_SIDECAR_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("data-evolution.row-sidecar.enabled")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether to generate row-store sidecar files for normal data files on data evolution tables."
        )
    )

    DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTED_ROWS: ConfigOption[int] = (
        ConfigOptions.key("data-evolution.row-sidecar.max-selected-rows")
        .long_type()
        .default_value(4096)
        .with_description(
            "Maximum selected row count for reading a row-store sidecar file."
        )
    )

    DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTION_RATIO: ConfigOption[float] = (
        ConfigOptions.key("data-evolution.row-sidecar.max-selection-ratio")
        .double_type()
        .default_value(0.05)
        .with_description(
            "Maximum selected row ratio for reading a row-store sidecar file."
        )
    )
    # External paths options
    DATA_FILE_EXTERNAL_PATHS: ConfigOption[str] = (
        ConfigOptions.key("data-file.external-paths")
        .string_type()
        .no_default_value()
        .with_description("External paths for data files, separated by comma.")
    )

    DATA_FILE_EXTERNAL_PATHS_STRATEGY: ConfigOption[str] = (
        ConfigOptions.key("data-file.external-paths.strategy")
        .string_type()
        .default_value(ExternalPathStrategy.NONE)
        .with_description(
            "Strategy for selecting external paths. "
            "Options: none, round-robin, specific-fs, entropy-inject, weight-robin."
        )
    )

    DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS: ConfigOption[str] = (
        ConfigOptions.key("data-file.external-paths.specific-fs")
        .string_type()
        .no_default_value()
        .with_description("Specific filesystem for external paths when using specific-fs strategy.")
    )

    DATA_FILE_EXTERNAL_PATHS_WEIGHTS: ConfigOption[str] = (
        ConfigOptions.key("data-file.external-paths.weights")
        .string_type()
        .no_default_value()
        .with_description(
            "Weights for external paths when strategy is weight-robin. "
            "Format: comma-separated positive integers corresponding to paths in order."
        )
    )

    # Global Index options
    GLOBAL_INDEX_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("global-index.enabled")
        .boolean_type()
        .default_value(True)
        .with_description("Whether to enable global index for scan.")
    )

    GLOBAL_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = (
        ConfigOptions.key("global-index.search-mode")
        .enum_type(GlobalIndexSearchMode)
        .no_default_value()
        .with_description("Fallback search mode for global index queries.")
    )

    SCALAR_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = (
        ConfigOptions.key("scalar-index.search-mode")
        .enum_type(GlobalIndexSearchMode)
        .default_value(GlobalIndexSearchMode.FULL)
        .with_description("Search mode for ordinary Data Evolution scalar batch scans. An explicit "
                          "setting also serves as a fallback for scalar prefilters.")
    )

    SCALAR_INDEX_PREFILTER_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = (
        ConfigOptions.key("scalar-index.prefilter.search-mode")
        .enum_type(GlobalIndexSearchMode)
        .default_value(GlobalIndexSearchMode.FAST)
        .with_description("Search mode for scalar prefilters in vector and full-text search. If unset, "
                          "use an explicit scalar-index.search-mode, then an explicit "
                          "global-index.search-mode, then fast.")
    )

    VECTOR_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = (
        ConfigOptions.key("vector-index.search-mode")
        .enum_type(GlobalIndexSearchMode)
        .default_value(GlobalIndexSearchMode.FAST)
        .with_description("Search mode for vector index queries.")
    )

    FULL_TEXT_INDEX_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = (
        ConfigOptions.key("full-text-index.search-mode")
        .enum_type(GlobalIndexSearchMode)
        .default_value(GlobalIndexSearchMode.FAST)
        .with_description("Search mode for full-text index queries.")
    )

    GLOBAL_INDEX_EXTERNAL_PATHS: ConfigOption[str] = (
        ConfigOptions.key("global-index.external-paths")
        .string_type()
        .no_default_value()
        .with_description("Comma-separated global index root directories.")
    )

    GLOBAL_INDEX_FILTER_REFINE_FROM_DATA: ConfigOption[bool] = (
        ConfigOptions.key("global-index.filter.refine-from-data")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether vector search may read filter columns to verify candidate-only scalar index matches. "
            "When false, inexact index candidates are excluded from the search.")
    )

    GLOBAL_INDEX_THREAD_NUM: ConfigOption[int] = (
        ConfigOptions.key("global-index.thread-num")
        .int_type()
        .default_value(32)
        .with_description(
            "The maximum number of concurrent threads for global index I/O. "
            "Defaults to 32 for optimal I/O parallelism."
        )
    )

    GLOBAL_INDEX_ROW_COUNT_PER_SHARD: ConfigOption[int] = (
        ConfigOptions.key("global-index.row-count-per-shard")
        .long_type()
        .default_value(100000)
        .with_description("Row count per shard for global index.")
    )

    GLOBAL_INDEX_BUILD_PARALLELISM: ConfigOption[int] = (
        ConfigOptions.key("global-index.build.parallelism")
        .int_type()
        .default_value(1)
        .with_description(
            "Number of global index shards built concurrently by the local "
            "builder, including native builds. Each shard may also use native worker threads, "
            "so increase this value conservatively."
        )
    )

    GLOBAL_INDEX_COLUMN_UPDATE_ACTION: ConfigOption[GlobalIndexColumnUpdateAction] = (
        ConfigOptions.key("global-index.column-update-action")
        .enum_type(GlobalIndexColumnUpdateAction)
        .default_value(GlobalIndexColumnUpdateAction.THROW_ERROR)
        .with_description(
            "Defines the action to take when an update modifies columns that "
            "are covered by a global index. IGNORE leaves existing index files "
            "unchanged and may make the index stale."
        )
    )

    BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("btree-index.fallback-scan-max-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(256))
        .with_description(
            "The maximum total BTree global index file size to allow fallback index scans."
        )
    )

    BTREE_INDEX_BLOCK_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("btree-index.block-size")
        .memory_type()
        .default_value(MemorySize.of_kibi_bytes(64))
        .with_description("The block size to use for BTree global indexes.")
    )

    BTREE_INDEX_BLOOM_FILTER_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("btree-index.bloom-filter.enabled")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether to enable the Bloom filter for BTree index point lookups."
        )
    )

    SORTED_INDEX_RECORDS_PER_FILE: ConfigOption[int] = (
        ConfigOptions.key("sorted-index.records-per-file")
        .long_type()
        .default_value(25_000_000)
        .with_description("The expected number of records per sorted global index file.")
    )

    BTREE_INDEX_RECORDS_PER_RANGE: ConfigOption[int] = (
        ConfigOptions.key("btree-index.records-per-range")
        .long_type()
        .default_value(10_000_000)
        .with_description(
            "The expected number of records per BTree global index file."
        )
    )

    BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("bitmap-index.fallback-scan-max-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(256))
        .with_description(
            "The maximum total bitmap global index file size to allow fallback dictionary scans."
        )
    )

    BITMAP_INDEX_DICTIONARY_BLOCK_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("bitmap-index.dictionary-block-size")
        .memory_type()
        .default_value(MemorySize.of_kibi_bytes(16))
        .with_description(
            "The target dictionary block size for bitmap global indexes."
        )
    )

    BITMAP_INDEX_COMPRESSION: ConfigOption[str] = (
        ConfigOptions.key("bitmap-index.compression")
        .string_type()
        .default_value("none")
        .with_description("Compression algorithm for bitmap global index blocks.")
    )

    BITMAP_INDEX_COMPRESSION_LEVEL: ConfigOption[int] = (
        ConfigOptions.key("bitmap-index.compression-level")
        .int_type()
        .default_value(1)
        .with_description(
            "Compression level for bitmap global index block compression."
        )
    )

    LOCAL_CACHE_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("local-cache.enabled")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Whether to enable local block cache for file reads. "
            "If local-cache.dir is configured, disk cache is used; otherwise memory cache is used."
        )
    )

    LOCAL_CACHE_DIR: ConfigOption[str] = (
        ConfigOptions.key("local-cache.dir")
        .string_type()
        .no_default_value()
        .with_description(
            "Directory for local block cache on disk. "
            "If not configured, memory cache is used instead."
        )
    )

    LOCAL_CACHE_MAX_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("local-cache.max-size")
        .memory_type()
        .no_default_value()
        .with_description("Maximum total size of the local block cache. Unlimited by default.")
    )

    LOCAL_CACHE_BLOCK_SIZE: ConfigOption[MemorySize] = (
        ConfigOptions.key("local-cache.block-size")
        .memory_type()
        .default_value(MemorySize.of_mebi_bytes(1))
        .with_description("Block size for local cache.")
    )

    LOCAL_CACHE_WHITELIST: ConfigOption[str] = (
        ConfigOptions.key("local-cache.whitelist")
        .string_type()
        .default_value("meta,global-index")
        .with_description(
            "Comma-separated list of file types to cache. "
            "Supported values: meta, global-index, bucket-index, data, "
            "structured-data, file-index, or * for all of them."
        )
    )

    READ_BATCH_SIZE: ConfigOption[int] = (
        ConfigOptions.key("read.batch-size")
        .int_type()
        .default_value(1024)
        .with_description("Read batch size for any file format if it supports.")
    )

    WRITE_LEROBOT_REMUX_EPISODES: ConfigOption[bool] = (
        ConfigOptions.key("write.lerobot.remux-episodes")
        .boolean_type()
        .default_value(False)
        .with_description(
            "Remux each LeRobot Episode without re-encoding. When false, "
            "Ray copies task-exclusive MP4s and remuxes shared files by task.")
    )

    READ_VIDEO_MAX_OPEN_DECODERS: ConfigOption[int] = (
        ConfigOptions.key("read.video.max-open-decoders")
        .int_type()
        .default_value(16)
        .with_description(
            "Maximum cached video decoders per video feature in a PyPaimon "
            "LeRobot DataLoader worker.")
    )

    READ_VIDEO_MAX_CACHED_FILES: ConfigOption[int] = (
        ConfigOptions.key("read.video.max-cached-files")
        .int_type()
        .default_value(0)
        .with_description("Maximum cached Arrow S3/OSS video file handles per collator. 0 disables pooling.")
    )

    READ_VIDEO_PREFETCH_MAX_BYTES: ConfigOption[int] = (
        ConfigOptions.key("read.video.prefetch-max-bytes")
        .int_type()
        .default_value(0)
        .with_description(
            "Encoded video bytes retained by whole-payload prefetch across cached "
            "decoders per video feature and worker. 0 disables prefetch. "
            "Decoder buffers, decoded frames and temporary copies are additional.")
    )

    READ_VIDEO_DECODE_PARALLELISM: ConfigOption[int] = (
        ConfigOptions.key("read.video.decode-parallelism")
        .int_type()
        .default_value(16)
        .with_description(
            "Maximum concurrent video payload decodes shared by all cameras in a "
            "PyPaimon LeRobot Dataset worker.")
    )

    READ_VIDEO_CODEC_THREADS: ConfigOption[int] = (
        ConfigOptions.key("read.video.codec-threads")
        .int_type()
        .default_value(1)
        .with_description(
            "FFmpeg threads per PyAV or indexed TorchCodec decoder in a LeRobot worker. "
            "0 keeps automatic selection; 1 avoids nested codec parallelism.")
    )

    READ_VIDEO_DECODERS_PER_PAYLOAD: ConfigOption[int] = (
        ConfigOptions.key("read.video.decoders-per-payload")
        .int_type()
        .default_value(4)
        .with_description(
            "Maximum independent decoders for single-payload LeRobot video windows, "
            "bounded by read.video.decode-parallelism and read.video.max-open-decoders.")
    )

    PARQUET_COLUMN_INDEX_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("parquet.filter.columnindex.enabled")
        .boolean_type()
        .default_value(True)
        .with_description(
            "Enable Parquet page-index pruning. PyPaimon currently uses OffsetIndex "
            "metadata for contiguous row windows. "
            "Requires existing offset indexes; nested fields use common leaf row boundaries. "
            "Unsupported or expensive selections use the ordinary reader. "
            "Does not enable ColumnIndex predicate filtering."
        )
    )

    READ_PARALLELISM: ConfigOption[int] = (
        ConfigOptions.key("read.parallelism")
        .int_type()
        .no_default_value()
        .with_description(
            "Parallelism for reading splits within a single TableRead call. "
            "When unset (the default), reads auto-scale to "
            "min(number of splits, CPU count). Set to 1 to force serial "
            "reads, or to a specific value >= 1 to cap the thread pool that "
            "reads splits concurrently and assembles the result in input "
            "order. Has no effect when fewer than 2 splits are passed.")
    )

    ADD_COLUMN_BEFORE_PARTITION: ConfigOption[bool] = (
        ConfigOptions.key("add-column-before-partition")
        .boolean_type()
        .default_value(False)
        .with_description(
            "When adding a new column, if the table has partition keys, "
            "insert the new column before the first partition column by default."
        )
    )

    VARIANT_SHREDDING_SCHEMA: ConfigOption[str] = (
        ConfigOptions.key("variant.shreddingSchema")
        .string_type()
        .no_default_value()
        .with_description(
            "JSON-encoded ROW type specifying which VARIANT sub-fields to shred when "
            "writing Parquet (static shredding mode). The top-level fields map VARIANT "
            "column names to their sub-field schemas. "
            "Alias: 'parquet.variant.shreddingSchema'. "
            "Example: '{\"type\":\"ROW\",\"fields\":[{\"id\":0,\"name\":\"payload\","
            "\"type\":{\"type\":\"ROW\",\"fields\":[{\"id\":0,\"name\":\"age\","
            "\"type\":\"BIGINT\"}]}}]}'"
        )
    )

    QUERY_AUTH_ENABLED: ConfigOption[bool] = (
        ConfigOptions.key("query-auth.enabled")
        .boolean_type()
        .default_value(False)
        .with_description("Whether to enable query auth.")
    )

    PARTITION_DEFAULT_NAME: ConfigOption[str] = (
        ConfigOptions.key("partition.default-name")
        .string_type()
        .default_value("__DEFAULT_PARTITION__")
        .with_description(
            "The default partition name in case the dynamic partition"
            " column value is null/empty string."
        )
    )

    PARTITION_GENERATE_LEGACY_NAME: ConfigOption[bool] = (
        ConfigOptions.key("partition.legacy-name")
        .boolean_type()
        .default_value(True)
        .with_description(
            "Use legacy Java toString partition names; otherwise use casts to string."
        )
    )

    DYNAMIC_PARTITION_OVERWRITE: ConfigOption[bool] = (
        ConfigOptions.key("dynamic-partition-overwrite")
        .boolean_type()
        .default_value(True)
        .with_description(
            "Whether only overwrite dynamic partition when overwriting a partitioned table "
            "with dynamic partition columns. Works only when the table has partition keys."
        )
    )

    def __init__(self, options: Options, native_schema_supported: bool = True):
        self.options = options
        self._native_schema_supported = native_schema_supported

    def set(self, key: ConfigOption, value):
        self.options.set(key, value)

    @staticmethod
    def copy(options: 'CoreOptions') -> 'CoreOptions':
        return CoreOptions(options.options.copy(), options._native_schema_supported)

    @staticmethod
    def from_dict(options: dict) -> 'CoreOptions':
        return CoreOptions(Options(options))

    @staticmethod
    def primary_key_nullable_from_dict(options: dict) -> bool:
        return Options(options).get(CoreOptions.PRIMARY_KEY_NULLABLE)

    def path(self, default=None):
        return self.options.get(CoreOptions.PATH, default)

    def auto_create(self, default=None):
        return self.options.get(CoreOptions.AUTO_CREATE, default)

    def type(self, default=None):
        return self.options.get(CoreOptions.TYPE, default)

    def branch(self, default=None):
        return self.options.get(CoreOptions.BRANCH, default)

    def bucket(self, default=None):
        return self.options.get(CoreOptions.BUCKET, default)

    def bucket_key(self, default=None):
        return self.options.get(CoreOptions.BUCKET_KEY, default)

    def primary_key_nullable(self, default=None):
        return self.options.get(CoreOptions.PRIMARY_KEY_NULLABLE, default)

    def dynamic_bucket_target_row_num(self, default=None):
        return self.options.get(CoreOptions.DYNAMIC_BUCKET_TARGET_ROW_NUM, default)

    def dynamic_bucket_max_buckets(self, default=None):
        return self.options.get(CoreOptions.DYNAMIC_BUCKET_MAX_BUCKETS, default)

    def postpone_batch_write_fixed_bucket(self, default=None):
        return self.options.get(
            CoreOptions.POSTPONE_BATCH_WRITE_FIXED_BUCKET, default
        )

    def postpone_batch_write_fixed_bucket_max_parallelism(self, default=None):
        return self.options.get(
            CoreOptions.POSTPONE_BATCH_WRITE_FIXED_BUCKET_MAX_PARALLELISM,
            default,
        )

    def postpone_default_bucket_num(self):
        value = self.options.get(CoreOptions.POSTPONE_DEFAULT_BUCKET_NUM)
        if value is not None and not 0 < value <= 2147483647:
            raise ValueError('postpone.default-bucket-num must be a positive 32-bit integer')
        return value

    def postpone_target_row_num_per_bucket(self, default=None):
        return self.options.get(
            CoreOptions.POSTPONE_TARGET_ROW_NUM_PER_BUCKET, default
        )

    def postpone_target_size_per_bucket(self, default=None):
        if default is not None and not isinstance(default, MemorySize):
            default = (
                MemorySize.of_bytes(default)
                if isinstance(default, int)
                else MemorySize.parse(default)
            )
        return self.options.get(
            CoreOptions.POSTPONE_TARGET_SIZE_PER_BUCKET, default
        ).get_bytes()

    def scan_manifest_parallelism(self, default=None):
        return self.options.get(CoreOptions.SCAN_MANIFEST_PARALLELISM, default)

    def manifest_compression(self, default=None):
        return self.options.get(CoreOptions.MANIFEST_COMPRESSION, default)

    def manifest_target_size(self, default=None):
        if default is not None and not isinstance(default, MemorySize):
            default = MemorySize.of_bytes(default) if isinstance(default, int) else MemorySize.parse(default)
        return self.options.get(CoreOptions.MANIFEST_TARGET_FILE_SIZE, default).get_bytes()

    def manifest_sidecar_enabled(self):
        enabled = self.options.get(CoreOptions.MANIFEST_SIDECAR_ENABLED)
        return self.manifest_sort_enabled() if enabled is None else enabled

    def manifest_sort_enabled(self):
        return self.options.get(CoreOptions.MANIFEST_SORT_ENABLED)

    def file_format(self, default=None):
        return self.options.get(CoreOptions.FILE_FORMAT, default).lower()

    def parquet_write_page_index_enabled(self) -> Optional[bool]:
        return self.options.get(CoreOptions.PARQUET_WRITE_PAGE_INDEX_ENABLED)

    def file_compression(self, default=None):
        return self.options.get(CoreOptions.FILE_COMPRESSION, default)

    def file_compression_zstd_level(self, default=None):
        return self.options.get(CoreOptions.FILE_COMPRESSION_ZSTD_LEVEL, default)

    def file_compression_per_level(self, default=None):
        return self.options.get(CoreOptions.FILE_COMPRESSION_PER_LEVEL, default)

    def file_format_per_level(self, default=None):
        return self.options.get(CoreOptions.FILE_FORMAT_PER_LEVEL, default)

    def file_block_size(self, default=None):
        return self.options.get(CoreOptions.FILE_BLOCK_SIZE, default)

    def mosaic_stats_columns(self, default=None):
        value = self.options.get(CoreOptions.MOSAIC_STATS_COLUMNS, default)
        if value is None:
            return []
        if isinstance(value, str):
            return [column.strip() for column in value.split(",") if column.strip()]
        if isinstance(value, (list, set, tuple)):
            return [str(column).strip() for column in value if str(column).strip()]
        return []

    def vortex_compact_encodings(self, default=None):
        return self.options.get(CoreOptions.VORTEX_COMPACT_ENCODINGS, default)

    def vortex_write_edition(self, default=None):
        return self.options.get(CoreOptions.VORTEX_WRITE_EDITION, default)

    def mosaic_num_buckets(self, default=None):
        return self.options.get(CoreOptions.MOSAIC_NUM_BUCKETS, default)

    def blob_as_descriptor(self, default=None):
        return self.options.get(CoreOptions.BLOB_AS_DESCRIPTOR, default)

    def variant_shredding_schema(self) -> Optional[str]:
        val = self.options.get(CoreOptions.VARIANT_SHREDDING_SCHEMA)
        if val is None:
            # Support alias used by Java: parquet.variant.shreddingSchema
            val = self.options.data.get("parquet.variant.shreddingSchema")
        return val

    def blob_descriptor_fields(self, default=None):
        # Java's fallback key applies only when the canonical key is absent.
        if self.options.contains_key(CoreOptions.BLOB_DESCRIPTOR_FIELD.key()):
            value = self.options.get(CoreOptions.BLOB_DESCRIPTOR_FIELD, default)
        else:
            value = self.options.to_map().get('blob.stored-descriptor-fields', default)
        return CoreOptions._parse_field_set(value)

    def blob_view_fields(self, default=None):
        value = self.options.get(CoreOptions.BLOB_VIEW_FIELD, default)
        return CoreOptions._parse_field_set(value)

    def blob_field(self, default=None):
        value = self.options.get(CoreOptions.BLOB_FIELD, default)
        return CoreOptions._parse_field_set(value)

    def video_frame_field(self, default=None) -> Optional[str]:
        fields = self.video_frame_fields(default)
        if len(fields) > 1:
            raise ValueError(
                "'video-frame-field' configures multiple fields "
                f"{sorted(fields)}; use video_frame_fields()."
            )
        return next(iter(fields)) if fields else None

    def video_frame_fields(self, default=None):
        value = self.options.get(CoreOptions.VIDEO_FRAME_FIELD, default)
        return CoreOptions._parse_field_set(value)

    def blob_view_resolve_enabled(self, default=True):
        return self.options.get(CoreOptions.BLOB_VIEW_RESOLVE_ENABLED, default)

    @staticmethod
    def _parse_field_set(value):
        if value is None:
            return set()
        if isinstance(value, str):
            return {field.strip() for field in value.split(",") if field.strip()}
        if isinstance(value, (list, set, tuple)):
            return {str(field).strip() for field in value if str(field).strip()}
        return set()

    def target_file_size(self, has_primary_key, default=None):
        return self.options.get(CoreOptions.TARGET_FILE_SIZE,
                                MemorySize.of_mebi_bytes(
                                    128 if has_primary_key else 256) if default is None else MemorySize.parse(
                                    default)).get_bytes()

    def target_file_row_num(self):
        return self.options.get(CoreOptions.TARGET_FILE_ROW_NUM)

    def blob_target_file_size(self, default=None):
        """
        Args:
            default: The standby value when the configuration item does not exist. If default is also None,
            then use the default value of the configuration item itself.
        """
        if self.options.contains(CoreOptions.BLOB_TARGET_FILE_SIZE):
            return self.options.get(CoreOptions.BLOB_TARGET_FILE_SIZE, None).get_bytes()
        elif default is not None:
            return MemorySize.parse(default).get_bytes()
        else:
            return self.target_file_size(has_primary_key=False)

    def blob_copy_buffer_size(self):
        size = self.options.get(CoreOptions.BLOB_COPY_BUFFER_SIZE, None).get_bytes()
        # Java BlobFormatWriter stores the byte-array size in an int.
        max_size = (1 << 31) - 1
        if not 1 <= size <= max_size:
            raise ValueError(
                f"'{CoreOptions.BLOB_COPY_BUFFER_SIZE.key()}' must be between 1 byte and "
                f"{max_size} bytes, but was {size} bytes.")
        return size

    def vector_file_format(self, default=None):
        value = self.options.get(CoreOptions.VECTOR_FILE_FORMAT, default)
        return value.lower() if value is not None else None

    def with_vector_format(self) -> bool:
        return self.options.contains(CoreOptions.VECTOR_FILE_FORMAT)

    def vector_target_file_size(self, default=None):
        if self.options.contains(CoreOptions.VECTOR_TARGET_FILE_SIZE):
            return self.options.get(CoreOptions.VECTOR_TARGET_FILE_SIZE, None).get_bytes()
        elif default is not None:
            return MemorySize.parse(default).get_bytes()
        else:
            return self.target_file_size(has_primary_key=False)

    def data_file_prefix(self, default=None):
        return self.options.get(CoreOptions.DATA_FILE_PREFIX, default)

    def data_file_path_directory(self, default=None):
        return self.options.get(CoreOptions.DATA_FILE_PATH_DIRECTORY, default)

    def scan_mode(self, default=None):
        return self.options.get(CoreOptions.SCAN_MODE, default)

    def startup_mode(self) -> 'StartupMode':
        """Resolve the effective startup mode, matching Java CoreOptions.startupMode().

        If scan.mode is DEFAULT, auto-detects from other scan options.
        Maps deprecated FULL to LATEST_FULL.
        """
        mode = self.scan_mode()
        if mode == StartupMode.DEFAULT:
            if (self.options.contains(CoreOptions.SCAN_TIMESTAMP_MILLIS)
                    or self.options.contains(CoreOptions.SCAN_TIMESTAMP)):
                return StartupMode.FROM_TIMESTAMP
            elif (self.options.contains(CoreOptions.SCAN_SNAPSHOT_ID)
                  or self.options.contains(CoreOptions.SCAN_TAG_NAME)
                  or self.options.contains(CoreOptions.SCAN_WATERMARK)
                  or self.options.contains(CoreOptions.SCAN_VERSION)):
                return StartupMode.FROM_SNAPSHOT
            elif self.options.contains(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS):
                return StartupMode.FROM_FILE_CREATION_TIME
            elif self.options.contains(CoreOptions.SCAN_CREATION_TIME_MILLIS):
                return StartupMode.FROM_CREATION_TIMESTAMP
            elif any(self.options.contains_key(key) for key in CoreOptions.INCREMENTAL_SCAN_KEYS):
                return StartupMode.INCREMENTAL
            else:
                return StartupMode.LATEST_FULL
        elif mode == StartupMode.FULL:
            warnings.warn(
                "scan.mode 'full' is deprecated, use 'latest-full' instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            return StartupMode.LATEST_FULL
        else:
            return mode

    def scan_fallback_branch(self, default=None):
        return self.options.get(CoreOptions.SCAN_FALLBACK_BRANCH, default)

    def incremental_between_timestamp(self, default=None):
        return self.options.get(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP, default)

    def incremental_between(self):
        value = self.options.get(CoreOptions.INCREMENTAL_BETWEEN)
        # Java String.split discards trailing empty strings.
        parts = value.rstrip(',').split(',')
        if len(parts) != 2:
            raise ValueError(
                "The incremental-between must specific start(exclusive) and end snapshot,"
                " for example, 'incremental-between'='5,10' means changes between snapshot 5 and snapshot 10. But is: "
                + value)
        return parts[0], parts[1]

    def incremental_between_scan_mode(self):
        return self.options.get(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE)

    def incremental_between_tag_to_snapshot(self):
        return self.options.get(CoreOptions.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT)

    def scan_tag_name(self, default=None):
        return self.options.get(CoreOptions.SCAN_TAG_NAME, default)

    def scan_snapshot_id(self, default=None):
        return self.options.get(CoreOptions.SCAN_SNAPSHOT_ID, default)

    def scan_timestamp_millis(self, default=None):
        return self.options.get(CoreOptions.SCAN_TIMESTAMP_MILLIS, default)

    def scan_timestamp(self, default=None):
        return self.options.get(CoreOptions.SCAN_TIMESTAMP, default)

    def scan_watermark(self, default=None):
        return self.options.get(CoreOptions.SCAN_WATERMARK, default)

    def scan_file_creation_time_millis(self, default=None):
        return self.options.get(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS, default)

    def scan_creation_time_millis(self, default=None):
        return self.options.get(CoreOptions.SCAN_CREATION_TIME_MILLIS, default)

    def source_split_target_size(self, default=None):
        return self.options.get(CoreOptions.SOURCE_SPLIT_TARGET_SIZE, default).get_bytes()

    def source_split_open_file_cost(self, default=None):
        return self.options.get(CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST, default).get_bytes()

    def commit_user_prefix(self, default=None):
        return self.options.get(CoreOptions.COMMIT_USER_PREFIX, default)

    def row_tracking_enabled(self, default=None):
        return self.options.get(CoreOptions.ROW_TRACKING_ENABLED, default)

    def row_tracking_partition_group_on_commit(self, default=None):
        return self.options.get(
            CoreOptions.ROW_TRACKING_PARTITION_GROUP_ON_COMMIT, default)

    def data_evolution_enabled(self, default=None):
        return self.options.get(CoreOptions.DATA_EVOLUTION_ENABLED, default)

    def data_evolution_write_cols_optimization_enabled(self, default=None):
        return self.options.get(
            CoreOptions.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED,
            default,
        )

    def data_evolution_row_id_conflict_rewrite_max_size(self, default=None):
        value = self.options.get(
            CoreOptions.DATA_EVOLUTION_ROW_ID_CONFLICT_REWRITE_MAX_SIZE,
            default,
        )
        return value.get_bytes()

    def data_evolution_row_sidecar_enabled(self, default=None):
        return self.options.get(CoreOptions.DATA_EVOLUTION_ROW_SIDECAR_ENABLED, default)

    def data_evolution_row_sidecar_max_selected_rows(self, default=None):
        max_selected_rows = self.options.get(
            CoreOptions.DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTED_ROWS, default)
        if max_selected_rows <= 0:
            raise ValueError(
                "data-evolution.row-sidecar.max-selected-rows must be greater than 0.")
        return max_selected_rows

    def data_evolution_row_sidecar_max_selection_ratio(self, default=None):
        max_selection_ratio = self.options.get(
            CoreOptions.DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTION_RATIO, default)
        if max_selection_ratio <= 0 or max_selection_ratio > 1:
            raise ValueError(
                "data-evolution.row-sidecar.max-selection-ratio must be in (0, 1].")
        return max_selection_ratio

    def global_index_column_update_action(self, default=None):
        return self.options.get(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION, default)

    def deletion_vectors_enabled(self, default=None):
        return self.options.get(CoreOptions.DELETION_VECTORS_ENABLED, default)

    def batch_scan_skip_level0(self):
        """Match Java CoreOptions.batchScanSkipLevel0."""
        if self.deletion_vectors_enabled():
            return not self.options.get(CoreOptions.DELETION_VECTORS_MERGE_ON_READ)
        return self.merge_engine() == MergeEngine.FIRST_ROW

    def index_file_in_data_file_dir(self, default=None):
        return self.options.get(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR, default)

    def native_plan_enabled(self, default=None):
        return self._native_schema_supported and self.options.get(CoreOptions.SCAN_NATIVE_PLAN_ENABLED, default)

    def native_read_enabled(self, default=None):
        return self._native_schema_supported and self.options.get(CoreOptions.READ_NATIVE_ENABLED, default)

    def native_commit_enabled(self, default=None):
        return self._native_schema_supported and self.options.get(CoreOptions.COMMIT_NATIVE_ENABLED, default)

    def native_write_enabled(self, default=None):
        return self._native_schema_supported and self.options.get(CoreOptions.WRITE_NATIVE_ENABLED, default)

    def changelog_producer(self, default=None):
        return self.options.get(CoreOptions.CHANGELOG_PRODUCER, default)

    def changelog_file_format(self, default=None):
        return self.options.get(CoreOptions.CHANGELOG_FILE_FORMAT, default)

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

    def sequence_field_sort_order_is_ascending(self) -> bool:
        """Whether ``sequence.field.sort-order`` is ascending (the default).
        Mirrors Java ``CoreOptions.sequenceFieldSortOrderIsAscending()``.
        """
        return (self.options.get(CoreOptions.SEQUENCE_FIELD_SORT_ORDER)
                == SortOrder.ASCENDING)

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

    def data_file_external_paths(self, default=None):
        external_paths_str = self.options.get(CoreOptions.DATA_FILE_EXTERNAL_PATHS, default)
        if not external_paths_str:
            return None
        return [path.strip() for path in external_paths_str.split(",") if path.strip()]

    def data_file_external_paths_strategy(self, default=None):
        return self.options.get(CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY, default)

    def data_file_external_paths_specific_fs(self, default=None):
        return self.options.get(CoreOptions.DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS, default)

    def data_file_external_paths_weights(self, default=None):
        value = self.options.get(
            CoreOptions.DATA_FILE_EXTERNAL_PATHS_WEIGHTS, default
        )
        if value is None:
            return None
        parts = value.rstrip(",").split(",")
        weights = []
        for part in parts:
            parsed = int(part.strip())
            if parsed <= 0 or parsed > 2147483647:
                raise ValueError(
                    f"Weight must be a positive 32-bit integer, got: {parsed}"
                )
            weights.append(parsed)
        return weights

    def snapshot_ignore_empty_commit(self) -> bool:
        return self.options.get(CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT, True)

    def rest_commit_retry_acquire_lock(self) -> bool:
        return self.options.get(CoreOptions.REST_COMMIT_RETRY_ACQUIRE_LOCK)

    def rest_commit_lock_enabled(self) -> bool:
        return self.options.get(CoreOptions.REST_COMMIT_LOCK_ENABLED)

    def commit_discard_duplicate_files(self) -> bool:
        return self.options.get(CoreOptions.COMMIT_DISCARD_DUPLICATE_FILES)

    def commit_max_retries(self) -> int:
        return self.options.get(CoreOptions.COMMIT_MAX_RETRIES)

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

    def global_index_enabled(self, default=None):
        return self.options.get(CoreOptions.GLOBAL_INDEX_ENABLED, default)

    def global_index_search_mode(self):
        return self.options.get(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)

    def scalar_index_search_mode(self):
        return self._family_index_search_mode(
            CoreOptions.SCALAR_INDEX_SEARCH_MODE, GlobalIndexSearchMode.FAST)

    def scalar_scan_search_mode(self):
        return self._family_index_search_mode(CoreOptions.SCALAR_INDEX_SEARCH_MODE)

    def scalar_prefilter_search_mode(self):
        option = CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE
        if self.options.to_map().get(option.key()) is not None:
            return self.options.get(option)
        return self._family_index_search_mode(
            CoreOptions.SCALAR_INDEX_SEARCH_MODE, option.default_value())

    def vector_index_search_mode(self):
        return self._family_index_search_mode(CoreOptions.VECTOR_INDEX_SEARCH_MODE)

    def full_text_index_search_mode(self):
        return self._family_index_search_mode(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE)

    def _family_index_search_mode(self, option, default=None):
        if self.options.contains(option):
            return self.options.get(option, default)
        global_mode = self.global_index_search_mode()
        return global_mode if global_mode is not None else self.options.get(option, default)

    def global_index_external_paths(self) -> List[str]:
        """Return configured index roots, with a legacy single-URI fallback."""
        if self.options.contains(self.GLOBAL_INDEX_EXTERNAL_PATHS):
            values = (self.options.get(self.GLOBAL_INDEX_EXTERNAL_PATHS) or '').split(',')
            return [path for path in map(str.strip, values) if path]

        value = self.options.to_map().get("global-index.external-path")
        if value is None:
            return []
        value = str(value).strip()
        if not value:
            return []
        if not urlparse(value).scheme:
            raise ValueError("scheme should not be null: %s" % value)
        return [value]

    def global_index_thread_num(self) -> Optional[int]:
        return self.options.get(CoreOptions.GLOBAL_INDEX_THREAD_NUM)

    def global_index_filter_refine_from_data(self) -> bool:
        return self.options.get(CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA)

    def global_index_row_count_per_shard(self) -> int:
        return self.options.get(CoreOptions.GLOBAL_INDEX_ROW_COUNT_PER_SHARD)

    def global_index_build_parallelism(self) -> int:
        return self.options.get(CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM)

    def btree_index_columns(self) -> List[str]:
        return self.global_index_columns("btree")

    def bitmap_index_columns(self) -> List[str]:
        return self.global_index_columns("bitmap")

    def full_text_index_columns(self) -> List[str]:
        return self.global_index_columns("full-text")

    def vector_index_columns(self, index_type: str) -> List[str]:
        from pypaimon.common.options.vector_index_options import VectorIndexOptions
        return VectorIndexOptions.columns(self.options, index_type)

    def global_index_types(self) -> List[str]:
        prefix = "global-index."
        return sorted({key[len(prefix):key.rfind('.')]
                       for key in self.options.to_map()
                       if key.startswith(prefix) and key.endswith((".index-columns", ".index-column"))
                       and key.rfind('.') >= len(prefix)})

    @staticmethod
    def _is_vector_index_type(index_type: str) -> bool:
        return index_type not in ("btree", "bitmap", "multivalue", "fm", "full-text")

    def global_index_columns(self, index_type: str) -> List[str]:
        values = self.options.to_map()
        columns = values.get("global-index.%s.index-columns" % index_type)
        if columns is None:
            columns = values.get("global-index.%s.index-column" % index_type)
        if columns is None:
            columns = values.get("pk-%s.index.columns" % index_type)
        return self._index_columns(columns)

    def global_index_columns_option_key(self, index_type: str) -> str:
        values = self.options.to_map()
        for suffix in ("index-columns", "index-column"):
            key = "global-index.%s.%s" % (index_type, suffix)
            if values.get(key) is not None:
                return key
        legacy = "pk-%s.index.columns" % index_type
        return legacy if values.get(legacy) is not None else "global-index.%s.index-columns" % index_type

    @staticmethod
    def _index_columns(columns) -> List[str]:
        return [] if columns is None else [column.strip() for column in str(columns).split(',')]

    @staticmethod
    def _field_index_option_keys(index_type: str, column: str):
        field = "fields.%s." % column
        family = "vector" if CoreOptions._is_vector_index_type(index_type) else index_type
        return (field + "index-options", field + "global-index.%s.index-options" % family,
                field + "pk-%s.index.options" % family)

    def global_index_options(self, index_type: Optional[str], column: str) -> Options:
        """Resolve the same implementation and field options for either table mode."""
        values = dict(self.options.to_map())
        if index_type is None:
            return Options(values)
        vector = self._is_vector_index_type(index_type)
        prefix = index_type + ("." if vector or index_type == "full-text" else "-index.")
        field_prefix = "fields.%s." % column
        keys = self._field_index_option_keys(index_type, column)
        option_key = next((key for key in keys if values.get(key) is not None), keys[-1])
        shared = option_key == keys[0]
        serialized = values.get(option_key)
        if serialized is not None and str(serialized).strip():
            try:
                parsed = json.loads(serialized)
            except (TypeError, ValueError) as exc:
                raise ValueError("%s must be a JSON object of option key-value pairs." % option_key) from exc
            if not isinstance(parsed, dict):
                raise ValueError("%s must be a JSON object of option key-value pairs." % option_key)
            for key, value in parsed.items():
                if not key.strip() or value is None:
                    raise ValueError("%s contains an invalid option." % option_key)
                if isinstance(value, bool):
                    value = str(value).lower()
                elif index_type == 'full-text' and isinstance(value, list):
                    value = ';'.join(str(item) for item in value)
                qualified = key if key.startswith((prefix, "fields.")) else prefix + key
                previous = values.get(qualified)
                if not shared and previous is not None and previous != str(value):
                    raise ValueError("%s defines conflicting values for %s." % (option_key, qualified))
                values[qualified] = str(value)
                if vector and qualified.startswith(prefix):
                    short_key = qualified[len(prefix):]
                    if shared or option_key == keys[1] or short_key == "sharding":
                        values[field_prefix + short_key] = str(value)
        return Options(values)

    def full_text_index_options(self, column: str) -> Options:
        return Options({key: value for key, value in self.global_index_options(
            "full-text", column).to_map().items() if key.startswith("full-text.")})

    def btree_index_options(self, column: str) -> Options:
        return self._sorted_index_options(column, "btree")

    def bitmap_index_options(self, column: str) -> Options:
        return self._sorted_index_options(column, "bitmap")

    def _sorted_index_options(self, column: str, index_type: str) -> Options:
        resolved = self.global_index_options(index_type, column).to_map()
        resolved.pop("sorted-index.records-per-file", None)
        resolved.pop("sorted-index.records-per-range", None)
        return Options(resolved)

    def btree_index_fallback_scan_max_size(self) -> int:
        return self.options.get(
            CoreOptions.BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE
        ).get_bytes()

    def btree_index_block_size(self) -> int:
        return self.options.get(CoreOptions.BTREE_INDEX_BLOCK_SIZE).get_bytes()

    def btree_index_bloom_filter_enabled(self) -> bool:
        return self.options.get(CoreOptions.BTREE_INDEX_BLOOM_FILTER_ENABLED)

    def sorted_index_records_per_range(self) -> int:
        option = CoreOptions.SORTED_INDEX_RECORDS_PER_FILE
        for key in (option.key(), "sorted-index.records-per-range",
                    CoreOptions.BTREE_INDEX_RECORDS_PER_RANGE.key()):
            value = self.options.to_map().get(key)
            if value is not None:
                return OptionsUtils.convert_to_long(value)
        return option.default_value()

    def bitmap_index_fallback_scan_max_size(self) -> int:
        return self.options.get(
            CoreOptions.BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE
        ).get_bytes()

    def bitmap_index_dictionary_block_size(self) -> int:
        return self.options.get(
            CoreOptions.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE
        ).get_bytes()

    def bitmap_index_compression(self) -> str:
        return self.options.get(CoreOptions.BITMAP_INDEX_COMPRESSION)

    def bitmap_index_compression_level(self) -> int:
        return self.options.get(CoreOptions.BITMAP_INDEX_COMPRESSION_LEVEL)

    def local_cache_enabled(self) -> bool:
        return self.options.get(CoreOptions.LOCAL_CACHE_ENABLED)

    def local_cache_dir(self) -> Optional[str]:
        return self.options.get(CoreOptions.LOCAL_CACHE_DIR)

    def local_cache_max_size(self) -> Optional[MemorySize]:
        return self.options.get(CoreOptions.LOCAL_CACHE_MAX_SIZE)

    def local_cache_block_size(self) -> MemorySize:
        return self.options.get(CoreOptions.LOCAL_CACHE_BLOCK_SIZE)

    def local_cache_whitelist(self) -> str:
        return self.options.get(CoreOptions.LOCAL_CACHE_WHITELIST)

    def read_batch_size(self, default=None) -> int:
        return self.options.get(CoreOptions.READ_BATCH_SIZE, default or 1024)

    def read_video_max_open_decoders(self) -> int:
        return self._positive_video_option(CoreOptions.READ_VIDEO_MAX_OPEN_DECODERS)

    def read_video_max_cached_files(self) -> int:
        return self._non_negative_video_option(CoreOptions.READ_VIDEO_MAX_CACHED_FILES)

    def read_video_decode_parallelism(self) -> int:
        return self._positive_video_option(CoreOptions.READ_VIDEO_DECODE_PARALLELISM)

    def read_video_decoders_per_payload(self) -> int:
        return self._positive_video_option(CoreOptions.READ_VIDEO_DECODERS_PER_PAYLOAD)

    def read_video_codec_threads(self) -> int:
        return self._non_negative_video_option(CoreOptions.READ_VIDEO_CODEC_THREADS)

    def read_video_prefetch_max_bytes(self) -> int:
        return self._non_negative_video_option(CoreOptions.READ_VIDEO_PREFETCH_MAX_BYTES)

    def _non_negative_video_option(self, option) -> int:
        raw = self.options.to_map().get(option.key())
        try:
            value = self.options.get(option)
            if isinstance(raw, (bool, float)) or value < 0:
                raise ValueError()
        except (TypeError, ValueError) as error:
            raise ValueError(
                "%s must be a non-negative integer." % option.key()) from error
        return value

    def _positive_video_option(self, option) -> int:
        raw = self.options.to_map().get(option.key())
        if isinstance(raw, (bool, float)):
            raise ValueError("%s must be a positive integer." % option.key())
        try:
            value = self.options.get(option)
        except (TypeError, ValueError) as error:
            raise ValueError(
                "%s must be a positive integer." % option.key()) from error
        if value <= 0:
            raise ValueError("%s must be a positive integer." % option.key())
        return value

    def parquet_column_index_enabled(self) -> bool:
        return self.options.get(CoreOptions.PARQUET_COLUMN_INDEX_ENABLED)

    def read_parallelism(self, default=None) -> Optional[int]:
        return self.options.get(CoreOptions.READ_PARALLELISM, default)

    def add_column_before_partition(self) -> bool:
        return self.options.get(CoreOptions.ADD_COLUMN_BEFORE_PARTITION, False)

    def dynamic_partition_overwrite(self) -> bool:
        return self.options.get(CoreOptions.DYNAMIC_PARTITION_OVERWRITE)

    def field_sum_fail_on_overflow(self, field_name: str) -> bool:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.'
                f'{CoreOptions.SUM_FAIL_ON_OVERFLOW}'
            )
            .boolean_type()
            .default_value(False)
        )

    def field_agg_ignore_retract(self, field_name: str) -> bool:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.IGNORE_RETRACT}'
            )
            .boolean_type()
            .default_value(False)
        )

    def field_product_fail_on_overflow(self, field_name: str) -> bool:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.'
                f'{CoreOptions.PRODUCT_FAIL_ON_OVERFLOW}'
            )
            .boolean_type()
            .default_value(False)
        )

    def field_listagg_delimiter(self, field_name: str) -> str:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.LIST_AGG_DELIMITER}'
            )
            .string_type()
            .default_value(',')
        )

    def field_collect_distinct(self, field_name: str) -> bool:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.DISTINCT}'
            )
            .boolean_type()
            .default_value(False)
        )

    def field_collect_agg_count_limit(self, field_name: str) -> int:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.COUNT_LIMIT}'
            )
            .int_type()
            .default_value(2147483647)  # Integer.MAX_VALUE
        )

    def field_nested_update_agg_nested_key(self, field_name: str) -> List[str]:
        key_string = self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.NESTED_KEY}'
            )
            .string_type()
            .no_default_value()
        )

        if not key_string:
            return []
        return list(map(str.strip, key_string.split(",")))

    def field_nested_update_agg_nested_sequence_field(self, field_name: str) -> List[str]:
        key_string = self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.NESTED_SEQUENCE_FIELD}'
            )
            .string_type()
            .no_default_value()
        )

        if not key_string:
            return []
        return list(map(str.strip, key_string.split(",")))

    def field_nested_update_agg_nested_key_null_strategy(self, field_name: str) -> NestedKeyNullStrategy:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.NESTED_KEY_NULL_STRATEGY}'
            )
            .enum_type(NestedKeyNullStrategy)
            .default_value(NestedKeyNullStrategy.MERGE)
        )

    def field_nested_update_agg_count_limit(self, field_name: str) -> int:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.COUNT_LIMIT}'
            )
            .int_type()
            .default_value(2147483647)  # Integer.MAX_VALUE
        )

    def field_merge_map_ts_field(self, field_name: str) -> str:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.MERGE_MAP_TS_FIELD}'
            )
            .string_type()
            .no_default_value()
        )

    def field_merge_map_overwrite_on_equal_ts(self, field_name: str) -> bool:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS}'
            )
            .boolean_type()
            .default_value(False)
        )

    def map_storage_layout(self, field_name: str) -> str:
        return self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.{CoreOptions.MAP_STORAGE_LAYOUT}'
            )
            .string_type()
            .default_value('default')
        ).lower()

    def map_shared_shredding_max_columns(self, field_name: str) -> int:
        value = self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.'
                f'{CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS}'
            )
            .int_type()
            .default_value(256)
        )
        if value <= 0:
            raise ValueError(
                '{} must be greater than 0'.format(
                    CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS))
        return value

    def map_shared_shredding_column_placement_policy(
            self, field_name: str) -> str:
        value = self.options.get(
            ConfigOptions.key(
                f'{CoreOptions.FIELDS_PREFIX}.{field_name}.'
                f'{CoreOptions.MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY}'
            )
            .string_type()
            .default_value('lru')
        ).lower()
        if value not in ('plain', 'sequential', 'lru'):
            raise ValueError(
                "Unsupported shared-shredding column placement policy: {}".format(
                    value))
        return value

    @property
    def query_auth_enabled(self) -> bool:
        return self.options.get(CoreOptions.QUERY_AUTH_ENABLED)
