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

"""Table settings interpreted by the Python execution engine."""

import os
import warnings
from enum import Enum
from typing import Dict, List, Optional

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.options.core_options import CoreOptions, GlobalIndexSearchMode, StartupMode
from pypaimon.snapshot import time_travel_util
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


INCREMENTAL_BETWEEN: ConfigOption[str] = ConfigOption(
    time_travel_util.INCREMENTAL_BETWEEN, str,
    description="Read changes between start snapshot (exclusive) and end snapshot (inclusive).")

INCREMENTAL_BETWEEN_TIMESTAMP: ConfigOption[str] = ConfigOption(
    time_travel_util.INCREMENTAL_BETWEEN_TIMESTAMP, str,
    description="The timestamp range for incremental reading.")

INCREMENTAL_TO_AUTO_TAG: ConfigOption[str] = ConfigOption(
    time_travel_util.INCREMENTAL_TO_AUTO_TAG, str,
    description="Read changes between an earlier auto-created tag and the specified end tag (inclusive).")

SCAN_VERSION: ConfigOption[str] = ConfigOption(
    time_travel_util.SCAN_VERSION, str,
    description="Time-travel version: tag name, watermark-<value>, or snapshot id; tags take precedence.")

SCAN_TIMESTAMP_MILLIS: ConfigOption[int] = ConfigOption(
    time_travel_util.SCAN_TIMESTAMP_MILLIS, int,
    description=(
        "Optional timestamp in milliseconds used for time travel to the latest snapshot equal to or "
        "earlier than the given timestamp."))

SCAN_TIMESTAMP: ConfigOption[str] = ConfigOption(
    time_travel_util.SCAN_TIMESTAMP, str,
    description=(
        "Optional timestamp string (e.g. '2023-12-01 12:00:00') used for time travel. Will be converted "
        "to milliseconds internally."))

SCAN_WATERMARK: ConfigOption[int] = ConfigOption(
    time_travel_util.SCAN_WATERMARK, int,
    description=(
        "Optional watermark used for time travel to the first snapshot with watermark greater than or "
        "equal to the given value."))

SCAN_FILE_CREATION_TIME_MILLIS: ConfigOption[int] = ConfigOption(
    time_travel_util.SCAN_FILE_CREATION_TIME_MILLIS, int,
    description="After configuring this time, only the data files created after this time will be read.")

SCAN_CREATION_TIME_MILLIS: ConfigOption[int] = ConfigOption(
    time_travel_util.SCAN_CREATION_TIME_MILLIS, int,
    description="Optional timestamp used in case of 'from-creation-timestamp' scan mode.")

POSTPONE_DEFAULT_BUCKET_NUM: ConfigOption[int] = ConfigOption(
    "postpone.default-bucket-num", int,
    description=(
        "Exact bucket count for new postpone partitions and overwrite writes. Takes precedence over "
        "automatic bucket estimation."))

BLOB_FIELD: ConfigOption[str] = ConfigOption(
    "blob-field", str,
    description="Comma-separated column names that should be stored as blob type.")

VECTOR_FIELD: ConfigOption[str] = ConfigOption(
    "vector-field", str,
    description="Comma-separated column names that should be stored as vector type.")

CHANGELOG_PRODUCER: ConfigOption[ChangelogProducer] = ConfigOption(
    CoreOptions.CHANGELOG_PRODUCER_KEY, ChangelogProducer, default_value=ChangelogProducer.NONE,
    description="The changelog producer for streaming reads. Options: none, input, full-compaction, lookup.")

MERGE_ENGINE: ConfigOption[MergeEngine] = ConfigOption(
    "merge-engine", MergeEngine, default_value=MergeEngine.DEDUPLICATE,
    description=(
        "Specify the merge engine for table with primary key. Options: deduplicate, partial-update, "
        "sparse-update, aggregation, first-row."))

IGNORE_DELETE_KEYS = (
    "ignore-delete", "first-row.ignore-delete", "deduplicate.ignore-delete", "partial-update.ignore-delete",
)

SEQUENCE_FIELD: ConfigOption[str] = ConfigOption(
    "sequence.field", str,
    description=(
        "The field that generates the sequence number for primary key table, the sequence number "
        "determines which data is the most recent."))

DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED: ConfigOption[bool] = ConfigOption(
    "data-evolution.write-cols-optimization.enabled", bool, default_value=False,
    description=(
        "Whether to omit write columns from data file metadata when a data evolution file contains all "
        "non-dedicated columns. Readers always support the omitted metadata, but writing it is disabled "
        "by default for compatibility with older readers."))

SCALAR_INDEX_PREFILTER_SEARCH_MODE: ConfigOption[GlobalIndexSearchMode] = ConfigOption(
    "scalar-index.prefilter.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FAST,
    description=(
        "Search mode for scalar prefilters in vector and full-text search. If unset, use an explicit "
        "scalar-index.search-mode, then an explicit global-index.search-mode, then fast."))

GLOBAL_INDEX_BUILD_PARALLELISM: ConfigOption[int] = ConfigOption(
    CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM_KEY, int, default_value=1,
    description=(
        "Number of global index shards built concurrently by the local builder, including native "
        "builds. Each shard may also use native worker threads, so increase this value conservatively."))

READ_PARALLELISM: ConfigOption[int] = ConfigOption(
    "read.parallelism", int,
    description=(
        "Parallelism for reading splits within a single TableRead call. When unset (the default), reads "
        "auto-scale to min(number of splits, CPU count). Set to 1 to force serial reads, or to a "
        "specific value >= 1 to cap the thread pool that reads splits concurrently and assembles the "
        "result in input order. Has no effect when fewer than 2 splits are passed."))

FILE_FORMAT_PARQUET = "parquet"
FILE_FORMAT_ORC = "orc"
FILE_FORMAT_AVRO = "avro"
FILE_FORMAT_BLOB = "blob"
FILE_FORMAT_VIDEO = "video"
FILE_FORMAT_VORTEX = "vortex"
FILE_FORMAT_ROW = "row"
FILE_FORMAT_MOSAIC = "mosaic"

FIELDS_PREFIX = "fields"

PATH: ConfigOption[str] = ConfigOption("path", str, description="The file path of this table in the filesystem.")

BRANCH: ConfigOption[str] = ConfigOption(
    "branch", str, default_value="main",
    description="The branch name of this table.")

POSTPONE_BATCH_WRITE_FIXED_BUCKET_MAX_PARALLELISM: ConfigOption[int] = ConfigOption(
    "postpone.batch-write-fixed-bucket.max-parallelism", int, default_value=2048,
    description="Maximum bucket number inferred for a postpone batch write.")

POSTPONE_TARGET_ROW_NUM_PER_BUCKET: ConfigOption[int] = ConfigOption(
    "postpone.target-row-num-per-bucket", int,
    description="Target row number per bucket when batch writing a postpone partition without real bucket data.")

POSTPONE_TARGET_SIZE_PER_BUCKET: ConfigOption[MemorySize] = ConfigOption(
    "postpone.target-size-per-bucket", MemorySize, default_value=MemorySize.parse("1 gb"),
    description=(
        "Target uncompressed input size per bucket when batch writing a postpone partition without real "
        "bucket data. This option is ignored when postpone.target-row-num-per-bucket is configured."))

MANIFEST_COMPRESSION: ConfigOption[str] = ConfigOption(
    "manifest.compression", str, default_value="zstd",
    description="Default file compression for manifest.")

MANIFEST_TARGET_FILE_SIZE: ConfigOption[MemorySize] = ConfigOption(
    "manifest.target-file-size", MemorySize, default_value=MemorySize.of_mebi_bytes(8),
    description="Suggested file size of a manifest file.")

FILE_COMPRESSION: ConfigOption[str] = ConfigOption(
    "file.compression", str, default_value="zstd",
    description="Default file compression format. For faster read and write, it is recommended to use zstd.")

DATA_FILE_PREFIX: ConfigOption[str] = ConfigOption(
    "data-file.prefix", str, default_value="data-",
    description="Specify the file name prefix of data files.")

DELETION_VECTORS_MERGE_ON_READ: ConfigOption[bool] = ConfigOption(
    "deletion-vectors.merge-on-read", bool, default_value=False,
    description="Whether batch reads merge level-0 files when deletion vectors are enabled.")

GLOBAL_INDEX_EXTERNAL_PATHS: ConfigOption[str] = ConfigOption(
    "global-index.external-paths", str,
    description="Comma-separated global index root directories.")


class ExternalPathStrategy(str, Enum):
    """
    Strategy for selecting external paths.
    """
    NONE = "none"
    ROUND_ROBIN = "round-robin"
    SPECIFIC_FS = "specific-fs"
    ENTROPY_INJECT = "entropy-inject"
    WEIGHTED = "weight-robin"


class SortOrder(str, Enum):
    """
    Specifies the order of ``sequence.field``. Mirrors Java
    ``CoreOptions.SortOrder``.
    """
    ASCENDING = "ascending"
    DESCENDING = "descending"


class IncrementalBetweenScanMode(str, Enum):
    AUTO = "auto"
    DELTA = "delta"
    CHANGELOG = "changelog"
    DIFF = "diff"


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

DYNAMIC_BUCKET_TARGET_ROW_NUM = ConfigOption(
    "dynamic-bucket.target-row-num", int, default_value=2000000,
    description=(
        "In dynamic bucket mode (bucket=-1), target row number per bucket; when exceeded, a new bucket "
        "is created (aligned with Java SimpleHashBucketAssigner)."))

SCAN_MANIFEST_PARALLELISM = ConfigOption(
    "scan.manifest.parallelism", int, default_value=16,
    description="The parallelism for scanning manifest files.")

MANIFEST_SIDECAR_ENABLED = ConfigOption(
    "manifest.sidecar.enabled", bool,
    description="Enable sidecar pruning on reads. Defaults to manifest-sort.enabled when unset.")

MANIFEST_SORT_ENABLED = ConfigOption(
    "manifest-sort.enabled", bool, default_value=False,
    description="Manifest sort setting. Also supplies the default for manifest sidecar reads.")

PARQUET_WRITE_PAGE_INDEX_ENABLED = ConfigOption(
    "parquet.write-page-index.enabled", bool,
    description=(
        "Whether Python Parquet writers write page indexes. Enabled by default on PyArrow >= 13, "
        "disabled on older versions. Explicit true requires PyArrow >= 13. Only affects newly written "
        "files; independent of read-side index filtering."))

FILE_COMPRESSION_ZSTD_LEVEL = ConfigOption(
    "file.compression.zstd-level", int, default_value=1,
    description=(
        "Default file compression zstd level. For higher compression rates, it can be configured to 9, "
        "but the read and write speed will significantly decrease."))

FILE_COMPRESSION_PER_LEVEL = ConfigOption(
    "file.compression.per.level", Dict[str, str], default_value={},
    description=(
        "Define different compression policies for different level LSM data files, you can add the "
        "level and the corresponding compression type."))

FILE_FORMAT_PER_LEVEL = ConfigOption(
    "file.format.per.level", Dict[str, str], default_value={},
    description=(
        "Define different format types for different level LSM data files, you can add the level and "
        "the corresponding format type."))

FILE_BLOCK_SIZE = ConfigOption(
    "file.block-size", MemorySize,
    description="Define the data block size.")

MOSAIC_STATS_COLUMNS = ConfigOption(
    "mosaic.stats-columns", str, default_value="",
    description=(
        "Comma-separated list of column names to collect statistics for. Empty means no statistics "
        "collection."))

VORTEX_COMPACT_ENCODINGS = ConfigOption(
    "vortex.compact-encodings", bool, default_value=False,
    description=(
        "Whether Python writers use the compact Vortex encodings, which make files smaller and reads "
        "somewhat slower. Java writers always use the default encodings."))

VORTEX_WRITE_EDITION = ConfigOption(
    "vortex.write.edition", str, default_value="core2025.10.0",
    description=(
        "The Vortex edition that writers use. An edition sets the encodings and layouts that a file can "
        "contain, and each edition has a minimum Vortex version that can read it. The default, "
        "core2025.10.0, is readable by Paimon 2.0 and 2.1 in Java and in PyPaimon. Set a newer edition, "
        "for example core2026.08.3, only after all readers of the table use a Vortex version that reads "
        "it. After a file is written with a newer edition, older readers cannot read it, so a roll back "
        "of the readers then also needs a rewrite of these files."))

MOSAIC_NUM_BUCKETS = ConfigOption(
    "mosaic.num-buckets", int,
    description="Number of column buckets for parallel IO.")

METADATA_STATS_MODE = ConfigOption(
    "metadata.stats-mode", str, default_value="truncate(16)",
    description="Metadata statistics mode: none, counts, full or truncate(N).")

TARGET_FILE_SIZE = ConfigOption(
    "target-file-size", MemorySize,
    description="The target file size for data files.")

TARGET_FILE_ROW_NUM = ConfigOption(
    "target-file-row-num", int, default_value=(1 << 63) - 1,
    description=(
        "Target number of rows per newly written data file. PyPaimon format-table and data-evolution "
        "append-table writers split files at this limit; primary-key, blob and vector writers fail fast "
        "when this option is enabled."))

BLOB_TARGET_FILE_SIZE = ConfigOption(
    "blob.target-file-size", MemorySize, default_value=MemorySize.of_mebi_bytes(256),
    description="The target file size for blob files.")

BLOB_COPY_BUFFER_SIZE = ConfigOption(
    "blob.copy-buffer-size", MemorySize, default_value=MemorySize.of_kibi_bytes(256),
    description="Buffer size used when copying BLOB payloads into BLOB files.")

VECTOR_TARGET_FILE_SIZE = ConfigOption(
    "vector.target-file-size", MemorySize,
    description="Target file size for vector data. Default is the same as target-file-size.")

SCAN_FALLBACK_BRANCH = ConfigOption(
    "scan.fallback-branch", str,
    description="The fallback branch for scanning.")

INCREMENTAL_BETWEEN_SCAN_MODE = ConfigOption(
    "incremental-between-scan-mode", IncrementalBetweenScanMode,
    default_value=IncrementalBetweenScanMode.AUTO,
    description="Scan mode for incremental changes between snapshots.")

INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT = ConfigOption(
    "incremental-between-tag-to-snapshot", bool, default_value=False,
    description="Read incremental changes between the snapshots corresponding to the tags.")

SOURCE_SPLIT_TARGET_SIZE = ConfigOption(
    "source.split.target-size", MemorySize, default_value=MemorySize.of_mebi_bytes(128),
    description="The target size of a source split when scanning a table.")

SOURCE_SPLIT_OPEN_FILE_COST = ConfigOption(
    "source.split.open-file-cost", MemorySize, default_value=MemorySize.of_mebi_bytes(4),
    description=(
        "The estimated cost to open a file, used when scanning a table. It is used to avoid opening too "
        "many small files."))

CHANGELOG_FILE_FORMAT = ConfigOption(
    "changelog-file.format", str,
    description="Specify the file format of changelog files. Currently parquet, avro and orc are supported.")

SEQUENCE_FIELD_SORT_ORDER = ConfigOption(
    "sequence.field.sort-order", SortOrder, default_value=SortOrder.ASCENDING,
    description="Specify the order of sequence.field.")

TAG_DEFAULT_TIME_RETAINED = ConfigOption(
    "tag.default-time-retained", str,
    description="The default maximum time retained for newly created tags.")

REST_COMMIT_LOCK_ENABLED = ConfigOption(
    "rest.commit.lock-enabled", bool, default_value=False,
    description="Whether the REST catalog supports commit leases for this table.")

REST_COMMIT_RETRY_ACQUIRE_LOCK = ConfigOption(
    "rest.commit.retry-acquire-lock", bool, default_value=False,
    description=(
        "Acquire a REST commit lease on publication retries. Requires rest.commit.lock-enabled on the "
        "table. The first attempt is optimistic."))

COMMIT_DISCARD_DUPLICATE_FILES = ConfigOption(
    "commit.discard-duplicate-files", bool, default_value=False,
    description=(
        "Discard files already present in the current snapshot on append. Requires scanning the "
        "affected partitions at commit time."))

ROW_TRACKING_PARTITION_GROUP_ON_COMMIT = ConfigOption(
    "row-tracking.partition-group-on-commit", bool, default_value=True,
    description=(
        "When row-tracking is enabled, whether to group new file metas by partition before commit, so "
        "that assigned row IDs are contiguous within each partition."))

DATA_EVOLUTION_ROW_SIDECAR_ENABLED = ConfigOption(
    "data-evolution.row-sidecar.enabled", bool, default_value=False,
    description="Whether to generate row-store sidecar files for normal data files on data evolution tables.")

DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTED_ROWS = ConfigOption(
    "data-evolution.row-sidecar.max-selected-rows", int, default_value=4096,
    description="Maximum selected row count for reading a row-store sidecar file.")

DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTION_RATIO = ConfigOption(
    "data-evolution.row-sidecar.max-selection-ratio", float, default_value=0.05,
    description="Maximum selected row ratio for reading a row-store sidecar file.")

DATA_FILE_EXTERNAL_PATHS = ConfigOption(
    "data-file.external-paths", str,
    description="External paths for data files, separated by comma.")

DATA_FILE_EXTERNAL_PATHS_STRATEGY = ConfigOption(
    "data-file.external-paths.strategy", str, default_value=ExternalPathStrategy.NONE,
    description=(
        "Strategy for selecting external paths. Options: none, round-robin, specific-fs, "
        "entropy-inject, weight-robin."))

DATA_FILE_EXTERNAL_PATHS_SPECIFIC_FS = ConfigOption(
    "data-file.external-paths.specific-fs", str,
    description="Specific filesystem for external paths when using specific-fs strategy.")

DATA_FILE_EXTERNAL_PATHS_WEIGHTS = ConfigOption(
    "data-file.external-paths.weights", str,
    description=(
        "Weights for external paths when strategy is weight-robin. Format: comma-separated positive "
        "integers corresponding to paths in order."))

GLOBAL_INDEX_ENABLED = ConfigOption(
    "global-index.enabled", bool, default_value=True,
    description="Whether to enable global index for scan.")

VECTOR_INDEX_SEARCH_MODE = ConfigOption(
    "vector-index.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FAST,
    description="Search mode for vector index queries.")

FULL_TEXT_INDEX_SEARCH_MODE = ConfigOption(
    "full-text-index.search-mode", GlobalIndexSearchMode, default_value=GlobalIndexSearchMode.FAST,
    description="Search mode for full-text index queries.")

GLOBAL_INDEX_FILTER_REFINE_FROM_DATA = ConfigOption(
    "global-index.filter.refine-from-data", bool, default_value=False,
    description=(
        "Whether vector search may read filter columns to verify candidate-only scalar index matches. "
        "When false, inexact index candidates are excluded from the search."))

GLOBAL_INDEX_THREAD_NUM = ConfigOption(
    "global-index.thread-num", int, default_value=32,
    description=(
        "The maximum number of concurrent threads for global index I/O. Defaults to 32 for optimal I/O "
        "parallelism."))

GLOBAL_INDEX_ROW_COUNT_PER_SHARD = ConfigOption(
    "global-index.row-count-per-shard", int, default_value=100000,
    description="Row count per shard for global index.")

BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE = ConfigOption(
    "btree-index.fallback-scan-max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(256),
    description="The maximum total BTree global index file size to allow fallback index scans.")

BTREE_INDEX_BLOCK_SIZE = ConfigOption(
    "btree-index.block-size", MemorySize, default_value=MemorySize.of_kibi_bytes(64),
    description="The block size to use for BTree global indexes.")

BTREE_INDEX_BLOOM_FILTER_ENABLED = ConfigOption(
    "btree-index.bloom-filter.enabled", bool, default_value=False,
    description="Whether to enable the Bloom filter for BTree index point lookups.")

SORTED_INDEX_RECORDS_PER_FILE = ConfigOption(
    "sorted-index.records-per-file", int, default_value=25_000_000,
    description="The expected number of records per sorted global index file.")

BTREE_INDEX_RECORDS_PER_RANGE = ConfigOption(
    "btree-index.records-per-range", int, default_value=10_000_000,
    description="The expected number of records per BTree global index file.")

BITMAP_INDEX_FALLBACK_SCAN_MAX_SIZE = ConfigOption(
    "bitmap-index.fallback-scan-max-size", MemorySize, default_value=MemorySize.of_mebi_bytes(256),
    description="The maximum total bitmap global index file size to allow fallback dictionary scans.")

BITMAP_INDEX_DICTIONARY_BLOCK_SIZE = ConfigOption(
    "bitmap-index.dictionary-block-size", MemorySize, default_value=MemorySize.of_kibi_bytes(16),
    description="The target dictionary block size for bitmap global indexes.")

BITMAP_INDEX_COMPRESSION = ConfigOption(
    "bitmap-index.compression", str, default_value="none",
    description="Compression algorithm for bitmap global index blocks.")

BITMAP_INDEX_COMPRESSION_LEVEL = ConfigOption(
    "bitmap-index.compression-level", int, default_value=1,
    description="Compression level for bitmap global index block compression.")

LOCAL_CACHE_ENABLED = ConfigOption(
    "local-cache.enabled", bool, default_value=False,
    description=(
        "Whether to enable local block cache for file reads. If local-cache.dir is configured, disk "
        "cache is used; otherwise memory cache is used."))

LOCAL_CACHE_DIR = ConfigOption(
    "local-cache.dir", str,
    description="Directory for local block cache on disk. If not configured, memory cache is used instead.")

LOCAL_CACHE_MAX_SIZE = ConfigOption(
    "local-cache.max-size", MemorySize,
    description="Maximum total size of the local block cache. Unlimited by default.")

LOCAL_CACHE_BLOCK_SIZE = ConfigOption(
    "local-cache.block-size", MemorySize, default_value=MemorySize.of_mebi_bytes(1),
    description="Block size for local cache.")

LOCAL_CACHE_WHITELIST = ConfigOption(
    "local-cache.whitelist", str, default_value="meta,global-index",
    description=(
        "Comma-separated list of file types to cache. Supported values: meta, global-index, "
        "bucket-index, data, structured-data, file-index, or * for all of them."))

LOCAL_CACHE_SHARED = ConfigOption(
    "local-cache.shared", bool, default_value=False,
    description=(
        "Whether to share local disk block cache across processes on one node; "
        "requires local-cache.dir and local-cache.max-size."))

LOCAL_CACHE_HIGH_PRIORITY_POOL_RATIO = ConfigOption(
    "local-cache.high-priority-pool-ratio", float, default_value=0.25,
    description=(
        "Fraction of a finite local cache budget protected for meta and global-index blocks. "
        "Use 0 for a single LRU."))

READ_BATCH_SIZE = ConfigOption(
    "read.batch-size", int, default_value=1024,
    description="Read batch size for any file format if it supports.")

PARQUET_COLUMN_INDEX_ENABLED = ConfigOption(
    "parquet.filter.columnindex.enabled", bool, default_value=True,
    description=(
        "Enable Parquet page-index pruning. PyPaimon currently uses OffsetIndex metadata for contiguous "
        "row windows. Requires existing offset indexes; nested fields use common leaf row boundaries. "
        "Unsupported or expensive selections use the ordinary reader. Does not enable ColumnIndex "
        "predicate filtering."))

ADD_COLUMN_BEFORE_PARTITION = ConfigOption(
    "add-column-before-partition", bool, default_value=False,
    description=(
        "When adding a new column, if the table has partition keys, insert the new column before the "
        "first partition column by default."))

VARIANT_SHREDDING_SCHEMA = ConfigOption(
    "variant.shreddingSchema", str,
    description=(
        "JSON-encoded ROW type specifying which VARIANT sub-fields to shred when writing Parquet "
        "(static shredding mode). The top-level fields map VARIANT column names to their sub-field "
        "schemas. Alias: 'parquet.variant.shreddingSchema'. Example: "
        "'{\"type\":\"ROW\",\"fields\":[{\"id\":0,\"name\":\"payload\","
        "\"type\":{\"type\":\"ROW\",\"fields\":[{\"id\":0,\"name\":\"age\",\"type\":\"BIGINT\"}]}}]}'"))

DYNAMIC_PARTITION_OVERWRITE = ConfigOption(
    "dynamic-partition-overwrite", bool, default_value=True,
    description=(
        "Whether only overwrite dynamic partition when overwriting a partitioned table with dynamic "
        "partition columns. Works only when the table has partition keys."))


def validate_schema_option(key: str) -> None:
    if key in time_travel_util.TIME_TRAVEL_KEYS or key == 'log.scan.timestamp-millis':
        raise ValueError(
            f"Option '{key}' can only be used as a dynamic option and cannot be stored in the table schema.")


def manifest_sidecar_enabled(options):
    enabled = options.get(MANIFEST_SIDECAR_ENABLED)
    return options.get(MANIFEST_SORT_ENABLED) if enabled is None else enabled


def mosaic_stats_columns(options):
    value = options.get(MOSAIC_STATS_COLUMNS)
    if value is None:
        return []
    if isinstance(value, str):
        return [column.strip() for column in value.split(",") if column.strip()]
    if isinstance(value, (list, set, tuple)):
        return [str(column).strip() for column in value if str(column).strip()]
    return []


def variant_shredding_schema(options) -> Optional[str]:
    val = options.get(VARIANT_SHREDDING_SCHEMA)
    if val is None:
        # Support alias used by Java: parquet.variant.shreddingSchema
        val = options.data.get("parquet.variant.shreddingSchema")
    return val


def blob_field(options):
    value = options.get(BLOB_FIELD)
    return CoreOptions.parse_field_set(value)


def target_file_size(options, has_primary_key=False, file_option=None):
    if file_option is not None and options.contains(file_option):
        return options.get(file_option).get_bytes()
    default = MemorySize.of_mebi_bytes(128 if has_primary_key else 256)
    return options.get(TARGET_FILE_SIZE, default).get_bytes()


def blob_copy_buffer_size(options):
    size = options.get(BLOB_COPY_BUFFER_SIZE).get_bytes()
    # Java BlobFormatWriter stores the byte-array size in an int.
    max_size = (1 << 31) - 1
    if not 1 <= size <= max_size:
        raise ValueError(
            f"'{BLOB_COPY_BUFFER_SIZE.key()}' must be between 1 byte and "
            f"{max_size} bytes, but was {size} bytes.")
    return size


def vector_file_format(options):
    value = options.get(CoreOptions.VECTOR_FILE_FORMAT)
    return value.lower() if value is not None else None


def incremental_between(options):
    value = options.get(INCREMENTAL_BETWEEN)
    # Java String.split discards trailing empty strings.
    parts = value.rstrip(',').split(',')
    if len(parts) != 2:
        raise ValueError(
            "The incremental-between must specific start(exclusive) and end snapshot,"
            " for example, 'incremental-between'='5,10' means changes between snapshot 5 and snapshot 10. But is: "
            + value)
    return parts[0], parts[1]


def data_evolution_row_sidecar_max_selected_rows(options):
    max_selected_rows = options.get(DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTED_ROWS)
    if max_selected_rows <= 0:
        raise ValueError(
            "data-evolution.row-sidecar.max-selected-rows must be greater than 0.")
    return max_selected_rows


def data_evolution_row_sidecar_max_selection_ratio(options):
    max_selection_ratio = options.get(DATA_EVOLUTION_ROW_SIDECAR_MAX_SELECTION_RATIO)
    if max_selection_ratio <= 0 or max_selection_ratio > 1:
        raise ValueError(
            "data-evolution.row-sidecar.max-selection-ratio must be in (0, 1].")
    return max_selection_ratio


def sequence_field_sort_order_is_ascending(options) -> bool:
    """Whether ``sequence.field.sort-order`` is ascending (the default).
    Mirrors Java ``CoreOptions.sequenceFieldSortOrderIsAscending()``.
    """
    return (options.get(SEQUENCE_FIELD_SORT_ORDER)
            == SortOrder.ASCENDING)


def data_file_external_paths(options):
    external_paths_str = options.get(DATA_FILE_EXTERNAL_PATHS)
    if not external_paths_str:
        return None
    return [path.strip() for path in external_paths_str.split(",") if path.strip()]


def data_file_external_paths_weights(options):
    value = options.get(DATA_FILE_EXTERNAL_PATHS_WEIGHTS)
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


def read_parallelism(option, runtime, num_splits):
    """Resolve an explicit worker count or bound automatic reads by the split count."""
    if runtime is not None:
        value, source = runtime, "parallelism"
    elif option is not None:
        value, source = option, "read.parallelism"
    else:
        return max(1, min(num_splits, os.cpu_count() or 1))
    if value < 1:
        raise ValueError(f"{source} must be >= 1, got: {value}")
    return value


def sequence_field(options) -> List[str]:
    """User-defined sequence fields, in declaration order. Empty list
    when ``sequence.field`` is unset. Mirrors Java
    ``CoreOptions.sequenceField()``.
    """
    raw = options.get(SEQUENCE_FIELD)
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


def ignore_delete(options) -> bool:
    raw = options.to_map()
    for key in IGNORE_DELETE_KEYS:
        val = raw.get(key)
        if val is not None:
            return OptionsUtils.convert_to_boolean(val)
    return False


def family_index_search_mode(options, option, default=None):
    if options.contains(option):
        return options.get(option, default)
    global_mode = options.get(CoreOptions.GLOBAL_INDEX_SEARCH_MODE)
    return global_mode if global_mode is not None else options.get(option, default)


def scalar_index_search_mode(options):
    return family_index_search_mode(
        options, CoreOptions.SCALAR_INDEX_SEARCH_MODE, GlobalIndexSearchMode.FAST)


def scalar_prefilter_search_mode(options):
    option = SCALAR_INDEX_PREFILTER_SEARCH_MODE
    if options.to_map().get(option.key()) is not None:
        return options.get(option)
    return family_index_search_mode(
        options, CoreOptions.SCALAR_INDEX_SEARCH_MODE, option.default_value())


def vector_index_search_mode(options):
    return family_index_search_mode(options, VECTOR_INDEX_SEARCH_MODE)


def full_text_index_search_mode(options):
    return family_index_search_mode(options, FULL_TEXT_INDEX_SEARCH_MODE)


def sorted_index_records_per_range(options) -> int:
    option = SORTED_INDEX_RECORDS_PER_FILE
    for key in (option.key(), "sorted-index.records-per-range",
                BTREE_INDEX_RECORDS_PER_RANGE.key()):
        value = options.to_map().get(key)
        if value is not None:
            return OptionsUtils.convert_to_int(value)
    return option.default_value()


def startup_mode(options) -> 'StartupMode':
    """Resolve the effective startup mode, matching Java CoreOptions.startupMode().

    If scan.mode is DEFAULT, auto-detects from other scan options.
    Maps deprecated FULL to LATEST_FULL.
    """
    mode = options.get(CoreOptions.SCAN_MODE)
    if mode == StartupMode.DEFAULT:
        if (options.contains(SCAN_TIMESTAMP_MILLIS)
                or options.contains(SCAN_TIMESTAMP)):
            return StartupMode.FROM_TIMESTAMP
        elif (options.contains(CoreOptions.SCAN_SNAPSHOT_ID)
              or options.contains(CoreOptions.SCAN_TAG_NAME)
              or options.contains(SCAN_WATERMARK)
              or options.contains(SCAN_VERSION)):
            return StartupMode.FROM_SNAPSHOT
        elif options.contains(SCAN_FILE_CREATION_TIME_MILLIS):
            return StartupMode.FROM_FILE_CREATION_TIME
        elif options.contains(SCAN_CREATION_TIME_MILLIS):
            return StartupMode.FROM_CREATION_TIMESTAMP
        elif any(options.contains_key(key) for key in time_travel_util.INCREMENTAL_SCAN_KEYS):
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


def batch_scan_skip_level0(options):
    """Match Java CoreOptions.batchScanSkipLevel0."""
    if options.get(CoreOptions.DELETION_VECTORS_ENABLED):
        return not options.get(DELETION_VECTORS_MERGE_ON_READ)
    return options.get(MERGE_ENGINE) == MergeEngine.FIRST_ROW
