/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.spark;

import org.apache.paimon.options.ConfigOption;

import static org.apache.paimon.options.ConfigOptions.key;

/** Options for spark connector. */
public class SparkConnectorOptions {

    public static final ConfigOption<Integer> SCAN_PARALLELISM =
            key("scan.parallelism")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "For regular batch scans, a positive value sets the target number of input partitions. "
                                    + "If the option is unset, Paimon uses size-based split packing. "
                                    + "Zero and negative values are invalid. The actual partition count cannot exceed the "
                                    + "number of independently readable files or whole splits.");

    public static final ConfigOption<Boolean> SCAN_PRESERVE_DATA_GROUPING =
            key("scan.preserve-data-grouping")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether batch scans preserve bucket grouping for Spark to use the table's "
                                    + "distribution and ordering. Requires Spark V2 bucketing to be enabled. "
                                    + "If false, scans use regular split packing and report no bucket distribution "
                                    + "or ordering. If true, Spark may group multiple read units into one task "
                                    + "per bucket, or use them separately for a partially clustered join. "
                                    + "Set as a table/read option or with spark.paimon.scan.preserve-data-grouping. "
                                    + "The choice is fixed when the scan is created.");

    public static final ConfigOption<Boolean> REQUIRED_SPARK_CONFS_CHECK_ENABLED =
            key("requiredSparkConfsCheck.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to verify SparkSession is initialized with required configurations.");

    public static final ConfigOption<Boolean> LEGACY_TIMESTAMP_MAPPING =
            key("legacy-timestamp-mapping.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, map Paimon TIMESTAMP to Spark TIMESTAMP instead of TIMESTAMP_NTZ.");

    public static final ConfigOption<Boolean> OPTIMIZE_IN_SUBQUERY_ENABLED =
            key("join.in-subquery.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to use a semi join inside a positive IN subquery that projects only the "
                                    + "left key of an inner join on append tables.");

    public static final ConfigOption<Boolean> DEDUPLICATE_SEMI_JOIN_KEYS_ENABLED =
            key("join.deduplicate-semi-keys.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to group repeated build keys before a null-safe semi join over append "
                                    + "tables.");

    public static final ConfigOption<Boolean> PRUNE_EMPTY_JOINS_ENABLED =
            key("join.prune-empty.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to prune an inner join when planning a filtered append scan proves that it "
                                    + "has no input splits. This can require extra metadata reads.");

    public static final ConfigOption<Boolean> AGGREGATE_BEFORE_LOOKUP_ENABLED =
            key("aggregate.before-lookup.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Compute eligible subtotals before an inner lookup join on append tables. Requires "
                                    + "non-ANSI mode and disabled CBO join reordering.");

    public static final ConfigOption<Boolean> FILTER_RANK_CANDIDATES_ENABLED =
            key("rank.filter-candidates.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to discard rows that cannot qualify for a bounded rank before shuffling an "
                                    + "append table. Spark still computes the final rank.");

    public static final ConfigOption<Boolean> COMPACT_DECIMAL_ARITHMETIC_ENABLED =
            key("decimal.compact-arithmetic.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Evaluate exact compact decimal arithmetic on append table columns using unscaled "
                                    + "longs. Operations that can round or overflow keep Spark decimal evaluation.");

    public static final ConfigOption<Integer> VECTOR_SEARCH_LATERAL_JOIN_PARALLELISM =
            key("vector-search.lateral-join.parallelism")
                    .intType()
                    .defaultValue(16)
                    .withDescription(
                            "Parallelism used to repartition a single-partition LIMIT input before "
                                    + "executing a lateral vector search.");

    public static final ConfigOption<Boolean> VECTOR_SEARCH_LATERAL_JOIN_CENTROID_SHUFFLE_ENABLED =
            key("vector-search.lateral-join.centroid-shuffle.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to partition lateral vector queries by routed centroid ID "
                                    + "before searching index shards. Unsupported queries fail "
                                    + "when this option is enabled.");

    public static final ConfigOption<Boolean> MERGE_SCHEMA =
            key("write.merge-schema")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, evolve the table schema to accept new columns from the incoming data. "
                                    + "Existing column types are preserved and incoming values are cast to them; "
                                    + "to also widen existing types, enable 'write.merge-schema.type-widening'.");

    public static final ConfigOption<Boolean> TYPE_WIDENING =
            key("write.merge-schema.type-widening")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Only effective when 'write.merge-schema' is true. "
                                    + "If true, widen an existing column type when the incoming data has a wider "
                                    + "compatible type (e.g. INT -> BIGINT, DECIMAL precision increase). "
                                    + "Lossy changes are still rejected unless 'write.merge-schema.explicit-cast' is also true.");

    public static final ConfigOption<Boolean> EXPLICIT_CAST =
            key("write.merge-schema.explicit-cast")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Only effective when 'write.merge-schema.type-widening' is true. "
                                    + "If true, also allow lossy type changes between compatible types "
                                    + "(e.g. BIGINT -> INT, STRING -> DATE).");

    public static final ConfigOption<Integer> SINK_PARALLELISM =
            key("sink.parallelism")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Defines a custom parallelism for the sink. "
                                    + "By default, if this option is not defined, the planner will derive the parallelism "
                                    + "for each statement individually by also considering the global configuration.");

    public static final ConfigOption<Boolean> USE_V2_WRITE =
            key("write.use-v2-write")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "If true, use DataSource V2 for batch writes. "
                                    + "Path-based writes without a catalog and unsupported table configurations fall back to V1. "
                                    + "Supports table, session and DataSource write options with the standard option precedence. "
                                    + "Set to false to use V1 batch writes. Streaming writes use V1.");

    public static final ConfigOption<Boolean> HIVE_STYLE_DYNAMIC_PARTITION_ENABLED =
            key("write.hive-style-dynamic-partition.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, positional SQL inserts with explicit dynamic partitions "
                                    + "use Hive's column order, with non-dynamic columns followed by "
                                    + "dynamic partition columns. If false, the query output follows "
                                    + "the table schema order.");

    public static final ConfigOption<Integer> DATA_EVOLUTION_UPDATE_CONFLICT_RETRY_MAX_ATTEMPTS =
            key("write.data-evolution.update-conflict-retry.max-attempts")
                    .intType()
                    .defaultValue(20)
                    .withDescription(
                            "Maximum attempts for Spark V1 UPDATE on data-evolution tables when "
                                    + "concurrent partial-column updates conflict on the same row-id "
                                    + "range and update columns. Values less than 2 disable retry.");

    public static final ConfigOption<Long> DATA_EVOLUTION_UPDATE_CONFLICT_RETRY_WAIT_MS =
            key("write.data-evolution.update-conflict-retry.wait-ms")
                    .longType()
                    .defaultValue(10L)
                    .withDescription(
                            "Wait time in milliseconds between retry attempts for Spark V1 UPDATE "
                                    + "on data-evolution tables after row-id range update conflicts.");

    public static final ConfigOption<Integer> MAX_FILES_PER_TRIGGER =
            key("read.stream.maxFilesPerTrigger")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The maximum number of files returned in a single batch.");

    public static final ConfigOption<Long> MAX_BYTES_PER_TRIGGER =
            key("read.stream.maxBytesPerTrigger")
                    .longType()
                    .noDefaultValue()
                    .withDescription("The maximum number of bytes returned in a single batch.");

    public static final ConfigOption<Long> MAX_ROWS_PER_TRIGGER =
            key("read.stream.maxRowsPerTrigger")
                    .longType()
                    .noDefaultValue()
                    .withDescription("The maximum number of rows returned in a single batch.");

    public static final ConfigOption<Long> MIN_ROWS_PER_TRIGGER =
            key("read.stream.minRowsPerTrigger")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The minimum number of rows returned in a single batch, which used to create MinRowsReadLimit with read.stream.maxTriggerDelayMs together.");

    public static final ConfigOption<Long> MAX_DELAY_MS_PER_TRIGGER =
            key("read.stream.maxTriggerDelayMs")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum delay between two adjacent batches, which used to create MinRowsReadLimit with read.stream.minRowsPerTrigger together.");

    public static final ConfigOption<Boolean> READ_CHANGELOG =
            key("read.changelog")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to read row in the form of changelog (add rowkind column in row to represent its change type).");

    public static final ConfigOption<Boolean> READ_ALLOW_FULL_SCAN =
            key("read.allow.fullScan")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allow full scan when reading a partitioned table.");

    public static final ConfigOption<Integer> READ_PARQUET_PREFETCH =
            key("read.parquet.prefetch")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "Number of subsequent Parquet files to prefetch per task for append tables. Values "
                                    + "above three are capped at three. Zero disables prefetching.");

    public static final ConfigOption<Integer> READ_PARQUET_PREFETCH_THREADS =
            key("read.parquet.prefetch-threads")
                    .intType()
                    .defaultValue(32)
                    .withDescription(
                            "Maximum number of prefetch threads shared by tasks in each executor. Set a "
                                    + "positive value in the Spark application configuration before startup.");

    public static final ConfigOption<Boolean> READ_REPARTITION_LARGE_BLOB_SCAN_ENABLED =
            key("read.repartition-large-blob-scan.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to insert a shuffle after a batch scan of a table with BLOB columns "
                                    + "(including ARRAY<BLOB> and MAP values of BLOB) when any input partition "
                                    + "exceeds twice filesMaxPartitionBytes. The shuffle partition count is "
                                    + "the total input bytes divided by filesMaxPartitionBytes, rounded up. "
                                    + "Skips the shuffle if this count is no greater than the existing input partition count. "
                                    + "Does not change the number of scan tasks.");

    public static final ConfigOption<Long> READ_TARGET_ROWS_PER_TASK =
            key("read.target-rows-per-task")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "Target rows per task for a single Parquet file in an ordinary append "
                                    + "table. Does not apply to Data Evolution tables. Set to zero to disable splitting.");

    public static final ConfigOption<Boolean> FORMAT_TABLE_REPAIR_COLLECT_STATISTICS =
            key("format-table.repair.collect-statistics")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether MSCK REPAIR TABLE on a Format Table also measures the partitions it "
                                    + "finds. Off by default: measuring lists the files inside every partition, "
                                    + "not only the partition directories.");

    public static final ConfigOption<Integer> FORMAT_TABLE_STATISTICS_PARALLELISM =
            key("format-table.statistics.parallelism")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "How many requests MSCK REPAIR TABLE and ANALYZE TABLE use at once to "
                                    + "measure Format Table partitions, so that a large table does not burst "
                                    + "them at storage.");

    public static final ConfigOption<Boolean> SOURCE_SPLIT_TARGET_SIZE_WITH_COLUMN_PRUNING =
            key("source.split.target-size-with-column-pruning")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to adjust the target split size based on pruned (projected) columns. "
                                    + "If enabled, split size estimation uses only the columns actually being read.");

    public static final ConfigOption<Boolean> MERGE_RANGE_AGGREGATES_ENABLED =
            key("aggregate.merge-ranges.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Merge repeated scalar aggregates on different ranges of the same append table into "
                                    + "one filtered aggregate. Requires subquery reuse and non-ANSI mode.");

    public static final ConfigOption<Boolean> MERGE_FILTERED_AGGREGATES_ENABLED =
            key("aggregate.merge-filtered.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Combine cross joins of compatible single-row aggregates over the same append "
                                    + "table. Requires subquery reuse and non-ANSI mode.");
}
