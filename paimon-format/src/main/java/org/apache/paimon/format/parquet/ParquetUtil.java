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

package org.apache.paimon.format.parquet;

import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.Pair;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Parquet utilities that support to extract the metadata, assert expected stats, etc. */
public class ParquetUtil {

    /**
     * Extract stats from specified Parquet file path.
     *
     * @param path the path of parquet file to be read
     * @param length the length of parquet file to be read
     * @return result sets as map, key is column name, value is statistics (for example, null count,
     *     minimum value, maximum value)
     */
    public static Pair<Map<String, Statistics<?>>, SimpleStatsExtractor.FileInfo>
            extractColumnStats(FileIO fileIO, Path path, long length, Options options)
                    throws IOException {
        try (ParquetFileReader reader = getParquetReader(fileIO, path, length, options)) {
            ParquetMetadata parquetMetadata = reader.getFooter();
            Map<String, Statistics<?>> resultStats = extractColumnStats(parquetMetadata);
            return Pair.of(resultStats, new SimpleStatsExtractor.FileInfo(reader.getRecordCount()));
        }
    }

    /**
     * Extract column stats from in-memory {@link ParquetMetadata}. This avoids re-reading the file
     * from storage, which is critical for object stores (like OSS/S3) where the file may not be
     * immediately visible after close.
     *
     * <p>A row group may lack statistics. A null count, or a min and max, that does not cover every
     * row group is left unset in the result.
     *
     * @param parquetMetadata the in-memory Parquet metadata (footer)
     * @return result sets as map, key is column name, value is statistics
     */
    public static Map<String, Statistics<?>> extractColumnStats(ParquetMetadata parquetMetadata) {
        List<BlockMetaData> blockMetaDataList = parquetMetadata.getBlocks();
        Map<String, Statistics<?>> resultStats = new HashMap<>();
        Set<String> unknownNullCounts = new HashSet<>();
        Set<String> unknownMinMax = new HashSet<>();
        for (BlockMetaData blockMetaData : blockMetaDataList) {
            List<ColumnChunkMetaData> columnChunkMetaDataList = blockMetaData.getColumns();
            for (ColumnChunkMetaData columnChunkMetaData : columnChunkMetaDataList) {
                // A nested path like [a, b] would collide with the top-level column "a.b".
                if (columnChunkMetaData.getPath().size() != 1) {
                    continue;
                }
                Statistics<?> stats = columnChunkMetaData.getStatistics();
                String columnName = columnChunkMetaData.getPath().toDotString();
                if (!stats.isNumNullsSet()) {
                    unknownNullCounts.add(columnName);
                }
                // a column chunk with only nulls has no min and max to miss
                if (!stats.hasNonNullValue()
                        && stats.getNumNulls() != columnChunkMetaData.getValueCount()) {
                    unknownMinMax.add(columnName);
                }
                Statistics<?> midStats;
                if (!resultStats.containsKey(columnName)) {
                    midStats = stats;
                } else {
                    midStats = resultStats.get(columnName);
                    midStats.mergeStatistics(stats);
                }
                resultStats.put(columnName, midStats);
            }
        }
        resultStats.replaceAll(
                (columnName, stats) ->
                        dropUnknownStats(
                                stats,
                                unknownNullCounts.contains(columnName),
                                unknownMinMax.contains(columnName)));
        return resultStats;
    }

    private static Statistics<?> dropUnknownStats(
            Statistics<?> stats, boolean unknownNullCount, boolean unknownMinMax) {
        if (!unknownNullCount && !unknownMinMax) {
            return stats;
        }
        Statistics.Builder builder = Statistics.getBuilderForReading(stats.type());
        if (!unknownNullCount) {
            builder.withNumNulls(stats.getNumNulls());
        }
        if (!unknownMinMax && stats.hasNonNullValue()) {
            builder.withMin(stats.getMinBytes()).withMax(stats.getMaxBytes());
        }
        return builder.build();
    }

    /**
     * Generate {@link ParquetFileReader} instance to read the Parquet file at the given path.
     *
     * @param path the path of parquet file to be read
     * @param length the length of parquet file to be read
     * @param options the configuration
     * @return parquet reader, used for reading footer, status, etc.
     */
    public static ParquetFileReader getParquetReader(
            FileIO fileIO, Path path, long length, Options options) throws IOException {
        return new ParquetFileReader(
                ParquetInputFile.fromPath(fileIO, path, length),
                getParquetReadOptionsBuilder(options).build(),
                null);
    }

    public static ParquetReadOptions.Builder getParquetReadOptionsBuilder(Options options) {
        PlainParquetConfiguration parquetConfiguration =
                new PlainParquetConfiguration(options.toMap());
        return ParquetReadOptions.builder(parquetConfiguration)
                .withCodecFactory(new ParquetCodecFactory(parquetConfiguration, 0));
    }

    static void assertStatsClass(
            DataField field, Statistics<?> stats, Class<? extends Statistics<?>> expectedClass) {
        if (!expectedClass.isInstance(stats)) {
            throw new IllegalArgumentException(
                    "Expecting "
                            + expectedClass.getName()
                            + " for field "
                            + field.asSQLString()
                            + " but found "
                            + stats.getClass().getName());
        }
    }
}
