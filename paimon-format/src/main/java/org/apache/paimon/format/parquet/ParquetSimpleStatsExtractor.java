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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;

import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.BooleanStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.SizeStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.format.parquet.ParquetUtil.assertStatsClass;

/** {@link SimpleStatsExtractor} for parquet files. */
public class ParquetSimpleStatsExtractor implements SimpleStatsExtractor {

    private final RowType rowType;
    private final SimpleColStatsCollector.Factory[] statsCollectors;
    private final Options options;

    public ParquetSimpleStatsExtractor(
            Options options, RowType rowType, SimpleColStatsCollector.Factory[] statsCollectors) {
        this.rowType = rowType;
        this.statsCollectors = statsCollectors;
        Preconditions.checkArgument(
                rowType.getFieldCount() == statsCollectors.length,
                "The stats collector is not aligned to write schema.");
        this.options = options;
    }

    @Override
    public SimpleColStats[] extract(FileIO fileIO, Path path, long length) throws IOException {
        return extractWithFileInfo(fileIO, path, length).getLeft();
    }

    @Override
    public SimpleColStats[] extract(
            FileIO fileIO, Path path, long length, @Nullable Object writerMetadata)
            throws IOException {
        if (writerMetadata instanceof ParquetMetadata) {
            // Use in-memory metadata directly, avoiding re-reading the file.
            // This is critical for object stores (OSS/S3) where the file may not be
            // immediately visible after close.
            return extract((ParquetMetadata) writerMetadata);
        }
        return extract(fileIO, path, length);
    }

    @Override
    public Pair<SimpleColStats[], FileInfo> extractWithFileInfo(
            FileIO fileIO, Path path, long length) throws IOException {
        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(fileIO, path, length, options)) {
            return Pair.of(extract(reader.getFooter()), new FileInfo(reader.getRecordCount()));
        }
    }

    private SimpleColStats[] extract(ParquetMetadata metadata) {
        Map<String, Statistics<?>> columnStats = ParquetUtil.extractColumnStats(metadata);
        SimpleColStatsCollector[] collectors = SimpleColStatsCollector.create(statsCollectors);
        SimpleColStats[] result = new SimpleColStats[collectors.length];
        LazyField<List<String[]>> columnPaths =
                new LazyField<>(() -> metadata.getFileMetaData().getSchema().getPaths());
        for (int i = 0; i < result.length; i++) {
            DataField field = rowType.getFields().get(i);
            SimpleColStatsCollector collector = collectors[i];
            if (!(field.type() instanceof VectorType)) {
                result[i] = toFieldStats(field, columnStats.get(field.name()), collector);
            } else if (collector instanceof NoneSimpleColStatsCollector) {
                result[i] = SimpleColStats.NONE;
            } else {
                Long nullCount = vectorNullCount(metadata, field.name(), columnPaths);
                result[i] = collector.convert(new SimpleColStats(null, null, nullCount));
            }
        }
        return result;
    }

    @Nullable
    private static Long vectorNullCount(
            ParquetMetadata metadata, String fieldName, LazyField<List<String[]>> columnPaths) {
        MessageType schema = metadata.getFileMetaData().getSchema();
        if (!schema.containsField(fieldName)) {
            return null;
        }
        Type field = schema.getType(fieldName);
        if (!LogicalTypeAnnotation.listType().equals(field.getLogicalTypeAnnotation())) {
            return null;
        }
        if (field.isRepetition(Type.Repetition.REQUIRED)) {
            return 0L;
        }
        if (!field.isRepetition(Type.Repetition.OPTIONAL)) {
            return null;
        }

        List<String[]> paths = columnPaths.get();
        int columnIndex = -1;
        for (int i = 0; i < paths.size(); i++) {
            if (fieldName.equals(paths.get(i)[0])) {
                if (columnIndex >= 0) {
                    return null;
                }
                columnIndex = i;
            }
        }
        if (columnIndex < 0) {
            return null;
        }

        String[] path = paths.get(columnIndex);
        ColumnPath columnPath = ColumnPath.get(path);
        int levels = schema.getMaxDefinitionLevel(path) + 1;
        long count = 0;
        for (BlockMetaData block : metadata.getBlocks()) {
            if (columnIndex >= block.getColumns().size()) {
                return null;
            }
            ColumnChunkMetaData column = block.getColumns().get(columnIndex);
            SizeStatistics stats = column.getSizeStatistics();
            if (!columnPath.equals(column.getPath()) || stats == null || !stats.isValid()) {
                return null;
            }
            List<Long> histogram = stats.getDefinitionLevelHistogram();
            if (histogram.size() != levels) {
                return null;
            }
            // Level zero counts null top-level lists, independently of empty lists or null
            // elements.
            Long nulls = histogram.get(0);
            if (nulls == null || nulls < 0 || nulls > block.getRowCount()) {
                return null;
            }
            count += nulls;
        }
        return count;
    }

    private SimpleColStats toFieldStats(
            DataField field, Statistics<?> stats, SimpleColStatsCollector collector) {
        if (stats == null) {
            return new SimpleColStats(null, null, null);
        }
        Long nullCount = stats.isNumNullsSet() ? stats.getNumNulls() : null;
        if (!stats.hasNonNullValue()) {
            return collector.convert(new SimpleColStats(null, null, nullCount));
        }

        SimpleColStats fieldStats;
        switch (field.type().getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                assertStatsClass(field, stats, BinaryStatistics.class);
                BinaryStatistics stringStats = (BinaryStatistics) stats;
                fieldStats =
                        new SimpleColStats(
                                BinaryString.fromString(stringStats.minAsString()),
                                BinaryString.fromString(stringStats.maxAsString()),
                                nullCount);
                break;
            case BINARY:
            case VARBINARY:
                assertStatsClass(field, stats, BinaryStatistics.class);
                BinaryStatistics binaryStats = (BinaryStatistics) stats;
                fieldStats =
                        new SimpleColStats(
                                binaryStats.genericGetMin().getBytes(),
                                binaryStats.genericGetMax().getBytes(),
                                nullCount);
                break;
            case GEOMETRY:
            case GEOGRAPHY:
                fieldStats = new SimpleColStats(null, null, nullCount);
                break;
            case BOOLEAN:
                assertStatsClass(field, stats, BooleanStatistics.class);
                BooleanStatistics boolStats = (BooleanStatistics) stats;
                fieldStats = new SimpleColStats(boolStats.getMin(), boolStats.getMax(), nullCount);
                break;
            case DECIMAL:
                PrimitiveType primitive = stats.type();
                DecimalType decimalType = (DecimalType) (field.type());
                int precision = decimalType.getPrecision();
                int scale = decimalType.getScale();
                fieldStats =
                        convertStatsToDecimalFieldStats(
                                primitive, field, stats, precision, scale, nullCount);
                break;
            case TINYINT:
                assertStatsClass(field, stats, IntStatistics.class);
                IntStatistics byteStats = (IntStatistics) stats;
                fieldStats =
                        new SimpleColStats(
                                (byte) byteStats.getMin(), (byte) byteStats.getMax(), nullCount);
                break;
            case SMALLINT:
                assertStatsClass(field, stats, IntStatistics.class);
                IntStatistics shortStats = (IntStatistics) stats;
                fieldStats =
                        new SimpleColStats(
                                (short) shortStats.getMin(),
                                (short) shortStats.getMax(),
                                nullCount);
                break;
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                assertStatsClass(field, stats, IntStatistics.class);
                IntStatistics intStats = (IntStatistics) stats;
                fieldStats =
                        new SimpleColStats(
                                Long.valueOf(intStats.getMin()).intValue(),
                                Long.valueOf(intStats.getMax()).intValue(),
                                nullCount);
                break;
            case BIGINT:
                assertStatsClass(field, stats, LongStatistics.class);
                LongStatistics longStats = (LongStatistics) stats;
                fieldStats = new SimpleColStats(longStats.getMin(), longStats.getMax(), nullCount);
                break;
            case FLOAT:
                assertStatsClass(field, stats, FloatStatistics.class);
                FloatStatistics floatStats = (FloatStatistics) stats;
                fieldStats =
                        new SimpleColStats(floatStats.getMin(), floatStats.getMax(), nullCount);
                break;
            case DOUBLE:
                assertStatsClass(field, stats, DoubleStatistics.class);
                DoubleStatistics doubleStats = (DoubleStatistics) stats;
                fieldStats =
                        new SimpleColStats(doubleStats.getMin(), doubleStats.getMax(), nullCount);
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                fieldStats =
                        toTimestampStats(
                                stats, ((TimestampType) field.type()).getPrecision(), nullCount);
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                fieldStats =
                        toTimestampStats(
                                stats,
                                ((LocalZonedTimestampType) field.type()).getPrecision(),
                                nullCount);
                break;
            default:
                fieldStats = new SimpleColStats(null, null, nullCount);
        }
        return collector.convert(fieldStats);
    }

    private SimpleColStats toTimestampStats(
            Statistics<?> stats, int precision, @Nullable Long nullCount) {
        // the typed statistics class for Int96 is BinaryStatistics
        if (stats instanceof BinaryStatistics) {
            return new SimpleColStats(null, null, nullCount);
        }

        LogicalTypeAnnotation annotation = stats.type().getLogicalTypeAnnotation();
        if (annotation instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) {
            LogicalTypeAnnotation.TimeUnit unit =
                    ((LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) annotation).getUnit();
            LongStatistics longStats = (LongStatistics) stats;
            if (unit == LogicalTypeAnnotation.TimeUnit.MILLIS) {
                return new SimpleColStats(
                        Timestamp.fromEpochMillis(longStats.getMin()),
                        Timestamp.fromEpochMillis(longStats.getMax()),
                        nullCount);
            } else if (unit == LogicalTypeAnnotation.TimeUnit.MICROS && precision <= 3) {
                // the field reads a value v as the millisecond floor(v / 1000)
                return new SimpleColStats(
                        Timestamp.fromEpochMillis(Math.floorDiv(longStats.getMin(), 1000L)),
                        Timestamp.fromEpochMillis(Math.floorDiv(longStats.getMax(), 1000L)),
                        nullCount);
            } else if (unit == LogicalTypeAnnotation.TimeUnit.MICROS) {
                return new SimpleColStats(
                        Timestamp.fromMicros(longStats.getMin()),
                        Timestamp.fromMicros(longStats.getMax()),
                        nullCount);
            }
            return new SimpleColStats(null, null, nullCount);
        }

        if (precision <= 3) {
            LongStatistics longStats = (LongStatistics) stats;
            return new SimpleColStats(
                    Timestamp.fromEpochMillis(longStats.getMin()),
                    Timestamp.fromEpochMillis(longStats.getMax()),
                    nullCount);
        } else if (precision <= 6) {
            LongStatistics longStats = (LongStatistics) stats;
            return new SimpleColStats(
                    Timestamp.fromMicros(longStats.getMin()),
                    Timestamp.fromMicros(longStats.getMax()),
                    nullCount);
        } else {
            return new SimpleColStats(null, null, nullCount);
        }
    }

    /**
     * Parquet cannot provide statistics for decimal fields directly, but we can extract them from
     * primitive statistics.
     */
    private SimpleColStats convertStatsToDecimalFieldStats(
            PrimitiveType primitive,
            DataField field,
            Statistics<?> stats,
            int precision,
            int scale,
            @Nullable Long nullCount) {
        switch (primitive.getPrimitiveTypeName()) {
            case BINARY:
            case FIXED_LEN_BYTE_ARRAY:
                assertStatsClass(field, stats, BinaryStatistics.class);
                BinaryStatistics decimalStats = (BinaryStatistics) stats;
                return new SimpleColStats(
                        Decimal.fromBigDecimal(
                                new BigDecimal(new BigInteger(decimalStats.getMinBytes()), scale),
                                precision,
                                scale),
                        Decimal.fromBigDecimal(
                                new BigDecimal(new BigInteger(decimalStats.getMaxBytes()), scale),
                                precision,
                                scale),
                        nullCount);
            case INT64:
                assertStatsClass(field, stats, LongStatistics.class);
                LongStatistics longStats = (LongStatistics) stats;
                return new SimpleColStats(
                        Decimal.fromUnscaledLong(longStats.getMin(), precision, scale),
                        Decimal.fromUnscaledLong(longStats.getMax(), precision, scale),
                        nullCount);
            case INT32:
                assertStatsClass(field, stats, IntStatistics.class);
                IntStatistics intStats = (IntStatistics) stats;
                return new SimpleColStats(
                        Decimal.fromUnscaledLong(intStats.getMin(), precision, scale),
                        Decimal.fromUnscaledLong(intStats.getMax(), precision, scale),
                        nullCount);
            default:
                return new SimpleColStats(null, null, nullCount);
        }
    }
}
