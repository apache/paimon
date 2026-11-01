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

import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.format.SimpleColStatsExtractorTest;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.format.parquet.writer.ParquetRowDataBuilder;
import org.apache.paimon.format.parquet.writer.StreamOutputFile;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.Pair;

import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link ParquetSimpleStatsExtractor}. */
public class ParquetSimpleStatsExtractorTest extends SimpleColStatsExtractorTest {

    @TempDir java.nio.file.Path vectorTempDir;

    private final FileIO fileIO = LocalFileIO.create();

    @ParameterizedTest
    @CsvSource({"counts,true", "full,true", "truncate(16),true", "none,true", "counts,false"})
    public void testVectorNullCounts(String statsMode, boolean sizeStatisticsEnabled)
            throws Exception {
        RowType rowType =
                RowType.builder()
                        .field("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .field("id", DataTypes.INT())
                        .build();
        BinaryVector vector = BinaryVector.fromPrimitiveArray(new float[] {1F, 2F});
        Pair<Path, ParquetMetadata> written =
                writeParquetFile(
                        rowType,
                        Arrays.asList(
                                GenericRow.of(vector, 0),
                                GenericRow.of(null, 1),
                                GenericRow.of(null, 2),
                                GenericRow.of(null, 3)),
                        sizeStatisticsEnabled);
        SimpleStatsExtractor extractor =
                createFormat()
                        .createStatsExtractor(
                                rowType,
                                new SimpleColStatsCollector.Factory[] {
                                    SimpleColStatsCollector.from(statsMode),
                                    SimpleColStatsCollector.from("full")
                                })
                        .get();
        Path path = written.getLeft();
        assertThat(written.getRight().getBlocks()).hasSize(2);
        Pair<SimpleColStats[], SimpleStatsExtractor.FileInfo> stats =
                extractor.extractWithFileInfo(fileIO, path, fileIO.getFileSize(path));
        Path missingPath = new Path(vectorTempDir + "/missing");
        assertThat(extractor.extract(fileIO, missingPath, 0L, written.getRight()))
                .isEqualTo(stats.getLeft());
        assertThat(stats.getRight().getRowCount()).isEqualTo(4L);
        assertThat(stats.getLeft()[0])
                .isEqualTo(
                        "none".equals(statsMode) || !sizeStatisticsEnabled
                                ? SimpleColStats.NONE
                                : new SimpleColStats(null, null, 3L));
        assertThat(stats.getLeft()[1]).isEqualTo(new SimpleColStats(0, 3, 0L));
    }

    @Test
    public void testVectorNullCountUnknownWhenOneRowGroupHasNoHistogram() throws Exception {
        RowType rowType = RowType.of(DataTypes.VECTOR(2, DataTypes.FLOAT()));
        List<InternalRow> rows =
                Arrays.asList(
                        GenericRow.of((Object) null),
                        GenericRow.of(BinaryVector.fromPrimitiveArray(new float[] {1F, 2F})));
        ParquetMetadata known = writeParquetFile(rowType, rows, true).getRight();
        ParquetMetadata unknown = writeParquetFile(rowType, rows, false).getRight();
        ParquetMetadata mixed =
                new ParquetMetadata(
                        known.getFileMetaData(),
                        Arrays.asList(known.getBlocks().get(0), unknown.getBlocks().get(0)));
        SimpleStatsExtractor extractor =
                createFormat()
                        .createStatsExtractor(
                                rowType,
                                new SimpleColStatsCollector.Factory[] {
                                    SimpleColStatsCollector.from("counts")
                                })
                        .get();

        assertThat(extractor.extract(fileIO, new Path(vectorTempDir + "/missing"), 0L, mixed))
                .containsExactly(SimpleColStats.NONE);
    }

    @Test
    public void testVectorNullCountsIgnoreNullElements() throws Exception {
        RowType physicalType =
                RowType.builder().field("embedding", DataTypes.ARRAY(DataTypes.FLOAT())).build();
        Pair<Path, ParquetMetadata> written =
                writeParquetFile(
                        physicalType,
                        Arrays.asList(
                                GenericRow.of((Object) null),
                                GenericRow.of(new GenericArray(new Float[] {null, 1F})),
                                GenericRow.of(new GenericArray(new float[0])),
                                GenericRow.of(new GenericArray(new float[] {1F, 2F}))),
                        true);
        SimpleStatsExtractor extractor =
                createFormat()
                        .createStatsExtractor(
                                RowType.builder()
                                        .field("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                                        .build(),
                                new SimpleColStatsCollector.Factory[] {
                                    SimpleColStatsCollector.from("counts")
                                })
                        .get();
        Path path = written.getLeft();
        assertThat(extractor.extract(fileIO, path, fileIO.getFileSize(path))[0])
                .isEqualTo(new SimpleColStats(null, null, 1L));
    }

    private Pair<Path, ParquetMetadata> writeParquetFile(
            RowType rowType, List<InternalRow> rows, boolean sizeStatisticsEnabled)
            throws Exception {
        Path path = new Path(vectorTempDir + "/size-stats-" + sizeStatisticsEnabled + ".parquet");
        try (PositionOutputStream out = fileIO.newOutputStream(path, false)) {
            ParquetWriter<InternalRow> writer =
                    new ParquetRowDataBuilder(new StreamOutputFile(out), rowType)
                            .withRowGroupRowCountLimit(2)
                            .withSizeStatisticsEnabled(sizeStatisticsEnabled)
                            .build();
            try {
                for (InternalRow row : rows) {
                    writer.write(row);
                }
            } finally {
                writer.close();
            }
            return Pair.of(path, writer.getFooter());
        }
    }

    @Override
    protected FileFormat createFormat() {
        return FileFormat.fromIdentifier("parquet", new Options());
    }

    @Override
    protected RowType rowType() {
        return RowType.builder()
                .fields(
                        new CharType(8),
                        new VarCharType(8),
                        new BooleanType(),
                        new BinaryType(8),
                        new VarBinaryType(8),
                        new TinyIntType(),
                        new SmallIntType(),
                        new IntType(),
                        new BigIntType(),
                        new FloatType(),
                        new DoubleType(),
                        new DecimalType(5, 2),
                        new DecimalType(15, 2),
                        new DecimalType(38, 18),
                        new DateType(),
                        new TimestampType(3),
                        new TimestampType(6),
                        new TimestampType(9),
                        new ArrayType(new IntType()),
                        new MapType(new VarCharType(8), new VarCharType(8)),
                        new MultisetType(new VarCharType(8)))
                .build();
    }

    @Override
    protected SimpleColStats regenerate(SimpleColStats stats, DataType type) {
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                TimestampType timestampType = (TimestampType) type;
                if (timestampType.getPrecision() > 6) {
                    return new SimpleColStats(null, null, stats.nullCount());
                }
                break;
            case ARRAY:
            case MAP:
            case MULTISET:
            case ROW:
                return new SimpleColStats(null, null, null);
        }
        return stats;
    }

    @Override
    protected String fileCompression() {
        return "SNAPPY";
    }
}
